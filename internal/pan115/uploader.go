package pan115

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SheltonZhu/115driver/pkg/driver"
	"github.com/aliyun/aliyun-oss-go-sdk/oss"
)

const (
	minOSSPartSize      int64 = 100 * 1024
	maxOSSPartCount     int64 = 10000
	defaultPartBytes    int64 = 16 << 20
	stsRefreshWindow          = 45 * time.Minute
	endpointCacheTTL          = 30 * time.Minute
	defaultOSSEndpoint        = "https://oss-cn-shenzhen.aliyuncs.com"
	hashPreSize         int64 = 128 * 1024
	digestBufSize             = 256 << 10
	progressReportGap         = 250 * time.Millisecond
)

var digestBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, digestBufSize)
		return &b
	},
}

type digestResult115 struct {
	Size    int64
	PreID   string
	QuickID string
}

// compute115Digest 单趟计算 115 秒传所需的 PreID（前 128KB SHA1）与 QuickID（全文件 SHA1），
// 跳过未使用的 MD5 计算并复用 256KB 缓冲区，加速大文件哈希阶段。
func compute115Digest(ctx context.Context, r io.Reader) (digestResult115, error) {
	h := sha1.New()
	bufPtr := digestBufPool.Get().(*[]byte)
	defer digestBufPool.Put(bufPtr)
	buf := *bufPtr

	var res digestResult115
	var preComputed bool
	for {
		if err := ctx.Err(); err != nil {
			return digestResult115{}, err
		}
		chunk := buf
		if !preComputed {
			rem := hashPreSize - res.Size
			if int64(len(chunk)) > rem {
				chunk = chunk[:rem]
			}
		}
		n, err := r.Read(chunk)
		if n > 0 {
			_, _ = h.Write(chunk[:n])
			res.Size += int64(n)
			if !preComputed && res.Size == hashPreSize {
				res.PreID = strings.ToUpper(hex.EncodeToString(h.Sum(nil)))
				preComputed = true
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return digestResult115{}, err
		}
	}
	res.QuickID = strings.ToUpper(hex.EncodeToString(h.Sum(nil)))
	if !preComputed {
		res.PreID = res.QuickID
	}
	return res, nil
}

func newOSSHTTPClient() *http.Client {
	dialer := &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return &http.Client{
		Timeout: 0,
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           dialer.DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: 60 * time.Second,
			WriteBufferSize:       256 << 10,
			ReadBufferSize:        64 << 10,
		},
	}
}

// ossProgressListener 将阿里云 OSS SDK 原生分片/单文件传输进度按 250ms 节流回报给上层。
// 相比自定义包装 io.Reader，直接使用 SDK 原生 ProgressListener 可完整保留 *io.LimitedReader / *bytes.Reader 的
// 精确 Content-Length 检测，避免触发 Transfer-Encoding: chunked 被 OSS 拒绝。
type ossProgressListener struct {
	baseOffset int64
	startedAt  time.Time
	lastEmitNs atomic.Int64
	report     func(stage string, uploaded, speed int64)
}

func newOSSProgressListener(baseOffset int64, startedAt time.Time, report func(stage string, uploaded, speed int64)) *ossProgressListener {
	l := &ossProgressListener{
		baseOffset: baseOffset,
		startedAt:  startedAt,
		report:     report,
	}
	l.lastEmitNs.Store(time.Now().UnixNano())
	return l
}

func (l *ossProgressListener) ProgressChanged(event *oss.ProgressEvent) {
	if event == nil || l.report == nil || event.EventType != oss.TransferDataEvent {
		return
	}
	nowNs := time.Now().UnixNano()
	prev := l.lastEmitNs.Load()
	if nowNs-prev < int64(progressReportGap) || !l.lastEmitNs.CompareAndSwap(prev, nowNs) {
		return
	}
	totalUp := l.baseOffset + event.ConsumedBytes
	elapsed := time.Since(l.startedAt).Seconds()
	var speed int64
	if elapsed > 0 {
		speed = int64(float64(totalUp) / elapsed)
	}
	l.report("uploading", totalUp, speed)
}

func formatOSSEndpoint(raw string, useInternal bool) string {
	ep := strings.TrimSpace(raw)
	if ep == "" {
		ep = defaultOSSEndpoint
	}
	if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
		ep = "https://" + ep
	}
	if useInternal && !strings.Contains(ep, "-internal.aliyuncs.com") {
		if idx := strings.Index(ep, ".aliyuncs.com"); idx > 0 {
			ep = ep[:idx] + "-internal" + ep[idx:]
		}
	}
	return ep
}

// UploadProgress 描述上传各阶段的实时进度与速率。
type UploadProgress struct {
	Stage    string `json:"stage"` // hashing | rapid_check | uploading | completing
	Uploaded int64  `json:"uploaded"`
	Total    int64  `json:"total"`
	SpeedBPS int64  `json:"speed_bps"`
}

// UploadResult 描述一次成功上传/秒传后在 115 中的文件标识。
type UploadResult struct {
	FileID   string
	PickCode string
	SHA1     string
	RapidHit bool
}

// UploadBackend 定义 115 文件上传引擎接口（便于队列单元测试 mock）。
type UploadBackend interface {
	UploadFile(ctx context.Context, parentCID, fileName, localPath string, onProgress func(UploadProgress)) (UploadResult, error)
}

// MultipartChunk 描述一个 OSS 分片的偏移、长度与 1-indexed 序号。
type MultipartChunk struct {
	Number int
	Offset int64
	Size   int64
}

// ComputeMultipartChunks 计算自适应 OSS 分片方案（默认单片 >=100KB，且总片数 <=10000）。
func ComputeMultipartChunks(fileSize, preferredPartSize int64) []MultipartChunk {
	if fileSize <= 0 {
		return nil
	}
	partSize := preferredPartSize
	if partSize <= 0 {
		partSize = defaultPartBytes
	}
	if partSize < minOSSPartSize {
		partSize = minOSSPartSize
	}
	if (fileSize+partSize-1)/partSize > maxOSSPartCount {
		partSize = (fileSize + maxOSSPartCount - 1) / maxOSSPartCount
		// 按 1MB 向上对齐，减少碎片与请求次数。
		const align = int64(1 << 20)
		partSize = ((partSize + align - 1) / align) * align
	}
	var chunks []MultipartChunk
	num := 1
	for off := int64(0); off < fileSize; off += partSize {
		sz := partSize
		if off+sz > fileSize {
			sz = fileSize - off
		}
		chunks = append(chunks, MultipartChunk{
			Number: num,
			Offset: off,
			Size:   sz,
		})
		num++
	}
	return chunks
}

// DriverUploaderConfig 配置基于 115driver 协议层与自研 OSS 分片管道的上传器。
type DriverUploaderConfig struct {
	PartSizeMB     int
	UseInternalOSS bool
}

// DriverUploader 复用 115driver 的 EC115 v4.0 秒传与 STS 获取，自研高速 OSS 分片上传与同名无损替换。
type DriverUploader struct {
	api *CachedClient

	mu             sync.Mutex
	partSizeBytes  int64
	useInternalOSS bool
	cookieSnapshot string
	drv            *driver.Pan115Client

	ossHTTPClient *http.Client

	endpointMu        sync.Mutex
	cachedEndpoint    string
	endpointFetchedAt time.Time

	tokenMu        sync.Mutex
	cachedToken    *driver.UploadOSSTokenResp
	tokenFetchedAt time.Time

	bucketMu        sync.Mutex
	cachedBucketKey string
	cachedBucket    ossBucket

	// 测试钩子（仅单元测试替换，避免触发真实外网请求）
	newBucketFn   func(endpoint string, token *driver.UploadOSSTokenResp, bucketName string) (ossBucket, error)
	getTokenFn    func(drv *driver.Pan115Client) (*driver.UploadOSSTokenResp, error)
	getEndpointFn func(drv *driver.Pan115Client) (string, error)
}

// ossBucket 抽象 OSS Bucket 操作，便于单元测试覆盖分片、重试、Token 刷新与取消中止。
type ossBucket interface {
	PutObject(objectKey string, r io.Reader, options ...oss.Option) error
	InitiateMultipartUpload(objectKey string, options ...oss.Option) (oss.InitiateMultipartUploadResult, error)
	UploadPart(imur oss.InitiateMultipartUploadResult, r io.Reader, partSize int64, partNumber int, options ...oss.Option) (oss.UploadPart, error)
	CompleteMultipartUpload(imur oss.InitiateMultipartUploadResult, parts []oss.UploadPart, options ...oss.Option) (oss.CompleteMultipartUploadResult, error)
	AbortMultipartUpload(imur oss.InitiateMultipartUploadResult, options ...oss.Option) error
}

// NewDriverUploader 创建 115 上传引擎。
func NewDriverUploader(api *CachedClient, cfg DriverUploaderConfig) *DriverUploader {
	partMB := cfg.PartSizeMB
	if partMB <= 0 {
		partMB = 16
	}
	u := &DriverUploader{
		api:            api,
		partSizeBytes:  int64(partMB) << 20,
		useInternalOSS: cfg.UseInternalOSS,
		ossHTTPClient:  newOSSHTTPClient(),
		getTokenFn:     func(drv *driver.Pan115Client) (*driver.UploadOSSTokenResp, error) { return drv.GetOSSToken() },
		getEndpointFn: func(drv *driver.Pan115Client) (string, error) {
			var resp driver.UploadEndpointResp
			if err := drv.GetUploadEndpoint(&resp); err != nil {
				return "", err
			}
			return resp.Endpoint, nil
		},
	}
	u.newBucketFn = u.defaultNewBucket
	return u
}

// Configure 热更新分片大小与阿里云内网上传开关。
func (u *DriverUploader) Configure(partSizeMB int, useInternalOSS bool) {
	u.mu.Lock()
	if partSizeMB >= 1 {
		u.partSizeBytes = int64(partSizeMB) << 20
	}
	u.useInternalOSS = useInternalOSS
	if u.drv != nil {
		u.drv.UseInternalUpload = useInternalOSS
	}
	u.mu.Unlock()

	u.bucketMu.Lock()
	u.cachedBucketKey = ""
	u.cachedBucket = nil
	u.bucketMu.Unlock()
}

func (u *DriverUploader) cookie() string {
	u.api.Raw().mu.RLock()
	defer u.api.Raw().mu.RUnlock()
	return u.api.Raw().cookie
}

func parseCredentialLoose(cookie string) (*driver.Credential, error) {
	kv := make(map[string]string)
	for _, pair := range strings.Split(cookie, ";") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		idx := strings.IndexByte(pair, '=')
		if idx <= 0 {
			continue
		}
		k := strings.ToUpper(strings.TrimSpace(pair[:idx]))
		v := strings.TrimSpace(pair[idx+1:])
		if v != "" {
			kv[k] = v
		}
	}
	cr := &driver.Credential{
		UID:  kv["UID"],
		CID:  kv["CID"],
		SEID: kv["SEID"],
		KID:  kv["KID"],
	}
	if cr.UID == "" || cr.CID == "" || cr.SEID == "" {
		return nil, ErrAuthRequired
	}
	return cr, nil
}

func (u *DriverUploader) driverClient() (*driver.Pan115Client, error) {
	cookie := u.cookie()
	if cookie == "" {
		return nil, ErrAuthRequired
	}
	u.mu.Lock()
	if u.drv != nil && u.cookieSnapshot == cookie {
		drv := u.drv
		u.mu.Unlock()
		return drv, nil
	}
	useInternal := u.useInternalOSS
	u.mu.Unlock()

	cr, err := parseCredentialLoose(cookie)
	if err != nil {
		return nil, err
	}
	c := driver.New(driver.UA(driver.UA115Browser))
	c.UseInternalUpload = useInternal
	c.ImportCredential(cr)
	if ok, err := c.UploadAvailable(); err != nil || !ok {
		return nil, fmt.Errorf("获取 115 上传凭据失败: %w", err)
	}

	u.mu.Lock()
	if u.drv != nil && u.cookieSnapshot == cookie {
		drv := u.drv
		u.mu.Unlock()
		return drv, nil
	}
	c.UseInternalUpload = u.useInternalOSS
	u.drv = c
	u.cookieSnapshot = cookie
	u.mu.Unlock()

	u.tokenMu.Lock()
	u.cachedToken = nil
	u.tokenFetchedAt = time.Time{}
	u.tokenMu.Unlock()

	u.bucketMu.Lock()
	u.cachedBucketKey = ""
	u.cachedBucket = nil
	u.bucketMu.Unlock()
	return c, nil
}

func (u *DriverUploader) getOSSToken(drv *driver.Pan115Client, forceRefresh bool) (*driver.UploadOSSTokenResp, error) {
	u.tokenMu.Lock()
	if !forceRefresh && u.cachedToken != nil && time.Since(u.tokenFetchedAt) < stsRefreshWindow {
		tok := u.cachedToken
		u.tokenMu.Unlock()
		return tok, nil
	}
	u.tokenMu.Unlock()

	tok, err := u.getTokenFn(drv)
	if err != nil {
		return nil, err
	}

	u.tokenMu.Lock()
	u.cachedToken = tok
	u.tokenFetchedAt = time.Now()
	u.tokenMu.Unlock()
	return tok, nil
}

func (u *DriverUploader) resolveOSSEndpoint(drv *driver.Pan115Client, useInternal bool) string {
	u.endpointMu.Lock()
	cached := u.cachedEndpoint
	fresh := cached != "" && time.Since(u.endpointFetchedAt) < endpointCacheTTL
	u.endpointMu.Unlock()
	if fresh {
		return formatOSSEndpoint(cached, useInternal)
	}

	ep := ""
	if u.getEndpointFn != nil {
		if fetched, err := u.getEndpointFn(drv); err == nil && strings.TrimSpace(fetched) != "" {
			ep = strings.TrimSpace(fetched)
		}
	}
	if ep == "" {
		ep = defaultOSSEndpoint
	}
	u.endpointMu.Lock()
	u.cachedEndpoint = ep
	u.endpointFetchedAt = time.Now()
	u.endpointMu.Unlock()
	return formatOSSEndpoint(ep, useInternal)
}

func (u *DriverUploader) getBucket(endpoint string, token *driver.UploadOSSTokenResp, bucketName string) (ossBucket, error) {
	key := endpoint + "\x00" + bucketName + "\x00" + token.AccessKeyID + "\x00" + token.SecurityToken
	u.bucketMu.Lock()
	if u.cachedBucket != nil && u.cachedBucketKey == key {
		b := u.cachedBucket
		u.bucketMu.Unlock()
		return b, nil
	}
	u.bucketMu.Unlock()

	b, err := u.newBucketFn(endpoint, token, bucketName)
	if err != nil {
		return nil, err
	}
	u.bucketMu.Lock()
	u.cachedBucketKey = key
	u.cachedBucket = b
	u.bucketMu.Unlock()
	return b, nil
}

func (u *DriverUploader) defaultNewBucket(endpoint string, token *driver.UploadOSSTokenResp, bucketName string) (ossBucket, error) {
	// 复用共享 HTTP Keep-Alive 连接池，并关闭 EnableMD5 避免 SDK 额外的内存拷贝与 >16MB 临时文件落盘；
	// 仍保留 EnableCRC(true) + 115 服务端 SHA1 回调校验确保传输完整性。
	client, err := oss.New(
		endpoint,
		token.AccessKeyID,
		token.AccessKeySecret,
		oss.HTTPClient(u.ossHTTPClient),
		oss.EnableMD5(false),
		oss.EnableCRC(true),
	)
	if err != nil {
		return nil, err
	}
	return client.Bucket(bucketName)
}

func shortRandomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func isTokenExpiredError(err error) bool {
	if err == nil {
		return false
	}
	var svcErr oss.ServiceError
	if errors.As(err, &svcErr) {
		switch svcErr.Code {
		case "SecurityTokenExpired", "InvalidAccessKeyId", "ExpiredToken":
			return true
		default:
			return false
		}
	}
	msg := err.Error()
	return strings.Contains(msg, "SecurityTokenExpired") ||
		strings.Contains(msg, "InvalidAccessKeyId") ||
		strings.Contains(msg, "ExpiredToken")
}

func sleepWithCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// UploadFile 上传本地文件到 115 parentCID 目录；若远端已存在同名文件则自动执行临时名无损替换。
func (u *DriverUploader) UploadFile(ctx context.Context, parentCID, fileName, localPath string, onProgress func(UploadProgress)) (UploadResult, error) {
	if parentCID == "" {
		parentCID = "0"
	}
	if fileName == "" {
		return UploadResult{}, errors.New("文件名不能为空")
	}
	info, err := os.Stat(localPath)
	if err != nil {
		return UploadResult{}, err
	}
	fileSize := info.Size()

	report := func(stage string, uploaded, speed int64) {
		if onProgress != nil {
			onProgress(UploadProgress{
				Stage:    stage,
				Uploaded: uploaded,
				Total:    fileSize,
				SpeedBPS: speed,
			})
		}
	}

	// 检查远端是否已有同名文件（列目录失败时返回错误重试，避免绕过无损替换保护）。
	existingID, err := u.findExistingRemoteFile(ctx, parentCID, fileName)
	if err != nil {
		return UploadResult{}, fmt.Errorf("检查远端同名文件失败: %w", err)
	}
	// 若上次为非同名替换秒传，目录缓存中可能只记录了占位 ID（"pc:..."），
	// 下次同名覆写时必须先解析真实 FileID 才能安全 Delete 旧文件；若远端已不存在则无需替换。
	if strings.HasPrefix(existingID, "pc:") {
		realID, _ := u.resolveUploadedMeta(ctx, parentCID, fileName, strings.TrimPrefix(existingID, "pc:"))
		existingID = realID
	}
	uploadName := fileName
	useTempSwap := existingID != ""
	if useTempSwap {
		uploadName = fmt.Sprintf(".__115m_%s_%s", shortRandomHex(4), fileName)
	}

	drv, err := u.driverClient()
	if err != nil {
		return UploadResult{}, err
	}

	f, err := os.Open(localPath)
	if err != nil {
		return UploadResult{}, err
	}
	defer f.Close()

	report("hashing", 0, 0)
	digest, err := compute115Digest(ctx, f)
	if err != nil {
		return UploadResult{}, fmt.Errorf("计算 115 摘要失败: %w", err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return UploadResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return UploadResult{}, err
	}

	if drv.UploadMetaInfo != nil && drv.UploadMetaInfo.SizeLimit > 0 && digest.Size > drv.UploadMetaInfo.SizeLimit {
		return UploadResult{}, driver.ErrUploadTooLarge
	}

	report("rapid_check", 0, 0)
	fastInfo, err := drv.RapidUpload(digest.Size, uploadName, parentCID, digest.PreID, digest.QuickID, f)
	if err != nil {
		return UploadResult{}, fmt.Errorf("115 秒传初始化失败: %w", err)
	}
	hit, err := fastInfo.Ok()
	if err != nil {
		return UploadResult{}, fmt.Errorf("115 秒传返回异常 (status=%d): %w", fastInfo.Status, err)
	}

	var res UploadResult
	if hit {
		res = UploadResult{
			PickCode: fastInfo.PickCode,
			SHA1:     digest.QuickID,
			RapidHit: true,
		}
		// 仅在需要 FileID 执行同名无损替换或未拿到 PickCode 时才查单页最近列表，避免 8,000 文件秒传触发 8,000 次全量 ListDir。
		if useTempSwap || res.PickCode == "" {
			res.FileID, res.PickCode = u.resolveUploadedMeta(ctx, parentCID, uploadName, res.PickCode)
		}
		report("completing", fileSize, 0)
	} else {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return UploadResult{}, err
		}
		u.mu.Lock()
		partSize := u.partSizeBytes
		useInternal := u.useInternalOSS
		u.mu.Unlock()
		endpoint := u.resolveOSSEndpoint(drv, useInternal)

		var callbackBody []byte
		if digest.Size <= partSize {
			callbackBody, err = u.uploadSingleOSS(ctx, drv, endpoint, &fastInfo.UploadOSSParams, f, fileSize, report)
		} else {
			callbackBody, err = u.uploadMultipartOSS(ctx, drv, endpoint, &fastInfo.UploadOSSParams, f, fileSize, partSize, report)
		}
		if err != nil {
			return UploadResult{}, err
		}
		var parsed driver.UploadResult
		if len(callbackBody) > 0 && json.Unmarshal(callbackBody, &parsed) == nil {
			if err := parsed.Err(string(callbackBody)); err != nil {
				return UploadResult{}, err
			}
			res.FileID = parsed.Data.FileID
			res.PickCode = parsed.Data.PickCode
		}
		res.SHA1 = digest.QuickID
		if (useTempSwap && res.FileID == "") || res.PickCode == "" {
			fid, pc := u.resolveUploadedMeta(ctx, parentCID, uploadName, res.PickCode)
			if res.FileID == "" {
				res.FileID = fid
			}
			if res.PickCode == "" {
				res.PickCode = pc
			}
		}
		report("completing", fileSize, 0)
	}

	// 同名无损替换：先确认新文件已落盘拿到 FileID，再将旧文件移入回收站，最后重命名为目标文件名。
	if useTempSwap {
		if res.FileID == "" {
			u.api.InvalidateDir(parentCID)
			return res, errors.New("临时文件已上传但未取得新文件 ID，已中止替换以保护原文件")
		}
		if res.FileID != existingID {
			if err := u.api.Delete(ctx, parentCID, existingID); err != nil {
				u.api.InvalidateDir(parentCID)
				return res, fmt.Errorf("移出旧同名文件至回收站失败（新文件临时名 %s, ID=%s）: %w", uploadName, res.FileID, err)
			}
			var renameErr error
			for attempt := 0; attempt < 3; attempt++ {
				if renameErr = u.api.Rename(ctx, parentCID, res.FileID, fileName); renameErr == nil {
					break
				}
				if err := sleepWithCtx(ctx, time.Duration(attempt+1)*500*time.Millisecond); err != nil {
					break
				}
			}
			if renameErr != nil {
				u.api.InvalidateDir(parentCID)
				return res, fmt.Errorf("重命名新文件失败（新文件临时名 %s, ID=%s）: %w", uploadName, res.FileID, renameErr)
			}
		}
	}

	// 原地增量更新目录缓存，避免万级目录上传时每传完一个文件就清空缓存引发 O(N²) 全量 ListDir 风暴。
	if res.FileID != "" || res.PickCode != "" {
		entryID := res.FileID
		if entryID == "" {
			entryID = "pc:" + res.PickCode
		}
		u.api.UpsertDirEntry(parentCID, Entry{
			ID:       entryID,
			Name:     fileName,
			Size:     fileSize,
			IsDir:    false,
			PickCode: res.PickCode,
			ModTime:  time.Now(),
		})
	} else {
		u.api.InvalidateDir(parentCID)
	}
	return res, nil
}

func (u *DriverUploader) findExistingRemoteFile(ctx context.Context, parentCID, fileName string) (string, error) {
	e, ok, err := u.api.LookupEntry(ctx, parentCID, fileName)
	if err != nil {
		return "", err
	}
	if ok && !e.IsDir {
		return e.ID, nil
	}
	return "", nil
}

func (u *DriverUploader) resolveUploadedMeta(ctx context.Context, parentCID, fileName, fallbackPick string) (fileID, pickCode string) {
	pickCode = fallbackPick
	// 优先仅拉取按修改时间倒序的第 1 页（1 次 API 请求），避免万级大目录全量翻页。
	if recent, err := u.api.Raw().ListDirRecent(ctx, parentCID, 50); err == nil {
		for _, e := range recent {
			if !e.IsDir && e.Name == fileName {
				if e.PickCode != "" {
					pickCode = e.PickCode
				}
				return e.ID, pickCode
			}
		}
	}
	entries, err := u.api.Raw().ListDir(ctx, parentCID)
	if err != nil {
		return "", pickCode
	}
	for _, e := range entries {
		if !e.IsDir && e.Name == fileName {
			if e.PickCode != "" {
				pickCode = e.PickCode
			}
			return e.ID, pickCode
		}
	}
	return "", pickCode
}

func (u *DriverUploader) uploadSingleOSS(
	ctx context.Context,
	drv *driver.Pan115Client,
	endpoint string,
	params *driver.UploadOSSParams,
	f *os.File,
	fileSize int64,
	report func(stage string, uploaded, speed int64),
) ([]byte, error) {
	for attempt := 0; attempt < 3; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		tok, err := u.getOSSToken(drv, attempt > 0)
		if err != nil {
			return nil, err
		}
		bucket, err := u.getBucket(endpoint, tok, params.Bucket)
		if err != nil {
			return nil, err
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		start := time.Now()
		report("uploading", 0, 0)
		var bodyBytes []byte
		opts := append(
			driver.OssOption(params, tok),
			oss.CallbackResult(&bodyBytes),
			oss.Progress(newOSSProgressListener(0, start, report)),
			oss.WithContext(ctx),
		)
		var body io.Reader
		if fileSize > 0 {
			body = io.LimitReader(f, fileSize)
		}
		err = bucket.PutObject(params.Object, body, opts...)
		if err == nil {
			elapsed := time.Since(start).Seconds()
			var speed int64
			if elapsed > 0 {
				speed = int64(float64(fileSize) / elapsed)
			}
			report("uploading", fileSize, speed)
			return bodyBytes, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if attempt < 2 && isTokenExpiredError(err) {
			continue
		}
		if attempt == 2 {
			return nil, fmt.Errorf("OSS 单文件上传失败: %w", err)
		}
		if err := sleepWithCtx(ctx, time.Duration(attempt+1)*500*time.Millisecond); err != nil {
			return nil, err
		}
	}
	return nil, errors.New("OSS 单文件上传失败")
}

type prefetchedChunk struct {
	chunk  MultipartChunk
	data   []byte
	rawBuf []byte
	err    error
}

func (u *DriverUploader) uploadMultipartOSS(
	ctx context.Context,
	drv *driver.Pan115Client,
	endpoint string,
	params *driver.UploadOSSParams,
	f *os.File,
	fileSize int64,
	partSize int64,
	report func(stage string, uploaded, speed int64),
) ([]byte, error) {
	chunks := ComputeMultipartChunks(fileSize, partSize)
	tok, err := u.getOSSToken(drv, false)
	if err != nil {
		return nil, err
	}
	bucket, err := u.getBucket(endpoint, tok, params.Bucket)
	if err != nil {
		return nil, err
	}

	imur, err := bucket.InitiateMultipartUpload(
		params.Object,
		oss.SetHeader(driver.OssSecurityTokenHeaderName, tok.SecurityToken),
		oss.UserAgentHeader(driver.OSSUserAgent),
		oss.EnableSha1(),
		oss.Sequential(),
		oss.WithContext(ctx),
	)
	if err != nil && isTokenExpiredError(err) {
		if newTok, tErr := u.getOSSToken(drv, true); tErr == nil {
			if newBucket, bErr := u.getBucket(endpoint, newTok, params.Bucket); bErr == nil {
				tok = newTok
				bucket = newBucket
				imur, err = bucket.InitiateMultipartUpload(
					params.Object,
					oss.SetHeader(driver.OssSecurityTokenHeaderName, tok.SecurityToken),
					oss.UserAgentHeader(driver.OSSUserAgent),
					oss.EnableSha1(),
					oss.Sequential(),
					oss.WithContext(ctx),
				)
			}
		}
	}
	if err != nil {
		return nil, fmt.Errorf("初始化 OSS 分片上传失败: %w", err)
	}

	aborted := false
	abortUpload := func() {
		if aborted {
			return
		}
		aborted = true
		abortCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = bucket.AbortMultipartUpload(
			imur,
			oss.SetHeader(driver.OssSecurityTokenHeaderName, tok.SecurityToken),
			oss.UserAgentHeader(driver.OSSUserAgent),
			oss.WithContext(abortCtx),
		)
	}

	// 双缓冲 SSD 预读：复用 2 个固定大缓冲区循环读盘与上传，避免大文件产生 GB 级 GC 抖动。
	maxChunkSize := int64(0)
	for _, ch := range chunks {
		if ch.Size > maxChunkSize {
			maxChunkSize = ch.Size
		}
	}
	freeBufs := make(chan []byte, 2)
	if maxChunkSize > 0 {
		freeBufs <- make([]byte, maxChunkSize)
		if len(chunks) > 1 {
			freeBufs <- make([]byte, maxChunkSize)
		}
	}

	prefetchCtx, cancelPrefetch := context.WithCancel(ctx)
	defer cancelPrefetch()
	prefCh := make(chan prefetchedChunk, 1)
	go func() {
		defer close(prefCh)
		for _, ch := range chunks {
			var raw []byte
			select {
			case raw = <-freeBufs:
			case <-prefetchCtx.Done():
				return
			}
			buf := raw[:ch.Size]
			n, rErr := f.ReadAt(buf, ch.Offset)
			if rErr != nil && !errors.Is(rErr, io.EOF) {
				select {
				case prefCh <- prefetchedChunk{chunk: ch, rawBuf: raw, err: rErr}:
				case <-prefetchCtx.Done():
				}
				return
			}
			select {
			case prefCh <- prefetchedChunk{chunk: ch, data: buf[:n], rawBuf: raw}:
			case <-prefetchCtx.Done():
				return
			}
		}
	}()

	parts := make([]oss.UploadPart, 0, len(chunks))
	var uploaded int64
	startedAt := time.Now()
	report("uploading", 0, 0)

	for item := range prefCh {
		if err := ctx.Err(); err != nil {
			abortUpload()
			return nil, err
		}
		if item.err != nil {
			abortUpload()
			return nil, fmt.Errorf("读取分片 %d 失败: %w", item.chunk.Number, item.err)
		}

		var part oss.UploadPart
		var partErr error
		needTokenRefresh := false
		for retry := 0; retry < 3; retry++ {
			if err := ctx.Err(); err != nil {
				abortUpload()
				return nil, err
			}
			// STS 接近过期或上一次报 Token 过期时重建 OSS Client（刷新失败不得复用过期客户端）。
			u.tokenMu.Lock()
			tokenAge := time.Since(u.tokenFetchedAt)
			u.tokenMu.Unlock()
			if tokenAge >= stsRefreshWindow || needTokenRefresh {
				newTok, tErr := u.getOSSToken(drv, true)
				if tErr != nil {
					partErr = fmt.Errorf("刷新 OSS STS Token 失败: %w", tErr)
					if err := sleepWithCtx(ctx, time.Duration(retry+1)*300*time.Millisecond); err != nil {
						abortUpload()
						return nil, err
					}
					continue
				}
				newBucket, bErr := u.getBucket(endpoint, newTok, params.Bucket)
				if bErr != nil {
					partErr = fmt.Errorf("重建 OSS 客户端失败: %w", bErr)
					if err := sleepWithCtx(ctx, time.Duration(retry+1)*300*time.Millisecond); err != nil {
						abortUpload()
						return nil, err
					}
					continue
				}
				tok = newTok
				bucket = newBucket
				needTokenRefresh = false
			}

			partOpts := append(
				driver.OssOption(params, tok),
				oss.Progress(newOSSProgressListener(uploaded, startedAt, report)),
				oss.WithContext(ctx),
			)
			part, partErr = bucket.UploadPart(
				imur,
				bytes.NewReader(item.data),
				int64(len(item.data)),
				item.chunk.Number,
				partOpts...,
			)
			if partErr == nil {
				break
			}
			if isTokenExpiredError(partErr) {
				needTokenRefresh = true
			}
			if ctx.Err() != nil {
				abortUpload()
				return nil, ctx.Err()
			}
			if err := sleepWithCtx(ctx, time.Duration(retry+1)*400*time.Millisecond); err != nil {
				abortUpload()
				return nil, err
			}
		}
		if partErr != nil {
			abortUpload()
			return nil, fmt.Errorf("上传分片 %d/%d 失败: %w", item.chunk.Number, len(chunks), partErr)
		}
		parts = append(parts, part)
		uploaded += int64(len(item.data))
		// 上传完毕归还缓冲区供预读协程复用。
		if item.rawBuf != nil {
			select {
			case freeBufs <- item.rawBuf:
			case <-prefetchCtx.Done():
			}
		}
		elapsed := time.Since(startedAt).Seconds()
		var speed int64
		if elapsed > 0 {
			speed = int64(float64(uploaded) / elapsed)
		}
		report("uploading", uploaded, speed)
	}

	var bodyBytes []byte
	var completeErr error
	needRefresh := false
	for attempt := 0; attempt < 3; attempt++ {
		if err := ctx.Err(); err != nil {
			abortUpload()
			return nil, err
		}
		if needRefresh {
			newTok, tErr := u.getOSSToken(drv, true)
			if tErr != nil {
				completeErr = fmt.Errorf("合并前刷新 OSS STS Token 失败: %w", tErr)
				if err := sleepWithCtx(ctx, time.Duration(attempt+1)*400*time.Millisecond); err != nil {
					abortUpload()
					return nil, err
				}
				continue
			}
			newBucket, bErr := u.getBucket(endpoint, newTok, params.Bucket)
			if bErr != nil {
				completeErr = fmt.Errorf("合并前重建 OSS 客户端失败: %w", bErr)
				if err := sleepWithCtx(ctx, time.Duration(attempt+1)*400*time.Millisecond); err != nil {
					abortUpload()
					return nil, err
				}
				continue
			}
			tok = newTok
			bucket = newBucket
			needRefresh = false
		}
		bodyBytes = nil
		completeOpts := append(
			driver.OssOption(params, tok),
			oss.CallbackResult(&bodyBytes),
			oss.WithContext(ctx),
		)
		_, completeErr = bucket.CompleteMultipartUpload(imur, parts, completeOpts...)
		if completeErr == nil {
			return bodyBytes, nil
		}
		if isTokenExpiredError(completeErr) {
			needRefresh = true
		}
		if err := sleepWithCtx(ctx, time.Duration(attempt+1)*500*time.Millisecond); err != nil {
			abortUpload()
			return nil, err
		}
	}
	abortUpload()
	return nil, fmt.Errorf("合并 OSS 分片失败: %w", completeErr)
}

package pan115

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	hash115 "github.com/SheltonZhu/115driver/pkg/crypto"
	"github.com/SheltonZhu/115driver/pkg/driver"
	"github.com/aliyun/aliyun-oss-go-sdk/oss"
)

const (
	minOSSPartSize   int64 = 100 * 1024
	maxOSSPartCount  int64 = 10000
	defaultPartBytes int64 = 16 << 20
	stsRefreshWindow       = 45 * time.Minute
)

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
	tokenMu        sync.Mutex
	cachedToken    *driver.UploadOSSTokenResp
	tokenFetchedAt time.Time

	// 测试钩子（仅单元测试替换，避免触发真实外网请求）
	newBucketFn func(endpoint string, token *driver.UploadOSSTokenResp, bucketName string) (ossBucket, error)
	getTokenFn  func(drv *driver.Pan115Client) (*driver.UploadOSSTokenResp, error)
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
		newBucketFn:    defaultNewBucket,
		getTokenFn:     func(drv *driver.Pan115Client) (*driver.UploadOSSTokenResp, error) { return drv.GetOSSToken() },
	}
	return u
}

// Configure 热更新分片大小与阿里云内网上传开关。
func (u *DriverUploader) Configure(partSizeMB int, useInternalOSS bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if partSizeMB >= 1 {
		u.partSizeBytes = int64(partSizeMB) << 20
	}
	u.useInternalOSS = useInternalOSS
	if u.drv != nil {
		u.drv.UseInternalUpload = useInternalOSS
	}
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

func defaultNewBucket(endpoint string, token *driver.UploadOSSTokenResp, bucketName string) (ossBucket, error) {
	client, err := oss.New(
		endpoint,
		token.AccessKeyID,
		token.AccessKeySecret,
		oss.EnableMD5(true),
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
	digest := &hash115.DigestResult{}
	if err := hash115.Digest(f, digest); err != nil {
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
		res.FileID, res.PickCode = u.resolveUploadedMeta(ctx, parentCID, uploadName, res.PickCode)
		report("completing", fileSize, 0)
	} else {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return UploadResult{}, err
		}
		u.mu.Lock()
		partSize := u.partSizeBytes
		useInternal := u.useInternalOSS
		u.mu.Unlock()
		endpoint := drv.GetOSSEndpoint(useInternal)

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
		if res.FileID == "" || res.PickCode == "" {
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

	u.api.InvalidateDir(parentCID)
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
		bucket, err := u.newBucketFn(endpoint, tok, params.Bucket)
		if err != nil {
			return nil, err
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		start := time.Now()
		report("uploading", 0, 0)
		var bodyBytes []byte
		opts := append(driver.OssOption(params, tok), oss.CallbackResult(&bodyBytes), oss.WithContext(ctx))
		err = bucket.PutObject(params.Object, f, opts...)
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
	chunk MultipartChunk
	data  []byte
	err   error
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
	bucket, err := u.newBucketFn(endpoint, tok, params.Bucket)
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

	// 双缓冲 SSD 预读：读盘下一片与上传当前片并行。
	prefetchCtx, cancelPrefetch := context.WithCancel(ctx)
	defer cancelPrefetch()
	prefCh := make(chan prefetchedChunk, 1)
	go func() {
		defer close(prefCh)
		for _, ch := range chunks {
			if prefetchCtx.Err() != nil {
				return
			}
			buf := make([]byte, ch.Size)
			n, rErr := f.ReadAt(buf, ch.Offset)
			if rErr != nil && !errors.Is(rErr, io.EOF) {
				select {
				case prefCh <- prefetchedChunk{chunk: ch, err: rErr}:
				case <-prefetchCtx.Done():
				}
				return
			}
			select {
			case prefCh <- prefetchedChunk{chunk: ch, data: buf[:n]}:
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
				newBucket, bErr := u.newBucketFn(endpoint, newTok, params.Bucket)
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

			part, partErr = bucket.UploadPart(
				imur,
				bytes.NewReader(item.data),
				int64(len(item.data)),
				item.chunk.Number,
				append(driver.OssOption(params, tok), oss.WithContext(ctx))...,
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
			newBucket, bErr := u.newBucketFn(endpoint, newTok, params.Bucket)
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

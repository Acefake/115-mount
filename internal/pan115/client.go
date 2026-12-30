package pan115

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
)

const (
	WebAPIOrigin       = "https://webapi.115.com"
	NatsortFilesOrigin = "https://aps.115.com"
	DefaultUA          = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
	DefaultRef         = "https://115.com/"
	dirPageSize        = 200
	dirMaxPages        = 500
)

// ErrAuthRequired 表示会话缺失或已过期，需要重新登录。
var ErrAuthRequired = errors.New("115 登录会话已过期或未登录")

// ErrRateLimited 表示 115 触发风控或限频。
var ErrRateLimited = errors.New("115 请求频率受限，已自动退避")

// Entry 与 SpaceInfo 复用统一 provider 类型。
type Entry = provider.Entry
type SpaceInfo = provider.SpaceInfo

// Session 表示已登录的 115 会话。
type Session struct {
	Cookie   string `json:"cookie"`
	UserID   string `json:"user_id"`
	UserName string `json:"user_name"`
}

// ThrottleStatus 暴露给管理页的限流与风控退避状态。
type ThrottleStatus struct {
	BackoffUntil time.Time `json:"backoff_until,omitempty"`
	Active       bool      `json:"active"`
	Reason       string    `json:"reason,omitempty"`
	Strikes      int       `json:"strikes"`
}

// APIError 表示 115 业务错误。
type APIError struct {
	Errno   int
	Message string
}

func (e *APIError) Error() string {
	if e.Errno != 0 {
		return fmt.Sprintf("115 接口错误 (%d): %s", e.Errno, e.Message)
	}
	return fmt.Sprintf("115 接口错误: %s", e.Message)
}

// Client 封装 115 webapi.115.com 请求，内置优先级调度、WAF 405 自动切换与风控指数退避。
type Client struct {
	httpClient     *http.Client
	baseURL        string
	listFallback   string
	preferFallback bool
	mu             sync.RWMutex
	cookie         string
	secrets        []string
	userAgent      string
	authExpired    bool

	rateMu       sync.Mutex
	minGap       time.Duration
	lastReqAt    time.Time
	backoffUntil time.Time
	strikes      int
	lastReason   string
}

// NewClient 创建一个 115 客户端。
func NewClient(cookie string, minGap time.Duration) *Client {
	c := &Client{
		httpClient:   &http.Client{Timeout: 25 * time.Second},
		baseURL:      WebAPIOrigin,
		listFallback: NatsortFilesOrigin,
		userAgent:    DefaultUA,
		minGap:       minGap,
	}
	c.SetCookie(cookie)
	return c
}

// SetBaseURL 用于测试时替换 API 地址（同时重置目录接口备用地址）。
func (c *Client) SetBaseURL(u string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.baseURL = strings.TrimRight(u, "/")
	c.listFallback = ""
	c.preferFallback = false
}

// SetListFallbackURL 用于测试时替换目录接口 WAF 405 备用地址。
func (c *Client) SetListFallbackURL(u string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listFallback = strings.TrimRight(u, "/")
	c.preferFallback = false
}

// SetCookie 热更新登录 Cookie。
func (c *Client) SetCookie(cookie string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cookie = strings.TrimSpace(cookie)
	c.authExpired = false
	var secrets []string
	for _, pair := range strings.Split(c.cookie, ";") {
		idx := strings.IndexByte(pair, '=')
		if idx < 0 {
			continue
		}
		val := strings.TrimSpace(pair[idx+1:])
		if len(val) >= 4 {
			secrets = append(secrets, val)
		}
	}
	c.secrets = secrets
}

// AuthExpired 返回最近一次 115 接口调用是否确认当前 Cookie 已过期/被踢出。
func (c *Client) AuthExpired() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.authExpired
}

func (c *Client) setAuthExpiredForCookie(cookie string, expired bool) {
	c.mu.Lock()
	if c.cookie == cookie && cookie != "" {
		c.authExpired = expired
	}
	c.mu.Unlock()
}

// HasCookie 返回当前是否已配置 Cookie。
func (c *Client) HasCookie() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.cookie != ""
}

// SetMinGap 更新最小请求间隔。
func (c *Client) SetMinGap(d time.Duration) {
	c.rateMu.Lock()
	defer c.rateMu.Unlock()
	c.minGap = d
}

// ThrottleStatus 返回当前风控退避状态。
func (c *Client) ThrottleStatus() ThrottleStatus {
	c.rateMu.Lock()
	defer c.rateMu.Unlock()
	active := time.Now().Before(c.backoffUntil)
	return ThrottleStatus{
		BackoffUntil: c.backoffUntil,
		Active:       active,
		Reason:       c.lastReason,
		Strikes:      c.strikes,
	}
}

// IsThrottled 返回当前是否处于限频退避期（供后台预读主动让路）。
func (c *Client) IsThrottled() bool {
	c.rateMu.Lock()
	defer c.rateMu.Unlock()
	return time.Now().Before(c.backoffUntil)
}

// StreamClient 返回用于下载直链流的高吞吐 HTTP 客户端（不带 Cookie）。
func (c *Client) StreamClient() *http.Client {
	return &http.Client{
		Timeout: 0,
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       120 * time.Second,
			ResponseHeaderTimeout: 20 * time.Second,
			ReadBufferSize:        128 << 10,
			WriteBufferSize:       128 << 10,
		},
	}
}

func (c *Client) waitRateLimit(ctx context.Context) error {
	prio := provider.PriorityFromContext(ctx)

	c.rateMu.Lock()
	now := time.Now()
	if now.Before(c.backoffUntil) {
		if prio == provider.PriorityLow {
			c.rateMu.Unlock()
			return ErrRateLimited
		}
		wait := time.Until(c.backoffUntil)
		c.rateMu.Unlock()
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		c.rateMu.Lock()
	}

	gap := c.minGap
	// 前台高优先级（播放取直链）放宽一半间隔，低优先级（扫库/预读）拉长间隔让路。
	if prio == provider.PriorityHigh && gap > 0 {
		gap = gap / 2
	} else if prio == provider.PriorityLow && gap > 0 {
		gap = gap * 2
	}

	if gap <= 0 {
		c.lastReqAt = time.Now()
		c.rateMu.Unlock()
		return nil
	}
	wait := time.Until(c.lastReqAt.Add(gap))
	if wait > 0 {
		c.lastReqAt = c.lastReqAt.Add(gap)
	} else {
		c.lastReqAt = time.Now()
	}
	c.rateMu.Unlock()

	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Client) recordSuccess() {
	c.rateMu.Lock()
	defer c.rateMu.Unlock()
	if c.strikes > 0 {
		c.strikes = 0
		c.lastReason = ""
	}
}

func (c *Client) recordRateLimit(reason string) {
	c.rateMu.Lock()
	defer c.rateMu.Unlock()
	c.strikes++
	shift := c.strikes - 1
	if shift > 5 {
		shift = 5
	}
	// 指数退避：5s, 10s, 20s, 40s, 80s, 160s
	backoff := (5 * time.Second) << shift
	c.backoffUntil = time.Now().Add(backoff)
	c.lastReason = reason
}

type httpStatusError struct {
	StatusCode int
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("115 返回 HTTP %d", e.StatusCode)
}

func (c *Client) doRequest(ctx context.Context, method, path string, form url.Values) (map[string]any, error) {
	c.mu.RLock()
	base := c.baseURL
	c.mu.RUnlock()
	return c.doRequestURL(ctx, method, base+path, form)
}

func (c *Client) doRequestURL(ctx context.Context, method, fullURL string, form url.Values) (map[string]any, error) {
	c.mu.RLock()
	cookie := c.cookie
	ua := c.userAgent
	secrets := c.secrets
	c.mu.RUnlock()

	if cookie == "" {
		return nil, ErrAuthRequired
	}
	if err := c.waitRateLimit(ctx); err != nil {
		return nil, err
	}

	var bodyReader io.Reader
	if form != nil {
		bodyReader = strings.NewReader(form.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Cookie", cookie)
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Referer", DefaultRef)
	req.Header.Set("Accept", "application/json, text/plain, */*")
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		c.recordRateLimit("HTTP 429 请求过于频繁")
		return nil, ErrRateLimited
	}
	if resp.StatusCode == http.StatusUnauthorized {
		c.setAuthExpiredForCookie(cookie, true)
		return nil, ErrAuthRequired
	}
	if resp.StatusCode == http.StatusForbidden {
		return nil, ErrAuthRequired
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &httpStatusError{StatusCode: resp.StatusCode}
	}

	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("解析 115 响应失败: %w", err)
	}
	if isTruthyState(raw["state"]) {
		c.recordSuccess()
		c.setAuthExpiredForCookie(cookie, false)
		return raw, nil
	}

	errno := toInt(raw["errno"])
	if errno == 0 {
		errno = toInt(raw["errNo"])
	}
	if errno == 0 {
		errno = toInt(raw["code"])
	}
	msg := firstNonEmpty(asString(raw["error"]), asString(raw["msg"]), asString(raw["message"]), "请求失败")
	if errno == 99 || errno == 990001 || errno == 401 ||
		strings.Contains(msg, "请先登录") || strings.Contains(msg, "重新登录") || strings.Contains(msg, "登录超时") {
		c.setAuthExpiredForCookie(cookie, true)
		return nil, ErrAuthRequired
	}
	if errno == 911 || strings.Contains(msg, "验证") || strings.Contains(msg, "频繁") {
		c.recordRateLimit(fmt.Sprintf("115 风控/限频 (%d): %s", errno, msg))
		return nil, ErrRateLimited
	}
	for _, s := range secrets {
		if strings.Contains(msg, s) {
			msg = "请求失败（敏感信息已隐藏）"
			break
		}
	}
	return nil, &APIError{Errno: errno, Message: msg}
}

func (c *Client) getJSON(ctx context.Context, path string) (map[string]any, error) {
	return c.doRequest(ctx, http.MethodGet, path, nil)
}

func (c *Client) postForm(ctx context.Context, path string, form url.Values) (map[string]any, error) {
	return c.doRequest(ctx, http.MethodPost, path, form)
}

func (c *Client) listDirPage(ctx context.Context, q url.Values) (map[string]any, error) {
	c.mu.RLock()
	fallback := c.listFallback
	prefer := c.preferFallback
	c.mu.RUnlock()

	encoded := q.Encode()
	triedFallback := false
	if prefer && fallback != "" {
		triedFallback = true
		res, err := c.doRequestURL(ctx, http.MethodGet, fallback+"/natsort/files.php?"+encoded, nil)
		if err == nil || errors.Is(err, ErrAuthRequired) || errors.Is(err, ErrRateLimited) {
			return res, err
		}
		// 备用节点自身遇到 405 / 5xx / 网络异常时，自动尝试切回主节点。
		c.mu.Lock()
		c.preferFallback = false
		c.mu.Unlock()
	}

	res, err := c.getJSON(ctx, "/files?"+encoded)
	if err == nil {
		return res, nil
	}
	var statusErr *httpStatusError
	if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusMethodNotAllowed {
		if fallback != "" && !triedFallback {
			fbRes, fbErr := c.doRequestURL(ctx, http.MethodGet, fallback+"/natsort/files.php?"+encoded, nil)
			if fbErr == nil {
				c.mu.Lock()
				c.preferFallback = true
				c.mu.Unlock()
				return fbRes, nil
			}
			if errors.Is(fbErr, ErrAuthRequired) {
				c.mu.Lock()
				c.preferFallback = true
				c.mu.Unlock()
				return nil, fbErr
			}
			var fbStatus *httpStatusError
			if errors.As(fbErr, &fbStatus) && fbStatus.StatusCode == http.StatusMethodNotAllowed {
				c.recordRateLimit("HTTP 405 触发 115 安全拦截")
				return nil, ErrRateLimited
			}
			return nil, fbErr
		}
		c.recordRateLimit("HTTP 405 触发 115 安全拦截")
		return nil, ErrRateLimited
	}
	return nil, err
}

// ListDir 完整列出文件夹 cid 下的所有条目（自动分页，遇到 webapi 405 WAF 自动切换至 aps.115.com/natsort/files.php）。
func (c *Client) ListDir(ctx context.Context, cid string) ([]Entry, error) {
	if cid == "" {
		cid = "0"
	}
	var all []Entry
	offset := 0
	for page := 0; page < dirMaxPages; page++ {
		q := url.Values{
			"aid":              {"1"},
			"cid":              {cid},
			"show_dir":         {"1"},
			"o":                {"user_ptime"},
			"asc":              {"0"},
			"offset":           {strconv.Itoa(offset)},
			"limit":            {strconv.Itoa(dirPageSize)},
			"snap":             {"0"},
			"record_open_time": {"1"},
			"fc_mix":           {"0"},
			"format":           {"json"},
		}
		res, err := c.listDirPage(ctx, q)
		if err != nil {
			return nil, err
		}
		data, _ := res["data"].([]any)
		for _, item := range data {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			fid := asString(m["fid"])
			isDir := fid == ""
			id := fid
			if isDir {
				id = asString(m["cid"])
			}
			name := firstNonEmpty(asString(m["n"]), asString(m["name"]))
			if id == "" || name == "" {
				continue
			}
			if strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
				continue
			}
			modTS := toInt64(m["te"])
			if modTS == 0 {
				modTS = toInt64(m["t"])
			}
			if modTS == 0 {
				modTS = toInt64(m["tp"])
			}
			var modTime time.Time
			if modTS > 0 {
				modTime = time.Unix(modTS, 0)
			} else {
				modTime = time.Unix(0, 0)
			}
			all = append(all, Entry{
				ID:       id,
				Name:     name,
				Size:     toInt64(m["s"]),
				IsDir:    isDir,
				PickCode: asString(m["pc"]),
				ModTime:  modTime,
			})
		}
		offset += len(data)
		total := toInt64(res["count"])
		if len(data) < dirPageSize || (total > 0 && int64(offset) >= total) {
			return all, nil
		}
	}
	return nil, errors.New("115 目录条目过多，超出分页上限")
}

// DownloadURL 根据 pickCode 获取临时下载/播放直链（默认使用高优先级调度）。
func (c *Client) DownloadURL(ctx context.Context, pickCode string) (string, error) {
	if pickCode == "" {
		return "", errors.New("文件缺少 pickCode，无法获取播放直链")
	}
	ctx = provider.WithPriority(ctx, provider.PriorityHigh)
	q := url.Values{"pickcode": {pickCode}}
	res, err := c.getJSON(ctx, "/files/download?"+q.Encode())
	if err != nil {
		return "", err
	}
	u := asString(res["file_url"])
	if u == "" {
		return "", errors.New("115 未返回播放地址，请检查账号权限")
	}
	return u, nil
}

// Space 查询网盘总空间与剩余空间。
func (c *Client) Space(ctx context.Context) (SpaceInfo, error) {
	res, err := c.getJSON(ctx, "/files/index_info")
	if err != nil {
		return SpaceInfo{}, err
	}
	data, _ := res["data"].(map[string]any)
	info, _ := data["space_info"].(map[string]any)
	totalObj, _ := info["all_total"].(map[string]any)
	remainObj, _ := info["all_remain"].(map[string]any)
	return SpaceInfo{
		Total:  toInt64(totalObj["size"]),
		Remain: toInt64(remainObj["size"]),
	}, nil
}

// Mkdir 在 parentCID 下新建子文件夹，返回新文件夹 CID。
func (c *Client) Mkdir(ctx context.Context, parentCID, name string) (string, error) {
	name = strings.TrimSpace(name)
	if parentCID == "" {
		parentCID = "0"
	}
	if name == "" || strings.ContainsAny(name, `/\`) {
		return "", errors.New("文件夹名称不合法")
	}
	res, err := c.postForm(ctx, "/files/add", url.Values{
		"pid":   {parentCID},
		"cname": {name},
	})
	if err != nil {
		return "", err
	}
	cid := firstNonEmpty(asString(res["cid"]), asString(res["file_id"]))
	if cid == "" {
		return "", errors.New("115 未返回新建文件夹 ID")
	}
	return cid, nil
}

// Rename 重命名单个文件或文件夹。
func (c *Client) Rename(ctx context.Context, entryID, newName string) error {
	newName = strings.TrimSpace(newName)
	if entryID == "" || newName == "" || strings.ContainsAny(newName, `/\`) {
		return errors.New("重命名参数不合法")
	}
	_, err := c.postForm(ctx, "/files/batch_rename", url.Values{
		fmt.Sprintf("files_new_name[%s]", entryID): {newName},
	})
	return err
}

// Move 将文件或文件夹移动到目标文件夹 targetCID。
func (c *Client) Move(ctx context.Context, entryID, targetCID string) error {
	if entryID == "" || targetCID == "" {
		return errors.New("移动参数不合法")
	}
	_, err := c.postForm(ctx, "/files/move", url.Values{
		"pid":    {targetCID},
		"fid[0]": {entryID},
	})
	return err
}

// Delete 将文件或文件夹移入 115 回收站（不永久删除，降低误操作风险）。
func (c *Client) Delete(ctx context.Context, parentCID, entryID string) error {
	if parentCID == "" || entryID == "" {
		return errors.New("删除参数不合法")
	}
	_, err := c.postForm(ctx, "/rb/delete", url.Values{
		"pid":         {parentCID},
		"fid[0]":      {entryID},
		"ignore_warn": {"1"},
	})
	return err
}

// UploadInfo 获取 115 上传凭据（user_id / userkey），用于秒传初始化。
func (c *Client) UploadInfo(ctx context.Context) (userID, userKey string, err error) {
	c.mu.RLock()
	cookie := c.cookie
	ua := c.userAgent
	c.mu.RUnlock()
	if cookie == "" {
		return "", "", ErrAuthRequired
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://proapi.115.com/app/uploadinfo", nil)
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Cookie", cookie)
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Referer", DefaultRef)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", "", err
	}
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return "", "", err
	}
	userID = asString(raw["user_id"])
	userKey = asString(raw["userkey"])
	if userID == "" || userKey == "" {
		return "", "", errors.New("获取 115 上传凭据失败")
	}
	return userID, userKey, nil
}

// TryRapidUpload 尝试按 SHA1 走 115 秒传（返回 true 表示秒传成功，false 表示需常规上传）。
func (c *Client) TryRapidUpload(ctx context.Context, parentCID, fileName string, fileSize int64, sha1Hex string) (bool, error) {
	userID, _, err := c.UploadInfo(ctx)
	if err != nil {
		return false, err
	}
	if parentCID == "" {
		parentCID = "0"
	}
	form := url.Values{
		"userid":   {userID},
		"filename": {fileName},
		"filesize": {strconv.FormatInt(fileSize, 10)},
		"target":   {"U_1_" + parentCID},
		"fileid":   {strings.ToUpper(sha1Hex)},
	}
	c.mu.RLock()
	cookie := c.cookie
	ua := c.userAgent
	c.mu.RUnlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://uplb.115.com/3.0/sampleinitupload.php", strings.NewReader(form.Encode()))
	if err != nil {
		return false, err
	}
	req.Header.Set("Cookie", cookie)
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Referer", DefaultRef)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return false, err
	}
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return false, err
	}
	// status=2 表示秒传命中
	if toInt(raw["status"]) == 2 {
		return true, nil
	}
	return false, nil
}

func isTruthyState(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case float64:
		return x == 1
	case int:
		return x == 1
	case string:
		return x == "1" || strings.EqualFold(x, "true")
	default:
		return false
	}
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatInt(int64(x), 10)
	case json.Number:
		return x.String()
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	default:
		return ""
	}
}

func toInt(v any) int {
	return int(toInt64(v))
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case json.Number:
		n, _ := x.Int64()
		return n
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		if err == nil {
			return n
		}
		f, _ := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return int64(f)
	default:
		return 0
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

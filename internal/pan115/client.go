package pan115

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SheltonZhu/115driver/pkg/crypto/m115"
	"github.com/SheltonZhu/115driver/pkg/driver"

	"github.com/Acefake/115-mount/internal/provider"
)

const (
	WebAPIOrigin       = "https://webapi.115.com"
	ProAPIOrigin       = "https://proapi.115.com"
	NatsortFilesOrigin = "https://aps.115.com"
	DefaultUA          = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
	DownloadUA         = driver.UA115Browser
	DefaultRef         = "https://115.com/"
	dirPageSize        = 1000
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
	proBaseURL     string
	listFallback   string
	preferFallback bool
	mu             sync.RWMutex
	cookie         string
	secrets        []string
	userAgent      string
	authExpired    bool
	cookieGen      atomic.Uint64
	streamClient   *http.Client

	rateMu       sync.Mutex
	minGap       time.Duration
	lastReqAt    time.Time
	backoffUntil time.Time
	strikes      int
	lastReason   string
}

func newAPIHTTPClient() *http.Client {
	return &http.Client{
		Timeout: 25 * time.Second,
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   10 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   16,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 20 * time.Second,
		},
	}
}

// NewClient 创建一个 115 客户端。
func NewClient(cookie string, minGap time.Duration) *Client {
	c := &Client{
		httpClient:   newAPIHTTPClient(),
		baseURL:      WebAPIOrigin,
		proBaseURL:   ProAPIOrigin,
		listFallback: NatsortFilesOrigin,
		userAgent:    DefaultUA,
		minGap:       minGap,
		streamClient: newStreamHTTPClient(),
	}
	c.SetCookie(cookie)
	return c
}

// SetBaseURL 用于测试时替换 API 地址（同时重置备用地址，避免测试打到真实外网）。
func (c *Client) SetBaseURL(u string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.baseURL = strings.TrimRight(u, "/")
	c.proBaseURL = ""
	c.listFallback = ""
	c.preferFallback = false
}

// SetProBaseURL 用于测试时替换 proapi.115.com 加密取链地址。
func (c *Client) SetProBaseURL(u string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.proBaseURL = strings.TrimRight(u, "/")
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
	c.cookieGen.Add(1)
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

// CookieGen 返回当前登录态代际号，用于切号/退出后自动作废旧直链及 Cookie 缓存。
func (c *Client) CookieGen() uint64 {
	return c.cookieGen.Load()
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

// StreamClient 返回共享的高吞吐直链下载客户端（支持 115 CDN 跨节点 302 透传 Cookie，并阻止 Cookie 泄露到非 115 域名）。
func (c *Client) StreamClient() *http.Client {
	return c.streamClient
}

func isTrusted115Host(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "127.0.0.1" || h == "localhost" || h == "::1" {
		return true
	}
	return h == "115.com" || strings.HasSuffix(h, ".115.com") ||
		h == "115cdn.net" || strings.HasSuffix(h, ".115cdn.net") ||
		h == "115cdn.com" || strings.HasSuffix(h, ".115cdn.com")
}

func newStreamHTTPClient() *http.Client {
	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return &http.Client{
		Timeout: 0,
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           dialer.DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       120 * time.Second,
			ResponseHeaderTimeout: 20 * time.Second,
			ReadBufferSize:        128 << 10,
			WriteBufferSize:       128 << 10,
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("stopped after 10 redirects")
			}
			if len(via) > 0 {
				prev := via[len(via)-1]
				if ua := prev.Header.Get("User-Agent"); ua != "" {
					req.Header.Set("User-Agent", ua)
				}
				if ck := prev.Header.Get("Cookie"); ck != "" {
					if isTrusted115Host(req.URL.Hostname()) {
						req.Header.Set("Cookie", ck)
					} else {
						req.Header.Del("Cookie")
					}
				}
			}
			return nil
		},
	}
}

// waitRateLimit 按优先级排队节流：取消时不预先占位，避免低优先级扫库把 lastReqAt 推远导致前台播放饥饿。
func (c *Client) waitRateLimit(ctx context.Context) error {
	prio := provider.PriorityFromContext(ctx)
	for {
		c.rateMu.Lock()
		now := time.Now()
		if now.Before(c.backoffUntil) {
			if prio == provider.PriorityLow {
				c.rateMu.Unlock()
				return ErrRateLimited
			}
			wait := time.Until(c.backoffUntil)
			c.rateMu.Unlock()
			if err := sleepCtx(ctx, wait); err != nil {
				return err
			}
			continue
		}

		gap := c.minGap
		if prio == provider.PriorityHigh && gap > 0 {
			gap = gap / 2
		} else if prio == provider.PriorityLow && gap > 0 {
			gap = gap * 2
		}

		if gap <= 0 || !now.Before(c.lastReqAt.Add(gap)) {
			c.lastReqAt = now
			c.rateMu.Unlock()
			return nil
		}
		wait := time.Until(c.lastReqAt.Add(gap))
		c.rateMu.Unlock()

		if err := sleepCtx(ctx, wait); err != nil {
			return err
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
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

func (c *Client) doRawJSON(ctx context.Context, method, fullURL string, form url.Values) (body []byte, cookie string, secrets []string, err error) {
	c.mu.RLock()
	cookie = c.cookie
	ua := c.userAgent
	secrets = c.secrets
	c.mu.RUnlock()

	if cookie == "" {
		return nil, "", nil, ErrAuthRequired
	}
	if err := c.waitRateLimit(ctx); err != nil {
		return nil, "", nil, err
	}

	var bodyReader io.Reader
	if form != nil {
		bodyReader = strings.NewReader(form.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, "", nil, err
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
		return nil, "", nil, err
	}
	defer resp.Body.Close()

	body, err = io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, "", nil, err
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		c.recordRateLimit("HTTP 429 请求过于频繁")
		return nil, "", nil, ErrRateLimited
	}
	if resp.StatusCode == http.StatusUnauthorized {
		c.setAuthExpiredForCookie(cookie, true)
		return nil, "", nil, ErrAuthRequired
	}
	if resp.StatusCode == http.StatusForbidden {
		return nil, "", nil, ErrAuthRequired
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", nil, &httpStatusError{StatusCode: resp.StatusCode}
	}
	return body, cookie, secrets, nil
}

func (c *Client) handleAPIError(cookie string, secrets []string, errno int, msg string) error {
	if msg == "" {
		msg = "请求失败"
	}
	if errno == 99 || errno == 990001 || errno == 401 ||
		strings.Contains(msg, "请先登录") || strings.Contains(msg, "重新登录") || strings.Contains(msg, "登录超时") {
		c.setAuthExpiredForCookie(cookie, true)
		return ErrAuthRequired
	}
	if errno == 911 || strings.Contains(msg, "验证") || strings.Contains(msg, "频繁") {
		c.recordRateLimit(fmt.Sprintf("115 风控/限频 (%d): %s", errno, msg))
		return ErrRateLimited
	}
	for _, s := range secrets {
		if strings.Contains(msg, s) {
			msg = "请求失败（敏感信息已隐藏）"
			break
		}
	}
	return &APIError{Errno: errno, Message: msg}
}

func (c *Client) doRequestURL(ctx context.Context, method, fullURL string, form url.Values) (map[string]any, error) {
	body, cookie, secrets, err := c.doRawJSON(ctx, method, fullURL, form)
	if err != nil {
		return nil, err
	}
	var raw map[string]any
	if err := decodeJSONUseNumber(body, &raw); err != nil {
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
	return nil, c.handleAPIError(cookie, secrets, errno, msg)
}

func (c *Client) getJSON(ctx context.Context, path string) (map[string]any, error) {
	return c.doRequest(ctx, http.MethodGet, path, nil)
}

func (c *Client) postForm(ctx context.Context, path string, form url.Values) (map[string]any, error) {
	return c.doRequest(ctx, http.MethodPost, path, form)
}

type flexString string

func (fs *flexString) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || (len(b) == 4 && string(b) == "null") {
		*fs = ""
		return nil
	}
	if b[0] == '"' && b[len(b)-1] == '"' {
		inner := b[1 : len(b)-1]
		if bytes.IndexByte(inner, '\\') < 0 {
			*fs = flexString(inner)
			return nil
		}
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*fs = flexString(s)
		return nil
	}
	*fs = flexString(b)
	return nil
}

type flexInt64 int64

func (fi *flexInt64) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || (len(b) == 4 && string(b) == "null") {
		*fi = 0
		return nil
	}
	if b[0] == '"' && b[len(b)-1] == '"' {
		b = bytes.TrimSpace(b[1 : len(b)-1])
	}
	if len(b) == 0 {
		*fi = 0
		return nil
	}
	var neg bool
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
	}
	var v int64
	ok := i < len(b) && len(b)-i <= 18
	for ; i < len(b) && ok; i++ {
		d := b[i] - '0'
		if d > 9 {
			ok = false
			break
		}
		v = v*10 + int64(d)
	}
	if ok {
		if neg {
			v = -v
		}
		*fi = flexInt64(v)
		return nil
	}
	if n, err := strconv.ParseInt(string(b), 10, 64); err == nil {
		*fi = flexInt64(n)
		return nil
	}
	f, _ := strconv.ParseFloat(string(b), 64)
	*fi = flexInt64(f)
	return nil
}

type flexInt int

func (fi *flexInt) UnmarshalJSON(b []byte) error {
	var v flexInt64
	if err := v.UnmarshalJSON(b); err != nil {
		return err
	}
	*fi = flexInt(v)
	return nil
}

type flexBool bool

func (fb *flexBool) UnmarshalJSON(b []byte) error {
	if len(b) == 0 {
		*fb = false
		return nil
	}
	s := string(bytes.Trim(b, `"`))
	*fb = flexBool(s == "1" || strings.EqualFold(s, "true"))
	return nil
}

type rawDirEntry struct {
	FID  flexString `json:"fid"`
	CID  flexString `json:"cid"`
	N    flexString `json:"n"`
	Name flexString `json:"name"`
	S    flexInt64  `json:"s"`
	PC   flexString `json:"pc"`
	TE   flexInt64  `json:"te"`
	T    flexInt64  `json:"t"`
	TP   flexInt64  `json:"tp"`
}

type filesPageResponse struct {
	State   flexBool      `json:"state"`
	Errno   flexInt       `json:"errno"`
	ErrNo   flexInt       `json:"errNo"`
	Code    flexInt       `json:"code"`
	Error   flexString    `json:"error"`
	Msg     flexString    `json:"msg"`
	Message flexString    `json:"message"`
	Count   flexInt64     `json:"count"`
	Data    []rawDirEntry `json:"data"`
}

func skipJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func scanJSONStringRaw(b []byte, i int) (raw []byte, next int, escaped bool, ok bool) {
	if i >= len(b) || b[i] != '"' {
		return nil, i, false, false
	}
	i++
	start := i
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return b[start:i], i + 1, escaped, true
		}
		if c == '\\' {
			escaped = true
			i += 2
			continue
		}
		i++
	}
	return nil, i, false, false
}

func decodeJSONStringFast(b []byte, i int) (string, int, bool) {
	raw, next, escaped, ok := scanJSONStringRaw(b, i)
	if !ok {
		return "", i, false
	}
	if !escaped {
		return string(raw), next, true
	}
	var s string
	if err := json.Unmarshal(b[i:next], &s); err != nil {
		return "", i, false
	}
	return s, next, true
}

func parseFastInt64Bytes(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
	}
	if i >= len(b) || len(b)-i > 18 {
		return 0, false
	}
	var v int64
	for ; i < len(b); i++ {
		d := b[i] - '0'
		if d > 9 {
			return 0, false
		}
		v = v*10 + int64(d)
	}
	if neg {
		v = -v
	}
	return v, true
}

func skipJSONValue(b []byte, i int) (int, bool) {
	i = skipJSONWS(b, i)
	if i >= len(b) {
		return i, false
	}
	switch b[i] {
	case '"':
		_, next, _, ok := scanJSONStringRaw(b, i)
		return next, ok
	case '{', '[':
		depth := 0
		for i < len(b) {
			switch b[i] {
			case '"':
				_, next, _, ok := scanJSONStringRaw(b, i)
				if !ok {
					return i, false
				}
				i = next
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, true
				}
			}
			i++
		}
		return i, false
	default:
		for i < len(b) {
			switch b[i] {
			case ',', '}', ']', ' ', '\t', '\r', '\n':
				return i, true
			}
			i++
		}
		return i, true
	}
}

func readJSONFlexString(b []byte, i int) (string, int, bool) {
	i = skipJSONWS(b, i)
	if i >= len(b) {
		return "", i, false
	}
	if b[i] == '"' {
		return decodeJSONStringFast(b, i)
	}
	if b[i] == 'n' && i+4 <= len(b) && string(b[i:i+4]) == "null" {
		return "", i + 4, true
	}
	next, ok := skipJSONValue(b, i)
	if !ok {
		return "", i, false
	}
	return string(b[i:next]), next, true
}

func readJSONFlexInt64(b []byte, i int) (int64, int, bool) {
	i = skipJSONWS(b, i)
	if i >= len(b) {
		return 0, i, false
	}
	if b[i] == '"' {
		raw, next, escaped, ok := scanJSONStringRaw(b, i)
		if !ok || escaped {
			return 0, i, false
		}
		if v, fastOK := parseFastInt64Bytes(bytes.TrimSpace(raw)); fastOK {
			return v, next, true
		}
		n, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
		if err == nil {
			return n, next, true
		}
		f, _ := strconv.ParseFloat(strings.TrimSpace(string(raw)), 64)
		return int64(f), next, true
	}
	if b[i] == 'n' && i+4 <= len(b) && string(b[i:i+4]) == "null" {
		return 0, i + 4, true
	}
	next, ok := skipJSONValue(b, i)
	if !ok {
		return 0, i, false
	}
	raw := b[i:next]
	if v, fastOK := parseFastInt64Bytes(raw); fastOK {
		return v, next, true
	}
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err == nil {
		return n, next, true
	}
	f, _ := strconv.ParseFloat(string(raw), 64)
	return int64(f), next, true
}

func readJSONFlexBytes(b []byte, i int) (raw []byte, next int, ok bool) {
	i = skipJSONWS(b, i)
	if i >= len(b) {
		return nil, i, false
	}
	if b[i] == '"' {
		inner, end, escaped, sOK := scanJSONStringRaw(b, i)
		if !sOK {
			return nil, i, false
		}
		if !escaped {
			return inner, end, true
		}
		var s string
		if err := json.Unmarshal(b[i:end], &s); err != nil {
			return nil, i, false
		}
		return []byte(s), end, true
	}
	if b[i] == 'n' && i+4 <= len(b) && string(b[i:i+4]) == "null" {
		return nil, i + 4, true
	}
	end, vOK := skipJSONValue(b, i)
	if !vOK {
		return nil, i, false
	}
	return b[i:end], end, true
}

func trimSpaceBytes(b []byte) []byte {
	start := 0
	for start < len(b) {
		switch b[start] {
		case ' ', '\t', '\r', '\n':
			start++
		default:
			goto trimRight
		}
	}
trimRight:
	end := len(b)
	for end > start {
		switch b[end-1] {
		case ' ', '\t', '\r', '\n':
			end--
		default:
			return b[start:end]
		}
	}
	return b[start:end]
}

type fastPendingEntry struct {
	idOff   uint16
	idLen   uint16
	nameOff uint16
	nameLen uint16
	pcOff   uint16
	pcLen   uint16
	size    int64
	modTime time.Time
	isDir   bool
}

// parseFilesEntriesFast 单遍零反射解析 /files 成功响应，遇到非标准结构或错误页时返回 ok=false 回退标准 json.Unmarshal。
// 使用有界 4 KiB 栈上字符串 slab 批量合并字符串分配（最多 128 条/批），在保持内存有界（P4）的前提下大幅削减分配次数。
func parseFilesEntriesFast(body []byte) (stateOK bool, count int64, rawCount int, entries []Entry, ok bool) {
	i := skipJSONWS(body, 0)
	if i >= len(body) || body[i] != '{' {
		return false, 0, 0, nil, false
	}
	i++
	sawState := false
	for {
		i = skipJSONWS(body, i)
		if i >= len(body) {
			return false, 0, 0, nil, false
		}
		if body[i] == '}' {
			if !sawState || !stateOK || skipJSONWS(body, i+1) != len(body) {
				return false, 0, 0, nil, false
			}
			return true, count, rawCount, entries, true
		}
		key, next, keyEsc, kOK := scanJSONStringRaw(body, i)
		if !kOK || keyEsc {
			return false, 0, 0, nil, false
		}
		i = skipJSONWS(body, next)
		if i >= len(body) || body[i] != ':' {
			return false, 0, 0, nil, false
		}
		i = skipJSONWS(body, i+1)

		switch string(key) {
		case "state":
			sawState = true
			vEnd, vOK := skipJSONValue(body, i)
			if !vOK {
				return false, 0, 0, nil, false
			}
			raw := bytes.Trim(body[i:vEnd], `"`)
			stateOK = string(raw) == "1" || strings.EqualFold(string(raw), "true")
			if !stateOK {
				return false, 0, 0, nil, false
			}
			i = vEnd
		case "count":
			v, vNext, vOK := readJSONFlexInt64(body, i)
			if !vOK {
				return false, 0, 0, nil, false
			}
			count = v
			i = vNext
		case "data":
			if i >= len(body) || body[i] != '[' {
				if i+4 <= len(body) && string(body[i:i+4]) == "null" {
					i += 4
					break
				}
				return false, 0, 0, nil, false
			}
			i++
			if entries == nil {
				est := int(count)
				if est <= 0 || est > 16384 {
					est = len(body) / 100
					if est < 64 {
						est = 64
					} else if est > 16384 {
						est = 16384
					}
				}
				entries = make([]Entry, 0, est)
			}
			var slab [4096]byte
			slabLen := 0
			var pending [128]fastPendingEntry
			pendingN := 0
			flushSlab := func() {
				if pendingN == 0 {
					return
				}
				s := string(slab[:slabLen])
				for j := 0; j < pendingN; j++ {
					p := &pending[j]
					entries = append(entries, Entry{
						ID:       s[p.idOff : p.idOff+p.idLen],
						Name:     s[p.nameOff : p.nameOff+p.nameLen],
						Size:     p.size,
						IsDir:    p.isDir,
						PickCode: s[p.pcOff : p.pcOff+p.pcLen],
						ModTime:  p.modTime,
					})
				}
				slabLen = 0
				pendingN = 0
			}
			for {
				i = skipJSONWS(body, i)
				if i >= len(body) {
					return false, 0, 0, nil, false
				}
				if body[i] == ']' {
					flushSlab()
					i++
					break
				}
				if body[i] != '{' {
					return false, 0, 0, nil, false
				}
				i++
				rawCount++
				var fidB, cidB, nNameB, altNameB, pcB []byte
				var size, te, tVal, tp int64
				for {
					i = skipJSONWS(body, i)
					if i >= len(body) {
						return false, 0, 0, nil, false
					}
					if body[i] == '}' {
						i++
						break
					}
					fk, fNext, fkEsc, fkOK := scanJSONStringRaw(body, i)
					if !fkOK || fkEsc {
						return false, 0, 0, nil, false
					}
					i = skipJSONWS(body, fNext)
					if i >= len(body) || body[i] != ':' {
						return false, 0, 0, nil, false
					}
					i++
					switch len(fk) {
					case 1:
						switch fk[0] {
						case 'n':
							nNameB, i, fkOK = readJSONFlexBytes(body, i)
						case 's':
							size, i, fkOK = readJSONFlexInt64(body, i)
						case 't':
							tVal, i, fkOK = readJSONFlexInt64(body, i)
						default:
							i, fkOK = skipJSONValue(body, i)
						}
					case 2:
						switch string(fk) {
						case "pc":
							pcB, i, fkOK = readJSONFlexBytes(body, i)
						case "te":
							te, i, fkOK = readJSONFlexInt64(body, i)
						case "tp":
							tp, i, fkOK = readJSONFlexInt64(body, i)
						default:
							i, fkOK = skipJSONValue(body, i)
						}
					case 3:
						switch string(fk) {
						case "fid":
							fidB, i, fkOK = readJSONFlexBytes(body, i)
						case "cid":
							cidB, i, fkOK = readJSONFlexBytes(body, i)
						default:
							i, fkOK = skipJSONValue(body, i)
						}
					case 4:
						if string(fk) == "name" {
							altNameB, i, fkOK = readJSONFlexBytes(body, i)
						} else {
							i, fkOK = skipJSONValue(body, i)
						}
					default:
						i, fkOK = skipJSONValue(body, i)
					}
					if !fkOK {
						return false, 0, 0, nil, false
					}
					i = skipJSONWS(body, i)
					if i < len(body) && body[i] == ',' {
						i++
					}
				}
				isDir := len(fidB) == 0
				idB := fidB
				if isDir {
					idB = cidB
				}
				nameB := nNameB
				if len(trimSpaceBytes(nameB)) == 0 {
					nameB = altNameB
				}
				if len(idB) > 0 && len(nameB) > 0 &&
					bytes.IndexByte(nameB, '/') < 0 && bytes.IndexByte(nameB, '\\') < 0 &&
					!(len(nameB) == 1 && nameB[0] == '.') &&
					!(len(nameB) == 2 && nameB[0] == '.' && nameB[1] == '.') {
					modTS := te
					if modTS == 0 {
						modTS = tVal
					}
					if modTS == 0 {
						modTS = tp
					}
					modTime := time.Unix(0, 0)
					if modTS > 0 {
						modTime = time.Unix(modTS, 0)
					}
					need := len(idB) + len(nameB) + len(pcB)
					if need > len(slab) {
						flushSlab()
						entries = append(entries, Entry{
							ID:       string(idB),
							Name:     string(nameB),
							Size:     size,
							IsDir:    isDir,
							PickCode: string(pcB),
							ModTime:  modTime,
						})
					} else {
						if pendingN == len(pending) || slabLen+need > len(slab) {
							flushSlab()
						}
						p := &pending[pendingN]
						p.idOff = uint16(slabLen)
						p.idLen = uint16(len(idB))
						slabLen += copy(slab[slabLen:], idB)
						p.nameOff = uint16(slabLen)
						p.nameLen = uint16(len(nameB))
						slabLen += copy(slab[slabLen:], nameB)
						p.pcOff = uint16(slabLen)
						p.pcLen = uint16(len(pcB))
						slabLen += copy(slab[slabLen:], pcB)
						p.size = size
						p.modTime = modTime
						p.isDir = isDir
						pendingN++
					}
				}
				i = skipJSONWS(body, i)
				if i < len(body) && body[i] == ',' {
					i++
				}
			}
		default:
			var vOK bool
			i, vOK = skipJSONValue(body, i)
			if !vOK {
				return false, 0, 0, nil, false
			}
		}
		i = skipJSONWS(body, i)
		if i < len(body) && body[i] == ',' {
			i++
		}
	}
}

type parsedFilesPage struct {
	count    int64
	rawCount int
	entries  []Entry
}

func (c *Client) doFilesPage(ctx context.Context, fullURL string) (parsedFilesPage, error) {
	body, cookie, secrets, err := c.doRawJSON(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return parsedFilesPage{}, err
	}
	if stateOK, count, rawCount, entries, ok := parseFilesEntriesFast(body); ok && stateOK {
		c.recordSuccess()
		c.setAuthExpiredForCookie(cookie, false)
		return parsedFilesPage{
			count:    count,
			rawCount: rawCount,
			entries:  entries,
		}, nil
	}
	var page filesPageResponse
	if err := json.Unmarshal(body, &page); err != nil {
		return parsedFilesPage{}, fmt.Errorf("解析 115 响应失败: %w", err)
	}
	if bool(page.State) {
		c.recordSuccess()
		c.setAuthExpiredForCookie(cookie, false)
		return parsedFilesPage{
			count:    int64(page.Count),
			rawCount: len(page.Data),
			entries:  convertDirEntries(page.Data),
		}, nil
	}
	errno := int(page.Errno)
	if errno == 0 {
		errno = int(page.ErrNo)
	}
	if errno == 0 {
		errno = int(page.Code)
	}
	msg := firstNonEmpty(string(page.Error), string(page.Msg), string(page.Message), "请求失败")
	return parsedFilesPage{}, c.handleAPIError(cookie, secrets, errno, msg)
}

func (c *Client) listDirPageTyped(ctx context.Context, q url.Values) (parsedFilesPage, error) {
	c.mu.RLock()
	base := c.baseURL
	fallback := c.listFallback
	prefer := c.preferFallback
	c.mu.RUnlock()

	encoded := q.Encode()
	triedFallback := false
	if prefer && fallback != "" {
		triedFallback = true
		res, err := c.doFilesPage(ctx, fallback+"/natsort/files.php?"+encoded)
		if err == nil || errors.Is(err, ErrAuthRequired) || errors.Is(err, ErrRateLimited) {
			return res, err
		}
		// 备用节点自身遇到 405 / 5xx / 网络异常时，自动尝试切回主节点。
		c.mu.Lock()
		c.preferFallback = false
		c.mu.Unlock()
	}

	res, err := c.doFilesPage(ctx, base+"/files?"+encoded)
	if err == nil {
		return res, nil
	}
	var statusErr *httpStatusError
	if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusMethodNotAllowed {
		if fallback != "" && !triedFallback {
			fbRes, fbErr := c.doFilesPage(ctx, fallback+"/natsort/files.php?"+encoded)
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
				return parsedFilesPage{}, fbErr
			}
			var fbStatus *httpStatusError
			if errors.As(fbErr, &fbStatus) && fbStatus.StatusCode == http.StatusMethodNotAllowed {
				c.recordRateLimit("HTTP 405 触发 115 安全拦截")
				return parsedFilesPage{}, ErrRateLimited
			}
			return parsedFilesPage{}, fbErr
		}
		c.recordRateLimit("HTTP 405 触发 115 安全拦截")
		return parsedFilesPage{}, ErrRateLimited
	}
	return parsedFilesPage{}, err
}

func convertDirEntries(data []rawDirEntry) []Entry {
	out := make([]Entry, 0, len(data))
	for i := range data {
		m := &data[i]
		fid := string(m.FID)
		isDir := fid == ""
		id := fid
		if isDir {
			id = string(m.CID)
		}
		name := string(m.N)
		if strings.TrimSpace(name) == "" {
			name = string(m.Name)
		}
		if id == "" || name == "" {
			continue
		}
		if strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
			continue
		}
		modTS := int64(m.TE)
		if modTS == 0 {
			modTS = int64(m.T)
		}
		if modTS == 0 {
			modTS = int64(m.TP)
		}
		var modTime time.Time
		if modTS > 0 {
			modTime = time.Unix(modTS, 0)
		} else {
			modTime = time.Unix(0, 0)
		}
		out = append(out, Entry{
			ID:       id,
			Name:     name,
			Size:     int64(m.S),
			IsDir:    isDir,
			PickCode: string(m.PC),
			ModTime:  modTime,
		})
	}
	return out
}

// ListDirRecent 仅拉取文件夹 cid 最新修改/上传的前 limit 条记录（单页 1 次 API 请求，避免万级目录上传后反复全量翻页）。
func (c *Client) ListDirRecent(ctx context.Context, cid string, limit int) ([]Entry, error) {
	if cid == "" {
		cid = "0"
	}
	if limit <= 0 || limit > dirPageSize {
		limit = 50
	}
	q := url.Values{
		"aid":              {"1"},
		"cid":              {cid},
		"show_dir":         {"1"},
		"o":                {"user_ptime"},
		"asc":              {"0"},
		"offset":           {"0"},
		"limit":            {strconv.Itoa(limit)},
		"snap":             {"0"},
		"record_open_time": {"1"},
		"fc_mix":           {"0"},
		"format":           {"json"},
	}
	res, err := c.listDirPageTyped(ctx, q)
	if err != nil {
		return nil, err
	}
	return res.entries, nil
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
		res, err := c.listDirPageTyped(ctx, q)
		if err != nil {
			return nil, err
		}
		if len(all) == 0 && (res.rawCount < dirPageSize || (res.count > 0 && int64(offset+res.rawCount) >= res.count)) {
			return res.entries, nil
		}
		all = append(all, res.entries...)
		offset += res.rawCount
		if res.rawCount < dirPageSize || (res.count > 0 && int64(offset) >= res.count) {
			return all, nil
		}
	}
	return nil, errors.New("115 目录条目过多，超出分页上限")
}

// DownloadURL 根据 pickCode 获取临时下载/播放直链及绑定请求头（默认高优先级调度）。
// 优先使用 115 桌面端加密取链接口（proapi.115.com/app/chrome/downurl，支持 >100MB 大文件并返回 CDN 所需的签名 Cookie 与 UA），
// 仅在测试未配置 proBaseURL 时走 /files/download 兼容路径。
func (c *Client) DownloadURL(ctx context.Context, pickCode string) (provider.DownloadTarget, error) {
	if pickCode == "" {
		return provider.DownloadTarget{}, errors.New("文件缺少 pickCode，无法获取播放直链")
	}
	ctx = provider.WithPriority(ctx, provider.PriorityHigh)

	c.mu.RLock()
	proBase := c.proBaseURL
	c.mu.RUnlock()
	if proBase != "" {
		return c.downloadURLProAPI(ctx, proBase, pickCode)
	}
	return c.downloadURLWebAPI(ctx, pickCode)
}

func (c *Client) downloadURLWebAPI(ctx context.Context, pickCode string) (provider.DownloadTarget, error) {
	c.mu.RLock()
	cookie := c.cookie
	ua := c.userAgent
	c.mu.RUnlock()
	q := url.Values{"pickcode": {pickCode}}
	res, err := c.getJSON(ctx, "/files/download?"+q.Encode())
	if err != nil {
		return provider.DownloadTarget{}, err
	}
	u := asString(res["file_url"])
	if u == "" {
		return provider.DownloadTarget{}, errors.New("115 未返回播放地址，请检查账号权限")
	}
	h := make(http.Header)
	if ua != "" {
		h.Set("User-Agent", ua)
	}
	if cookie != "" {
		h.Set("Cookie", cookie)
	}
	h.Set("Referer", DefaultRef)
	return provider.DownloadTarget{URL: u, Headers: h}, nil
}

func (c *Client) downloadURLProAPI(ctx context.Context, proBase, pickCode string) (provider.DownloadTarget, error) {
	c.mu.RLock()
	cookie := c.cookie
	secrets := c.secrets
	c.mu.RUnlock()
	if cookie == "" {
		return provider.DownloadTarget{}, ErrAuthRequired
	}
	if err := c.waitRateLimit(ctx); err != nil {
		return provider.DownloadTarget{}, err
	}

	key := m115.GenerateKey()
	params, err := json.Marshal(map[string]string{"pickcode": pickCode})
	if err != nil {
		return provider.DownloadTarget{}, err
	}
	form := url.Values{"data": {m115.Encode(params, key)}}
	endpoint := fmt.Sprintf("%s/app/chrome/downurl?t=%d", proBase, time.Now().Unix())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return provider.DownloadTarget{}, err
	}
	req.Header.Set("Cookie", cookie)
	req.Header.Set("User-Agent", DownloadUA)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json, text/plain, */*")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return provider.DownloadTarget{}, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return provider.DownloadTarget{}, err
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		c.recordRateLimit("HTTP 429 请求过于频繁")
		return provider.DownloadTarget{}, ErrRateLimited
	}
	if resp.StatusCode == http.StatusMethodNotAllowed {
		c.recordRateLimit("HTTP 405 触发 115 安全拦截")
		return provider.DownloadTarget{}, ErrRateLimited
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		if resp.StatusCode == http.StatusUnauthorized {
			c.setAuthExpiredForCookie(cookie, true)
		}
		return provider.DownloadTarget{}, ErrAuthRequired
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return provider.DownloadTarget{}, &httpStatusError{StatusCode: resp.StatusCode}
	}

	var raw map[string]any
	if err := decodeJSONUseNumber(body, &raw); err != nil {
		return provider.DownloadTarget{}, fmt.Errorf("解析 115 下载响应失败: %w", err)
	}
	if !isTruthyState(raw["state"]) {
		errno := toInt(raw["errno"])
		if errno == 0 {
			errno = toInt(raw["errNo"])
		}
		if errno == 0 {
			errno = toInt(raw["code"])
		}
		if errno == 0 {
			errno = toInt(raw["msg_code"])
		}
		msg := firstNonEmpty(asString(raw["error"]), asString(raw["msg"]), asString(raw["message"]), "获取下载直链失败")
		if errno == 99 || errno == 990001 || errno == 401 ||
			strings.Contains(msg, "请先登录") || strings.Contains(msg, "重新登录") || strings.Contains(msg, "登录超时") {
			c.setAuthExpiredForCookie(cookie, true)
			return provider.DownloadTarget{}, ErrAuthRequired
		}
		if errno == 911 || strings.Contains(msg, "验证") || strings.Contains(msg, "频繁") {
			c.recordRateLimit(fmt.Sprintf("115 风控/限频 (%d): %s", errno, msg))
			return provider.DownloadTarget{}, ErrRateLimited
		}
		for _, s := range secrets {
			if strings.Contains(msg, s) {
				msg = "获取下载直链失败（敏感信息已隐藏）"
				break
			}
		}
		return provider.DownloadTarget{}, &APIError{Errno: errno, Message: msg}
	}

	c.recordSuccess()
	c.setAuthExpiredForCookie(cookie, false)

	encoded := asString(raw["data"])
	if encoded == "" {
		return provider.DownloadTarget{}, errors.New("115 未返回加密下载数据")
	}
	decoded, err := m115.Decode(encoded, key)
	if err != nil {
		return provider.DownloadTarget{}, fmt.Errorf("解密 115 下载直链失败: %w", err)
	}
	trimmed := strings.TrimSpace(string(decoded))
	if trimmed == "" || trimmed == "[]" || trimmed == "{}" || trimmed == "null" {
		return provider.DownloadTarget{}, errors.New("115 未返回有效播放地址（文件可能不存在、违规屏蔽或受账号权限限制）")
	}

	var dlMap map[string]*driver.DownloadInfo
	if err := json.Unmarshal(decoded, &dlMap); err != nil {
		return provider.DownloadTarget{}, fmt.Errorf("解析 115 下载直链信息失败: %w", err)
	}
	for _, info := range dlMap {
		if info == nil || !info.Url.Valid || info.Url.Url == "" {
			continue
		}
		h := make(http.Header)
		h.Set("User-Agent", DownloadUA)
		if merged := mergeDownloadCookie(cookie, resp.Cookies()); merged != "" {
			h.Set("Cookie", merged)
		}
		return provider.DownloadTarget{URL: info.Url.Url, Headers: h}, nil
	}
	return provider.DownloadTarget{}, errors.New("115 未返回有效播放地址（文件可能不存在、违规屏蔽或受账号权限限制）")
}

// mergeDownloadCookie 按键名去重合并原始 Cookie 与下载接口下发的 Set-Cookie，
// 防止旧同名 Cookie 排在前面遮蔽新签名值，同时过滤空段与删除指令（MaxAge < 0）。
func mergeDownloadCookie(baseCookie string, respCookies []*http.Cookie) string {
	type kv struct {
		name string
		val  string
	}
	var order []kv
	index := make(map[string]int)

	setCookie := func(name, val string) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		if pos, ok := index[name]; ok {
			order[pos].val = val
			return
		}
		index[name] = len(order)
		order = append(order, kv{name: name, val: val})
	}
	delCookie := func(name string) {
		name = strings.TrimSpace(name)
		if pos, ok := index[name]; ok {
			order[pos].name = ""
			delete(index, name)
		}
	}

	for _, raw := range strings.Split(baseCookie, ";") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		eq := strings.IndexByte(raw, '=')
		if eq <= 0 {
			continue
		}
		setCookie(raw[:eq], strings.TrimSpace(raw[eq+1:]))
	}
	for _, ck := range respCookies {
		if ck == nil || strings.TrimSpace(ck.Name) == "" {
			continue
		}
		if ck.MaxAge < 0 {
			delCookie(ck.Name)
			continue
		}
		setCookie(ck.Name, ck.Value)
	}

	parts := make([]string, 0, len(order))
	for _, item := range order {
		if item.name == "" {
			continue
		}
		parts = append(parts, item.name+"="+item.val)
	}
	return strings.Join(parts, "; ")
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

func decodeJSONUseNumber(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return dec.Decode(dst)
}

func isTruthyState(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case float64:
		return x == 1
	case json.Number:
		return x.String() == "1"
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

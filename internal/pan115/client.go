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
)

const (
	WebAPIOrigin = "https://webapi.115.com"
	DefaultUA    = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
	DefaultRef   = "https://115.com/"
	dirPageSize  = 200
	dirMaxPages  = 500
)

// ErrAuthRequired 表示会话缺失或已过期，需要重新登录。
var ErrAuthRequired = errors.New("115 登录会话已过期或未登录")

// Entry 表示 115 网盘里的一个文件或文件夹。
type Entry struct {
	ID       string    `json:"id"`
	Name     string    `json:"name"`
	Size     int64     `json:"size"`
	IsDir    bool      `json:"is_dir"`
	PickCode string    `json:"pick_code,omitempty"`
	ModTime  time.Time `json:"mod_time"`
}

// SpaceInfo 表示网盘总空间与剩余空间（字节）。
type SpaceInfo struct {
	Total  int64 `json:"total"`
	Remain int64 `json:"remain"`
}

// Session 表示已登录的 115 会话。
type Session struct {
	Cookie   string `json:"cookie"`
	UserID   string `json:"user_id"`
	UserName string `json:"user_name"`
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

// Client 封装 115 webapi.115.com 只读请求，内置最小请求间隔限流。
type Client struct {
	httpClient *http.Client
	baseURL    string
	mu         sync.RWMutex
	cookie     string
	secrets    []string
	userAgent  string
	minGap     time.Duration
	rateMu     sync.Mutex
	lastReqAt  time.Time
}

// NewClient 创建一个 115 客户端。
func NewClient(cookie string, minGap time.Duration) *Client {
	c := &Client{
		httpClient: &http.Client{Timeout: 25 * time.Second},
		baseURL:    WebAPIOrigin,
		userAgent:  DefaultUA,
		minGap:     minGap,
	}
	c.SetCookie(cookie)
	return c
}

// SetBaseURL 用于测试时替换 API 地址。
func (c *Client) SetBaseURL(u string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.baseURL = strings.TrimRight(u, "/")
}

// SetCookie 热更新登录 Cookie。
func (c *Client) SetCookie(cookie string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cookie = strings.TrimSpace(cookie)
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

// HTTPClient 返回用于下载直链流的 HTTP 客户端（不带 Cookie）。
func (c *Client) StreamClient() *http.Client {
	return &http.Client{
		Timeout: 0, // 流式大文件读取不设总超时，由 context 控制取消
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
	c.rateMu.Lock()
	gap := c.minGap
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

func (c *Client) getJSON(ctx context.Context, path string) (map[string]any, error) {
	c.mu.RLock()
	cookie := c.cookie
	base := c.baseURL
	ua := c.userAgent
	secrets := c.secrets
	c.mu.RUnlock()

	if cookie == "" {
		return nil, ErrAuthRequired
	}
	if err := c.waitRateLimit(ctx); err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Cookie", cookie)
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Referer", DefaultRef)
	req.Header.Set("Accept", "application/json, text/plain, */*")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, ErrAuthRequired
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("115 返回 HTTP %d", resp.StatusCode)
	}

	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("解析 115 响应失败: %w", err)
	}
	if isTruthyState(raw["state"]) {
		return raw, nil
	}

	errno := toInt(raw["errno"])
	if errno == 0 {
		errno = toInt(raw["errNo"])
	}
	if errno == 0 {
		errno = toInt(raw["code"])
	}
	if errno == 99 || errno == 990001 || errno == 401 {
		return nil, ErrAuthRequired
	}
	msg := firstNonEmpty(asString(raw["error"]), asString(raw["msg"]), asString(raw["message"]), "请求失败")
	for _, s := range secrets {
		if strings.Contains(msg, s) {
			msg = "请求失败（敏感信息已隐藏）"
			break
		}
	}
	return nil, &APIError{Errno: errno, Message: msg}
}

// ListDir 完整列出文件夹 cid 下的所有条目（自动分页）。
func (c *Client) ListDir(ctx context.Context, cid string) ([]Entry, error) {
	if cid == "" {
		cid = "0"
	}
	var all []Entry
	offset := 0
	for page := 0; page < dirMaxPages; page++ {
		q := url.Values{
			"aid":      {"1"},
			"cid":      {cid},
			"show_dir": {"1"},
			"o":        {"user_ptime"},
			"asc":      {"0"},
			"offset":   {strconv.Itoa(offset)},
			"limit":    {strconv.Itoa(dirPageSize)},
			"format":   {"json"},
		}
		res, err := c.getJSON(ctx, "/files?"+q.Encode())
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

// DownloadURL 根据 pickCode 获取临时下载/播放直链。
func (c *Client) DownloadURL(ctx context.Context, pickCode string) (string, error) {
	if pickCode == "" {
		return "", errors.New("文件缺少 pickCode，无法获取播放直链")
	}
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

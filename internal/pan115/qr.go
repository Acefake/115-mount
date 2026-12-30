package pan115

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	qrAPIOrigin       = "https://qrcodeapi.115.com"
	passportAPIOrigin = "https://passportapi.115.com"
)

// QRAppOption 描述一个 115 扫码登录终端通道。
// 115 按终端通道维度维护登录态，不同设备选择不同通道可同时在线不互顶。
type QRAppOption struct {
	ID    string `json:"id"`
	Label string `json:"label"`
}

var qrAppOptions = []QRAppOption{
	{ID: "alipaymini", Label: "支付宝小程序（Windows 推荐）"},
	{ID: "wechatmini", Label: "微信小程序（macOS 推荐）"},
	{ID: "tv", Label: "电视端（Linux / NAS 推荐）"},
	{ID: "qandroid", Label: "115 管理（Android）"},
	{ID: "web", Label: "网页端"},
	{ID: "mac", Label: "macOS 客户端"},
	{ID: "windows", Label: "Windows 客户端"},
	{ID: "linux", Label: "Linux 客户端"},
	{ID: "harmony", Label: "鸿蒙端"},
}

// QRAppOptions 返回受支持的 115 扫码终端通道列表副本。
func QRAppOptions() []QRAppOption {
	out := make([]QRAppOption, len(qrAppOptions))
	copy(out, qrAppOptions)
	return out
}

// IsValidQRApp 判断通道标识是否在受支持列表中。
func IsValidQRApp(app string) bool {
	app = strings.TrimSpace(app)
	for _, opt := range qrAppOptions {
		if opt.ID == app {
			return true
		}
	}
	return false
}

// DefaultQRAppForOS 按操作系统返回默认隔离扫码通道，避免常见桌面/NAS 设备互顶。
func DefaultQRAppForOS(goos string) string {
	switch goos {
	case "windows":
		return "alipaymini"
	case "darwin":
		return "wechatmini"
	default:
		return "tv"
	}
}

// QRTicket 保存一次扫码登录所需的票据信息。
type QRTicket struct {
	UID      string `json:"uid"`
	Time     int64  `json:"time"`
	Sign     string `json:"sign"`
	ImageURL string `json:"image_url"`
	App      string `json:"app"`
}

// QRStatus 表示二维码当前状态。
type QRStatus string

const (
	QRWaiting   QRStatus = "waiting"
	QRScanned   QRStatus = "scanned"
	QRConfirmed QRStatus = "confirmed"
	QRExpired   QRStatus = "expired"
	QRCanceled  QRStatus = "canceled"
	QRError     QRStatus = "error"
)

// QRClient 实现 115 扫码登录三步流程：取码 -> 轮询 -> 换 Cookie。
type QRClient struct {
	httpClient        *http.Client
	qrAPIOrigin       string
	passportAPIOrigin string
}

// NewQRClient 创建扫码登录客户端。
func NewQRClient() *QRClient {
	return &QRClient{
		httpClient:        &http.Client{Timeout: 15 * time.Second},
		qrAPIOrigin:       qrAPIOrigin,
		passportAPIOrigin: passportAPIOrigin,
	}
}

func (q *QRClient) qrOrigin() string {
	if q.qrAPIOrigin != "" {
		return q.qrAPIOrigin
	}
	return qrAPIOrigin
}

func (q *QRClient) passportOrigin() string {
	if q.passportAPIOrigin != "" {
		return q.passportAPIOrigin
	}
	return passportAPIOrigin
}

// Start 请求新的登录二维码。
func (q *QRClient) Start(ctx context.Context, app string) (QRTicket, error) {
	app = strings.TrimSpace(app)
	if app == "" {
		app = DefaultQRAppForOS(runtime.GOOS)
	}
	if !IsValidQRApp(app) {
		return QRTicket{}, fmt.Errorf("不支持的登录终端通道: %s", app)
	}
	raw, err := q.doJSON(ctx, http.MethodGet, q.qrOrigin()+"/api/1.0/web/1.0/token/", "")
	if err != nil {
		return QRTicket{}, err
	}
	data, _ := raw["data"].(map[string]any)
	uid := asString(data["uid"])
	if !isTruthyState(raw["state"]) || uid == "" {
		return QRTicket{}, errors.New("获取 115 二维码失败，请稍后重试")
	}
	return QRTicket{
		UID:      uid,
		Time:     toInt64(data["time"]),
		Sign:     asString(data["sign"]),
		ImageURL: q.qrOrigin() + "/api/1.0/mac/1.0/qrcode?uid=" + url.QueryEscape(uid),
		App:      app,
	}, nil
}

// Poll 查询二维码扫码状态。
func (q *QRClient) Poll(ctx context.Context, ticket QRTicket) (QRStatus, error) {
	params := url.Values{
		"uid":  {ticket.UID},
		"time": {strconv.FormatInt(ticket.Time, 10)},
		"sign": {ticket.Sign},
	}
	raw, err := q.doJSON(ctx, http.MethodGet, q.qrOrigin()+"/get/status/?"+params.Encode(), "")
	if err != nil {
		return QRError, err
	}
	data, _ := raw["data"].(map[string]any)
	switch toInt(data["status"]) {
	case 0:
		return QRWaiting, nil
	case 1:
		return QRScanned, nil
	case 2:
		return QRConfirmed, nil
	case -1:
		return QRExpired, nil
	case -2:
		return QRCanceled, nil
	default:
		return QRError, nil
	}
}

// Finish 在二维码确认后换取登录 Cookie。
func (q *QRClient) Finish(ctx context.Context, ticket QRTicket) (Session, error) {
	app := strings.TrimSpace(ticket.App)
	if app == "" {
		app = DefaultQRAppForOS(runtime.GOOS)
	}
	if !IsValidQRApp(app) {
		return Session{}, fmt.Errorf("不支持的登录终端通道: %s", app)
	}
	form := url.Values{
		"app":     {app},
		"account": {ticket.UID},
	}.Encode()
	endpoint := fmt.Sprintf("%s/app/1.0/%s/1.0/login/qrcode/", q.passportOrigin(), url.PathEscape(app))
	raw, err := q.doJSON(ctx, http.MethodPost, endpoint, form)
	if err != nil {
		return Session{}, err
	}
	data, _ := raw["data"].(map[string]any)
	cookieMap, _ := data["cookie"].(map[string]any)
	var pairs []string
	for k, v := range cookieMap {
		pairs = append(pairs, fmt.Sprintf("%s=%s", k, asString(v)))
	}
	sort.Strings(pairs)
	cookie := strings.Join(pairs, "; ")
	if !isTruthyState(raw["state"]) || cookie == "" {
		msg := firstNonEmpty(asString(raw["error"]), asString(raw["message"]), "扫码登录失败")
		return Session{}, errors.New(msg)
	}
	return Session{
		Cookie:   cookie,
		UserID:   asString(data["user_id"]),
		UserName: asString(data["user_name"]),
	}, nil
}

func (q *QRClient) doJSON(ctx context.Context, method, endpoint, formBody string) (map[string]any, error) {
	var bodyReader io.Reader
	if formBody != "" {
		bodyReader = strings.NewReader(formBody)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", DefaultUA)
	req.Header.Set("Referer", DefaultRef)
	if formBody != "" {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	resp, err := q.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("115 登录服务返回 HTTP %d", resp.StatusCode)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, fmt.Errorf("解析登录响应失败: %w", err)
	}
	return out, nil
}

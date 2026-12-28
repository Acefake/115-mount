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
	"time"
)

const (
	qrAPIOrigin       = "https://qrcodeapi.115.com"
	passportAPIOrigin = "https://passportapi.115.com"
)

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
	httpClient *http.Client
}

// NewQRClient 创建扫码登录客户端。
func NewQRClient() *QRClient {
	return &QRClient{httpClient: &http.Client{Timeout: 15 * time.Second}}
}

// Start 请求新的登录二维码。
func (q *QRClient) Start(ctx context.Context, app string) (QRTicket, error) {
	if app == "" {
		app = "qandroid"
	}
	raw, err := q.doJSON(ctx, http.MethodGet, qrAPIOrigin+"/api/1.0/web/1.0/token/", "")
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
		ImageURL: qrAPIOrigin + "/api/1.0/mac/1.0/qrcode?uid=" + url.QueryEscape(uid),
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
	raw, err := q.doJSON(ctx, http.MethodGet, qrAPIOrigin+"/get/status/?"+params.Encode(), "")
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
	app := ticket.App
	if app == "" {
		app = "qandroid"
	}
	form := url.Values{
		"app":     {app},
		"account": {ticket.UID},
	}.Encode()
	endpoint := fmt.Sprintf("%s/app/1.0/%s/1.0/login/qrcode/", passportAPIOrigin, url.PathEscape(app))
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

package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/Acefake/115-mount/internal/config"
	"github.com/Acefake/115-mount/internal/provider"
)

// WebhookResult 记录单次 Webhook 推送结果。
type WebhookResult struct {
	WebhookID string    `json:"webhook_id"`
	Name      string    `json:"name"`
	Sent      int       `json:"sent"`
	OK        bool      `json:"ok"`
	Error     string    `json:"error,omitempty"`
	At        time.Time `json:"at"`
}

// Notifier 监听远端目录变化并向影盒 / Emby / Jellyfin / 自定义 Webhook 推送增量更新。
type Notifier struct {
	api        provider.Provider
	httpClient *http.Client
	mu         sync.Mutex
	snapshots  map[string]map[string]int64 // webhookID -> relPath -> size
	results    map[string]WebhookResult
}

// NewNotifier 创建媒体库变更通知器。
func NewNotifier(api provider.Provider) *Notifier {
	return &Notifier{
		api:        api,
		httpClient: &http.Client{Timeout: 15 * time.Second},
		snapshots:  make(map[string]map[string]int64),
		results:    make(map[string]WebhookResult),
	}
}

// StartBackground 定期增量扫描已启用的 Webhook 目录并推送变更。
func (n *Notifier) StartBackground(ctx context.Context, getWebhooks func() []config.WebhookConfig, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, wh := range getWebhooks() {
					if !wh.Enabled || strings.TrimSpace(wh.URL) == "" {
						continue
					}
					_, _ = n.CheckAndNotify(ctx, wh, false)
				}
			}
		}
	}()
}

// Results 返回所有 Webhook 最近一次执行结果。
func (n *Notifier) Results() []WebhookResult {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]WebhookResult, 0, len(n.results))
	for _, r := range n.results {
		out = append(out, r)
	}
	return out
}

// CheckAndNotify 对比目录快照并推送变更；forceTest=true 时发送一条测试通知。
func (n *Notifier) CheckAndNotify(ctx context.Context, wh config.WebhookConfig, forceTest bool) (WebhookResult, error) {
	ctx = provider.WithPriority(ctx, provider.PriorityLow)
	var changed []string

	if forceTest {
		changed = []string{"/"}
	} else {
		cur := make(map[string]int64)
		if err := n.walkShallow(ctx, wh.RootCID, "", 0, 2, cur); err != nil {
			res := WebhookResult{WebhookID: wh.ID, Name: wh.Name, OK: false, Error: err.Error(), At: time.Now()}
			n.saveResult(res)
			return res, err
		}
		n.mu.Lock()
		prev, hasPrev := n.snapshots[wh.ID]
		n.snapshots[wh.ID] = cur
		n.mu.Unlock()
		if !hasPrev {
			// 首次建立基线，不刷屏推送全量历史文件。
			res := WebhookResult{WebhookID: wh.ID, Name: wh.Name, Sent: 0, OK: true, At: time.Now()}
			n.saveResult(res)
			return res, nil
		}
		for p, sz := range cur {
			if oldSz, ok := prev[p]; !ok || oldSz != sz {
				changed = append(changed, p)
			}
		}
		if len(changed) == 0 {
			res := WebhookResult{WebhookID: wh.ID, Name: wh.Name, Sent: 0, OK: true, At: time.Now()}
			n.saveResult(res)
			return res, nil
		}
	}

	if err := n.push(ctx, wh, changed); err != nil {
		res := WebhookResult{WebhookID: wh.ID, Name: wh.Name, Sent: len(changed), OK: false, Error: err.Error(), At: time.Now()}
		n.saveResult(res)
		return res, err
	}
	res := WebhookResult{WebhookID: wh.ID, Name: wh.Name, Sent: len(changed), OK: true, At: time.Now()}
	n.saveResult(res)
	return res, nil
}

func (n *Notifier) walkShallow(ctx context.Context, cid, prefix string, depth, maxDepth int, out map[string]int64) error {
	if depth > maxDepth {
		return nil
	}
	entries, err := n.api.ListDir(ctx, cid)
	if err != nil {
		return err
	}
	for _, e := range entries {
		rel := path.Join(prefix, e.Name)
		if !strings.HasPrefix(rel, "/") {
			rel = "/" + rel
		}
		if e.IsDir {
			if depth < maxDepth {
				_ = n.walkShallow(ctx, e.ID, rel, depth+1, maxDepth, out)
			}
		} else {
			out[rel] = e.Size
		}
	}
	return nil
}

func (n *Notifier) push(ctx context.Context, wh config.WebhookConfig, paths []string) error {
	base := strings.TrimRight(strings.TrimSpace(wh.URL), "/")
	var endpoint string
	var body any
	headers := map[string]string{"Content-Type": "application/json"}

	switch strings.ToLower(wh.Type) {
	case "yingbox":
		endpoint = base
		if !strings.HasSuffix(endpoint, "/api/library/notify") {
			endpoint += "/api/library/notify"
		}
		changes := make([]map[string]string, 0, len(paths))
		for _, p := range paths {
			changes = append(changes, map[string]string{"path": p, "action": "create"})
		}
		payload := map[string]any{"changes": changes}
		if wh.MountRoot != "" {
			payload["mountRoot"] = wh.MountRoot
		}
		body = payload
		if wh.Token != "" {
			headers["Authorization"] = "Bearer " + wh.Token
		}
	case "emby", "jellyfin":
		endpoint = base
		if !strings.HasSuffix(endpoint, "/Library/Media/Updated") {
			endpoint += "/Library/Media/Updated"
		}
		updates := make([]map[string]string, 0, len(paths))
		for _, p := range paths {
			full := p
			if wh.MountRoot != "" {
				full = strings.TrimRight(wh.MountRoot, `/\`) + p
			}
			updates = append(updates, map[string]string{"Path": full, "UpdateType": "Created"})
		}
		body = map[string]any{"Updates": updates}
		if wh.Token != "" {
			headers["X-Emby-Token"] = wh.Token
		}
	default:
		endpoint = base
		body = map[string]any{
			"source":    "115-mount",
			"mountRoot": wh.MountRoot,
			"changes":   paths,
			"timestamp": time.Now().UTC().Format(time.RFC3339),
		}
		if wh.Token != "" {
			headers["Authorization"] = "Bearer " + wh.Token
		}
	}

	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := n.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Webhook 返回 HTTP %d", resp.StatusCode)
	}
	return nil
}

func (n *Notifier) saveResult(res WebhookResult) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.results[res.WebhookID] = res
}

package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/config"
	"github.com/Acefake/115-mount/internal/mount"
	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/syncer"
	"github.com/Acefake/115-mount/internal/upload"
	"github.com/Acefake/115-mount/internal/vfs"
	"github.com/Acefake/115-mount/internal/webdav"
)

type blockUploadBackend struct{}

func (blockUploadBackend) UploadFile(ctx context.Context, _, _, _ string, _ func(pan115.UploadProgress)) (pan115.UploadResult, error) {
	<-ctx.Done()
	return pan115.UploadResult{}, ctx.Err()
}

func newTestAdmin(t *testing.T) (*Server, *config.Store, *upload.Queue) {
	t.Helper()
	store, err := config.Load(filepath.Join(t.TempDir(), "config.json"))
	if err != nil {
		t.Fatalf("config.Load failed: %v", err)
	}
	_ = store.Update(func(c *config.Config) {
		c.Mounts = []config.MountConfig{{
			ID:         "m1",
			Name:       "剪辑盘",
			RootCID:    "0",
			MountPoint: "X:",
			ReadOnly:   true,
		}}
	})
	raw := pan115.NewClient("", 0)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	chunks := vfs.NewChunkCache(cc, raw.StreamClient(), nil, 64<<10, 8<<20, 0)
	st := vfs.NewStagingStore(t.TempDir(), 10<<20)
	v := vfs.New(cc, "0", chunks, true)
	v.SetStaging(st)
	q := upload.NewQueueWithBackend(cc, blockUploadBackend{}, st, upload.Config{Concurrency: 1, Debounce: 0})
	t.Cleanup(q.Close)

	srv := New(Deps{
		Version:  "test",
		Store:    store,
		Pan:      cc,
		VFS:      v,
		DAV:      webdav.New(v, q, "/dav", "u", "p", true),
		Mounter:  mount.NewManager(v, q),
		Uploads:  q,
		Notifier: syncer.NewNotifier(cc),
		Strm:     syncer.NewStrmGenerator(cc, func() string { return "http://127.0.0.1:11580" }),
	})
	return srv, store, q
}

func TestAdmin_MountModeSwitchAndUploadControls(t *testing.T) {
	srv, store, q := newTestAdmin(t)
	h := srv.Handler()

	// 切换 m1 从只读 -> 可读写
	req := httptest.NewRequest(http.MethodPost, "/api/mounts/m1/mode", bytes.NewBufferString(`{"read_only":false}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("mode switch failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if store.Get().Mounts[0].ReadOnly {
		t.Fatalf("expected mount m1 switched to read_only=false")
	}

	// 入队一个阻塞上传 -> 取消 -> 清空已完成
	task := q.Enqueue("0", "clip.mov", filepath.Join(t.TempDir(), "none"), 10)
	req = httptest.NewRequest(http.MethodPost, "/api/uploads/"+task.ID+"/cancel", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("cancel failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/uploads/clear", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("clear failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
	var clearResp struct {
		Removed int `json:"removed"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &clearResp)
	if clearResp.Removed != 1 {
		t.Fatalf("expected 1 task cleared, got %d", clearResp.Removed)
	}
}

func TestAdmin_QuickMountFlow(t *testing.T) {
	srv, store, _ := newTestAdmin(t)
	h := srv.Handler()

	// 1. 未登录应拒绝一键挂载
	req := httptest.NewRequest(http.MethodPost, "/api/mount/quick", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 when logged out, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 2. 登录后清空挂载配置，且模拟缺少 WinFsp -> 应自动选空闲盘符、以可读写保存并返回 202
	_ = store.Update(func(c *config.Config) {
		c.Cookie = "UID=1; CID=2; SEID=3"
		c.Mounts = nil
	})
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })
	srv.detectDriverFn = func() mount.DriverInfo {
		return mount.DriverInfo{Platform: "windows", Installed: false, Name: "WinFsp", Hint: "missing"}
	}
	srv.canAutoInstallFn = func() bool { return true }
	srv.installer = mount.NewDriverInstallerWithFuncs(srv.detectDriverFn, func(_ context.Context, _ []string) error {
		<-block
		return context.Canceled
	})

	req = httptest.NewRequest(http.MethodPost, "/api/mount/quick", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 installing_driver, got %d body=%s", rec.Code, rec.Body.String())
	}
	var resp QuickMountResult
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.State != "installing_driver" || resp.MountPoint == "" || resp.Mount.ReadOnly {
		t.Fatalf("unexpected quick mount resp: %+v", resp)
	}
	if len(store.Get().Mounts) != 1 || store.Get().Mounts[0].ReadOnly || !store.Get().Mounts[0].AutoMount {
		t.Fatalf("expected saved rw auto-mount config, got %+v", store.Get().Mounts)
	}

	// 3. 再次点击应幂等返回 202 而不重复报错
	req = httptest.NewRequest(http.MethodPost, "/api/mount/quick", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected idempotent 202 on re-entry, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 4. 未挂载项调用 /open 应返回 400
	req = httptest.NewRequest(http.MethodPost, "/api/mounts/default/open", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 when opening unmounted entry, got %d", rec.Code)
	}

	// 5. 若安装等待期间退出登录，mountAfterDriverReady 应拒绝挂载
	_ = store.Update(func(c *config.Config) { c.Cookie = "" })
	if _, err := srv.mountAfterDriverReady("default", false); err == nil {
		t.Fatalf("expected mountAfterDriverReady to abort after logout")
	}
}

func TestAdmin_QRAppSwitchAndCookieExport(t *testing.T) {
	// 防止 config 与 pan115 的默认系统通道定义漂移。
	for _, goos := range []string{"windows", "darwin", "linux"} {
		if config.DefaultQRAppForOS(goos) != pan115.DefaultQRAppForOS(goos) {
			t.Fatalf("default QR app mismatch for %s: config=%q pan115=%q", goos, config.DefaultQRAppForOS(goos), pan115.DefaultQRAppForOS(goos))
		}
	}

	srv, store, _ := newTestAdmin(t)
	srv.qrStartFn = func(_ context.Context, app string) (pan115.QRTicket, error) {
		return pan115.QRTicket{UID: "u1", App: app, ImageURL: "https://example.invalid/qr"}, nil
	}
	h := srv.Handler()

	// 1. 显式传入无效通道应被拒绝 (400)
	req := httptest.NewRequest(http.MethodPost, "/api/login/qr/start", bytes.NewBufferString(`{"app":"bad_app"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid qr app, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 1b. 旧配置里若残留非法 qr_app，空请求体应自动回退到当前系统默认通道并修复配置
	_ = store.Update(func(c *config.Config) { c.QRApp = "legacy_invalid" })
	req = httptest.NewRequest(http.MethodPost, "/api/login/qr/start", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 fallback for invalid stored qr_app, got %d body=%s", rec.Code, rec.Body.String())
	}
	if got, want := store.Get().QRApp, pan115.DefaultQRAppForOS(runtime.GOOS); got != want {
		t.Fatalf("expected repaired qr_app=%q, got %q", want, got)
	}

	// 2. 有效通道应成功生成二维码并持久化到配置
	req = httptest.NewRequest(http.MethodPost, "/api/login/qr/start", bytes.NewBufferString(`{"app":"wechatmini"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid qr app, got %d body=%s", rec.Code, rec.Body.String())
	}
	if got := store.Get().QRApp; got != "wechatmini" {
		t.Fatalf("expected persisted qr_app=wechatmini, got %q", got)
	}

	// 2b. 上游生成失败时不应覆盖已持久化通道
	origStart := srv.qrStartFn
	srv.qrStartFn = func(_ context.Context, _ string) (pan115.QRTicket, error) {
		return pan115.QRTicket{}, errors.New("upstream down")
	}
	req = httptest.NewRequest(http.MethodPost, "/api/login/qr/start", bytes.NewBufferString(`{"app":"tv"}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on upstream failure, got %d", rec.Code)
	}
	if got := store.Get().QRApp; got != "wechatmini" {
		t.Fatalf("qr_app should remain wechatmini after failed start, got %q", got)
	}
	srv.qrStartFn = origStart

	// 3. 空请求体应向后兼容并沿用已保存通道；旧 uid 轮询应返回 expired 不干扰当前票据
	req = httptest.NewRequest(http.MethodPost, "/api/login/qr/start", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for empty qr start body, got %d body=%s", rec.Code, rec.Body.String())
	}
	var ticket pan115.QRTicket
	if err := json.Unmarshal(rec.Body.Bytes(), &ticket); err != nil || ticket.App != "wechatmini" {
		t.Fatalf("expected ticket app wechatmini, got %+v err=%v", ticket, err)
	}
	req = httptest.NewRequest(http.MethodGet, "/api/login/qr/poll?uid=stale_uid", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"expired"`)) {
		t.Fatalf("expected stale uid poll to return expired, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 4. 未登录时导出凭证应返回 400
	req = httptest.NewRequest(http.MethodPost, "/api/login/cookie/export", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 when exporting cookie while logged out, got %d", rec.Code)
	}

	// 5. 登录后：/api/status 不泄露原始 Cookie；跨站 Origin 导出被拒绝 (403)；同源导出成功且带 no-store
	const secretCookie = "UID=123_A1_1; CID=abc; SEID=xyz"
	_ = store.Update(func(c *config.Config) {
		c.Cookie = secretCookie
		c.SessionApp = "wechatmini"
	})
	req = httptest.NewRequest(http.MethodGet, "/api/status", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status failed: %d", rec.Code)
	}
	if bytes.Contains(rec.Body.Bytes(), []byte(secretCookie)) {
		t.Fatalf("/api/status must not leak raw cookie")
	}

	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:11580/api/login/cookie/export", nil)
	req.Header.Set("Origin", "https://evil.example")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-origin export, got %d body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:11580/api/login/cookie/export", nil)
	req.Header.Set("Origin", "http://127.0.0.1:11580")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("cookie export failed: %d body=%s", rec.Code, rec.Body.String())
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("expected Cache-Control: no-store, got %q", cc)
	}
	if pragma := rec.Header().Get("Pragma"); pragma != "no-cache" {
		t.Fatalf("expected Pragma: no-cache, got %q", pragma)
	}
	var exp struct {
		Cookie     string `json:"cookie"`
		SessionApp string `json:"session_app"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &exp); err != nil {
		t.Fatalf("decode export: %v", err)
	}
	if exp.Cookie != secretCookie || exp.SessionApp != "wechatmini" {
		t.Fatalf("unexpected export response: %+v", exp)
	}
}

func TestHandleStatusAndUploads_BoundedViewWithStats(t *testing.T) {
	srv, _, q := newTestAdmin(t)
	h := srv.Handler()

	// 入队 150 条任务（debounce 较大，保持 queued 状态），验证 /api/status 限制在 120 条且返回准确 upload_stats
	q.Configure(0, time.Hour)
	for i := 0; i < 150; i++ {
		q.EnqueueStaged(vfs.StagedEntry{
			ID:        "st-" + string(rune('a'+(i%26))) + "-" + time.Now().Format("150405") + "-" + string(rune('0'+(i/100))) + string(rune('0'+((i/10)%10))) + string(rune('0'+(i%10))),
			ParentCID: "0",
			Name:      "f.bin",
			Size:      10,
		}, true)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/status", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/status failed: %d", rec.Code)
	}
	var stResp struct {
		Uploads     []upload.Task     `json:"uploads"`
		UploadStats upload.QueueStats `json:"upload_stats"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &stResp); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if len(stResp.Uploads) != 120 {
		t.Fatalf("expected /api/status uploads capped at 120, got %d", len(stResp.Uploads))
	}
	if stResp.UploadStats.Total != 150 || stResp.UploadStats.Queued != 150 {
		t.Fatalf("unexpected upload_stats: %+v", stResp.UploadStats)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/uploads?limit=15", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/uploads?limit=15 failed: %d", rec.Code)
	}
	var upResp struct {
		Tasks []upload.Task     `json:"tasks"`
		Stats upload.QueueStats `json:"stats"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &upResp); err != nil {
		t.Fatalf("decode uploads: %v", err)
	}
	if len(upResp.Tasks) != 15 || upResp.Stats.Total != 150 {
		t.Fatalf("unexpected /api/uploads response: len=%d stats=%+v", len(upResp.Tasks), upResp.Stats)
	}
}

func TestHandleSettings_HotConcurrencyAndPurgeAfterUpload(t *testing.T) {
	srv, store, q := newTestAdmin(t)
	h := srv.Handler()
	st := srv.d.VFS.Staging()

	// 先在暂存盘放一个已同步 StagedClean 条目与一个 StagedDirty 条目
	cleanE, err := st.CreateOrReplace("0", "done.jpg", "r1", true)
	if err != nil {
		t.Fatalf("CreateOrReplace clean failed: %v", err)
	}
	cleanE, _ = st.RecordWrite(cleanE.ID, 128)
	cleanE, _ = st.CloseWriter(cleanE.ID)
	if !st.MarkClean(cleanE.ID, cleanE.Generation, "r1", "pc1") {
		t.Fatalf("MarkClean failed")
	}

	dirtyE, err := st.CreateOrReplace("0", "pending.jpg", "", true)
	if err != nil {
		t.Fatalf("CreateOrReplace dirty failed: %v", err)
	}
	dirtyE, _ = st.RecordWrite(dirtyE.ID, 64)
	_, _ = st.CloseWriter(dirtyE.ID)

	// POST /api/settings 热开启 staging_purge_after_upload 且将并发调整为 6（超上限测试用 12 -> clamp 8）
	req := httptest.NewRequest(http.MethodPost, "/api/settings", bytes.NewBufferString(`{"upload_concurrency":6,"staging_purge_after_upload":true}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/settings failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
	if q.Concurrency() != 6 {
		t.Fatalf("expected hot upload concurrency=6, got %d", q.Concurrency())
	}
	if !store.Get().StagingPurgeAfterUpload || store.Get().UploadConcurrency != 6 {
		t.Fatalf("persisted config mismatch: %+v", store.Get())
	}
	if _, ok := st.Lookup("0", "done.jpg"); ok {
		t.Fatalf("expected clean staging entry purged immediately when staging_purge_after_upload=true")
	}
	if _, ok := st.Lookup("0", "pending.jpg"); !ok {
		t.Fatalf("expected dirty staging entry preserved when purging clean entries")
	}

	// 验证 /api/status 返回 staging_purge_after_upload 与 upload_concurrency
	req = httptest.NewRequest(http.MethodGet, "/api/status", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/status failed: %d", rec.Code)
	}
	var stResp struct {
		Config struct {
			UploadConcurrency       int  `json:"upload_concurrency"`
			StagingPurgeAfterUpload bool `json:"staging_purge_after_upload"`
		} `json:"config"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &stResp); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if stResp.Config.UploadConcurrency != 6 || !stResp.Config.StagingPurgeAfterUpload {
		t.Fatalf("unexpected status config: %+v", stResp.Config)
	}

	// 测试超过上限 8 时自动夹紧
	req = httptest.NewRequest(http.MethodPost, "/api/settings", bytes.NewBufferString(`{"upload_concurrency":99}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/settings clamp failed: %d", rec.Code)
	}
	if q.Concurrency() != 8 || store.Get().UploadConcurrency != 8 {
		t.Fatalf("expected clamped concurrency=8, got live=%d cfg=%d", q.Concurrency(), store.Get().UploadConcurrency)
	}
}

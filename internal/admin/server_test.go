package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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

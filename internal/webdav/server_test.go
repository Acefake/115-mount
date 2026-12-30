package webdav

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/upload"
	"github.com/Acefake/115-mount/internal/vfs"
)

func TestWebDAVServer_PropfindRangeAndReadOnly(t *testing.T) {
	content := "hello 115 mount webdav streaming!"
	var srvURL string
	mock115 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 1,
				"data": []map[string]any{
					{
						"fid": "42",
						"n":   "demo.txt",
						"s":   len(content),
						"pc":  "pc42",
						"te":  1700000000,
					},
				},
			})
		case "/files/download":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    true,
				"file_url": srvURL + "/blob",
			})
		case "/files/add":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"cid":   "999",
			})
		case "/blob":
			var start, end int64
			_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
			if end >= int64(len(content)) {
				end = int64(len(content)) - 1
			}
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte(content[start : end+1]))
		}
	}))
	srvURL = mock115.URL
	defer mock115.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(mock115.URL)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	chunks := vfs.NewChunkCache(cc, raw.StreamClient(), nil, 64<<10, 8<<20, 0)
	v := vfs.New(cc, "0", chunks, true)
	dav := New(v, nil, "/dav", "admin", "secret", true)

	// 未带认证应返回 401
	req := httptest.NewRequest("PROPFIND", "/dav/", nil)
	rec := httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// PROPFIND 应返回 207 并包含 demo.txt
	req = httptest.NewRequest("PROPFIND", "/dav/", nil)
	req.SetBasicAuth("admin", "secret")
	req.Header.Set("Depth", "1")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "demo.txt") {
		t.Fatalf("PROPFIND response missing demo.txt: %s", rec.Body.String())
	}

	// GET Range 应返回 206
	req = httptest.NewRequest(http.MethodGet, "/dav/demo.txt", nil)
	req.SetBasicAuth("admin", "secret")
	req.Header.Set("Range", "bytes=6-8")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("expected 206, got %d", rec.Code)
	}
	if rec.Body.String() != "115" {
		t.Fatalf("expected '115', got %q", rec.Body.String())
	}

	// 只读模式下 MKCOL 应返回 405
	req = httptest.NewRequest("MKCOL", "/dav/newdir", nil)
	req.SetBasicAuth("admin", "secret")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on MKCOL in RO mode, got %d", rec.Code)
	}

	// 关闭只读锁后 MKCOL 应返回 201
	dav.SetReadOnly(false)
	req = httptest.NewRequest("MKCOL", "/dav/newdir", nil)
	req.SetBasicAuth("admin", "secret")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 on MKCOL in RW mode, got %d: %s", rec.Code, rec.Body.String())
	}
}

type noopUploadBackend struct{}

func (noopUploadBackend) UploadFile(context.Context, string, string, string, func(pan115.UploadProgress)) (pan115.UploadResult, error) {
	return pan115.UploadResult{FileID: "new-fid", PickCode: "new-pc"}, nil
}

func TestWebDAVServer_PutStagingImmediateReadAndPropfind(t *testing.T) {
	mock115 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/files" {
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true, "count": 0, "data": []any{}})
		}
	}))
	defer mock115.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(mock115.URL)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	st := vfs.NewStagingStore(t.TempDir(), 10<<20)
	v := vfs.New(cc, "0", nil, false)
	v.SetStaging(st)
	q := upload.NewQueueWithBackend(cc, noopUploadBackend{}, st, upload.Config{Concurrency: 1, Debounce: 5 * time.Second})
	defer q.Close()
	dav := New(v, q, "/dav", "admin", "secret", false)

	// PUT 写入应落入 StagingStore 并返回 201
	req := httptest.NewRequest(http.MethodPut, "/dav/draft.prproj", strings.NewReader("editing-v1"))
	req.SetBasicAuth("admin", "secret")
	rec := httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 on PUT, got %d: %s", rec.Code, rec.Body.String())
	}

	// 未上传完成前 PROPFIND 应立即看到 draft.prproj
	req = httptest.NewRequest("PROPFIND", "/dav/", nil)
	req.SetBasicAuth("admin", "secret")
	req.Header.Set("Depth", "1")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "draft.prproj") {
		t.Fatalf("PROPFIND should include staged draft.prproj: %s", rec.Body.String())
	}

	// GET 应立即直读本地暂存盘
	req = httptest.NewRequest(http.MethodGet, "/dav/draft.prproj", nil)
	req.SetBasicAuth("admin", "secret")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "editing-v1" {
		t.Fatalf("GET staged file mismatch: code=%d body=%q", rec.Code, rec.Body.String())
	}

	// 模拟 PUT 半途断连错误：现有 draft.prproj 完好内容不得被覆盖损坏
	req = httptest.NewRequest(http.MethodPut, "/dav/draft.prproj", errReader{})
	req.SetBasicAuth("admin", "secret")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code < 400 {
		t.Fatalf("expected error status on aborted PUT, got %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/dav/draft.prproj", nil)
	req.SetBasicAuth("admin", "secret")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "editing-v1" {
		t.Fatalf("aborted PUT must not corrupt existing file: code=%d body=%q", rec.Code, rec.Body.String())
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, context.Canceled }

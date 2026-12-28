package webdav

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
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

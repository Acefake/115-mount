package webdav

import (
	"context"
	"encoding/json"
	"encoding/xml"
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

	// 只读模式下 MKCOL / LOCK / PROPPATCH / UNLOCK 均应返回 405 且通告 DAV: 1
	for _, method := range []string{"MKCOL", "LOCK", "PROPPATCH", "UNLOCK"} {
		req = httptest.NewRequest(method, "/dav/newdir", nil)
		req.SetBasicAuth("admin", "secret")
		rec = httptest.NewRecorder()
		dav.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 405 on %s in RO mode, got %d", method, rec.Code)
		}
		if got := rec.Header().Get("DAV"); got != "1" {
			t.Fatalf("expected DAV: 1 in RO mode, got %q", got)
		}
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

	// Windows MiniRedir 所需的 LOCK / PROPPATCH / UNLOCK（含 & 字符文件名必须输出合法 XML）
	req = httptest.NewRequest("LOCK", "/dav/Tom%20&%20Jerry.mp4", nil)
	req.SetBasicAuth("admin", "secret")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Lock-Token") == "" {
		t.Fatalf("expected 200 with Lock-Token, got %d token=%q", rec.Code, rec.Header().Get("Lock-Token"))
	}

	req = httptest.NewRequest("PROPPATCH", "/dav/Tom%20&%20Jerry.mp4", nil)
	req.SetBasicAuth("admin", "secret")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207 on PROPPATCH, got %d", rec.Code)
	}
	var parsed struct {
		Responses []struct {
			Href string `xml:"href"`
		} `xml:"response"`
	}
	if err := xml.Unmarshal(rec.Body.Bytes(), &parsed); err != nil {
		t.Fatalf("PROPPATCH returned invalid XML for filename with &: %v\nbody=%s", err, rec.Body.String())
	}
	if len(parsed.Responses) != 1 || parsed.Responses[0].Href != "/dav/Tom%20&%20Jerry.mp4" {
		t.Fatalf("unexpected PROPPATCH parsed href: %+v", parsed)
	}

	req = httptest.NewRequest("UNLOCK", "/dav/Tom%20&%20Jerry.mp4", nil)
	req.SetBasicAuth("admin", "secret")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204 on UNLOCK, got %d", rec.Code)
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

func TestWebDAVServer_OSProbeShortCircuitAndZeroByteAndAuth503(t *testing.T) {
	apiCalls := 0
	mock115 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiCalls++
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state": false,
			"errNo": 990001,
			"error": "登录超时，请重新登录。",
		})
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
	dav := New(v, q, "/dav", "", "", false)

	// OS 虚拟探测文件必须直接 404 且 0 次穿透到 115 接口
	for _, p := range []string{"/dav/Desktop.ini", "/dav/AutoRun.inf", "/dav/Thumbs.db", "/dav/.DS_Store", "/dav/._sample.txt"} {
		req := httptest.NewRequest("PROPFIND", p, nil)
		rec := httptest.NewRecorder()
		dav.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404 for OS probe %s, got %d", p, rec.Code)
		}
	}
	// OS 虚拟探测文件 PUT/DELETE/MKCOL 也必须直接短路，绝不落盘、入队或穿透 115
	for _, p := range []string{"/dav/._apple.jpg", "/dav/.DS_Store"} {
		req := httptest.NewRequest(http.MethodPut, p, strings.NewReader("meta"))
		rec := httptest.NewRecorder()
		dav.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("expected 201 sink for OS probe PUT %s, got %d", p, rec.Code)
		}
		req = httptest.NewRequest(http.MethodDelete, p, nil)
		rec = httptest.NewRecorder()
		dav.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("expected 204 sink for OS probe DELETE %s, got %d", p, rec.Code)
		}
	}
	reqMk := httptest.NewRequest("MKCOL", "/dav/.Trashes", nil)
	recMk := httptest.NewRecorder()
	dav.ServeHTTP(recMk, reqMk)
	if recMk.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for OS probe MKCOL /.Trashes, got %d", recMk.Code)
	}
	// MOVE 探测组合：probe->probe 204，probe->real 404，real->probe 403
	reqMv := httptest.NewRequest("MOVE", "/dav/._tmp", nil)
	reqMv.Header.Set("Destination", "http://example.com/dav/._final")
	recMv := httptest.NewRecorder()
	dav.ServeHTTP(recMv, reqMv)
	if recMv.Code != http.StatusNoContent {
		t.Fatalf("expected 204 for MOVE probe->probe, got %d", recMv.Code)
	}
	reqMv = httptest.NewRequest("MOVE", "/dav/._tmp", nil)
	reqMv.Header.Set("Destination", "http://example.com/dav/real.txt")
	recMv = httptest.NewRecorder()
	dav.ServeHTTP(recMv, reqMv)
	if recMv.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for MOVE probe->real, got %d", recMv.Code)
	}
	reqMv = httptest.NewRequest("MOVE", "/dav/real.txt", nil)
	reqMv.Header.Set("Destination", "http://example.com/dav/._evil")
	recMv = httptest.NewRecorder()
	dav.ServeHTTP(recMv, reqMv)
	if recMv.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for MOVE real->probe, got %d", recMv.Code)
	}
	if s := st.Stats(); s.Entries != 0 {
		t.Fatalf("OS probe PUT must not touch StagingStore, got %+v", s)
	}
	if qs := q.Stats(); qs.Total != 0 {
		t.Fatalf("OS probe PUT must not enqueue upload, got %+v", qs)
	}
	if apiCalls != 0 {
		t.Fatalf("expected 0 upstream 115 calls for OS probes, got %d", apiCalls)
	}

	// 115 上游会话过期时返回 503（而非触发 WebDAV 客户端密码弹窗的 401）
	req := httptest.NewRequest("PROPFIND", "/dav/", nil)
	req.Header.Set("Depth", "1")
	rec := httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when upstream 115 auth expired, got %d", rec.Code)
	}

	// 0 字节文件 PUT 后 PROPFIND 应显式输出 <D:getcontentlength>0</D:getcontentlength>
	req = httptest.NewRequest(http.MethodPut, "/dav/empty.txt", strings.NewReader(""))
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 for 0-byte PUT, got %d", rec.Code)
	}
	req = httptest.NewRequest("PROPFIND", "/dav/empty.txt", nil)
	req.Header.Set("Depth", "0")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207 for 0-byte PROPFIND, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "<D:getcontentlength>0</D:getcontentlength>") {
		t.Fatalf("expected explicit 0 getcontentlength in PROPFIND: %s", rec.Body.String())
	}
}

func TestWebDAVServer_GetReturnsErrorInsteadOfEmpty206WhenCDN403(t *testing.T) {
	var srvURL string
	mock115 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 1,
				"data": []map[string]any{
					{"fid": "77", "n": "clip.mp4", "s": 1024, "pc": "pc77", "te": 1700000000},
				},
			})
		case "/files/download":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    true,
				"file_url": srvURL + "/cdn-403",
			})
		case "/cdn-403":
			http.Error(w, `{"message":"no cookie","status":403}`, http.StatusForbidden)
		}
	}))
	srvURL = mock115.URL
	defer mock115.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(mock115.URL)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	chunks := vfs.NewChunkCache(cc, raw.StreamClient(), nil, 64<<10, 8<<20, 0)
	v := vfs.New(cc, "0", chunks, true)
	dav := New(v, nil, "/dav", "", "", true)

	req := httptest.NewRequest(http.MethodGet, "/dav/clip.mp4", nil)
	req.Header.Set("Range", "bytes=0-63")
	rec := httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 when upstream CDN fails with 403, got %d (body=%q)", rec.Code, rec.Body.String())
	}

	// 越界 Range 应跳过预检并由 ServeContent 返回 416
	req = httptest.NewRequest(http.MethodGet, "/dav/clip.mp4", nil)
	req.Header.Set("Range", "bytes=2048-4096")
	rec = httptest.NewRecorder()
	dav.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("expected 416 for unsatisfiable range, got %d", rec.Code)
	}

	// 覆盖 parseRangeProbeOffset 边界用例
	cases := []struct {
		hdr    string
		size   int64
		want   int64
		wantOK bool
	}{
		{"", 1000, 0, true},
		{"bytes=100-200", 1000, 100, true},
		{"bytes=500-", 1000, 500, true},
		{"bytes=-64", 1000, 936, true},
		{"bytes=-2000", 1000, 0, true},
		{"bytes=1000-1024", 1000, 0, false},
		{"bytes=200-100", 1000, 0, false},
		{"bytes=abc-def", 1000, 0, false},
	}
	for _, tc := range cases {
		got, ok := parseRangeProbeOffset(tc.hdr, tc.size)
		if got != tc.want || ok != tc.wantOK {
			t.Fatalf("parseRangeProbeOffset(%q, %d) = (%d, %v), want (%d, %v)", tc.hdr, tc.size, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestWebDAV_AppendHTTPTimeMatchesStdlib(t *testing.T) {
	tzPos := time.FixedZone("UTC+8", 8*3600)
	tzNeg := time.FixedZone("UTC-7", -7*3600)
	samples := []time.Time{
		time.Unix(0, 0),
		time.Date(2024, time.February, 29, 23, 59, 59, 0, time.UTC),
		time.Date(2023, time.January, 1, 0, 0, 0, 0, tzPos),
		time.Date(2025, time.December, 31, 9, 5, 4, 0, tzNeg),
	}
	// 覆盖全部 12 个月与 7 个星期以及单位数日期/时间
	for m := time.January; m <= time.December; m++ {
		samples = append(samples, time.Date(2026, m, int(m), int(m)-1, int(m)*2, int(m)*3, 0, time.UTC))
	}
	for d := 1; d <= 7; d++ {
		samples = append(samples, time.Date(2026, time.June, d, 7, 8, 9, 0, time.UTC))
	}
	for _, ts := range samples {
		got := string(appendHTTPTime(nil, ts))
		want := ts.UTC().Format(http.TimeFormat)
		if got != want {
			t.Fatalf("appendHTTPTime(%v) = %q, want %q", ts, got, want)
		}
	}
}

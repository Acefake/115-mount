package pan115

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCachedClient_SingleflightAndSWR(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		time.Sleep(40 * time.Millisecond)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state": true,
			"count": 1,
			"data": []map[string]any{
				{
					"fid": "100",
					"n":   "movie.mkv",
					"s":   1024,
					"pc":  "pick123",
					"te":  int64(1700000000) + int64(n),
				},
			},
		})
	}))
	defer srv.Close()

	raw := NewClient("UID=1; CID=2", 0)
	raw.SetBaseURL(srv.URL)
	cc := NewCachedClient(raw, 80*time.Millisecond, time.Hour)

	// 10 个并发请求应合并成 1 次回源。
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			entries, err := cc.ListDir(context.Background(), "0")
			if err != nil {
				t.Errorf("ListDir failed: %v", err)
			}
			if len(entries) != 1 || entries[0].Name != "movie.mkv" {
				t.Errorf("unexpected entries: %+v", entries)
			}
		}()
	}
	wg.Wait()

	if got := hits.Load(); got != 1 {
		t.Fatalf("expected 1 upstream call due to singleflight, got %d", got)
	}

	// 等待 freshTTL 过期，但仍在 staleTTL 内：应立即返回旧缓存并后台异步刷新。
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	if _, err := cc.ListDir(context.Background(), "0"); err != nil {
		t.Fatalf("SWR ListDir failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 20*time.Millisecond {
		t.Fatalf("expected SWR to return immediately, took %v", elapsed)
	}

	time.Sleep(100 * time.Millisecond)
	if got := hits.Load(); got != 2 {
		t.Fatalf("expected async SWR refresh to trigger 2nd call, got %d", got)
	}
}

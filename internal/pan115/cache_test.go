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

func TestClient_ListDirFallsBackOnWAF405AndDetectsAuthExpired(t *testing.T) {
	var primaryHits atomic.Int32
	var fallbackHits atomic.Int32

	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits.Add(1)
		http.Error(w, "aliyun waf blocked", http.StatusMethodNotAllowed)
	}))
	defer primary.Close()

	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := fallbackHits.Add(1)
		if r.URL.Path != "/natsort/files.php" {
			http.NotFound(w, r)
			return
		}
		if n == 3 {
			// 模拟 aps.115.com 会话过期（无 errno 字段，仅 error: "请先登录"）
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": false,
				"error": "请先登录",
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state": true,
			"count": 1,
			"data": []map[string]any{
				{"fid": "10", "n": "fallback.mkv", "s": 2048, "pc": "pc10", "te": 1700000000},
			},
		})
	}))
	defer fallback.Close()

	c := NewClient("UID=1; CID=2", 0)
	c.SetBaseURL(primary.URL)
	c.SetListFallbackURL(fallback.URL)

	// 首次请求命中主站 405 后自动回退到 /natsort/files.php
	entries, err := c.ListDir(context.Background(), "0")
	if err != nil {
		t.Fatalf("expected fallback ListDir to succeed, got %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "fallback.mkv" {
		t.Fatalf("unexpected fallback entries: %+v", entries)
	}
	if primaryHits.Load() != 1 || fallbackHits.Load() != 1 {
		t.Fatalf("expected primary=1 fallback=1, got primary=%d fallback=%d", primaryHits.Load(), fallbackHits.Load())
	}

	// 第二次请求应直接走备用节点，不再撞主站 405
	if _, err := c.ListDir(context.Background(), "0"); err != nil {
		t.Fatalf("second ListDir failed: %v", err)
	}
	if primaryHits.Load() != 1 || fallbackHits.Load() != 2 {
		t.Fatalf("expected sticky fallback primary=1 fallback=2, got primary=%d fallback=%d", primaryHits.Load(), fallbackHits.Load())
	}

	// 第三次模拟 "请先登录" 应识别为 ErrAuthRequired 并置 AuthExpired=true
	_, err = c.ListDir(context.Background(), "0")
	if err != ErrAuthRequired {
		t.Fatalf("expected ErrAuthRequired, got %v", err)
	}
	if !c.AuthExpired() {
		t.Fatalf("expected AuthExpired=true after 请先登录")
	}

	// 重新设置 Cookie 应清除过期标记
	c.SetCookie("UID=1; CID=3")
	if c.AuthExpired() {
		t.Fatalf("expected AuthExpired=false after SetCookie")
	}
}

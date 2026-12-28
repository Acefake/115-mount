package vfs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
)

func TestChunkCache_ReadAtAndExpiredURLRetry(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789ABCDEF"), 16*1024) // 256 KB
	var dlCalls atomic.Int32
	var expiredCalls atomic.Int32

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files/download":
			n := dlCalls.Add(1)
			token := "old"
			if n >= 2 {
				token = "new"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    true,
				"file_url": fmt.Sprintf("%s/blob/%s", srvURL, token),
			})
		case "/blob/old":
			expiredCalls.Add(1)
			http.Error(w, "expired", http.StatusForbidden)
		case "/blob/new":
			var start, end int64
			_, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
			if err != nil {
				http.Error(w, "bad range", http.StatusBadRequest)
				return
			}
			if end >= int64(len(payload)) {
				end = int64(len(payload)) - 1
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[start : end+1])
		default:
			http.NotFound(w, r)
		}
	}))
	srvURL = srv.URL
	defer srv.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(srv.URL)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	disk := NewDiskCache(t.TempDir(), 4<<20)
	cache := NewChunkCache(cc, raw.StreamClient(), disk, 64<<10, 8<<20, 0)

	buf := make([]byte, 80<<10) // 跨 64KB 分片边界
	n, err := cache.ReadAt(context.Background(), "pc1", int64(len(payload)), buf, 32<<10)
	if err != nil {
		t.Fatalf("ReadAt failed: %v", err)
	}
	if n != len(buf) {
		t.Fatalf("expected %d bytes, got %d", len(buf), n)
	}
	if !bytes.Equal(buf, payload[32<<10:(32<<10)+(80<<10)]) {
		t.Fatalf("read payload mismatch")
	}
	if expiredCalls.Load() != 1 || dlCalls.Load() != 2 {
		t.Fatalf("expected 1 expired retry and 2 downloadUrl calls, got expired=%d dl=%d", expiredCalls.Load(), dlCalls.Load())
	}

	// 再次读取同一范围应命中 L1 缓存。
	before := cache.Stats().Hits
	if _, err := cache.ReadAt(context.Background(), "pc1", int64(len(payload)), buf[:1024], 32<<10); err != nil {
		t.Fatalf("cached ReadAt failed: %v", err)
	}
	if cache.Stats().Hits <= before {
		t.Fatalf("expected L1 cache hit count to increase")
	}
}

func TestDiskCache_PinnedEvictionOrder(t *testing.T) {
	dir := t.TempDir()
	// 上限 200 字节，放入 100B 头块(pin) + 100B 中间块(非pin) + 100B 中间块(非pin)
	dc := NewDiskCache(dir, 200)
	head := bytes.Repeat([]byte("H"), 100)
	mid1 := bytes.Repeat([]byte("A"), 100)
	mid2 := bytes.Repeat([]byte("B"), 100)

	dc.Put("pc1", 0, head, true)
	time.Sleep(15 * time.Millisecond)
	dc.Put("pc1", 1, mid1, false)
	time.Sleep(15 * time.Millisecond)
	dc.Put("pc1", 2, mid2, false)

	// 等待异步淘汰完成
	time.Sleep(100 * time.Millisecond)

	if got, ok := dc.Get("pc1", 0, true); !ok || !bytes.Equal(got, head) {
		t.Fatalf("expected pinned head chunk to survive eviction")
	}
}

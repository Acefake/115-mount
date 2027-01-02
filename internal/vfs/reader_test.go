package vfs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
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
			if r.Header.Get("Cookie") == "" {
				http.Error(w, "no cookie", http.StatusForbidden)
				return
			}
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
	defer cc.Close()
	disk := NewDiskCache(t.TempDir(), 4<<20)
	cache := NewChunkCache(cc, raw.StreamClient(), disk, 64<<10, 8<<20, 0)
	defer cache.Close()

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

func TestChunkCache_RejectsRange200AndTruncatedBodyAndRetries5xx(t *testing.T) {
	payload := bytes.Repeat([]byte("ABCDEFGH"), 16*1024) // 128 KB
	var mode atomic.Int32                                // 1=HTTP200 on offset>0, 2=truncated 206, 3=503 twice then ok
	var blobHits atomic.Int32

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files/download":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    true,
				"file_url": srvURL + "/blob",
			})
		case "/blob":
			h := blobHits.Add(1)
			switch mode.Load() {
			case 1:
				// 模拟 CDN 忽略 Range 返回 HTTP 200 从 0 开始的数据
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload[:64<<10])
			case 2:
				// 模拟中途断流截断：声明 64KB 但只返回 100 字节
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", 64<<10, (128<<10)-1, len(payload)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[64<<10 : (64<<10)+100])
			case 3:
				if h <= 2 {
					http.Error(w, "busy", http.StatusServiceUnavailable)
					return
				}
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", 64<<10, (128<<10)-1, len(payload)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[64<<10:])
			}
		default:
			http.NotFound(w, r)
		}
	}))
	srvURL = srv.URL
	defer srv.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(srv.URL)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()
	disk := NewDiskCache(t.TempDir(), 4<<20)
	cache := NewChunkCache(cc, raw.StreamClient(), disk, 64<<10, 8<<20, 0)
	defer cache.Close()

	buf := make([]byte, 4096)

	// 1. start > 0 收到 HTTP 200 必须报错，绝不把 offset 0 数据当作 offset 64KB 缓存
	mode.Store(1)
	if _, err := cache.ReadAt(context.Background(), "pc200", int64(len(payload)), buf, 64<<10); err == nil {
		t.Fatalf("expected error when CDN ignores Range with HTTP 200 on offset > 0")
	}
	if cache.Stats().Chunks != 0 {
		t.Fatalf("corrupted HTTP 200 chunk must not be cached in L1")
	}

	// 2. 截断响应必须报错，绝不把不完整分片写入 L1/L2
	mode.Store(2)
	if _, err := cache.ReadAt(context.Background(), "pctrunc", int64(len(payload)), buf, 64<<10); err == nil {
		t.Fatalf("expected error on truncated chunk response")
	}
	if cache.Stats().Chunks != 0 {
		t.Fatalf("truncated chunk must not be cached in L1")
	}

	// 3. 瞬态 503 应自动重试并在第 3 次成功
	mode.Store(3)
	blobHits.Store(0)
	n, err := cache.ReadAt(context.Background(), "pc503", int64(len(payload)), buf, 64<<10)
	if err != nil || n != len(buf) {
		t.Fatalf("expected retry to recover from 503, got n=%d err=%v", n, err)
	}
	if !bytes.Equal(buf, payload[64<<10:(64<<10)+4096]) {
		t.Fatalf("recovered payload mismatch")
	}
	if blobHits.Load() != 3 {
		t.Fatalf("expected 3 attempts (2 x 503 + 1 ok), got %d", blobHits.Load())
	}
}

func TestDiskCache_PinnedEvictionOrderAndChunkSizeIsolation(t *testing.T) {
	dir := t.TempDir()
	// 上限 200 字节，放入 100B 头块(pin) + 100B 中间块(非pin) + 100B 中间块(非pin)
	dc := NewDiskCache(dir, 200)
	defer dc.Close()
	head := bytes.Repeat([]byte("H"), 100)
	mid1 := bytes.Repeat([]byte("A"), 100)
	mid2 := bytes.Repeat([]byte("B"), 100)

	dc.Put("pc1", 64<<10, 0, head, true)
	time.Sleep(15 * time.Millisecond)
	dc.Put("pc1", 64<<10, 1, mid1, false)
	time.Sleep(15 * time.Millisecond)
	dc.Put("pc1", 64<<10, 2, mid2, false)

	// 等待异步淘汰完成
	time.Sleep(100 * time.Millisecond)

	if got, ok := dc.Get("pc1", 64<<10, 0, true); !ok || !bytes.Equal(got, head) {
		t.Fatalf("expected pinned head chunk to survive eviction")
	}
	// 不同 chunkSize 必须隔离，避免用户调整分片大小后读到错位旧分片。
	if _, ok := dc.Get("pc1", 128<<10, 0, true); ok {
		t.Fatalf("expected different chunkSize to miss L2 cache")
	}

	// 并发 PutAsync 不得因临时文件冲突或关闭竞态 panic。
	dc2 := NewDiskCache(t.TempDir(), 4<<20)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			dc2.PutAsync("pc-conc", 64<<10, int64(idx%4), bytes.Repeat([]byte("X"), 512), idx%4 == 0)
		}(i)
	}
	wg.Wait()
	dc2.Close()
}

func TestChunkCache_Retries115CDNPMT403(t *testing.T) {
	payload := bytes.Repeat([]byte("P115CDNT"), 16*1024) // 128 KB
	var dlCalls atomic.Int32
	var blobCalls atomic.Int32

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files/download":
			dlCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    true,
				"file_url": srvURL + "/blob",
			})
		case "/blob":
			n := blobCalls.Add(1)
			if n <= 2 {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"status":403,"message":"115 pmt 3-2"}`))
				return
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", (64<<10)-1, len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[:64<<10])
		default:
			http.NotFound(w, r)
		}
	}))
	srvURL = srv.URL
	defer srv.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(srv.URL)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()
	cache := NewChunkCache(cc, raw.StreamClient(), NewDiskCache(t.TempDir(), 4<<20), 64<<10, 8<<20, 0)
	defer cache.Close()

	buf := make([]byte, 4096)
	n, err := cache.ReadAt(context.Background(), "pc-pmt", int64(len(payload)), buf, 0)
	if err != nil || n != len(buf) {
		t.Fatalf("expected 115 pmt 403 retry to recover, got n=%d err=%v", n, err)
	}
	if !bytes.Equal(buf, payload[:4096]) {
		t.Fatalf("payload mismatch after pmt retry")
	}
	if blobCalls.Load() != 3 {
		t.Fatalf("expected 3 blob attempts (2x pmt 403 + 1 ok), got %d", blobCalls.Load())
	}
}

func TestChunkCache_ProgressiveTTFRAndMidStreamResume(t *testing.T) {
	const fileSize = 512 << 10
	const step = 64 << 10
	payload := make([]byte, fileSize)
	for i := range payload {
		payload[i] = byte((i*31 + 7) & 0xff)
	}

	releaseTail := make(chan struct{})
	var blobCalls atomic.Int32
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files/download":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    true,
				"file_url": srvURL + "/blob",
			})
		case "/blob":
			n := blobCalls.Add(1)
			var start, end int64
			_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
			if end >= fileSize {
				end = fileSize - 1
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, fileSize))
			w.WriteHeader(http.StatusPartialContent)
			flusher, _ := w.(http.Flusher)
			if n == 1 {
				_, _ = w.Write(payload[start : start+step])
				if flusher != nil {
					flusher.Flush()
				}
				<-releaseTail
				_, _ = w.Write(payload[start+step : start+2*step])
				if flusher != nil {
					flusher.Flush()
				}
				if hj, ok := w.(http.Hijacker); ok {
					if conn, _, err := hj.Hijack(); err == nil {
						_ = conn.Close()
						return
					}
				}
				return
			}
			if start != 2*step {
				t.Errorf("expected mid-stream resume from %d, got %d", 2*step, start)
			}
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
	defer cc.Close()
	disk := NewDiskCache(t.TempDir(), 4<<20)
	cache := NewChunkCache(cc, raw.StreamClient(), disk, fileSize, 8<<20, 0)
	defer cache.Close()

	first := make([]byte, step)
	n, err := cache.ReadAt(context.Background(), "pc-stream", fileSize, first, 0)
	if err != nil || n != step || !bytes.Equal(first, payload[:step]) {
		close(releaseTail)
		t.Fatalf("progressive first-packet read failed: n=%d err=%v", n, err)
	}
	close(releaseTail)

	rest := make([]byte, fileSize-step)
	n, err = cache.ReadAt(context.Background(), "pc-stream", fileSize, rest, step)
	if err != nil || n != len(rest) || !bytes.Equal(rest, payload[step:]) {
		t.Fatalf("mid-stream resumed read failed: n=%d err=%v", n, err)
	}
	if blobCalls.Load() != 2 {
		t.Fatalf("expected 1 initial + 1 resume HTTP request, got %d", blobCalls.Load())
	}
	if cache.Stats().Chunks != 1 {
		t.Fatalf("expected completed resumed chunk cached in L1")
	}
}

func TestChunkCache_TruncatedResumeRejected(t *testing.T) {
	const fileSize = 256 << 10
	const step = 64 << 10
	payload := bytes.Repeat([]byte("Z"), fileSize)
	var blobCalls atomic.Int32
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files/download":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    true,
				"file_url": srvURL + "/blob",
			})
		case "/blob":
			n := blobCalls.Add(1)
			if n == 1 {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", fileSize-1, fileSize))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[:step])
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		}
	}))
	srvURL = srv.URL
	defer srv.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(srv.URL)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()
	disk := NewDiskCache(t.TempDir(), 4<<20)
	cache := NewChunkCache(cc, raw.StreamClient(), disk, fileSize, 8<<20, 0)
	defer cache.Close()

	buf := make([]byte, 128<<10)
	if _, err := cache.ReadAt(context.Background(), "pc-bad-resume", fileSize, buf, 0); err == nil {
		t.Fatalf("expected error on misaligned 200 resume response")
	}
	if cache.Stats().Chunks != 0 {
		t.Fatalf("corrupted partial chunk must not enter L1")
	}
}

func TestChunkCache_HighConcurrencyRaceAndChunkPool(t *testing.T) {
	const fileSize = 512 << 10
	const chunkSize = 64 << 10
	payload := make([]byte, fileSize)
	for i := range payload {
		payload[i] = byte(i * 13)
	}
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/files/download" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    true,
				"file_url": srvURL + "/blob",
			})
			return
		}
		var start, end int64
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		if end >= fileSize {
			end = fileSize - 1
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, fileSize))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	srvURL = srv.URL
	defer srv.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(srv.URL)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()
	disk := NewDiskCache(t.TempDir(), 256<<10)
	cache := NewChunkCache(cc, raw.StreamClient(), disk, chunkSize, 8<<20, 2)
	defer cache.Close()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 32<<10)
			for i := 0; i < 40; i++ {
				pc := fmt.Sprintf("pc-conc-%d", (id+i)%4)
				off := int64(((i * 32) % (fileSize / 1024)) << 10)
				n, err := cache.ReadAt(context.Background(), pc, fileSize, buf, off)
				if err != nil {
					t.Errorf("ReadAt failed: %v", err)
					return
				}
				if !bytes.Equal(buf[:n], payload[off:off+int64(n)]) {
					t.Errorf("data corruption at %s off=%d", pc, off)
					return
				}
				if i%10 == 0 {
					_ = cache.Stats()
				}
			}
		}(g)
	}
	wg.Wait()
}


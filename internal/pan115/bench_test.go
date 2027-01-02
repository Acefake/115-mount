package pan115

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func BenchmarkCachedClient_LookupEntry_10kDir(b *testing.B) {
	const dirSize = 10000
	items := make([]map[string]any, dirSize)
	for i := 0; i < dirSize; i++ {
		items[i] = map[string]any{
			"fid": fmt.Sprintf("%d", 100000+i),
			"n":   fmt.Sprintf("movie_%05d.mkv", i),
			"s":   4 << 30,
			"pc":  fmt.Sprintf("pc%05d", i),
			"te":  "1700000000",
		}
	}
	payload, _ := json.Marshal(map[string]any{
		"state": true,
		"count": dirSize,
		"data":  items,
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	raw := NewClient("UID=1;CID=2;SEID=3", 0)
	raw.SetBaseURL(srv.URL)
	cc := NewCachedClient(raw, 5*time.Minute, time.Hour)
	defer cc.Close()

	ctx := context.Background()
	if _, err := cc.ListDir(ctx, "0"); err != nil {
		b.Fatalf("warmup ListDir failed: %v", err)
	}

	names := make([]string, dirSize)
	for i := 0; i < dirSize; i++ {
		names[i] = fmt.Sprintf("movie_%05d.mkv", i)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			name := names[i%dirSize]
			if _, ok, err := cc.LookupEntry(ctx, "0", name); err != nil || !ok {
				b.Fatalf("LookupEntry(%s) failed: ok=%v err=%v", name, ok, err)
			}
			i++
		}
	})
}

func BenchmarkParseDirEntries_10k(b *testing.B) {
	const dirSize = 10000
	items := make([]map[string]any, dirSize)
	for i := 0; i < dirSize; i++ {
		items[i] = map[string]any{
			"fid": fmt.Sprintf("%d", 100000+i),
			"n":   fmt.Sprintf("movie_%05d.mkv", i),
			"s":   4 << 30,
			"pc":  fmt.Sprintf("pc%05d", i),
			"te":  "1700000000",
		}
	}
	payload, _ := json.Marshal(map[string]any{
		"state": true,
		"count": dirSize,
		"data":  items,
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	raw := NewClient("UID=1;CID=2;SEID=3", 0)
	raw.SetBaseURL(srv.URL)
	ctx := context.Background()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		es, err := raw.ListDir(ctx, "0")
		if err != nil || len(es) != dirSize {
			b.Fatalf("ListDir failed: len=%d err=%v", len(es), err)
		}
	}
}

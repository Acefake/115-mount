package vfs

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
)

func BenchmarkChunkCache_ReadAtHot64KB(b *testing.B) {
	const fileSize = 16 << 20
	data := make([]byte, fileSize)
	for i := range data {
		data[i] = byte(i)
	}
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/files/download" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    true,
				"file_url": fmt.Sprintf("%s/blob", srvURL),
			})
			return
		}
		rng := strings.TrimPrefix(r.Header.Get("Range"), "bytes=")
		parts := strings.Split(rng, "-")
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if end >= fileSize {
			end = fileSize - 1
		}
		w.Header().Set("Content-Range", "bytes "+strconv.FormatInt(start, 10)+"-"+strconv.FormatInt(end, 10)+"/"+strconv.FormatInt(fileSize, 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[start : end+1])
	}))
	srvURL = srv.URL
	defer srv.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(srv.URL)
	p := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	defer p.Close()
	cc := NewChunkCache(p, srv.Client(), nil, 4<<20, 64<<20, 2)
	defer cc.Close()

	ctx := context.Background()
	buf := make([]byte, 64<<10)
	// 预热首 4MB 分片
	if _, err := cc.ReadAt(ctx, "pc_bench", fileSize, buf, 0); err != nil {
		b.Fatalf("warmup failed: %v", err)
	}

	b.SetBytes(int64(len(buf)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		off := int64((i * (64 << 10)) % (4 << 20))
		if _, err := cc.ReadAt(ctx, "pc_bench", fileSize, buf, off); err != nil {
			b.Fatalf("ReadAt failed: %v", err)
		}
	}
}

func BenchmarkDiskCache_GetHit(b *testing.B) {
	dc := NewDiskCache(b.TempDir(), 64<<20)
	defer dc.Close()
	payload := make([]byte, 64<<10)
	dc.Put("pc_hit", 4<<20, 0, payload, true)

	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got, ok := dc.Get("pc_hit", 4<<20, 0, true); !ok || len(got) != len(payload) {
			b.Fatalf("expected hit")
		}
	}
}

// TestStagingStore_CorruptManifestPreservesDatFiles 验证 manifest.json 损坏时备份并保留 .dat 文件（P1）。
func TestStagingStore_CorruptManifestPreservesDatFiles(t *testing.T) {
	dir := t.TempDir()
	datPath := filepath.Join(dir, "st-precious-g1.dat")
	if err := os.WriteFile(datPath, []byte("precious user data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{corrupt json"), 0o600); err != nil {
		t.Fatal(err)
	}

	st := NewStagingStore(dir, 10<<20)
	defer st.Close()

	if _, err := os.Stat(datPath); err != nil {
		t.Fatalf("expected precious .dat preserved when manifest is corrupt, got err: %v", err)
	}
}

// TestStagingStore_CloseWriterOnDirtyReenqueuesUpload 验证已脏文件重开未写关闭后仍返回 needUpload=true（P1）。
func TestStagingStore_CloseWriterOnDirtyReenqueuesUpload(t *testing.T) {
	st := NewStagingStore(t.TempDir(), 10<<20)
	defer st.Close()

	e, err := st.CreateOrReplace("0", "clip.mov", "", true)
	if err != nil {
		t.Fatal(err)
	}
	st.RecordWrite(e.ID, 128)
	_, need := st.CloseWriter(e.ID)
	if !need {
		t.Fatalf("expected first CloseWriter to request upload")
	}

	// 在 StagedDirty 状态下以非截断模式重新打开写句柄，但未写入即关闭
	e2, err := st.CreateOrReplace("0", "clip.mov", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if e2.ID != e.ID {
		t.Fatalf("expected same staged entry, got %s vs %s", e2.ID, e.ID)
	}
	_, need2 := st.CloseWriter(e2.ID)
	if !need2 {
		t.Fatalf("expected CloseWriter on StagedDirty to return needUpload=true so cancelled uploads are re-queued")
	}
}

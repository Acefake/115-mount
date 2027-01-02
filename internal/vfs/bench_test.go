package vfs

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/provider"
)

func BenchmarkHardware_Memcpy64KB(b *testing.B) {
	src := make([]byte, 4<<20)
	dst := make([]byte, 64<<10)
	b.SetBytes(int64(len(dst)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		off := (i * (64 << 10)) % (4 << 20)
		copy(dst, src[off:])
	}
}

func BenchmarkHardware_Memcpy64KB_Parallel(b *testing.B) {
	src := make([]byte, 4<<20)
	b.SetBytes(64 << 10)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		dst := make([]byte, 64<<10)
		i := 0
		for pb.Next() {
			off := (i * (64 << 10)) % (4 << 20)
			copy(dst, src[off:])
			i++
		}
	})
}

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

func BenchmarkChunkCache_ReadAtHot64KB_Parallel(b *testing.B) {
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
	warm := make([]byte, 64<<10)
	if _, err := cc.ReadAt(ctx, "pc_bench_par", fileSize, warm, 0); err != nil {
		b.Fatalf("warmup failed: %v", err)
	}

	b.SetBytes(64 << 10)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		buf := make([]byte, 64<<10)
		i := 0
		for pb.Next() {
			off := int64((i * (64 << 10)) % (4 << 20))
			if _, err := cc.ReadAt(ctx, "pc_bench_par", fileSize, buf, off); err != nil {
				b.Fatalf("ReadAt failed: %v", err)
			}
			i++
		}
	})
}

func BenchmarkChunkCache_TTFR_Simulated100Mbps(b *testing.B) {
	// 100 Mbps = 12.5 MB/s -> 每 64 KiB 约 5.12 ms，4 MiB 全片约 327.68 ms
	const fileSize = 4 << 20
	const stepSize = 64 << 10
	const stepDelay = 5 * time.Millisecond
	payload := make([]byte, fileSize)
	for i := range payload {
		payload[i] = byte(i)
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
		flusher, _ := w.(http.Flusher)
		for pos := start; pos <= end; pos += stepSize {
			chunkEnd := pos + stepSize
			if chunkEnd > end+1 {
				chunkEnd = end + 1
			}
			time.Sleep(stepDelay)
			if _, err := w.Write(payload[pos:chunkEnd]); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	srvURL = srv.URL
	defer srv.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(srv.URL)
	p := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	defer p.Close()

	buf := make([]byte, stepSize)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		cc := NewChunkCache(p, srv.Client(), nil, 4<<20, 64<<20, 0)
		pc := fmt.Sprintf("pc_ttfr_%d", i)
		b.StartTimer()
		if _, err := cc.ReadAt(context.Background(), pc, fileSize, buf, 0); err != nil {
			b.Fatalf("ReadAt TTFR failed: %v", err)
		}
		b.StopTimer()
		cc.Close()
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

func BenchmarkDiskCache_GetHit4MB(b *testing.B) {
	dc := NewDiskCache(b.TempDir(), 64<<20)
	defer dc.Close()
	payload := make([]byte, 4<<20)
	dc.Put("pc_hit4m", 4<<20, 0, payload, true)

	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got, ok := dc.Get("pc_hit4m", 4<<20, 0, true); !ok || len(got) != len(payload) {
			b.Fatalf("expected hit")
		}
	}
}

func BenchmarkDiskCache_GetMiss(b *testing.B) {
	dc := NewDiskCache(b.TempDir(), 64<<20)
	defer dc.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := dc.Get("pc_miss", 4<<20, int64(i&1023), false); ok {
			b.Fatalf("expected miss")
		}
	}
}

func BenchmarkDiskCache_GetHit_Parallel(b *testing.B) {
	dc := NewDiskCache(b.TempDir(), 64<<20)
	defer dc.Close()
	payload := make([]byte, 64<<10)
	dc.Put("pc_hit_par", 4<<20, 0, payload, true)

	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if got, ok := dc.Get("pc_hit_par", 4<<20, 0, true); !ok || len(got) != len(payload) {
				b.Fatalf("expected hit")
			}
		}
	})
}

func BenchmarkDiskCache_GetInto64KB_Parallel(b *testing.B) {
	dc := NewDiskCache(b.TempDir(), 64<<20)
	defer dc.Close()
	payload := make([]byte, 64<<10)
	dc.Put("pc_getinto_par", 4<<20, 0, payload, true)

	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		dst := make([]byte, 64<<10)
		for pb.Next() {
			if n, ok := dc.GetInto("pc_getinto_par", 4<<20, 0, true, dst); !ok || n != len(payload) {
				b.Fatalf("expected hit")
			}
		}
	})
}

func BenchmarkDiskCache_GetInto4MB(b *testing.B) {
	dc := NewDiskCache(b.TempDir(), 64<<20)
	defer dc.Close()
	payload := make([]byte, 4<<20)
	dc.Put("pc_getinto4m", 4<<20, 0, payload, true)
	dst := make([]byte, 4<<20)

	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if n, ok := dc.GetInto("pc_getinto4m", 4<<20, 0, true, dst); !ok || n != len(payload) {
			b.Fatalf("expected hit")
		}
	}
}

type benchVFSProvider struct {
	dirs map[string][]provider.Entry
	idx  map[string]map[string]provider.Entry
}

func newBenchVFSProvider() *benchVFSProvider {
	dirs := map[string][]provider.Entry{
		"0":    {{ID: "1", Name: "Movies", IsDir: true}},
		"1":    {{ID: "2", Name: "4K", IsDir: true}},
		"2":    {{ID: "3", Name: "SciFi", IsDir: true}},
		"3":    make([]provider.Entry, 10000),
	}
	for i := 0; i < 10000; i++ {
		dirs["3"][i] = provider.Entry{
			ID:       fmt.Sprintf("%d", 10000+i),
			Name:     fmt.Sprintf("movie_%05d.mkv", i),
			Size:     4 << 30,
			PickCode: fmt.Sprintf("pc%05d", i),
			ModTime:  time.Unix(1700000000, 0),
		}
	}
	idx := make(map[string]map[string]provider.Entry, len(dirs))
	for id, es := range dirs {
		m := make(map[string]provider.Entry, len(es))
		for _, e := range es {
			m[e.Name] = e
		}
		idx[id] = m
	}
	return &benchVFSProvider{dirs: dirs, idx: idx}
}

func (p *benchVFSProvider) ListDir(_ context.Context, dirID string) ([]provider.Entry, error) {
	return append([]provider.Entry(nil), p.dirs[dirID]...), nil
}
func (p *benchVFSProvider) LookupEntry(_ context.Context, dirID, name string) (provider.Entry, bool, error) {
	e, ok := p.idx[dirID][name]
	return e, ok, nil
}
func (p *benchVFSProvider) DownloadURL(context.Context, string, bool) (provider.DownloadTarget, error) {
	return provider.DownloadTarget{}, io.EOF
}
func (p *benchVFSProvider) InvalidateURL(string)                               {}
func (p *benchVFSProvider) InvalidateDir(string)                               {}
func (p *benchVFSProvider) Space(context.Context) (provider.SpaceInfo, error)  { return provider.SpaceInfo{}, nil }
func (p *benchVFSProvider) Mkdir(context.Context, string, string) (string, error) {
	return "", nil
}
func (p *benchVFSProvider) Rename(context.Context, string, string, string) error { return nil }
func (p *benchVFSProvider) Move(context.Context, string, string, string) error   { return nil }
func (p *benchVFSProvider) Delete(context.Context, string, string) error         { return nil }
func (p *benchVFSProvider) ClearCache()                                          {}
func (p *benchVFSProvider) Stats() (int, int)                                    { return len(p.dirs), 0 }
func (p *benchVFSProvider) DirHitStats() (uint64, uint64)                        { return 0, 0 }

func BenchmarkVFS_ResolveDeep(b *testing.B) {
	bp := newBenchVFSProvider()
	fs := New(bp, "0", nil, true)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := fs.Resolve(ctx, "/Movies/4K/SciFi/movie_05000.mkv"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkVFS_ListNode_10k(b *testing.B) {
	bp := newBenchVFSProvider()
	fs := New(bp, "0", nil, true)
	ctx := context.Background()
	node, err := fs.Resolve(ctx, "/Movies/4K/SciFi")
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		es, err := fs.ListNode(ctx, node)
		if err != nil || len(es) != 10000 {
			b.Fatalf("unexpected: len=%d err=%v", len(es), err)
		}
	}
}

func BenchmarkVFS_ListNode_10k_CachedClient(b *testing.B) {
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

	raw := pan115.NewClient("UID=1;CID=2;SEID=3", 0)
	raw.SetBaseURL(srv.URL)
	cc := pan115.NewCachedClient(raw, 5*time.Minute, time.Hour)
	defer cc.Close()
	fs := New(cc, "0", nil, true)
	ctx := context.Background()
	node, err := fs.Resolve(ctx, "/")
	if err != nil {
		b.Fatal(err)
	}
	if _, err := fs.ListNode(ctx, node); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		es, err := fs.ListNode(ctx, node)
		if err != nil || len(es) != dirSize {
			b.Fatalf("unexpected: len=%d err=%v", len(es), err)
		}
	}
}

func BenchmarkStagingStore_CreateWriteClose(b *testing.B) {
	st := NewStagingStore(b.TempDir(), 1<<30)
	defer st.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e, err := st.CreateOrReplace("0", fmt.Sprintf("f_%d.bin", i), "", true)
		if err != nil {
			b.Fatal(err)
		}
		st.RecordWrite(e.ID, 1024)
		st.CloseWriter(e.ID)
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

// TestFS_IsDirEmptyForRemove_IgnoresOSProbeFiles 验证目录仅剩 .DS_Store / ._* / desktop.ini 时允许删除，
// 而包含普通文件或子目录时必须拒绝删除。
func TestFS_IsDirEmptyForRemove_IgnoresOSProbeFiles(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("cid") {
		case "0":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 3,
				"data": []map[string]any{
					{"cid": "10", "n": "probe_only", "te": 1700000000},
					{"cid": "11", "n": "has_real_file", "te": 1700000000},
					{"cid": "12", "n": "has_subdir", "te": 1700000000},
				},
			})
		case "10":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 3,
				"data": []map[string]any{
					{"fid": "f1", "n": ".DS_Store", "s": 6148, "pc": "p1", "te": 1700000000},
					{"fid": "f2", "n": "._video.mp4", "s": 4096, "pc": "p2", "te": 1700000000},
					{"fid": "f3", "n": "desktop.ini", "s": 128, "pc": "p3", "te": 1700000000},
				},
			})
		case "11":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 2,
				"data": []map[string]any{
					{"fid": "f4", "n": ".DS_Store", "s": 6148, "pc": "p4", "te": 1700000000},
					{"fid": "f5", "n": "keep.txt", "s": 10, "pc": "p5", "te": 1700000000},
				},
			})
		case "12":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 1,
				"data": []map[string]any{
					{"cid": "13", "n": "sub", "te": 1700000000},
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true, "count": 0, "data": []any{}})
		}
	}))
	defer srv.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(srv.URL)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()
	fs := New(cc, "0", nil, false)

	ctx := context.Background()
	n10, err := fs.Resolve(ctx, "/probe_only")
	if err != nil {
		t.Fatal(err)
	}
	if empty, err := fs.IsDirEmptyForRemove(ctx, n10); err != nil || !empty {
		t.Fatalf("expected probe_only dir to be removable, got empty=%v err=%v", empty, err)
	}

	n11, err := fs.Resolve(ctx, "/has_real_file")
	if err != nil {
		t.Fatal(err)
	}
	if empty, err := fs.IsDirEmptyForRemove(ctx, n11); err != nil || empty {
		t.Fatalf("expected has_real_file dir to NOT be removable, got empty=%v err=%v", empty, err)
	}

	n12, err := fs.Resolve(ctx, "/has_subdir")
	if err != nil {
		t.Fatal(err)
	}
	if empty, err := fs.IsDirEmptyForRemove(ctx, n12); err != nil || empty {
		t.Fatalf("expected has_subdir dir to NOT be removable, got empty=%v err=%v", empty, err)
	}
}

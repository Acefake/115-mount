package vfs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
)

type fakeProvider struct {
	dirs map[string][]provider.Entry
}

func (f *fakeProvider) ListDir(_ context.Context, dirID string) ([]provider.Entry, error) {
	return append([]provider.Entry(nil), f.dirs[dirID]...), nil
}
func (f *fakeProvider) DownloadURL(context.Context, string, bool) (string, error) {
	return "", errors.New("unused")
}
func (f *fakeProvider) InvalidateURL(string)                         {}
func (f *fakeProvider) InvalidateDir(string)                         {}
func (f *fakeProvider) Space(context.Context) (provider.SpaceInfo, error) {
	return provider.SpaceInfo{}, nil
}
func (f *fakeProvider) Mkdir(context.Context, string, string) (string, error) { return "", nil }
func (f *fakeProvider) Rename(context.Context, string, string) error          { return nil }
func (f *fakeProvider) Move(context.Context, string, string) error            { return nil }
func (f *fakeProvider) Delete(context.Context, string, string) error          { return nil }
func (f *fakeProvider) ClearCache()                                           {}
func (f *fakeProvider) Stats() (int, int)                                     { return 0, 0 }
func (f *fakeProvider) DirHitStats() (uint64, uint64)                         { return 0, 0 }

func TestStagingStore_LifecycleAndRecovery(t *testing.T) {
	dir := t.TempDir()
	st := NewStagingStore(dir, 1024*1024)

	e, err := st.CreateOrReplace("0", "clip.mp4", "", true)
	if err != nil {
		t.Fatalf("CreateOrReplace failed: %v", err)
	}
	payload := []byte("frame-data-12345")
	if err := os.WriteFile(e.LocalPath, payload, 0o600); err != nil {
		t.Fatalf("write local failed: %v", err)
	}
	e, _ = st.RecordWrite(e.ID, int64(len(payload)))
	closed, needUpload := st.CloseWriter(e.ID)
	if !needUpload || closed.State != StagedDirty {
		t.Fatalf("expected dirty + needUpload=true, got state=%s need=%v", closed.State, needUpload)
	}

	// 模拟上传开始后进程重启
	if !st.MarkUploading(closed.ID, closed.Generation, "task-1") {
		t.Fatalf("MarkUploading failed")
	}

	st2 := NewStagingStore(dir, 1024*1024)
	dirty := st2.ListDirty()
	if len(dirty) != 1 || dirty[0].Name != "clip.mp4" || dirty[0].State != StagedDirty {
		t.Fatalf("expected dirty entry recovered on restart, got %+v", dirty)
	}

	// 旧 generation 的 MarkClean 必须被拒绝
	if st2.MarkClean(dirty[0].ID, dirty[0].Generation-1, "old-fid", "old-pc") {
		t.Fatalf("stale generation MarkClean must fail")
	}
	if !st2.MarkClean(dirty[0].ID, dirty[0].Generation, "new-fid", "new-pc") {
		t.Fatalf("current generation MarkClean should succeed")
	}
	got, ok := st2.Lookup("0", "clip.mp4")
	if !ok || got.State != StagedClean || got.RemoteID != "new-fid" {
		t.Fatalf("unexpected entry after MarkClean: ok=%v %+v", ok, got)
	}
}

func TestStagingStore_EvictProtectsDirtyAndOpenHandles(t *testing.T) {
	dir := t.TempDir()
	st := NewStagingStore(dir, 200)

	// clean1（旧，无句柄，可淘汰）
	e1, _ := st.CreateOrReplace("0", "old.bin", "r1", true)
	_ = os.WriteFile(e1.LocalPath, bytes.Repeat([]byte("1"), 100), 0o600)
	e1, _ = st.RecordWrite(e1.ID, 100)
	e1, _ = st.CloseWriter(e1.ID)
	st.MarkClean(e1.ID, e1.Generation, "r1", "p1")

	time.Sleep(15 * time.Millisecond)

	// clean2（打开了读句柄，必须保留）
	e2, _ := st.CreateOrReplace("0", "reading.bin", "r2", true)
	_ = os.WriteFile(e2.LocalPath, bytes.Repeat([]byte("2"), 100), 0o600)
	e2, _ = st.RecordWrite(e2.ID, 100)
	e2, _ = st.CloseWriter(e2.ID)
	st.MarkClean(e2.ID, e2.Generation, "r2", "p2")
	if _, ok := st.OpenReader(e2.ID); !ok {
		t.Fatalf("OpenReader failed")
	}

	// dirty（未上传，必须保留）
	e3, _ := st.CreateOrReplace("0", "dirty.bin", "", true)
	_ = os.WriteFile(e3.LocalPath, bytes.Repeat([]byte("3"), 100), 0o600)
	e3, _ = st.RecordWrite(e3.ID, 100)
	e3, _ = st.CloseWriter(e3.ID)

	st.EvictIfNeeded()

	if _, ok := st.Lookup("0", "old.bin"); ok {
		t.Fatalf("expected old clean entry to be evicted")
	}
	if _, ok := st.Lookup("0", "reading.bin"); !ok {
		t.Fatalf("expected clean entry with active reader to survive")
	}
	if _, ok := st.Lookup("0", "dirty.bin"); !ok {
		t.Fatalf("expected dirty entry to survive eviction")
	}
	st.CloseReader(e2.ID)
}

func TestStagingStore_OverlayAndRename(t *testing.T) {
	st := NewStagingStore(t.TempDir(), 1024*1024)
	fp := &fakeProvider{
		dirs: map[string][]provider.Entry{
			"0": {
				{ID: "remote-1", Name: "existing.txt", Size: 5, PickCode: "pc1", ModTime: time.Unix(100, 0)},
			},
		},
	}
	fs := New(fp, "0", nil, false)
	fs.SetStaging(st)

	// 创建临时文件并写入
	tmp, _ := st.CreateOrReplace("0", "proj.prproj.tmp", "", true)
	_ = os.WriteFile(tmp.LocalPath, []byte("new-project-data"), 0o600)
	tmp, _ = st.RecordWrite(tmp.ID, 16)
	st.CloseWriter(tmp.ID)

	// 原子重命名覆盖同名远端文件（传入目标远端 ID）
	renamed, _, ok := st.Rename("0", "proj.prproj.tmp", "0", "existing.txt", "remote-1")
	if !ok || renamed.Name != "existing.txt" || renamed.RemoteID != "remote-1" {
		t.Fatalf("rename failed: ok=%v %+v", ok, renamed)
	}

	// List 与 Resolve 应看到本地暂存的新大小
	entries, err := fs.List(context.Background(), "/")
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "existing.txt" || entries[0].Size != 16 {
		t.Fatalf("unexpected overlay list: %+v", entries)
	}
	node, err := fs.Resolve(context.Background(), "/existing.txt")
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	buf := make([]byte, 32)
	n, err := fs.ReadAtNode(context.Background(), node, buf, 0)
	if err != nil || string(buf[:n]) != "new-project-data" {
		t.Fatalf("ReadAtNode mismatch: n=%d err=%v got=%q", n, err, string(buf[:n]))
	}
}

func TestStagingStore_LazyCopyUnusedClosesCleanly(t *testing.T) {
	st := NewStagingStore(t.TempDir(), 1024*1024)
	remote := provider.Entry{ID: "r9", Name: "huge.mov", Size: 10 << 30, PickCode: "pc9"}
	e, err := st.BeginLazyCopy("0", "huge.mov", remote)
	if err != nil {
		t.Fatalf("BeginLazyCopy failed: %v", err)
	}
	if e.Materialized {
		t.Fatalf("expected lazy copy not materialized initially")
	}
	_, needUpload := st.CloseWriter(e.ID)
	if needUpload {
		t.Fatalf("unused lazy copy must not trigger upload")
	}
	if _, ok := st.Lookup("0", "huge.mov"); ok {
		t.Fatalf("unused lazy copy should be cleaned up on close")
	}
}

func TestStagingStore_NoOpOpenCleanDoesNotReupload(t *testing.T) {
	st := NewStagingStore(t.TempDir(), 1024*1024)
	e, _ := st.CreateOrReplace("0", "ready.mp4", "remote-99", true)
	_ = os.WriteFile(e.LocalPath, []byte("ok"), 0o600)
	e, _ = st.RecordWrite(e.ID, 2)
	e, _ = st.CloseWriter(e.ID)
	if !st.MarkClean(e.ID, e.Generation, "remote-99", "pc-99") {
		t.Fatalf("MarkClean failed")
	}

	// 以 truncate=false 打开再直接关闭（无写入），不应变为 dirty 触发重传
	reopened, err := st.CreateOrReplace("0", "ready.mp4", "", false)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	if reopened.State != StagedClean {
		t.Fatalf("expected state to stay clean on non-trunc reopen, got %s", reopened.State)
	}
	closed, needUpload := st.CloseWriter(reopened.ID)
	if needUpload || closed.State != StagedClean {
		t.Fatalf("no-op reopen must not re-upload: need=%v state=%s", needUpload, closed.State)
	}
}

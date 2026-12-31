package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
func (f *fakeProvider) LookupEntry(_ context.Context, dirID, name string) (provider.Entry, bool, error) {
	for _, e := range f.dirs[dirID] {
		if e.Name == name {
			return e, true, nil
		}
	}
	return provider.Entry{}, false, nil
}
func (f *fakeProvider) DownloadURL(context.Context, string, bool) (provider.DownloadTarget, error) {
	return provider.DownloadTarget{}, errors.New("unused")
}
func (f *fakeProvider) InvalidateURL(string) {}
func (f *fakeProvider) InvalidateDir(string) {}
func (f *fakeProvider) Space(context.Context) (provider.SpaceInfo, error) {
	return provider.SpaceInfo{}, nil
}
func (f *fakeProvider) Mkdir(context.Context, string, string) (string, error) { return "", nil }
func (f *fakeProvider) Rename(context.Context, string, string, string) error  { return nil }
func (f *fakeProvider) Move(context.Context, string, string, string) error    { return nil }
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

	// 模拟上传开始后进程重启（优雅退出会刷盘 manifest）
	if !st.MarkUploading(closed.ID, closed.Generation, "task-1") {
		t.Fatalf("MarkUploading failed")
	}
	st.Close()

	st2 := NewStagingStore(dir, 1024*1024)
	defer st2.Close()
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
	_, releaseReader, ok := st.OpenReader(e2.ID)
	if !ok {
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
	releaseReader()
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

func TestStagingStore_VersionedSnapshotIsolationAndOrphanSweep(t *testing.T) {
	dir := t.TempDir()
	// 预先放一个孤儿文件，启动时应被清理。
	orphan := dir + string(os.PathSeparator) + "orphan-old.dat"
	if err := os.WriteFile(orphan, []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	st := NewStagingStore(dir, 1024*1024)
	defer st.Close()
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("expected orphan file to be swept on startup")
	}

	// 写入版本 1
	e1, err := st.CreateOrReplace("0", "doc.bin", "", true)
	if err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(e1.LocalPath, []byte("version-1-data"), 0o600)
	e1, _ = st.RecordWrite(e1.ID, 14)
	e1, _ = st.CloseWriter(e1.ID)

	// 模拟上传器打开版本 1 快照
	snapPath, _, releaseSnap, ok := st.OpenFileSnapshot(e1.ID, e1.Generation)
	if !ok {
		t.Fatalf("OpenFileSnapshot failed")
	}

	// 上传途中用户覆写版本 2：必须分配新文件路径，不得破坏版本 1 快照内容
	e2, err := st.CreateOrReplace("0", "doc.bin", "", true)
	if err != nil {
		t.Fatal(err)
	}
	if e2.LocalPath == snapPath {
		t.Fatalf("expected new versioned path on overwrite, got same %q", snapPath)
	}
	_ = os.WriteFile(e2.LocalPath, []byte("version-2-new"), 0o600)
	e2, _ = st.RecordWrite(e2.ID, 13)
	st.CloseWriter(e2.ID)

	gotV1, err := os.ReadFile(snapPath)
	if err != nil || string(gotV1) != "version-1-data" {
		t.Fatalf("snapshot v1 corrupted during overwrite: err=%v data=%q", err, string(gotV1))
	}
	// 释放快照引用后，旧版本文件应自动延迟删除。
	releaseSnap()
	if _, err := os.Stat(snapPath); !os.IsNotExist(err) {
		t.Fatalf("expected old version file %s to be deleted after snapshot release", snapPath)
	}
}

func TestStagingStore_DirtyBackpressureAndDirCascadeRemove(t *testing.T) {
	st := NewStagingStore(t.TempDir(), 100)
	defer st.Close()

	e1, err := st.CreateOrReplace("dir42", "a.bin", "", true)
	if err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(e1.LocalPath, bytes.Repeat([]byte("A"), 120), 0o600)
	st.RecordWrite(e1.ID, 120)
	st.CloseWriter(e1.ID)

	// 脏数据已超上限（120 > 100），再写入必须触发 ErrStagingFull 背压。
	if _, err := st.CreateOrReplace("dir42", "b.bin", "", true); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("expected ErrStagingFull, got %v", err)
	}

	// 删除目录 dir42 应级联清理子暂存文件，并解除背压。
	removed := st.RemoveByParentCID("dir42")
	if len(removed) != 1 {
		t.Fatalf("expected 1 staged child removed, got %d", len(removed))
	}
	if _, err := st.CreateOrReplace("dir42", "b.bin", "", true); err != nil {
		t.Fatalf("expected write to succeed after cascade removal, got %v", err)
	}
}

func TestStagingStore_CoWProtectsUploadingSnapshotAndReaderReleasePath(t *testing.T) {
	st := NewStagingStore(t.TempDir(), 10<<20)
	defer st.Close()

	// 1. 写入 g1 并关闭，锁定一个模拟上传快照和一个只读读者句柄
	e1, err := st.CreateOrReplace("0", "doc.bin", "", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(e1.LocalPath, []byte("version-1-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	e1, _ = st.RecordWrite(e1.ID, 14)
	e1, _ = st.CloseWriter(e1.ID)

	snapPath, _, releaseSnap, ok := st.OpenFileSnapshot(e1.ID, e1.Generation)
	if !ok {
		t.Fatalf("OpenFileSnapshot failed")
	}
	_, releaseReader, ok := st.OpenReader(e1.ID)
	if !ok {
		t.Fatalf("OpenReader failed")
	}

	// 2. 以非截断写打开（CreateOrReplace truncate=false）：必须 CoW 到新版本路径，不能原地破坏 snapPath
	e2, err := st.CreateOrReplace("0", "doc.bin", "", false)
	if err != nil {
		t.Fatalf("CreateOrReplace(truncate=false) failed: %v", err)
	}
	if e2.LocalPath == snapPath {
		t.Fatalf("expected CoW to allocate new path while snapshot is active, got same path %s", e2.LocalPath)
	}
	if err := os.WriteFile(e2.LocalPath, []byte("version-2-overwritten"), 0o600); err != nil {
		t.Fatal(err)
	}
	st.RecordWrite(e2.ID, 21)
	st.CloseWriter(e2.ID)

	// 3. 验证旧快照内容完好无损
	gotSnap, err := os.ReadFile(snapPath)
	if err != nil || string(gotSnap) != "version-1-data" {
		t.Fatalf("uploading snapshot corrupted! got=%q err=%v", string(gotSnap), err)
	}

	// 4. 释放旧读者和旧快照后，旧版本文件必须被精确删除，而新版本文件必须保留完好
	releaseReader()
	if _, err := os.Stat(snapPath); err != nil {
		t.Fatalf("snapPath should stay alive until last ref released")
	}
	releaseSnap()
	if _, err := os.Stat(snapPath); !os.IsNotExist(err) {
		t.Fatalf("expected old snapPath to be removed after all refs released, err=%v", err)
	}
	gotNew, err := os.ReadFile(e2.LocalPath)
	if err != nil || string(gotNew) != "version-2-overwritten" {
		t.Fatalf("new version file unexpectedly damaged or removed: got=%q err=%v", string(gotNew), err)
	}
}

func TestStagingStore_Scale8000EntriesAndStatsConsistency(t *testing.T) {
	dir := t.TempDir()
	st := NewStagingStore(dir, 1<<30)

	const total = 8000
	const dirs = 80
	ids := make([]string, total)
	gens := make([]uint64, total)

	start := time.Now()
	for i := 0; i < total; i++ {
		parent := fmt.Sprintf("dir-%d", i%dirs)
		name := fmt.Sprintf("file-%05d.bin", i)
		e, err := st.CreateOrReplace(parent, name, "", true)
		if err != nil {
			t.Fatalf("CreateOrReplace #%d failed: %v", i, err)
		}
		e, _ = st.RecordWrite(e.ID, 1024)
		// 不逐一写磁盘内容，直接以 RecordWrite + CloseWriter 验证元数据与增量统计性能；
		// 仅保留 0 字节文件（CloseWriter 会 os.Stat 同步为 0），额外用 RecordTruncate 测试 1 个非零条目。
		e, _ = st.CloseWriter(e.ID)
		ids[i] = e.ID
		gens[i] = e.Generation
	}
	if _, err := st.RecordTruncate(ids[0], 4096); err != nil {
		t.Fatalf("RecordTruncate failed: %v", err)
	}
	st.MarkUploading(ids[1], gens[1], "t-1")
	st.MarkClean(ids[1], gens[1], "r-1", "pc-1")
	st.MarkError(ids[2], gens[2], "net err")

	// O(目录条目数) ListDir 与 O(1) Stats 压力断言（若退化为 O(N^2) 耗时将飙升）
	queryStart := time.Now()
	for d := 0; d < dirs; d++ {
		subList := st.ListDir(fmt.Sprintf("dir-%d", d))
		if len(subList) != total/dirs {
			t.Fatalf("expected %d entries in dir-%d, got %d", total/dirs, d, len(subList))
		}
	}
	var gotStats StagingStats
	for i := 0; i < 1000; i++ {
		gotStats = st.Stats()
	}
	if queryElapsed := time.Since(queryStart); queryElapsed > 2*time.Second {
		t.Fatalf("ListDir/Stats O(1)/O(dir) queries took too long: %v", queryElapsed)
	}
	if gotStats.Entries != total {
		t.Fatalf("expected %d entries, got %+v", total, gotStats)
	}
	if gotStats.CleanCount != 1 || gotStats.ErrorCount != 1 || gotStats.DirtyCount != total-2 {
		t.Fatalf("incremental stats mismatch: %+v", gotStats)
	}
	if gotStats.UsedBytes != 4096 {
		t.Fatalf("expected UsedBytes=4096, got %d", gotStats.UsedBytes)
	}

	// RemoveByParentCID 精确扣减并清理
	removed := st.RemoveByParentCID("dir-1")
	if len(removed) != total/dirs {
		t.Fatalf("expected %d removed from dir-1, got %d", total/dirs, len(removed))
	}
	afterStats := st.Stats()
	if afterStats.Entries != total-total/dirs {
		t.Fatalf("expected %d entries after dir-1 removal, got %+v", total-total/dirs, afterStats)
	}
	if elapsed := time.Since(start); elapsed > 60*time.Second {
		t.Fatalf("8000 staging entries took too long: %v", elapsed)
	}

	// Close 持久化紧凑 manifest，重新加载应恢复剩余条目
	st.Close()
	st2 := NewStagingStore(dir, 1<<30)
	defer st2.Close()
	if s2 := st2.Stats(); s2.Entries != afterStats.Entries || s2.UsedBytes != 4096 {
		t.Fatalf("recovered stats mismatch: got %+v want entries=%d bytes=4096", s2, afterStats.Entries)
	}
}

func TestStagingStore_PurgesLegacyOSProbesRecoversErrorAndSortsListDirty(t *testing.T) {
	dir := t.TempDir()
	st := NewStagingStore(dir, 10<<20)

	// 模拟历史版本在 manifest 中遗留的 ._* / .DS_Store（含 dirty 和 clean）以及真实失败/待传文件
	probeDirty, err := st.CreateOrReplace("cid-b", "._photo.jpg", "", true)
	if err != nil {
		t.Fatalf("CreateOrReplace probeDirty failed: %v", err)
	}
	_, _ = st.CloseWriter(probeDirty.ID)

	probeClean, err := st.CreateOrReplace("cid-a", ".DS_Store", "r-ds", true)
	if err != nil {
		t.Fatalf("CreateOrReplace probeClean failed: %v", err)
	}
	probeClean, _ = st.CloseWriter(probeClean.ID)
	st.MarkClean(probeClean.ID, probeClean.Generation, "r-ds", "pc-ds")

	realB, _ := st.CreateOrReplace("cid-b", "z.txt", "", true)
	_, _ = st.CloseWriter(realB.ID)

	realA2, _ := st.CreateOrReplace("cid-a", "b.txt", "", true)
	realA2, _ = st.CloseWriter(realA2.ID)
	st.MarkError(realA2.ID, realA2.Generation, "slice bounds out of range")

	realA1, _ := st.CreateOrReplace("cid-a", "a.txt", "", true)
	_, _ = st.CloseWriter(realA1.ID)

	st.Close()

	// 重启加载后：._* 和 .DS_Store 必须全部清除且本地 .dat 已删，StagedError 真实文件恢复为 dirty，且按 (ParentCID, Name) 排序
	st2 := NewStagingStore(dir, 10<<20)
	defer st2.Close()

	if _, err := os.Stat(probeDirty.LocalPath); !os.IsNotExist(err) {
		t.Fatalf("expected legacy ._ dat file removed, err=%v", err)
	}
	if _, err := os.Stat(probeClean.LocalPath); !os.IsNotExist(err) {
		t.Fatalf("expected legacy .DS_Store dat file removed, err=%v", err)
	}
	if s := st2.Stats(); s.Entries != 3 || s.DirtyCount != 3 || s.ErrorCount != 0 {
		t.Fatalf("unexpected stats after reload purge & error recovery: %+v", s)
	}
	dirty := st2.ListDirty()
	if len(dirty) != 3 {
		t.Fatalf("expected 3 sorted dirty entries, got %d", len(dirty))
	}
	want := []string{"cid-a/a.txt", "cid-a/b.txt", "cid-b/z.txt"}
	for i, w := range want {
		got := dirty[i].ParentCID + "/" + dirty[i].Name
		if got != w {
			t.Fatalf("dirty[%d] = %q, want %q (full=%+v)", i, got, w, dirty)
		}
	}
}

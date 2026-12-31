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

func TestStagingStore_PurgeAfterUploadAndDeferredSnapshotCleanup(t *testing.T) {
	dir := t.TempDir()
	st := NewStagingStore(dir, 10<<20)
	defer st.Close()

	// 1. 开启上传后自动释放，对无活跃快照的条目：MarkClean 后立即移除并删掉本地 .dat
	st.SetPurgeAfterUpload(true)
	e1, err := st.CreateOrReplace("0", "small.json", "", true)
	if err != nil {
		t.Fatalf("CreateOrReplace e1 failed: %v", err)
	}
	if err := os.WriteFile(e1.LocalPath, []byte(`{"ok":true}`), 0o600); err != nil {
		t.Fatalf("write e1 failed: %v", err)
	}
	e1, _ = st.RecordWrite(e1.ID, 11)
	e1, _ = st.CloseWriter(e1.ID)
	if !st.MarkClean(e1.ID, e1.Generation, "fid-1", "pc-1") {
		t.Fatalf("MarkClean e1 failed")
	}
	if _, ok := st.Lookup("0", "small.json"); ok {
		t.Fatalf("expected small.json purged from staging index immediately")
	}
	if _, err := os.Stat(e1.LocalPath); !os.IsNotExist(err) {
		t.Fatalf("expected e1 local dat deleted immediately, err=%v", err)
	}
	if s := st.Stats(); s.Entries != 0 || s.UsedBytes != 0 {
		t.Fatalf("expected 0 staging entries/bytes after immediate purge, got %+v", s)
	}

	// 2. 存在活跃上传快照（模拟 Queue.process + PinHeadTailAsync）：MarkClean 摘除索引但延迟到最后快照释放后再删 .dat
	e2, _ := st.CreateOrReplace("0", "movie.mp4", "", true)
	_ = os.WriteFile(e2.LocalPath, []byte("0123456789"), 0o600)
	e2, _ = st.RecordWrite(e2.ID, 10)
	e2, _ = st.CloseWriter(e2.ID)
	snap1, _, rel1, ok := st.OpenFileSnapshot(e2.ID, e2.Generation)
	if !ok {
		t.Fatalf("OpenFileSnapshot 1 failed")
	}
	_, _, rel2, ok := st.OpenFileSnapshot(e2.ID, e2.Generation)
	if !ok {
		t.Fatalf("OpenFileSnapshot 2 failed")
	}
	if !st.MarkClean(e2.ID, e2.Generation, "fid-2", "pc-2") {
		t.Fatalf("MarkClean e2 failed")
	}
	if _, ok := st.Lookup("0", "movie.mp4"); ok {
		t.Fatalf("expected movie.mp4 removed from directory index")
	}
	// 快照未完全释放前，.dat 必须仍可读
	if _, err := os.Stat(snap1); err != nil {
		t.Fatalf("expected dat kept alive while snapshots held, err=%v", err)
	}
	rel1()
	if _, err := os.Stat(snap1); err != nil {
		t.Fatalf("expected dat kept alive until last snapshot releases, err=%v", err)
	}
	rel2()
	if _, err := os.Stat(snap1); !os.IsNotExist(err) {
		t.Fatalf("expected dat removed after final snapshot release, err=%v", err)
	}

	// 3. 关闭开关攒下历史 clean，再热开启：仅清理无活跃引用的 clean，保留 dirty 与正在读的 clean
	st.SetPurgeAfterUpload(false)
	cFree, _ := st.CreateOrReplace("0", "clean-free.txt", "", true)
	_ = os.WriteFile(cFree.LocalPath, []byte("free"), 0o600)
	cFree, _ = st.RecordWrite(cFree.ID, 4)
	cFree, _ = st.CloseWriter(cFree.ID)
	st.MarkClean(cFree.ID, cFree.Generation, "r-cf", "p-cf")

	cBusy, _ := st.CreateOrReplace("0", "clean-busy.txt", "", true)
	_ = os.WriteFile(cBusy.LocalPath, []byte("busy"), 0o600)
	cBusy, _ = st.RecordWrite(cBusy.ID, 4)
	cBusy, _ = st.CloseWriter(cBusy.ID)
	st.MarkClean(cBusy.ID, cBusy.Generation, "r-cb", "p-cb")
	_, relBusy, ok := st.OpenReader(cBusy.ID)
	if !ok {
		t.Fatalf("OpenReader cBusy failed")
	}
	defer relBusy()

	dKeep, _ := st.CreateOrReplace("0", "dirty-keep.txt", "", true)
	_ = os.WriteFile(dKeep.LocalPath, []byte("dirty"), 0o600)
	dKeep, _ = st.RecordWrite(dKeep.ID, 5)
	_, _ = st.CloseWriter(dKeep.ID)

	if purged := st.SetPurgeAfterUpload(true); purged != 1 {
		t.Fatalf("SetPurgeAfterUpload(true) purged=%d, want 1", purged)
	}
	if _, ok := st.Lookup("0", "clean-free.txt"); ok {
		t.Fatalf("clean-free.txt should be purged")
	}
	if _, err := os.Stat(cFree.LocalPath); !os.IsNotExist(err) {
		t.Fatalf("clean-free.txt dat should be deleted, err=%v", err)
	}
	if _, ok := st.Lookup("0", "clean-busy.txt"); !ok {
		t.Fatalf("clean-busy.txt with active reader must survive")
	}
	if _, ok := st.Lookup("0", "dirty-keep.txt"); !ok {
		t.Fatalf("dirty-keep.txt must survive")
	}
}

func TestShouldPinOnUploadMediaFilter(t *testing.T) {
	cases := []struct {
		name string
		size int64
		want bool
	}{
		{"thumb.jpg", 20 << 20, false},
		{"meta.json", 16 << 20, false},
		{"backup.zip", 500 << 20, false},
		{"tiny.mp4", 4 << 20, false},
		{"clip.mp4", 8 << 20, true},
		{"MOVIE.MKV", 2 << 30, true},
		{"concert.FLAC", 40 << 20, true},
		{"disc.iso", 4 << 30, true},
		{"voice.mp3", 10 << 20, true},
		{"short.mp3", 1 << 20, false},
	}
	for _, tc := range cases {
		if got := ShouldPinOnUpload(tc.name, tc.size); got != tc.want {
			t.Errorf("ShouldPinOnUpload(%q, %d) = %v, want %v", tc.name, tc.size, got, tc.want)
		}
	}
}

func TestFS_PinHeadTailAsync_MediaFilter(t *testing.T) {
	diskDir := t.TempDir()
	disk := NewDiskCache(diskDir, 64<<20)
	defer disk.Close()

	fp := &fakeProvider{}
	chunks := NewChunkCache(fp, nil, disk, 4<<20, 16<<20, 0)
	fs := New(fp, "0", chunks, false)

	srcDir := t.TempDir()
	writeFileWithSize := func(name string, sz int64) string {
		t.Helper()
		p := srcDir + "/" + name
		f, err := os.Create(p)
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if sz > 0 {
			if _, err := f.WriteAt([]byte("HEAD"), 0); err != nil {
				t.Fatalf("write head: %v", err)
			}
			if _, err := f.WriteAt([]byte("TAIL"), sz-4); err != nil {
				t.Fatalf("write tail: %v", err)
			}
		}
		_ = f.Close()
		return p
	}

	// 小图片、大 JSON、小视频都不应落盘 .pin
	fs.PinHeadTailAsync("photo.jpg", writeFileWithSize("photo.jpg", 12<<20), "pc-jpg", 12<<20)
	fs.PinHeadTailAsync("meta.json", writeFileWithSize("meta.json", 16<<20), "pc-json", 16<<20)
	fs.PinHeadTailAsync("short.mp4", writeFileWithSize("short.mp4", 4<<20), "pc-short", 4<<20)
	if ds := disk.Stats(); ds.Files != 0 || ds.UsedBytes != 0 {
		t.Fatalf("expected 0 .pin files for non-media / small media, got %+v", ds)
	}

	// >= 8 MiB 的 .mp4 应写出头尾 2 个 4 MiB .pin 分片
	fs.PinHeadTailAsync("movie.mp4", writeFileWithSize("movie.mp4", 10<<20), "pc-movie", 10<<20)
	if ds := disk.Stats(); ds.Files != 2 || ds.UsedBytes == 0 {
		t.Fatalf("expected 2 .pin files (head+tail) for 10 MiB mp4, got %+v", ds)
	}
}

func TestStagingStore_PurgeAfterUploadCoWRaceWithMarkClean(t *testing.T) {
	dir := t.TempDir()
	st := NewStagingStore(dir, 100<<20)
	defer st.Close()
	st.SetPurgeAfterUpload(true)

	// 准备 2 MiB 的正在上传条目并持有上传快照，确保 RecordTruncate / CreateOrReplace(false) 进入锁外 CoW 分支
	payload := bytes.Repeat([]byte("A"), 2<<20)
	e, err := st.CreateOrReplace("0", "race.bin", "", true)
	if err != nil {
		t.Fatalf("CreateOrReplace failed: %v", err)
	}
	if err := os.WriteFile(e.LocalPath, payload, 0o600); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	e, _ = st.RecordWrite(e.ID, int64(len(payload)))
	e, _ = st.CloseWriter(e.ID)
	if !st.MarkUploading(e.ID, e.Generation, "t-1") {
		t.Fatalf("MarkUploading failed")
	}
	_, _, relSnap, ok := st.OpenFileSnapshot(e.ID, e.Generation)
	if !ok {
		t.Fatalf("OpenFileSnapshot failed")
	}

	// 并发触发 MarkClean 与 RecordTruncate：无论先后顺序，若 RecordTruncate 返回成功，条目必须仍存活且数据完整、未被静默删除
	truncDone := make(chan error, 1)
	var truncated StagedEntry
	go func() {
		var tErr error
		truncated, tErr = st.RecordTruncate(e.ID, 1234)
		truncDone <- tErr
	}()
	// 轻微交替调用 MarkClean
	cleaned := st.MarkClean(e.ID, e.Generation, "fid-r", "pc-r")
	tErr := <-truncDone
	relSnap()

	if tErr == nil {
		if cleaned {
			t.Fatalf("MarkClean and RecordTruncate must not both succeed on the same generation")
		}
		got, exists := st.Lookup("0", "race.bin")
		if !exists || got.Deleted || got.Size != 1234 || got.State != StagedDirty {
			t.Fatalf("truncated entry lost or corrupted: exists=%v got=%+v", exists, got)
		}
		info, statErr := os.Stat(truncated.LocalPath)
		if statErr != nil || info.Size() != 1234 {
			t.Fatalf("truncated dat file missing or wrong size: err=%v info=%v", statErr, info)
		}
	} else if !errors.Is(tErr, ErrNotFound) {
		t.Fatalf("unexpected RecordTruncate error: %v", tErr)
	}

	// 验证真实并发 Remove 后，若在 CoW 期间被删除，RecordTruncate 必须返回 ErrNotFound 且不残留目标文件
	e2, _ := st.CreateOrReplace("0", "rm-race.bin", "", true)
	_ = os.WriteFile(e2.LocalPath, []byte("hello-world"), 0o600)
	e2, _ = st.RecordWrite(e2.ID, 11)
	e2, _ = st.CloseWriter(e2.ID)
	st.Remove("0", "rm-race.bin")
	if _, err := st.RecordTruncate(e2.ID, 5); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound on deleted entry RecordTruncate, got %v", err)
	}
}

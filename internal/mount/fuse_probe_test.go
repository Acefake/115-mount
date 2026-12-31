//go:build cgo || windows

package mount

import (
	"context"
	"testing"
	"time"

	"github.com/winfsp/cgofuse/fuse"

	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/provider"
	"github.com/Acefake/115-mount/internal/upload"
	"github.com/Acefake/115-mount/internal/vfs"
)

type panicProvider struct {
	t *testing.T
}

func (p panicProvider) ListDir(context.Context, string) ([]provider.Entry, error) {
	p.t.Fatalf("unexpected upstream ListDir call for OS probe path")
	return nil, nil
}
func (p panicProvider) LookupEntry(context.Context, string, string) (provider.Entry, bool, error) {
	p.t.Fatalf("unexpected upstream LookupEntry call for OS probe path")
	return provider.Entry{}, false, nil
}
func (p panicProvider) DownloadURL(context.Context, string, bool) (provider.DownloadTarget, error) {
	p.t.Fatalf("unexpected upstream DownloadURL call for OS probe path")
	return provider.DownloadTarget{}, nil
}
func (p panicProvider) InvalidateURL(string) {}
func (p panicProvider) InvalidateDir(string) {}
func (p panicProvider) Space(context.Context) (provider.SpaceInfo, error) {
	return provider.SpaceInfo{}, nil
}
func (p panicProvider) Mkdir(context.Context, string, string) (string, error) {
	p.t.Fatalf("unexpected upstream Mkdir call for OS probe path")
	return "", nil
}
func (p panicProvider) Rename(context.Context, string, string, string) error {
	p.t.Fatalf("unexpected upstream Rename call for OS probe path")
	return nil
}
func (p panicProvider) Move(context.Context, string, string, string) error {
	p.t.Fatalf("unexpected upstream Move call for OS probe path")
	return nil
}
func (p panicProvider) Delete(context.Context, string, string) error {
	p.t.Fatalf("unexpected upstream Delete call for OS probe path")
	return nil
}
func (p panicProvider) ClearCache()                   {}
func (p panicProvider) Stats() (int, int)             { return 0, 0 }
func (p panicProvider) DirHitStats() (uint64, uint64) { return 0, 0 }

type noopBackend struct{}

func (noopBackend) UploadFile(context.Context, string, string, string, func(pan115.UploadProgress)) (pan115.UploadResult, error) {
	return pan115.UploadResult{FileID: "f1", PickCode: "pc1"}, nil
}

func TestFuseFS_OSProbeVirtualBlackholeNoStagingNoUpload(t *testing.T) {
	st := vfs.NewStagingStore(t.TempDir(), 10<<20)
	defer st.Close()
	v := vfs.New(panicProvider{t: t}, "0", nil, false)
	v.SetStaging(st)
	q := upload.NewQueueWithBackend(nil, noopBackend{}, st, upload.Config{Concurrency: 1, Debounce: 0})
	defer q.Close()
	ffs := newFuseFS(v, q)

	// 冷探测（从未 Create 过）直接 ENOENT
	var coldStat fuse.Stat_t
	if rc := ffs.Getattr("/._never_created.jpg", &coldStat, ^uint64(0)); rc != -fuse.ENOENT {
		t.Fatalf("cold Getattr for ._ should return ENOENT, got %d", rc)
	}

	// macOS Finder 经 FUSE-T 拷贝时会 Create -> 按路径 Getattr -> Write -> 二次 Open -> Release -> Unlink；
	// 虚拟黑洞必须返回成功且一致的元信息，同时 0 落盘、0 入队、0 上游调用。
	for _, probePath := range []string{"/._photo.jpg", "/sub/._video.mp4", "/.DS_Store"} {
		rc, fh := ffs.Create(probePath, fuse.O_WRONLY|fuse.O_CREAT|fuse.O_TRUNC, 0o644)
		if rc != 0 || fh == ^uint64(0) {
			t.Fatalf("Create(%s) should succeed with virtual sink, got rc=%d fh=%d", probePath, rc, fh)
		}
		n := ffs.Write(probePath, []byte("appledouble-meta"), 0, fh)
		if n != len("appledouble-meta") {
			t.Fatalf("Write(%s) = %d, want %d", probePath, n, len("appledouble-meta"))
		}
		// FUSE-T (NFSv4) 常见按路径 Getattr（fh == ^uint64(0)）必须能看到刚创建的文件与大小
		var pathStat fuse.Stat_t
		if gRC := ffs.Getattr(probePath, &pathStat, ^uint64(0)); gRC != 0 || pathStat.Size != int64(len("appledouble-meta")) {
			t.Fatalf("path Getattr for %s = rc=%d size=%d, want 0/%d", probePath, gRC, pathStat.Size, len("appledouble-meta"))
		}
		// 已创建的 probe 支持不带 O_CREAT 的二次 Open（写/读）
		if oRC, oFH := ffs.Open(probePath, fuse.O_WRONLY|fuse.O_APPEND); oRC != 0 || oFH == ^uint64(0) {
			t.Fatalf("re-Open(%s, O_APPEND) failed: rc=%d fh=%d", probePath, oRC, oFH)
		} else {
			if wn := ffs.Write(probePath, []byte("!"), 0, oFH); wn != 1 {
				t.Fatalf("append Write(%s) = %d, want 1", probePath, wn)
			}
			var appendStat fuse.Stat_t
			if gRC := ffs.Getattr(probePath, &appendStat, oFH); gRC != 0 || appendStat.Size != int64(len("appledouble-meta")+1) {
				t.Fatalf("append Getattr(%s) = rc=%d size=%d", probePath, gRC, appendStat.Size)
			}
			_ = ffs.Release(probePath, oFH)
		}
		if rN := ffs.Read(probePath, make([]byte, 16), 0, fh); rN != 0 {
			t.Fatalf("Read(fh) on virtual sink = %d, want 0", rN)
		}
		if tRC := ffs.Truncate(probePath, 4, fh); tRC != 0 {
			t.Fatalf("Truncate(fh) = %d, want 0", tRC)
		}
		if uRC := ffs.Utimens(probePath, []fuse.Timespec{{Sec: time.Now().Unix()}, {Sec: time.Now().Unix()}}); uRC != 0 {
			t.Fatalf("Utimens(%s) = %d, want 0", probePath, uRC)
		}
		if relRC := ffs.Release(probePath, fh); relRC != 0 {
			t.Fatalf("Release(%s) = %d, want 0", probePath, relRC)
		}
		if unRC := ffs.Unlink(probePath); unRC != 0 {
			t.Fatalf("Unlink(%s) = %d, want 0", probePath, unRC)
		}
		// Unlink 后再次按路径 Getattr 应恢复 ENOENT
		if gRC := ffs.Getattr(probePath, &pathStat, ^uint64(0)); gRC != -fuse.ENOENT {
			t.Fatalf("Getattr after Unlink(%s) = %d, want ENOENT", probePath, gRC)
		}
	}

	// 不同目录下同名 .DS_Store 必须拥有不同 Ino，避免内核 vnode 串台
	_, fhA := ffs.Create("/dirA/.DS_Store", fuse.O_WRONLY|fuse.O_CREAT, 0o644)
	_, fhB := ffs.Create("/dirB/.DS_Store", fuse.O_WRONLY|fuse.O_CREAT, 0o644)
	var stA, stB fuse.Stat_t
	_ = ffs.Getattr("/dirA/.DS_Store", &stA, fhA)
	_ = ffs.Getattr("/dirB/.DS_Store", &stB, fhB)
	if stA.Ino == stB.Ino {
		t.Fatalf("distinct probe paths must have distinct Ino, both got %d", stA.Ino)
	}
	_ = ffs.Release("/dirA/.DS_Store", fhA)
	_ = ffs.Release("/dirB/.DS_Store", fhB)

	// Rename probe->probe 静默成功；真实文件改名为 probe 必须拒绝且不得删除真实暂存文件
	if rc := ffs.Rename("/._tmp", "/._final"); rc != 0 {
		t.Fatalf("Rename probe->probe should return 0, got %d", rc)
	}
	realEntry, err := st.CreateOrReplace("0", "real.txt", "", true)
	if err != nil {
		t.Fatalf("CreateOrReplace real.txt failed: %v", err)
	}
	_, _ = st.CloseWriter(realEntry.ID)
	if rc := ffs.Rename("/real.txt", "/._evil"); rc != -fuse.EACCES {
		t.Fatalf("Rename real->probe must be rejected with EACCES, got %d", rc)
	}
	if _, stillOK := st.Lookup("0", "real.txt"); !stillOK {
		t.Fatalf("Rename real->probe must NOT delete staged real.txt")
	}
	st.Remove("0", "real.txt")

	// Mkdir 系统探测目录拒绝
	if rc := ffs.Mkdir("/.Trashes", 0o755); rc != -fuse.EACCES {
		t.Fatalf("Mkdir(/.Trashes) should return EACCES, got %d", rc)
	}

	// 校验 0 暂存、0 上传任务
	if s := st.Stats(); s.Entries != 0 {
		t.Fatalf("OS probe writes must not enter StagingStore, got %+v", s)
	}
	if qs := q.Stats(); qs.Total != 0 {
		t.Fatalf("OS probe writes must not enter upload.Queue, got %+v", qs)
	}

	// 只读挂载下 Create 仍返回 EROFS
	v.SetReadOnly(true)
	if rc, _ := ffs.Create("/._ro.jpg", fuse.O_WRONLY|fuse.O_CREAT, 0o644); rc != -fuse.EROFS {
		t.Fatalf("Create on read-only mount should return EROFS, got %d", rc)
	}
}

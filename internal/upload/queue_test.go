package upload

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/vfs"
)

type fakeBackend struct {
	calls atomic.Int32
	fn    func(ctx context.Context, parentCID, fileName, localPath string, onProgress func(pan115.UploadProgress)) (pan115.UploadResult, error)
}

func (f *fakeBackend) UploadFile(ctx context.Context, parentCID, fileName, localPath string, onProgress func(pan115.UploadProgress)) (pan115.UploadResult, error) {
	f.calls.Add(1)
	return f.fn(ctx, parentCID, fileName, localPath, onProgress)
}

func TestQueue_DebounceAndGenerationGuard(t *testing.T) {
	st := vfs.NewStagingStore(t.TempDir(), 10<<20)
	var pinned atomic.Int32
	fb := &fakeBackend{
		fn: func(_ context.Context, _, _, _ string, onProgress func(pan115.UploadProgress)) (pan115.UploadResult, error) {
			onProgress(pan115.UploadProgress{Stage: "uploading", Uploaded: 5, Total: 5, SpeedBPS: 500})
			return pan115.UploadResult{FileID: "fid-1", PickCode: "pc-1", SHA1: "abc", RapidHit: true}, nil
		},
	}

	q := NewQueueWithBackend(nil, fb, st, Config{
		Concurrency: 2,
		Debounce:    80 * time.Millisecond,
		OnUploaded: func(_, _, _ string, _ int64) {
			pinned.Add(1)
		},
	})
	defer q.Close()

	// 连续保存两次，防抖应合并为 1 次上传
	e, _ := st.CreateOrReplace("0", "edit.prproj", "", true)
	_ = os.WriteFile(e.LocalPath, []byte("v1111"), 0o600)
	e, _ = st.RecordWrite(e.ID, 5)
	e, _ = st.CloseWriter(e.ID)
	q.EnqueueStaged(e, true)

	time.Sleep(20 * time.Millisecond)

	e, _ = st.CreateOrReplace("0", "edit.prproj", "", true)
	_ = os.WriteFile(e.LocalPath, []byte("v2222"), 0o600)
	e, _ = st.RecordWrite(e.ID, 5)
	e, _ = st.CloseWriter(e.ID)
	q.EnqueueStaged(e, true)

	time.Sleep(220 * time.Millisecond)

	if got := fb.calls.Load(); got != 1 {
		t.Fatalf("expected debounce to collapse 2 saves into 1 upload, got %d", got)
	}
	if pinned.Load() != 1 {
		t.Fatalf("expected OnUploaded pin callback once, got %d", pinned.Load())
	}
	se, ok := st.Lookup("0", "edit.prproj")
	if !ok || se.State != vfs.StagedClean || se.RemotePick != "pc-1" {
		t.Fatalf("expected staged entry marked clean, got ok=%v %+v", ok, se)
	}
	if removed := q.ClearDone(); removed < 1 {
		t.Fatalf("expected ClearDone to remove finished/canceled tasks")
	}
}

func TestQueue_CancelAndRecoverDirty(t *testing.T) {
	st := vfs.NewStagingStore(t.TempDir(), 10<<20)
	started := make(chan struct{})
	fb := &fakeBackend{
		fn: func(ctx context.Context, _, _, _ string, _ func(pan115.UploadProgress)) (pan115.UploadResult, error) {
			close(started)
			<-ctx.Done()
			return pan115.UploadResult{}, ctx.Err()
		},
	}

	q := NewQueueWithBackend(nil, fb, st, Config{Concurrency: 1, Debounce: 0})
	defer q.Close()

	e, _ := st.CreateOrReplace("0", "export.mov", "", true)
	_ = os.WriteFile(e.LocalPath, []byte("movie"), 0o600)
	e, _ = st.RecordWrite(e.ID, 5)
	e, _ = st.CloseWriter(e.ID)
	task := q.EnqueueStaged(e, false)

	<-started
	if err := q.Cancel(task.ID); err != nil {
		t.Fatalf("Cancel failed: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	// 取消后应保持 dirty 以便后续重试或恢复
	se, ok := st.Lookup("0", "export.mov")
	if !ok || se.State != vfs.StagedDirty {
		t.Fatalf("expected canceled entry to remain dirty, got ok=%v %+v", ok, se)
	}
}

func TestQueue_Batch250ZeroDropAndTransientAutoRetry(t *testing.T) {
	st := vfs.NewStagingStore(t.TempDir(), 50<<20)
	defer st.Close()

	var uploaded atomic.Int32
	fb := &fakeBackend{
		fn: func(_ context.Context, _, name, _ string, _ func(pan115.UploadProgress)) (pan115.UploadResult, error) {
			n := uploaded.Add(1)
			return pan115.UploadResult{FileID: "fid-" + name, PickCode: "pc-" + name, SHA1: "ok", RapidHit: n%2 == 0}, nil
		},
	}

	q := NewQueueWithBackend(nil, fb, st, Config{Concurrency: 4, Debounce: 0})
	defer q.Close()

	const totalFiles = 250
	for i := 0; i < totalFiles; i++ {
		name := "batch-" + string(rune('a'+(i%26))) + "-" + time.Now().Format("150405") + "-" + string(rune('0'+(i/100))) + string(rune('0'+((i/10)%10))) + string(rune('0'+(i%10))) + ".txt"
		e, err := st.CreateOrReplace("0", name, "", true)
		if err != nil {
			t.Fatalf("CreateOrReplace #%d failed: %v", i, err)
		}
		_ = os.WriteFile(e.LocalPath, []byte("hello"), 0o600)
		e, _ = st.RecordWrite(e.ID, 5)
		e, _ = st.CloseWriter(e.ID)
		q.EnqueueStaged(e, false)
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		stNow := q.Stats()
		if uploaded.Load() >= totalFiles && stNow.Active == 0 && stNow.Queued == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if got := uploaded.Load(); got != totalFiles {
		t.Fatalf("expected all %d queued files uploaded without trim drop, got %d", totalFiles, got)
	}
	// 终态历史应自动裁剪至 200 条以内，防止内存无限增长。
	if listLen := len(q.List()); listLen > 200 {
		t.Fatalf("expected terminal history trimmed to <=200, got %d", listLen)
	}

	// 验证瞬态限频错误自动重试恢复
	var retryAttempts atomic.Int32
	fbRetry := &fakeBackend{
		fn: func(_ context.Context, _, _, _ string, _ func(pan115.UploadProgress)) (pan115.UploadResult, error) {
			if retryAttempts.Add(1) == 1 {
				return pan115.UploadResult{}, pan115.ErrRateLimited
			}
			return pan115.UploadResult{FileID: "fid-ok", PickCode: "pc-ok"}, nil
		},
	}
	stRetry := vfs.NewStagingStore(t.TempDir(), 10<<20)
	defer stRetry.Close()
	qRetry := NewQueueWithBackend(nil, fbRetry, stRetry, Config{Concurrency: 1, Debounce: 0})
	defer qRetry.Close()

	e, _ := stRetry.CreateOrReplace("0", "retry.txt", "", true)
	_ = os.WriteFile(e.LocalPath, []byte("retry"), 0o600)
	e, _ = stRetry.RecordWrite(e.ID, 5)
	e, _ = stRetry.CloseWriter(e.ID)
	qRetry.EnqueueStaged(e, false)

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cur, ok := stRetry.Lookup("0", "retry.txt"); ok && cur.State == vfs.StagedClean {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cur, ok := stRetry.Lookup("0", "retry.txt")
	if !ok || cur.State != vfs.StagedClean || retryAttempts.Load() != 2 {
		t.Fatalf("expected auto-retry recovery on rate limit, got ok=%v state=%s attempts=%d", ok, cur.State, retryAttempts.Load())
	}
}

func TestQueue_Scale8000BoundedViewAndNoGoroutineExplosion(t *testing.T) {
	blockCh := make(chan struct{})
	fb := &fakeBackend{
		fn: func(ctx context.Context, _, _, _ string, _ func(pan115.UploadProgress)) (pan115.UploadResult, error) {
			select {
			case <-blockCh:
				return pan115.UploadResult{FileID: "f", PickCode: "p"}, nil
			case <-ctx.Done():
				return pan115.UploadResult{}, ctx.Err()
			}
		},
	}

	baseGoroutines := runtime.NumGoroutine()
	q := NewQueueWithBackend(nil, fb, nil, Config{Concurrency: 4, Debounce: 0})

	const total = 8000
	start := time.Now()
	for i := 0; i < total; i++ {
		q.Enqueue("0", fmt.Sprintf("photo-%05d.jpg", i), "/tmp/nonexistent", 1024)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("enqueuing %d tasks took too long: %v", total, elapsed)
	}

	// 等待 4 个 worker 进入执行态
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if q.Stats().Active == 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 8000 个排队任务绝不能派生数千阻塞协程（应仅增加 ~4 个 worker）
	if delta := runtime.NumGoroutine() - baseGoroutines; delta > 40 {
		t.Fatalf("goroutine explosion detected: delta=%d (base=%d)", delta, baseGoroutines)
	}

	st := q.Stats()
	if st.Total != total || st.Active != 4 || st.Queued != total-4 {
		t.Fatalf("unexpected stats for 8000 tasks: %+v", st)
	}

	view := q.ListLimit(120)
	if len(view) != 120 {
		t.Fatalf("expected ListLimit(120) to return 120 tasks, got %d", len(view))
	}
	activeInView := 0
	for i := 0; i < 4; i++ {
		if view[i].State != StateQueued {
			activeInView++
		}
	}
	if activeInView != 4 {
		t.Fatalf("expected 4 running tasks prioritized first in ListLimit, got %d", activeInView)
	}

	closeStart := time.Now()
	q.Close()
	if elapsed := time.Since(closeStart); elapsed > 2*time.Second {
		t.Fatalf("Queue.Close() took too long with 8000 pending tasks: %v", elapsed)
	}
}

func TestQueue_RetryableEC115SliceBoundsAndListLimitDoneWindow(t *testing.T) {
	if !isRetryableUploadErr(errors.New("115 秒传初始化失败: runtime error: slice bounds out of range [:7979] with capacity 144")) {
		t.Fatalf("ec115 transient slice bounds error should be retryable")
	}

	// 验证当存在大量 queued 与若干 done 任务时，ListLimit(120) 会为最近完成记录预留窗口
	blockCh := make(chan struct{})
	var completed atomic.Int32
	fb := &fakeBackend{
		fn: func(ctx context.Context, _, name, _ string, _ func(pan115.UploadProgress)) (pan115.UploadResult, error) {
			if completed.Add(1) <= 5 {
				return pan115.UploadResult{FileID: "f-" + name, PickCode: "pc-" + name}, nil
			}
			select {
			case <-blockCh:
				return pan115.UploadResult{FileID: "f", PickCode: "p"}, nil
			case <-ctx.Done():
				return pan115.UploadResult{}, ctx.Err()
			}
		},
	}
	q := NewQueueWithBackend(nil, fb, nil, Config{Concurrency: 2, Debounce: 0})
	defer func() {
		close(blockCh)
		q.Close()
	}()

	for i := 0; i < 300; i++ {
		q.Enqueue("0", fmt.Sprintf("f-%03d.bin", i), "/tmp/unused", 128)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := q.Stats()
		if st.Done == 5 && st.Active == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	view := q.ListLimit(120)
	if len(view) != 120 {
		t.Fatalf("expected 120 tasks in ListLimit, got %d", len(view))
	}
	doneInView := 0
	for _, tk := range view {
		if tk.State == StateDone {
			doneInView++
		}
	}
	if doneInView != 5 {
		t.Fatalf("expected all 5 recent done tasks visible in ListLimit(120), got %d", doneInView)
	}
	// 小 limit 边界安全检查
	for _, lim := range []int{1, 10, 29} {
		if got := q.ListLimit(lim); len(got) != lim {
			t.Fatalf("ListLimit(%d) len = %d, want %d", lim, len(got), lim)
		}
	}

	// RecoverDirty 兜底过滤 OS 探测文件
	st := vfs.NewStagingStore(t.TempDir(), 10<<20)
	defer st.Close()
	pe, _ := st.CreateOrReplace("0", "._junk.jpg", "", true)
	_, _ = st.CloseWriter(pe.ID)
	re, _ := st.CreateOrReplace("0", "real.jpg", "", true)
	_, _ = st.CloseWriter(re.ID)
	qRec := NewQueueWithBackend(nil, fb, st, Config{Concurrency: 1, Debounce: 0})
	defer qRec.Close()
	if n := qRec.RecoverDirty(); n != 1 {
		t.Fatalf("RecoverDirty() = %d, want 1 (probe filtered)", n)
	}
	if _, exists := st.Lookup("0", "._junk.jpg"); exists {
		t.Fatalf("RecoverDirty should remove OS probe entry from staging")
	}
}

func TestQueue_HotConfigureConcurrencyScaleUpDownAndClose(t *testing.T) {
	gate := make(chan struct{})
	var running atomic.Int32
	var maxRunning atomic.Int32
	fb := &fakeBackend{
		fn: func(ctx context.Context, _, name, _ string, _ func(pan115.UploadProgress)) (pan115.UploadResult, error) {
			cur := running.Add(1)
			for {
				prev := maxRunning.Load()
				if cur <= prev || maxRunning.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer running.Add(-1)
			select {
			case <-gate:
				return pan115.UploadResult{FileID: "fid-" + name, PickCode: "pc-" + name}, nil
			case <-ctx.Done():
				return pan115.UploadResult{}, ctx.Err()
			}
		},
	}

	q := NewQueueWithBackend(nil, fb, nil, Config{Concurrency: 1, Debounce: 0})
	defer q.Close()
	if q.Concurrency() != 1 {
		t.Fatalf("initial Concurrency() = %d, want 1", q.Concurrency())
	}

	for i := 0; i < 6; i++ {
		q.Enqueue("0", fmt.Sprintf("batch1-%d.bin", i), "/tmp/unused", 64)
	}

	waitFor := func(cond func() bool, desc string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if cond() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timeout waiting for %s (running=%d stats=%+v)", desc, running.Load(), q.Stats())
	}

	waitFor(func() bool { return running.Load() == 1 }, "1 initial active worker")
	time.Sleep(40 * time.Millisecond)
	if running.Load() != 1 {
		t.Fatalf("expected concurrency capped at 1 before scale-up, got %d", running.Load())
	}

	// 热扩容至 4：应立即启动 3 个新 worker 并并发处理 4 个在途任务
	q.Configure(4, -1)
	if q.Concurrency() != 4 {
		t.Fatalf("after scale-up Concurrency() = %d, want 4", q.Concurrency())
	}
	waitFor(func() bool { return running.Load() == 4 }, "4 active workers after hot scale-up")

	// 热缩容至 1：不应打断已在途的 4 个任务
	q.Configure(1, -1)
	if q.Concurrency() != 1 {
		t.Fatalf("after scale-down Concurrency() = %d, want 1", q.Concurrency())
	}
	time.Sleep(40 * time.Millisecond)
	if running.Load() != 4 {
		t.Fatalf("scale-down must not cancel in-flight uploads, got running=%d", running.Load())
	}

	// 放行第一批任务，全部完成后多余 worker 应优雅退出
	close(gate)
	waitFor(func() bool { return q.Stats().Done == 6 && running.Load() == 0 }, "batch1 completion")

	// 第二批使用新的阻塞 gate，验证缩容后仅剩 1 路并发
	gate2 := make(chan struct{})
	fb.fn = func(ctx context.Context, _, name, _ string, _ func(pan115.UploadProgress)) (pan115.UploadResult, error) {
		running.Add(1)
		defer running.Add(-1)
		select {
		case <-gate2:
			return pan115.UploadResult{FileID: "fid-" + name, PickCode: "pc-" + name}, nil
		case <-ctx.Done():
			return pan115.UploadResult{}, ctx.Err()
		}
	}
	for i := 0; i < 3; i++ {
		q.Enqueue("0", fmt.Sprintf("batch2-%d.bin", i), "/tmp/unused", 64)
	}
	waitFor(func() bool { return running.Load() == 1 }, "1 active worker in batch2")
	time.Sleep(60 * time.Millisecond)
	if got := running.Load(); got != 1 {
		t.Fatalf("expected scaled-down queue to run only 1 worker, got %d", got)
	}
	close(gate2)
	waitFor(func() bool { return q.Stats().Done == 9 }, "batch2 completion")
}

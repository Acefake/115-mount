package upload

import (
	"context"
	"os"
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
		OnUploaded: func(_, _ string, _ int64) {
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
		if uploaded.Load() >= totalFiles {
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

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

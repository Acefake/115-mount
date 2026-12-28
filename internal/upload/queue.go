package upload

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
)

// TaskState 描述上传任务状态。
type TaskState string

const (
	StateQueued    TaskState = "queued"
	StateHashing   TaskState = "hashing"
	StateUploading TaskState = "uploading"
	StateDone      TaskState = "done"
	StateError     TaskState = "error"
)

// Task 描述一条后台异步上传/秒传任务。
type Task struct {
	ID         string    `json:"id"`
	ParentCID  string    `json:"parent_cid"`
	FileName   string    `json:"file_name"`
	Size       int64     `json:"size"`
	LocalPath  string    `json:"local_path"`
	SHA1       string    `json:"sha1,omitempty"`
	RapidHit   bool      `json:"rapid_hit"`
	State      TaskState `json:"state"`
	Error      string    `json:"error,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	FinishedAt time.Time `json:"finished_at,omitempty"`
}

// Queue 管理异步后台上传队列（前台写入本地暂存盘即刻返回，后台计算 SHA1 并走 115 秒传）。
type Queue struct {
	api   *pan115.CachedClient
	ch    chan string
	seq   atomic.Int64
	mu    sync.RWMutex
	tasks map[string]*Task
	order []string
}

// NewQueue 创建并启动后台上传工作协程。
func NewQueue(api *pan115.CachedClient) *Queue {
	q := &Queue{
		api:   api,
		ch:    make(chan string, 128),
		tasks: make(map[string]*Task),
	}
	go q.worker()
	return q
}

// Enqueue 将本地暂存文件加入异步上传队列。
func (q *Queue) Enqueue(parentCID, fileName, localPath string, size int64) Task {
	id := fmt.Sprintf("up-%d-%d", time.Now().Unix(), q.seq.Add(1))
	t := &Task{
		ID:        id,
		ParentCID: parentCID,
		FileName:  fileName,
		Size:      size,
		LocalPath: localPath,
		State:     StateQueued,
		CreatedAt: time.Now(),
	}
	q.mu.Lock()
	q.tasks[id] = t
	q.order = append([]string{id}, q.order...)
	if len(q.order) > 100 {
		drop := q.order[len(q.order)-1]
		q.order = q.order[:len(q.order)-1]
		delete(q.tasks, drop)
	}
	q.mu.Unlock()

	select {
	case q.ch <- id:
	default:
	}
	return *t
}

// Retry 重试失败的上传任务。
func (q *Queue) Retry(id string) error {
	q.mu.Lock()
	t, ok := q.tasks[id]
	if !ok {
		q.mu.Unlock()
		return fmt.Errorf("未找到上传任务 %s", id)
	}
	t.State = StateQueued
	t.Error = ""
	q.mu.Unlock()
	select {
	case q.ch <- id:
	default:
	}
	return nil
}

// List 返回最近的上传任务列表。
func (q *Queue) List() []Task {
	q.mu.RLock()
	defer q.mu.RUnlock()
	out := make([]Task, 0, len(q.order))
	for _, id := range q.order {
		if t, ok := q.tasks[id]; ok {
			out = append(out, *t)
		}
	}
	return out
}

func (q *Queue) worker() {
	for id := range q.ch {
		q.process(id)
	}
}

func (q *Queue) process(id string) {
	q.mu.Lock()
	t, ok := q.tasks[id]
	if !ok {
		q.mu.Unlock()
		return
	}
	t.State = StateHashing
	localPath := t.LocalPath
	parentCID := t.ParentCID
	fileName := t.FileName
	q.mu.Unlock()

	hashHex, size, err := fileSHA1(localPath)
	if err != nil {
		q.markErr(id, fmt.Sprintf("计算 SHA1 失败: %v", err))
		return
	}

	q.mu.Lock()
	if t, ok := q.tasks[id]; ok {
		t.SHA1 = hashHex
		t.Size = size
		t.State = StateUploading
	}
	q.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	hit, err := q.api.Raw().TryRapidUpload(ctx, parentCID, fileName, size, hashHex)
	if err != nil {
		q.markErr(id, fmt.Sprintf("秒传请求失败: %v", err))
		return
	}
	if !hit {
		q.markErr(id, "115 未命中秒传（暂存文件已保留，可稍后重试或通过 115 客户端上传）")
		return
	}

	q.api.InvalidateDir(parentCID)
	_ = os.Remove(localPath)

	q.mu.Lock()
	if t, ok := q.tasks[id]; ok {
		t.RapidHit = true
		t.State = StateDone
		t.FinishedAt = time.Now()
	}
	q.mu.Unlock()
}

func (q *Queue) markErr(id, msg string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if t, ok := q.tasks[id]; ok {
		t.State = StateError
		t.Error = msg
		t.FinishedAt = time.Now()
	}
}

func fileSHA1(p string) (string, int64, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha1.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

package upload

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/vfs"
)

// TaskState 描述上传任务状态。
type TaskState string

const (
	StateQueued     TaskState = "queued"
	StateHashing    TaskState = "hashing"
	StateRapidCheck TaskState = "rapid_check"
	StateUploading  TaskState = "uploading"
	StateCompleting TaskState = "completing"
	StateDone       TaskState = "done"
	StateError      TaskState = "error"
	StateCanceled   TaskState = "canceled"

	maxUploadAutoRetries = 3
)

// Task 描述一条后台异步上传/秒传任务。
type Task struct {
	ID         string    `json:"id"`
	StagedID   string    `json:"staged_id,omitempty"`
	Generation uint64    `json:"generation,omitempty"`
	ParentCID  string    `json:"parent_cid"`
	FileName   string    `json:"file_name"`
	Size       int64     `json:"size"`
	Uploaded   int64     `json:"uploaded"`
	SpeedBPS   int64     `json:"speed_bps"`
	LocalPath  string    `json:"local_path"`
	SHA1       string    `json:"sha1,omitempty"`
	RapidHit   bool      `json:"rapid_hit"`
	State      TaskState `json:"state"`
	Error      string    `json:"error,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	FinishedAt time.Time `json:"finished_at,omitempty"`
}

// QueueStats 汇总上传队列各状态计数，供管理面板在万级队列下 O(1) 展示总览。
type QueueStats struct {
	Total    int `json:"total"`
	Queued   int `json:"queued"`
	Active   int `json:"active"`
	Done     int `json:"done"`
	Error    int `json:"error"`
	Canceled int `json:"canceled"`
}

// Config 配置异步上传队列的并发与防抖策略。
type Config struct {
	Concurrency int
	Debounce    time.Duration
	OnUploaded  func(fileName, localPath, pickCode string, size int64)
}

type taskRuntime struct {
	task   *Task
	cancel context.CancelFunc
	timer  *time.Timer
}

type stgLockEntry struct {
	mu   sync.Mutex
	refs int
}

// Queue 管理带防抖、同文件串行、瞬态自动重试、并发控制与优雅关闭的异步上传队列。
type Queue struct {
	api        *pan115.CachedClient
	backend    pan115.UploadBackend
	staging    *vfs.StagingStore
	onUploaded func(fileName, localPath, pickCode string, size int64)

	seq atomic.Int64
	mu  sync.RWMutex

	tasks       map[string]*taskRuntime
	running     map[string]*taskRuntime  // 当前处于工作协程执行中的任务（最多 concurrency 个），保障 TotalSpeedBPS 与活跃展示 O(1)
	order       []string                 // 按入队时间正序追加（O(1)），展示时倒序读取；按批惰性压缩
	terminalQ   []string                 // 进入终态的任务 ID 队列，支持 O(1) 均摊历史裁剪
	terminalHd  int
	stats       QueueStats               // 增量维护的各状态计数，保障 Stats() 与入队检查 O(1)
	activeByStg map[string]string        // stagedID -> taskID
	stgLocks    map[string]*stgLockEntry // 引用计数串行化同一 stagedID 的真实上传，防止双任务竞态与表泄漏

	debounce time.Duration

	pendingMu     sync.Mutex
	pendingCond   *sync.Cond
	pending       []string // 无界 FIFO 待调度队列，避免超过 1024 文件时产生数千阻塞协程
	pendingHead   int
	pendingClosed bool
	targetWorkers int
	liveWorkers   int

	done   chan struct{}
	closed bool
	wg     sync.WaitGroup
}

// NewQueue 创建并启动后台上传工作池（兼容旧签名，默认 4 路并发无外部暂存）。
func NewQueue(api *pan115.CachedClient) *Queue {
	var backend pan115.UploadBackend
	if api != nil {
		backend = pan115.NewDriverUploader(api, pan115.DriverUploaderConfig{PartSizeMB: 16})
	}
	return NewQueueWithBackend(api, backend, nil, Config{
		Concurrency: 4,
		Debounce:    2 * time.Second,
	})
}

// NewQueueWithBackend 创建完整版异步上传队列。
func NewQueueWithBackend(api *pan115.CachedClient, backend pan115.UploadBackend, staging *vfs.StagingStore, cfg Config) *Queue {
	conc := cfg.Concurrency
	if conc < 1 {
		conc = 4
	}
	if conc > 8 {
		conc = 8
	}
	debounce := cfg.Debounce
	if debounce < 0 {
		debounce = 0
	}
	q := &Queue{
		api:         api,
		backend:     backend,
		staging:     staging,
		onUploaded:  cfg.OnUploaded,
		tasks:       make(map[string]*taskRuntime),
		running:     make(map[string]*taskRuntime),
		activeByStg: make(map[string]string),
		stgLocks:    make(map[string]*stgLockEntry),
		debounce:      debounce,
		targetWorkers: conc,
		liveWorkers:   conc,
		done:          make(chan struct{}),
	}
	q.pendingCond = sync.NewCond(&q.pendingMu)
	for i := 0; i < conc; i++ {
		q.wg.Add(1)
		go q.worker()
	}
	return q
}

func (q *Queue) acquireStagedLock(stagedID string) func() {
	q.mu.Lock()
	entry, ok := q.stgLocks[stagedID]
	if !ok {
		entry = &stgLockEntry{}
		q.stgLocks[stagedID] = entry
	}
	entry.refs++
	q.mu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		q.mu.Lock()
		entry.refs--
		if entry.refs <= 0 && q.stgLocks[stagedID] == entry {
			delete(q.stgLocks, stagedID)
		}
		q.mu.Unlock()
	}
}

// Configure 热更新上传并发路数（1..8）与防抖窗口；扩容立即起新 worker，缩容在在途任务完成后优雅退出。
func (q *Queue) Configure(concurrency int, debounce time.Duration) {
	if concurrency > 0 {
		if concurrency > 8 {
			concurrency = 8
		}
		q.pendingMu.Lock()
		if !q.pendingClosed {
			q.targetWorkers = concurrency
			for q.liveWorkers < q.targetWorkers {
				q.liveWorkers++
				q.wg.Add(1)
				go q.worker()
			}
			q.pendingCond.Broadcast()
		}
		q.pendingMu.Unlock()
	}
	if debounce >= 0 {
		q.mu.Lock()
		q.debounce = debounce
		q.mu.Unlock()
	}
}

// Concurrency 返回当前目标并发上传路数。
func (q *Queue) Concurrency() int {
	q.pendingMu.Lock()
	defer q.pendingMu.Unlock()
	return q.targetWorkers
}

// RecoverDirty 扫描 StagingStore 中未完成的 dirty 条目并重新入队（用于崩溃/重启恢复，同时兜底过滤 OS 虚拟探测文件）。
func (q *Queue) RecoverDirty() int {
	if q.staging == nil {
		return 0
	}
	items := q.staging.ListDirty()
	recovered := 0
	for _, e := range items {
		if vfs.IsOSProbeName(e.Name) {
			q.staging.Remove(e.ParentCID, e.Name)
			continue
		}
		q.EnqueueStaged(e, false)
		recovered++
	}
	return recovered
}

// Enqueue 将本地文件直接加入异步上传队列（向后兼容旧调用）。
func (q *Queue) Enqueue(parentCID, fileName, localPath string, size int64) Task {
	return q.enqueueInternal("", 0, parentCID, fileName, localPath, size, false)
}

// EnqueueStaged 将暂存条目加入防抖上传队列；若同条目已有旧版本上传则自动取消旧任务。
func (q *Queue) EnqueueStaged(entry vfs.StagedEntry, debounce bool) Task {
	return q.enqueueInternal(entry.ID, entry.Generation, entry.ParentCID, entry.Name, entry.LocalPath, entry.Size, debounce)
}

func (q *Queue) accountStateLocked(st TaskState, delta int) {
	q.stats.Total += delta
	switch st {
	case StateQueued:
		q.stats.Queued += delta
	case StateHashing, StateRapidCheck, StateUploading, StateCompleting:
		q.stats.Active += delta
	case StateDone:
		q.stats.Done += delta
	case StateError:
		q.stats.Error += delta
	case StateCanceled:
		q.stats.Canceled += delta
	}
}

func (q *Queue) setStateLocked(rt *taskRuntime, next TaskState) {
	if rt.task.State == next {
		return
	}
	wasTerminal := isTerminalState(rt.task.State)
	q.accountStateLocked(rt.task.State, -1)
	rt.task.State = next
	q.accountStateLocked(next, 1)
	if !wasTerminal && isTerminalState(next) {
		q.terminalQ = append(q.terminalQ, rt.task.ID)
	}
}

func (q *Queue) enqueueInternal(stagedID string, gen uint64, parentCID, fileName, localPath string, size int64, useDebounce bool) Task {
	id := fmt.Sprintf("up-%d-%d", time.Now().Unix(), q.seq.Add(1))
	t := &Task{
		ID:         id,
		StagedID:   stagedID,
		Generation: gen,
		ParentCID:  parentCID,
		FileName:   fileName,
		Size:       size,
		LocalPath:  localPath,
		State:      StateQueued,
		CreatedAt:  time.Now(),
	}
	rt := &taskRuntime{task: t}

	var prevCancel context.CancelFunc
	var prevTimer *time.Timer
	q.mu.Lock()
	if q.closed {
		t.State = StateCanceled
		t.Error = "上传队列已关闭"
		q.mu.Unlock()
		return *t
	}
	if stagedID != "" {
		if oldID, ok := q.activeByStg[stagedID]; ok {
			if oldRT, exists := q.tasks[oldID]; exists {
				prevCancel = oldRT.cancel
				prevTimer = oldRT.timer
				oldRT.timer = nil
				if isActiveState(oldRT.task.State) {
					q.setStateLocked(oldRT, StateCanceled)
					oldRT.task.Error = "已被新版本覆盖"
					oldRT.task.FinishedAt = time.Now()
					oldRT.task.SpeedBPS = 0
				}
			}
		}
		q.activeByStg[stagedID] = id
	}
	q.tasks[id] = rt
	q.accountStateLocked(t.State, 1)
	q.order = append(q.order, id)
	q.trimHistoryLocked()
	wait := time.Duration(0)
	if useDebounce {
		wait = q.debounce
	}
	if wait > 0 {
		rt.timer = time.AfterFunc(wait, func() {
			q.dispatch(id)
		})
	}
	snapshot := *t
	q.mu.Unlock()

	if prevTimer != nil {
		prevTimer.Stop()
	}
	if prevCancel != nil {
		prevCancel()
	}
	if wait == 0 {
		q.dispatch(id)
	}
	return snapshot
}

func isActiveState(st TaskState) bool {
	switch st {
	case StateQueued, StateHashing, StateRapidCheck, StateUploading, StateCompleting:
		return true
	default:
		return false
	}
}

func isTerminalState(st TaskState) bool {
	return st == StateDone || st == StateCanceled || st == StateError
}

func (q *Queue) dispatch(id string) {
	q.mu.RLock()
	rt, ok := q.tasks[id]
	closed := q.closed
	isQueued := ok && rt.task.State == StateQueued
	q.mu.RUnlock()
	if closed || !isQueued {
		return
	}
	q.pendingMu.Lock()
	if q.pendingClosed {
		q.pendingMu.Unlock()
		return
	}
	q.pending = append(q.pending, id)
	q.pendingCond.Signal()
	q.pendingMu.Unlock()
}

// trimHistoryLocked 仅裁剪已结束的终态历史记录（最多保留 200 条终态），绝不删除排队中或上传中的活跃任务。
// 借助 terminalQ 实现 O(1) 均摊裁剪，仅在 order 中死条目累积超过 256 时批量压缩一次切片。
func (q *Queue) trimHistoryLocked() {
	const maxTerminalHistory = 200
	terminalCount := q.stats.Done + q.stats.Error + q.stats.Canceled
	if terminalCount <= maxTerminalHistory {
		return
	}
	toDrop := terminalCount - maxTerminalHistory
	for toDrop > 0 && q.terminalHd < len(q.terminalQ) {
		id := q.terminalQ[q.terminalHd]
		q.terminalQ[q.terminalHd] = ""
		q.terminalHd++
		rt, ok := q.tasks[id]
		if !ok || !isTerminalState(rt.task.State) {
			continue
		}
		if rt.timer != nil {
			rt.timer.Stop()
			rt.timer = nil
		}
		q.accountStateLocked(rt.task.State, -1)
		delete(q.tasks, id)
		toDrop--
	}
	if q.terminalHd >= len(q.terminalQ) {
		q.terminalQ = q.terminalQ[:0]
		q.terminalHd = 0
	} else if q.terminalHd >= 512 && q.terminalHd*2 >= len(q.terminalQ) {
		rem := len(q.terminalQ) - q.terminalHd
		copy(q.terminalQ[:rem], q.terminalQ[q.terminalHd:])
		for i := rem; i < len(q.terminalQ); i++ {
			q.terminalQ[i] = ""
		}
		q.terminalQ = q.terminalQ[:rem]
		q.terminalHd = 0
	}
	if len(q.order) > len(q.tasks)+256 {
		kept := make([]string, 0, len(q.tasks))
		for _, id := range q.order {
			if _, ok := q.tasks[id]; ok {
				kept = append(kept, id)
			}
		}
		q.order = kept
	}
}

// CancelByStagedID 取消某个暂存条目对应的排队中或进行中上传任务（用于重命名/删除）。
func (q *Queue) CancelByStagedID(stagedID string) {
	if stagedID == "" {
		return
	}
	q.mu.Lock()
	id, ok := q.activeByStg[stagedID]
	delete(q.activeByStg, stagedID)
	q.mu.Unlock()
	if ok {
		_ = q.Cancel(id)
	}
}

// Cancel 取消指定 ID 的上传任务。
func (q *Queue) Cancel(id string) error {
	var cancelFn context.CancelFunc
	var timer *time.Timer
	var stagedID string
	var gen uint64

	q.mu.Lock()
	rt, ok := q.tasks[id]
	if !ok {
		q.mu.Unlock()
		return fmt.Errorf("未找到上传任务 %s", id)
	}
	if rt.task.State == StateDone || rt.task.State == StateCanceled {
		q.mu.Unlock()
		return nil
	}
	cancelFn = rt.cancel
	timer = rt.timer
	rt.timer = nil
	q.setStateLocked(rt, StateCanceled)
	rt.task.Error = "已手动取消"
	rt.task.SpeedBPS = 0
	rt.task.FinishedAt = time.Now()
	stagedID = rt.task.StagedID
	gen = rt.task.Generation
	if stagedID != "" && q.activeByStg[stagedID] == id {
		delete(q.activeByStg, stagedID)
	}
	q.trimHistoryLocked()
	q.mu.Unlock()

	if timer != nil {
		timer.Stop()
	}
	if cancelFn != nil {
		cancelFn()
	}
	if q.staging != nil && stagedID != "" {
		q.staging.MarkDirty(stagedID, gen)
	}
	return nil
}

// Retry 重试失败或已取消的上传任务。
func (q *Queue) Retry(id string) error {
	var prevCancel context.CancelFunc
	var prevTimer *time.Timer
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return errors.New("上传队列已关闭")
	}
	rt, ok := q.tasks[id]
	if !ok {
		q.mu.Unlock()
		return fmt.Errorf("未找到上传任务 %s", id)
	}
	if rt.task.State != StateError && rt.task.State != StateCanceled {
		q.mu.Unlock()
		return nil
	}
	if rt.task.StagedID != "" {
		if activeID, exists := q.activeByStg[rt.task.StagedID]; exists && activeID != id {
			if activeRT, ok := q.tasks[activeID]; ok {
				prevCancel = activeRT.cancel
				prevTimer = activeRT.timer
				activeRT.timer = nil
				if isActiveState(activeRT.task.State) {
					q.setStateLocked(activeRT, StateCanceled)
					activeRT.task.Error = "已被重试任务替代"
					activeRT.task.SpeedBPS = 0
					activeRT.task.FinishedAt = time.Now()
				}
			}
		}
		q.activeByStg[rt.task.StagedID] = id
	}
	q.setStateLocked(rt, StateQueued)
	rt.task.Error = ""
	rt.task.Uploaded = 0
	rt.task.SpeedBPS = 0
	rt.task.FinishedAt = time.Time{}
	q.mu.Unlock()
	if prevTimer != nil {
		prevTimer.Stop()
	}
	if prevCancel != nil {
		prevCancel()
	}
	q.dispatch(id)
	return nil
}

// ClearDone 清理所有已完成或已取消的历史记录。
func (q *Queue) ClearDone() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	kept := make([]string, 0, len(q.order))
	removed := 0
	for _, id := range q.order {
		rt, ok := q.tasks[id]
		if !ok {
			continue
		}
		if rt.task.State == StateDone || rt.task.State == StateCanceled {
			q.accountStateLocked(rt.task.State, -1)
			delete(q.tasks, id)
			removed++
			continue
		}
		kept = append(kept, id)
	}
	q.order = kept
	// 仅保留仍在 q.tasks 中的终态失败任务，避免清空后超限失败记录无法被 trimHistoryLocked 裁剪。
	keptTerm := make([]string, 0, len(q.terminalQ))
	for i := q.terminalHd; i < len(q.terminalQ); i++ {
		tid := q.terminalQ[i]
		if rt, ok := q.tasks[tid]; ok && isTerminalState(rt.task.State) {
			keptTerm = append(keptTerm, tid)
		}
	}
	q.terminalQ = keptTerm
	q.terminalHd = 0
	return removed
}

// Stats 返回队列各状态汇总计数（O(1)）。
func (q *Queue) Stats() QueueStats {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.stats
}

// TotalSpeedBPS 返回当前所有正在上传任务的实时总速率（字节/秒，O(concurrency)）。
func (q *Queue) TotalSpeedBPS() int64 {
	q.mu.RLock()
	defer q.mu.RUnlock()
	var sum int64
	for _, rt := range q.running {
		if rt.task.State == StateUploading {
			sum += rt.task.SpeedBPS
		}
	}
	return sum
}

// List 返回最近的上传任务列表（新任务在前）。
func (q *Queue) List() []Task {
	q.mu.RLock()
	defer q.mu.RUnlock()
	out := make([]Task, 0, len(q.order))
	for i := len(q.order) - 1; i >= 0; i-- {
		if rt, ok := q.tasks[q.order[i]]; ok {
			out = append(out, *rt.task)
		}
	}
	return out
}

// ListLimit 返回有界的上传任务视图（默认优先展示全部进行中任务、失败任务，再补充最近排队与终态任务，避免万级队列下前端卡死）。
func (q *Queue) ListLimit(limit int) []Task {
	if limit <= 0 {
		return q.List()
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	out := make([]Task, 0, min(limit, len(q.order)))
	added := make(map[string]struct{}, min(limit, len(q.order)))

	// 1. 优先展示所有正在执行的任务（上传中/秒传校验/哈希/落盘），按创建时间稳定排序，避免面板每 3 秒抖动换位。
	if len(q.running) > 0 {
		active := make([]Task, 0, len(q.running))
		for _, rt := range q.running {
			if isActiveState(rt.task.State) {
				active = append(active, *rt.task)
			}
		}
		sort.Slice(active, func(i, j int) bool {
			if !active[i].CreatedAt.Equal(active[j].CreatedAt) {
				return active[i].CreatedAt.After(active[j].CreatedAt)
			}
			return active[i].ID > active[j].ID
		})
		for _, t := range active {
			if len(out) >= limit {
				break
			}
			out = append(out, t)
			added[t.ID] = struct{}{}
		}
	}
	// 2. 其次展示失败任务（仅在存在失败任务时扫描，便于用户一眼发现并重试）
	if q.stats.Error > 0 {
		for i := len(q.order) - 1; i >= 0 && len(out) < limit; i-- {
			id := q.order[i]
			if _, dup := added[id]; dup {
				continue
			}
			if rt, ok := q.tasks[id]; ok && rt.task.State == StateError {
				out = append(out, *rt.task)
				added[id] = struct{}{}
			}
		}
	}
	// 3. 接着展示最早即将出队的一批排队任务与最新终态记录；当排队数远大于 limit 时，
	// 为最新完成/取消记录预留小窗口，避免界面被排队任务占满而看不到刚传完的文件。
	reserveTerminal := 0
	if q.stats.Done+q.stats.Canceled > 0 && q.stats.Queued > 0 && limit >= 30 {
		remaining := limit - len(out)
		if remaining > 10 {
			reserveTerminal = min(20, remaining/5)
			if avail := q.stats.Done + q.stats.Canceled; reserveTerminal > avail {
				reserveTerminal = avail
			}
		}
	}
	queuedCap := limit - reserveTerminal
	if q.stats.Queued > 0 {
		for i := 0; i < len(q.order) && len(out) < queuedCap; i++ {
			id := q.order[i]
			if _, dup := added[id]; dup {
				continue
			}
			if rt, ok := q.tasks[id]; ok && rt.task.State == StateQueued {
				out = append(out, *rt.task)
				added[id] = struct{}{}
			}
		}
	}
	if q.stats.Done+q.stats.Canceled > 0 {
		// 倒序扫描 terminalQ（O(<=200) 且按实际完成顺序最新在前），避免万级排队时扫整条 q.order。
		for i := len(q.terminalQ) - 1; i >= q.terminalHd && len(out) < limit; i-- {
			id := q.terminalQ[i]
			if _, dup := added[id]; dup {
				continue
			}
			if rt, ok := q.tasks[id]; ok && (rt.task.State == StateDone || rt.task.State == StateCanceled) {
				out = append(out, *rt.task)
				added[id] = struct{}{}
			}
		}
	}
	// 若终态条数少于预留窗口，再把空余名额补给排队任务。
	if q.stats.Queued > 0 && len(out) < limit {
		for i := 0; i < len(q.order) && len(out) < limit; i++ {
			id := q.order[i]
			if _, dup := added[id]; dup {
				continue
			}
			if rt, ok := q.tasks[id]; ok && rt.task.State == StateQueued {
				out = append(out, *rt.task)
				added[id] = struct{}{}
			}
		}
	}
	return out
}

// Close 优雅停止防抖定时器、取消进行中上传并等待 worker 收敛（未完成条目仍留在 StagingStore 供下次恢复）。
func (q *Queue) Close() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	var cancels []context.CancelFunc
	var timers []*time.Timer
	for _, rt := range q.tasks {
		if rt.timer != nil {
			timers = append(timers, rt.timer)
			rt.timer = nil
		}
		if rt.cancel != nil {
			cancels = append(cancels, rt.cancel)
		}
	}
	q.mu.Unlock()
	for _, t := range timers {
		t.Stop()
	}
	for _, fn := range cancels {
		fn()
	}
	close(q.done)
	q.pendingMu.Lock()
	q.pendingClosed = true
	q.pending = nil
	q.pendingHead = 0
	q.pendingCond.Broadcast()
	q.pendingMu.Unlock()
	q.wg.Wait()
}

func (q *Queue) popPending() (string, bool) {
	q.pendingMu.Lock()
	defer q.pendingMu.Unlock()
	for {
		if q.pendingClosed || q.liveWorkers > q.targetWorkers {
			q.liveWorkers--
			return "", false
		}
		if q.pendingHead < len(q.pending) {
			break
		}
		q.pendingCond.Wait()
	}
	id := q.pending[q.pendingHead]
	q.pending[q.pendingHead] = "" // 释放字符串引用便于 GC
	q.pendingHead++
	if q.pendingHead >= len(q.pending) {
		q.pending = q.pending[:0]
		q.pendingHead = 0
	} else if q.pendingHead >= 1024 && q.pendingHead*2 >= len(q.pending) {
		rem := len(q.pending) - q.pendingHead
		copy(q.pending[:rem], q.pending[q.pendingHead:])
		for i := rem; i < len(q.pending); i++ {
			q.pending[i] = ""
		}
		q.pending = q.pending[:rem]
		q.pendingHead = 0
	}
	return id, true
}

func (q *Queue) worker() {
	defer q.wg.Done()
	for {
		id, ok := q.popPending()
		if !ok {
			return
		}
		q.process(id)
	}
}

func isRetryableUploadErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, pan115.ErrAuthRequired) || os.IsNotExist(err) {
		return false
	}
	if errors.Is(err, pan115.ErrRateLimited) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "timeout") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "eof") ||
		strings.Contains(msg, "限频") ||
		strings.Contains(msg, "temporarily") ||
		strings.Contains(msg, "slice bounds out of range") ||
		strings.Contains(msg, "502") ||
		strings.Contains(msg, "503") ||
		strings.Contains(msg, "504") ||
		strings.Contains(msg, "429")
}

func (q *Queue) process(id string) {
	ctx, cancel := context.WithCancel(context.Background())

	q.mu.Lock()
	rt, ok := q.tasks[id]
	if q.closed || !ok || rt.task.State != StateQueued {
		q.mu.Unlock()
		cancel()
		return
	}
	rt.cancel = cancel
	q.setStateLocked(rt, StateHashing)
	q.running[id] = rt
	stagedID := rt.task.StagedID
	gen := rt.task.Generation
	parentCID := rt.task.ParentCID
	fileName := rt.task.FileName
	localPath := rt.task.LocalPath
	q.mu.Unlock()

	defer func() {
		cancel()
		q.mu.Lock()
		delete(q.running, id)
		if cur, exists := q.tasks[id]; exists {
			cur.cancel = nil
		}
		if stagedID != "" && q.activeByStg[stagedID] == id {
			delete(q.activeByStg, stagedID)
		}
		q.trimHistoryLocked()
		q.mu.Unlock()
	}()

	// 同一 stagedID 严格串行，避免旧版本刚取消还在退场时新版本并发读写或重命名冲突。
	if stagedID != "" {
		releaseLock := q.acquireStagedLock(stagedID)
		defer releaseLock()
	}

	var releaseSnapshot func()
	if q.staging != nil && stagedID != "" {
		if !q.staging.MarkUploading(stagedID, gen, id) {
			q.markCanceled(id, "文件已被修改或移除，跳过旧版本上传")
			return
		}
		snapPath, _, rel, ok := q.staging.OpenFileSnapshot(stagedID, gen)
		if !ok {
			q.markCanceled(id, "暂存快照已被新版本替换，跳过上传")
			return
		}
		localPath = snapPath
		releaseSnapshot = rel
		defer releaseSnapshot()
	}

	if q.backend == nil {
		q.markErr(id, stagedID, gen, "上传引擎未初始化")
		return
	}

	var res pan115.UploadResult
	var err error
	for attempt := 0; attempt < maxUploadAutoRetries; attempt++ {
		if err = ctx.Err(); err != nil {
			break
		}
		res, err = q.backend.UploadFile(ctx, parentCID, fileName, localPath, func(p pan115.UploadProgress) {
			q.mu.Lock()
			defer q.mu.Unlock()
			cur, exists := q.tasks[id]
			if !exists || cur.task.State == StateCanceled {
				return
			}
			switch p.Stage {
			case "hashing":
				q.setStateLocked(cur, StateHashing)
			case "rapid_check":
				q.setStateLocked(cur, StateRapidCheck)
			case "uploading":
				q.setStateLocked(cur, StateUploading)
			case "completing":
				q.setStateLocked(cur, StateCompleting)
			}
			if p.Total > 0 {
				cur.task.Size = p.Total
			}
			cur.task.Uploaded = p.Uploaded
			cur.task.SpeedBPS = p.SpeedBPS
		})
		if err == nil {
			break
		}
		if errors.Is(err, context.Canceled) {
			break
		}
		if attempt+1 < maxUploadAutoRetries && isRetryableUploadErr(err) {
			backoff := time.Duration(1<<attempt) * time.Second
			t := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				t.Stop()
				err = ctx.Err()
			case <-q.done:
				t.Stop()
				err = context.Canceled
			case <-t.C:
			}
			if err != nil && errors.Is(err, context.Canceled) {
				break
			}
			continue
		}
		break
	}

	if err != nil {
		if errors.Is(err, context.Canceled) {
			q.markCanceled(id, "任务已取消")
			return
		}
		q.markErr(id, stagedID, gen, err.Error())
		return
	}

	var fileSize int64
	if info, statErr := os.Stat(localPath); statErr == nil {
		fileSize = info.Size()
	}

	if q.staging != nil && stagedID != "" {
		// 先在仍持有 snapshot 引用保护时触发头尾分片沉淀（即使 MarkClean 触发 LRU 淘汰也不会删掉正在读的快照）。
		if q.onUploaded != nil && res.PickCode != "" && fileSize > 0 {
			if pinPath, pinSize, pinRel, ok := q.staging.OpenFileSnapshot(stagedID, gen); ok {
				q.wg.Add(1)
				go func() {
					defer q.wg.Done()
					defer pinRel()
					q.onUploaded(fileName, pinPath, res.PickCode, pinSize)
				}()
			}
		}
		remoteID := res.FileID
		if remoteID == "" && res.PickCode != "" {
			remoteID = "pc:" + res.PickCode
		}
		if !q.staging.MarkClean(stagedID, gen, remoteID, res.PickCode) {
			q.markCanceled(id, "文件已被新版本取代")
			return
		}
	} else {
		// 兼容无 StagingStore 的旧调用
		if q.api != nil {
			q.api.InvalidateDir(parentCID)
		}
		_ = os.Remove(localPath)
	}

	q.mu.Lock()
	if cur, exists := q.tasks[id]; exists && cur.task.State != StateCanceled {
		cur.task.SHA1 = res.SHA1
		cur.task.RapidHit = res.RapidHit
		cur.task.Uploaded = cur.task.Size
		cur.task.SpeedBPS = 0
		q.setStateLocked(cur, StateDone)
		cur.task.FinishedAt = time.Now()
	}
	q.trimHistoryLocked()
	q.mu.Unlock()
}

func (q *Queue) markCanceled(id, msg string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if cur, ok := q.tasks[id]; ok {
		q.setStateLocked(cur, StateCanceled)
		if cur.task.Error == "" {
			cur.task.Error = msg
		}
		cur.task.SpeedBPS = 0
		cur.task.FinishedAt = time.Now()
	}
	q.trimHistoryLocked()
}

func (q *Queue) markErr(id, stagedID string, gen uint64, msg string) {
	if q.staging != nil && stagedID != "" {
		q.staging.MarkError(stagedID, gen, msg)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if cur, ok := q.tasks[id]; ok && cur.task.State != StateCanceled {
		q.setStateLocked(cur, StateError)
		cur.task.Error = msg
		cur.task.SpeedBPS = 0
		cur.task.FinishedAt = time.Now()
	}
	q.trimHistoryLocked()
}

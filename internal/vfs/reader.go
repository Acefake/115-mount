package vfs

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/provider"
)

const (
	chunkFetchTimeout     = 45 * time.Second
	prefetchChunkTimeout  = 30 * time.Second
	streamStepSize        = 64 << 10
	maxCDNConcurrent      = 3
	maxPrefetchCDN        = 2
	maxSeqShards          = 32
	maxSeqFilesPerShard   = 8
	maxSeqStreamsPerFile  = 4
	chunkCounterShards    = 16
	speedSubShards        = 16
	chunkPromoteMinGapSec = 5
	maxChunkResumeHops    = 8
)

type chunkKey struct {
	pickCode  string
	chunkSize int64
	index     int64
}

// chunkBuf 携带引用计数的分片缓冲区，保障异步 L2 落盘与并发流式读取期间绝不提前归还缓冲池。
type chunkBuf struct {
	data   []byte
	refs   atomic.Int32
	pooled bool
	poolSz int
}

func (cb *chunkBuf) retain() {
	cb.refs.Add(1)
}

func (cb *chunkBuf) release(c *ChunkCache) {
	if cb.refs.Add(-1) == 0 && cb.pooled && int64(cb.poolSz) == c.chunkSizeAtom.Load() && cap(cb.data) == cb.poolSz {
		b := cb.data[:cb.poolSz]
		c.chunkPool.Put(&b)
	}
}

type chunkEntry struct {
	key       chunkKey
	cb        *chunkBuf
	lastTouch atomic.Int64
}

type inflightCall struct {
	mu      sync.Mutex
	cond    *sync.Cond
	cb      *chunkBuf
	expect  int64
	filled  int64
	done    bool
	err     error
	waiters atomic.Int32
	pending atomic.Int32 // runFetch + 全部加入该 flight 的等待者；归零时释放 cb
}

func (call *inflightCall) releaseCaller(c *ChunkCache) {
	if call.pending.Add(-1) == 0 {
		if call.cb != nil {
			call.cb.release(c)
			call.cb = nil
		}
	}
}

type paddedCounter struct {
	v atomic.Uint64
	_ [56]byte
}

type paddedInt64 struct {
	v atomic.Int64
	_ [56]byte
}

type speedBucket struct {
	sec   atomic.Int64
	bytes atomic.Int64
	_     [48]byte
}

type seqStream struct {
	end     int64
	updated uint64
}

type seqTrackEntry struct {
	pickCode string
	streams  []seqStream
	lruElem  *list.Element
}

type seqShard struct {
	mu              sync.Mutex
	clock           uint64
	seqMap          map[string]*seqTrackEntry
	seqLRU          *list.List
	prefetchCancels map[string]context.CancelFunc
	_               [8]byte
}

// ChunkCache 提供 L1 内存 LRU（RLock 热读 + 分片计数 + 引用计数缓冲池）+ L2 磁盘 +
// 渐进流式 singleflight（首包即唤醒）+ 前台优先 CDN 并发调度 + 分片顺序预读。
type ChunkCache struct {
	api          provider.Provider
	streamClient *http.Client
	disk         *DiskCache

	throttleFn    atomic.Pointer[func() bool]
	chunkSizeAtom atomic.Int64
	readAheadAtom atomic.Int64
	coarseSec     atomic.Int64

	mu          sync.RWMutex
	closed      bool
	chunkSize   int64
	budgetBytes int64
	usedBytes   int64
	readAhead   int
	ll          *list.List
	items       map[chunkKey]*list.Element
	inflight    map[chunkKey]*inflightCall
	prefetchSem chan struct{}

	seqShards [maxSeqShards]seqShard

	netMu     sync.Mutex
	netCond   *sync.Cond
	netActive int
	fgWaiters atomic.Int32

	chunkPool sync.Pool

	hitShards        [chunkCounterShards]paddedCounter
	missShards       [chunkCounterShards]paddedCounter
	activeReadShards [chunkCounterShards]paddedInt64
	speedBuckets     [8 * speedSubShards]speedBucket

	closeOnce sync.Once
	bgCtx     context.Context
	bgCancel  context.CancelFunc
	wg        sync.WaitGroup
}

// CacheStats 记录 L1 内存 + L2 磁盘 + 实时吞吐运行指标。
type CacheStats struct {
	UsedBytes       int64          `json:"used_bytes"`
	BudgetBytes     int64          `json:"budget_bytes"`
	Chunks          int            `json:"chunks"`
	Hits            uint64         `json:"hits"`
	Misses          uint64         `json:"misses"`
	ActiveReads     int64          `json:"active_reads"`
	ReadBytesPerSec int64          `json:"read_bytes_per_sec"`
	Disk            DiskCacheStats `json:"disk"`
}

func fnv1a64(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func shardIdxFor(idx, offset int64) int {
	return int(((uint64(offset) >> 16) ^ (uint64(idx) * 2654435761)) & (chunkCounterShards - 1))
}

// NewChunkCache 创建三级读取分片缓存。
func NewChunkCache(api provider.Provider, streamClient *http.Client, disk *DiskCache, chunkSize int64, budgetBytes int64, readAhead int) *ChunkCache {
	if chunkSize < 64<<10 {
		chunkSize = 4 << 20
	}
	if budgetBytes < 8<<20 {
		budgetBytes = 256 << 20
	}
	if readAhead < 0 {
		readAhead = 0
	}
	if streamClient == nil {
		streamClient = &http.Client{Timeout: 0}
	}
	bgCtx, bgCancel := context.WithCancel(context.Background())
	c := &ChunkCache{
		api:          api,
		streamClient: streamClient,
		disk:         disk,
		chunkSize:    chunkSize,
		budgetBytes:  budgetBytes,
		readAhead:    readAhead,
		ll:           list.New(),
		items:        make(map[chunkKey]*list.Element),
		inflight:     make(map[chunkKey]*inflightCall),
		prefetchSem:  make(chan struct{}, maxPrefetchCDN),
		bgCtx:        bgCtx,
		bgCancel:     bgCancel,
	}
	c.netCond = sync.NewCond(&c.netMu)
	c.chunkSizeAtom.Store(chunkSize)
	c.readAheadAtom.Store(int64(readAhead))
	c.coarseSec.Store(time.Now().Unix())
	for i := range c.seqShards {
		c.seqShards[i].seqMap = make(map[string]*seqTrackEntry, maxSeqFilesPerShard)
		c.seqShards[i].seqLRU = list.New()
		c.seqShards[i].prefetchCancels = make(map[string]context.CancelFunc)
	}
	c.wg.Add(1)
	go c.clockLoop()
	return c
}

func (c *ChunkCache) clockLoop() {
	defer c.wg.Done()
	t := time.NewTicker(200 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-c.bgCtx.Done():
			return
		case now := <-t.C:
			c.coarseSec.Store(now.Unix())
		}
	}
}

func (c *ChunkCache) allocChunkBuf(expect, chunkSize int64) *chunkBuf {
	cb := &chunkBuf{}
	cb.refs.Store(1)
	if expect == chunkSize {
		if v := c.chunkPool.Get(); v != nil {
			if bp, ok := v.(*[]byte); ok && cap(*bp) == int(chunkSize) {
				cb.data = (*bp)[:expect]
				cb.pooled = true
				cb.poolSz = int(chunkSize)
				return cb
			}
		}
		cb.data = make([]byte, expect)
		cb.pooled = true
		cb.poolSz = int(chunkSize)
		return cb
	}
	cb.data = make([]byte, expect)
	return cb
}

// Close 取消后台预读、在途抓取与时钟协程，并关闭 L2 磁盘写队列。
func (c *ChunkCache) Close() {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		c.bgCancel()
		c.wg.Wait()
		if c.disk != nil {
			c.disk.Close()
		}
	})
}

// SetThrottleCheck 注入限频检测函数（限频时暂停后台预读，保障前台播放）。
func (c *ChunkCache) SetThrottleCheck(fn func() bool) {
	if fn == nil {
		c.throttleFn.Store(nil)
		return
	}
	cp := fn
	c.throttleFn.Store(&cp)
}

// Disk 返回底层 L2 磁盘缓存实例。
func (c *ChunkCache) Disk() *DiskCache {
	return c.disk
}

// ChunkSize 返回当前分片大小（字节）。
func (c *ChunkCache) ChunkSize() int64 {
	return c.chunkSizeAtom.Load()
}

// Configure 热更新缓存参数。
func (c *ChunkCache) Configure(chunkSize, budgetBytes int64, readAhead int) {
	c.mu.Lock()
	chunkChanged := false
	if chunkSize >= 64<<10 && chunkSize != c.chunkSize {
		c.chunkSize = chunkSize
		c.chunkSizeAtom.Store(chunkSize)
		c.clearL1Locked()
		chunkChanged = true
	}
	if budgetBytes >= 8<<20 {
		c.budgetBytes = budgetBytes
		c.evictLocked()
	}
	if readAhead >= 0 {
		c.readAhead = readAhead
		c.readAheadAtom.Store(int64(readAhead))
	}
	c.mu.Unlock()
	if chunkChanged {
		c.clearSeqShards()
	}
}

// Clear 清空 L1 内存与 L2 磁盘缓存。
func (c *ChunkCache) Clear() {
	c.mu.Lock()
	c.clearL1Locked()
	c.mu.Unlock()
	c.clearSeqShards()
	if c.disk != nil {
		c.disk.Clear()
	}
}

func (c *ChunkCache) clearL1Locked() {
	for el := c.ll.Front(); el != nil; el = el.Next() {
		entry := el.Value.(*chunkEntry)
		entry.cb.release(c)
	}
	c.ll.Init()
	clear(c.items)
	c.usedBytes = 0
}

func (c *ChunkCache) clearSeqShards() {
	for i := range c.seqShards {
		sh := &c.seqShards[i]
		sh.mu.Lock()
		clear(sh.seqMap)
		sh.seqLRU.Init()
		for k, cancelFn := range sh.prefetchCancels {
			cancelFn()
			delete(sh.prefetchCancels, k)
		}
		sh.mu.Unlock()
	}
}

func (c *ChunkCache) recordReadBytes(n int, sub int) {
	if n <= 0 {
		return
	}
	nowSec := c.coarseSec.Load()
	slot := ((nowSec & 7) * speedSubShards) | int64(sub&(speedSubShards-1))
	b := &c.speedBuckets[slot]
	old := b.sec.Load()
	if old != nowSec {
		if b.sec.CompareAndSwap(old, nowSec) {
			b.bytes.Store(int64(n))
			return
		}
	}
	b.bytes.Add(int64(n))
}

func (c *ChunkCache) currentReadSpeed() int64 {
	nowSec := c.coarseSec.Load()
	var sum int64
	for offset := int64(0); offset < 5; offset++ {
		ts := nowSec - offset
		base := (ts & 7) * speedSubShards
		for s := int64(0); s < speedSubShards; s++ {
			b := &c.speedBuckets[base+s]
			if b.sec.Load() == ts {
				sum += b.bytes.Load()
			}
		}
	}
	return sum / 5
}

// Stats 返回 L1 + L2 + 吞吐统计信息。
func (c *ChunkCache) Stats() CacheStats {
	var hits, misses uint64
	var active int64
	for i := range c.hitShards {
		hits += c.hitShards[i].v.Load()
		misses += c.missShards[i].v.Load()
		active += c.activeReadShards[i].v.Load()
	}
	c.mu.RLock()
	st := CacheStats{
		UsedBytes:       c.usedBytes,
		BudgetBytes:     c.budgetBytes,
		Chunks:          c.ll.Len(),
		Hits:            hits,
		Misses:          misses,
		ActiveReads:     active,
		ReadBytesPerSec: c.currentReadSpeed(),
	}
	c.mu.RUnlock()
	if c.disk != nil {
		st.Disk = c.disk.Stats()
	}
	return st
}

// ProbeAt 预热并校验 offset 所属分片是否可读（不更新顺序读状态，不触发后台预读）。
func (c *ChunkCache) ProbeAt(ctx context.Context, pickCode string, fileSize, offset int64) error {
	if pickCode == "" {
		return errors.New("文件缺少 pickCode")
	}
	if offset < 0 || offset >= fileSize {
		return nil
	}
	chunkSize := c.chunkSizeAtom.Load()
	_, err := c.ensureChunkComplete(ctx, pickCode, fileSize, offset/chunkSize, chunkSize, false)
	return err
}

func (c *ChunkCache) detectAndTrackSequential(pickCode string, offset, toRead, chunkSize int64) bool {
	sh := &c.seqShards[fnv1a64(pickCode)&(maxSeqShards-1)]

	sh.mu.Lock()
	sh.clock++
	nowTick := sh.clock
	entry, ok := sh.seqMap[pickCode]
	if !ok {
		entry = &seqTrackEntry{pickCode: pickCode}
		entry.lruElem = sh.seqLRU.PushFront(entry)
		sh.seqMap[pickCode] = entry
		for len(sh.seqMap) > maxSeqFilesPerShard {
			back := sh.seqLRU.Back()
			if back == nil {
				break
			}
			old := back.Value.(*seqTrackEntry)
			sh.seqLRU.Remove(back)
			delete(sh.seqMap, old.pickCode)
		}
	} else if sh.seqLRU.Front() != entry.lruElem {
		sh.seqLRU.MoveToFront(entry.lruElem)
	}

	newEnd := offset + toRead
	sequential := false
	for i := range entry.streams {
		prevEnd := entry.streams[i].end
		if offset >= prevEnd-chunkSize && offset <= prevEnd+chunkSize {
			entry.streams[i].end = newEnd
			entry.streams[i].updated = nowTick
			sequential = true
			break
		}
	}
	if !sequential {
		if len(entry.streams) < maxSeqStreamsPerFile {
			entry.streams = append(entry.streams, seqStream{end: newEnd, updated: nowTick})
		} else {
			oldestIdx := 0
			for i := 1; i < len(entry.streams); i++ {
				if entry.streams[i].updated < entry.streams[oldestIdx].updated {
					oldestIdx = i
				}
			}
			entry.streams[oldestIdx] = seqStream{end: newEnd, updated: nowTick}
		}
		sequential = offset == 0
		if !sequential {
			if cancelFn, exists := sh.prefetchCancels[pickCode]; exists {
				cancelFn()
				delete(sh.prefetchCancels, pickCode)
			}
		}
	}
	sh.mu.Unlock()
	return sequential
}

// ReadAt 从 pickCode 对应文件的 offset 位置读取最多 len(dst) 字节。
// 热路径仅持 RLock 直接拷贝，未命中时走渐进流式 singleflight（首包到达即唤醒返回）。
func (c *ChunkCache) ReadAt(ctx context.Context, pickCode string, fileSize int64, dst []byte, offset int64) (int, error) {
	if pickCode == "" {
		return 0, errors.New("文件缺少 pickCode")
	}
	if offset < 0 {
		return 0, errors.New("读取偏移不能为负数")
	}
	if offset >= fileSize || len(dst) == 0 {
		return 0, io.EOF
	}
	chunkSize := c.chunkSizeAtom.Load()
	subShard := shardIdxFor(offset/chunkSize, offset)
	c.activeReadShards[subShard].v.Add(1)
	defer c.activeReadShards[subShard].v.Add(-1)

	remaining := fileSize - offset
	toRead := int64(len(dst))
	if toRead > remaining {
		toRead = remaining
	}

	readAhead := int(c.readAheadAtom.Load())

	totalRead := 0
	for int64(totalRead) < toRead {
		curOffset := offset + int64(totalRead)
		idx := curOffset / chunkSize
		innerOffset := curOffset % chunkSize
		want := int(toRead) - totalRead
		prevRead := totalRead

		n, chunkEndReached, hitL1, err := c.readChunkInto(ctx, pickCode, fileSize, idx, chunkSize, innerOffset, dst[totalRead:totalRead+want], false)
		totalRead += n
		if err != nil {
			// 仅当前面完整分片已经成功返回时才保留部分读；当前分片自身失败必须向上返回错误（P1）。
			if prevRead > 0 {
				c.recordReadBytes(prevRead, subShard)
				return prevRead, nil
			}
			return 0, err
		}
		if n == 0 && !chunkEndReached {
			break
		}

		// 仅在启用预读且位于分片边界或发生未命中时跟踪顺序流并触发预读，避免 4 核分片内热读争抢 seqShard.mu。
		if readAhead > 0 && (innerOffset == 0 || totalRead > n || !hitL1) {
			sequential := c.detectAndTrackSequential(pickCode, offset, toRead, chunkSize)
			if sequential && (idx+1)*chunkSize < fileSize {
				throttled := false
				if fnPtr := c.throttleFn.Load(); fnPtr != nil && (*fnPtr)() {
					throttled = true
				}
				if !throttled {
					for ahead := 1; ahead <= readAhead; ahead++ {
						nextIdx := idx + int64(ahead)
						if nextIdx*chunkSize >= fileSize {
							break
						}
						c.prefetch(pickCode, fileSize, nextIdx, chunkSize)
					}
				}
			}
		}
	}
	c.recordReadBytes(totalRead, subShard)
	return totalRead, nil
}

func (c *ChunkCache) prefetch(pickCode string, fileSize, idx, chunkSize int64) {
	key := chunkKey{pickCode: pickCode, chunkSize: chunkSize, index: idx}
	c.mu.RLock()
	closed := c.closed
	_, inL1 := c.items[key]
	_, inFlight := c.inflight[key]
	c.mu.RUnlock()
	if closed || inL1 || inFlight {
		return
	}

	sh := &c.seqShards[fnv1a64(pickCode)&(maxSeqShards-1)]
	prefParent, prefCancel := context.WithCancel(c.bgCtx)
	sh.mu.Lock()
	if prev, ok := sh.prefetchCancels[pickCode]; ok {
		prevFn := prev
		newFn := prefCancel
		sh.prefetchCancels[pickCode] = func() {
			prevFn()
			newFn()
		}
	} else {
		sh.prefetchCancels[pickCode] = prefCancel
	}
	sh.mu.Unlock()

	select {
	case c.prefetchSem <- struct{}{}:
		c.mu.RLock()
		if c.closed {
			c.mu.RUnlock()
			<-c.prefetchSem
			prefCancel()
			return
		}
		c.wg.Add(1)
		c.mu.RUnlock()
		go func() {
			defer c.wg.Done()
			defer func() { <-c.prefetchSem }()
			defer prefCancel()
			bgCtx, cancel := context.WithTimeout(provider.WithPriority(prefParent, provider.PriorityLow), prefetchChunkTimeout)
			defer cancel()
			_, _ = c.ensureChunkComplete(bgCtx, pickCode, fileSize, idx, chunkSize, true)
		}()
	default:
		prefCancel()
	}
}

func isHeadOrTailChunk(fileSize, idx, chunkSize int64) bool {
	if idx == 0 {
		return true
	}
	return (idx+1)*chunkSize >= fileSize
}

func (c *ChunkCache) tryPromoteL1(key chunkKey, entry *chunkEntry, nowSec int64) {
	prev := entry.lastTouch.Load()
	if nowSec-prev < chunkPromoteMinGapSec || !entry.lastTouch.CompareAndSwap(prev, nowSec) {
		return
	}
	c.mu.Lock()
	if cur, ok := c.items[key]; ok && cur.Value.(*chunkEntry) == entry {
		c.ll.MoveToFront(cur)
	}
	c.mu.Unlock()
}

func (c *ChunkCache) startOrJoinInflight(key chunkKey, pickCode string, fileSize, idx, chunkSize int64, pinned, isPrefetch bool) (call *inflightCall, joined bool) {
	start := idx * chunkSize
	end := start + chunkSize - 1
	if end >= fileSize {
		end = fileSize - 1
	}
	expect := end - start + 1

	c.mu.Lock()
	if existing, ok := c.inflight[key]; ok {
		existing.pending.Add(1)
		c.mu.Unlock()
		return existing, true
	}
	call = &inflightCall{expect: expect}
	call.cond = sync.NewCond(&call.mu)
	if c.closed {
		call.pending.Store(1)
		call.done = true
		call.err = context.Canceled
		c.mu.Unlock()
		return call, false
	}
	// 1 归属 runFetch，1 归属当前发起者。
	call.pending.Store(2)
	c.inflight[key] = call
	c.wg.Add(1)
	c.mu.Unlock()

	go c.runFetch(key, call, pickCode, start, end, chunkSize, pinned, isPrefetch)
	return call, false
}

func (c *ChunkCache) runFetch(key chunkKey, call *inflightCall, pickCode string, start, end, chunkSize int64, pinned, isPrefetch bool) {
	defer c.wg.Done()
	expect := end - start + 1
	cb := c.allocChunkBuf(expect, chunkSize)

	var err error
	fromDisk := false
	if c.disk != nil {
		if n, ok := c.disk.GetInto(pickCode, chunkSize, key.index, pinned, cb.data[:expect]); ok && int64(n) == expect {
			fromDisk = true
		}
	}

	call.mu.Lock()
	call.cb = cb
	call.mu.Unlock()

	if !fromDisk {
		timeout := chunkFetchTimeout
		prio := provider.PriorityHigh
		if isPrefetch {
			timeout = prefetchChunkTimeout
			prio = provider.PriorityLow
		}
		fetchCtx, cancel := context.WithTimeout(provider.WithPriority(c.bgCtx, prio), timeout)
		err = c.fetchRangeStreamWithRetry(fetchCtx, call, pickCode, start, end, cb.data[:expect], isPrefetch)
		cancel()
	}

	// 若完整成功，则先挂入 L1 LRU（加 1 次 L1 引用），并按需异步写 L2（加 1 次落盘引用），
	// 严禁将截断或失败的数据写入 L1/L2（P1）；统一在入表完成后再发布 filled=expect / done=true。
	c.mu.Lock()
	if cur, ok := c.inflight[key]; ok && cur == call {
		delete(c.inflight, key)
	}
	if err == nil && expect > 0 {
		cb.retain() // L1 LRU 引用
		nowSec := c.coarseSec.Load()
		if elem, exists := c.items[key]; exists {
			oldEntry := elem.Value.(*chunkEntry)
			c.usedBytes -= int64(len(oldEntry.cb.data))
			oldEntry.cb.release(c)
			c.ll.Remove(elem)
		}
		entry := &chunkEntry{key: key, cb: cb}
		entry.lastTouch.Store(nowSec)
		elem := c.ll.PushFront(entry)
		c.items[key] = elem
		c.usedBytes += expect
		c.evictLocked()
	}
	c.mu.Unlock()

	call.mu.Lock()
	if err == nil {
		call.filled = expect
	}
	call.err = err
	call.done = true
	call.cond.Broadcast()
	call.mu.Unlock()

	if !fromDisk && err == nil && expect > 0 && c.disk != nil {
		cb.retain() // L2 异步写入期间持有引用，防止池化缓冲被提前复用
		c.disk.PutAsyncWithDone(pickCode, chunkSize, key.index, cb.data[:expect], pinned, func() {
			cb.release(c)
		})
	}
	// 释放抓取器自身引用（当全部等待者也释放后才真正归还 cb 至缓冲池）。
	call.releaseCaller(c)
}

func (c *ChunkCache) readChunkInto(ctx context.Context, pickCode string, fileSize, idx, chunkSize, innerOffset int64, dst []byte, isPrefetch bool) (int, bool, bool, error) {
	key := chunkKey{pickCode: pickCode, chunkSize: chunkSize, index: idx}
	pinned := isHeadOrTailChunk(fileSize, idx, chunkSize)
	shard := shardIdxFor(idx, idx*chunkSize+innerOffset)

	// 1. L1 内存热路径：仅持 RLock 直接拷贝，零写锁竞争、零分配。
	c.mu.RLock()
	if elem, ok := c.items[key]; ok {
		entry := elem.Value.(*chunkEntry)
		data := entry.cb.data
		if innerOffset >= int64(len(data)) {
			c.mu.RUnlock()
			c.hitShards[shard].v.Add(1)
			return 0, true, true, nil
		}
		n := copy(dst, data[innerOffset:])
		reachedEnd := innerOffset+int64(n) >= int64(len(data))
		c.mu.RUnlock()
		c.hitShards[shard].v.Add(1)
		c.tryPromoteL1(key, entry, c.coarseSec.Load())
		return n, reachedEnd, true, nil
	}
	c.mu.RUnlock()
	c.missShards[shard].v.Add(1)

	// 2. 未命中：加入或启动渐进流式 singleflight 抓取，首包到达即唤醒拷贝。
	call, _ := c.startOrJoinInflight(key, pickCode, fileSize, idx, chunkSize, pinned, isPrefetch)
	n, reachedEnd, err := c.waitAndCopyInflight(ctx, call, innerOffset, dst)
	return n, reachedEnd, false, err
}

func (c *ChunkCache) waitAndCopyInflight(ctx context.Context, call *inflightCall, innerOffset int64, dst []byte) (int, bool, error) {
	defer call.releaseCaller(c)
	stop := context.AfterFunc(ctx, func() {
		call.mu.Lock()
		call.cond.Broadcast()
		call.mu.Unlock()
	})
	defer stop()

	wantInChunk := int64(len(dst))
	if rem := call.expect - innerOffset; rem < wantInChunk {
		wantInChunk = rem
	}
	if wantInChunk <= 0 {
		return 0, true, nil
	}

	copied := 0
	call.waiters.Add(1)
	defer call.waiters.Add(-1)

	for int64(copied) < wantInChunk {
		curOff := innerOffset + int64(copied)
		call.mu.Lock()
		for call.filled <= curOff && !call.done {
			if ctx.Err() != nil {
				call.mu.Unlock()
				if copied > 0 {
					return copied, false, nil
				}
				return 0, false, ctx.Err()
			}
			call.cond.Wait()
		}
		avail := call.filled
		done := call.done
		err := call.err
		cb := call.cb
		call.mu.Unlock()

		if done && err != nil {
			// 分片抓取失败（如中途截断或 Range 校验失败）时绝不可静默返回短读（P1）。
			return 0, false, err
		}
		if avail > curOff && cb != nil {
			// call.pending >= 1 保证拷贝期间 cb 不会被回收。
			endCopy := avail
			if maxOff := curOff + (wantInChunk - int64(copied)); endCopy > maxOff {
				endCopy = maxOff
			}
			n := copy(dst[copied:], cb.data[curOff:endCopy])
			copied += n
			if int64(copied) == wantInChunk {
				return copied, innerOffset+int64(copied) >= call.expect, nil
			}
			if done && curOff+int64(n) >= avail {
				return copied, true, nil
			}
			continue
		}
		return copied, true, nil
	}
	return copied, innerOffset+int64(copied) >= call.expect, nil
}

func (c *ChunkCache) ensureChunkComplete(ctx context.Context, pickCode string, fileSize, idx, chunkSize int64, isPrefetch bool) (int64, error) {
	key := chunkKey{pickCode: pickCode, chunkSize: chunkSize, index: idx}
	pinned := isHeadOrTailChunk(fileSize, idx, chunkSize)

	c.mu.RLock()
	if elem, ok := c.items[key]; ok {
		sz := int64(len(elem.Value.(*chunkEntry).cb.data))
		c.mu.RUnlock()
		return sz, nil
	}
	c.mu.RUnlock()

	call, _ := c.startOrJoinInflight(key, pickCode, fileSize, idx, chunkSize, pinned, isPrefetch)
	defer call.releaseCaller(c)
	stop := context.AfterFunc(ctx, func() {
		call.mu.Lock()
		call.cond.Broadcast()
		call.mu.Unlock()
	})
	defer stop()

	call.mu.Lock()
	for !call.done {
		if ctx.Err() != nil {
			call.mu.Unlock()
			return 0, ctx.Err()
		}
		call.cond.Wait()
	}
	err := call.err
	filled := call.filled
	call.mu.Unlock()
	return filled, err
}

func (c *ChunkCache) evictLocked() {
	for c.usedBytes > c.budgetBytes && c.ll.Len() > 0 {
		back := c.ll.Back()
		if back == nil {
			break
		}
		entry := back.Value.(*chunkEntry)
		c.ll.Remove(back)
		delete(c.items, entry.key)
		c.usedBytes -= int64(len(entry.cb.data))
		entry.cb.release(c)
	}
}

func (c *ChunkCache) acquireNet(ctx context.Context, isPrefetch bool) error {
	stop := context.AfterFunc(ctx, func() {
		c.netMu.Lock()
		c.netCond.Broadcast()
		c.netMu.Unlock()
	})
	defer stop()

	if !isPrefetch {
		c.fgWaiters.Add(1)
		defer c.fgWaiters.Add(-1)
	}

	c.netMu.Lock()
	defer c.netMu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if isPrefetch {
			if c.fgWaiters.Load() == 0 && c.netActive < maxPrefetchCDN {
				c.netActive++
				return nil
			}
		} else {
			if c.netActive < maxCDNConcurrent {
				c.netActive++
				return nil
			}
		}
		c.netCond.Wait()
	}
}

func (c *ChunkCache) releaseNet() {
	c.netMu.Lock()
	c.netActive--
	c.netCond.Broadcast()
	c.netMu.Unlock()
}

func isRetryableChunkErr(status int, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if status == http.StatusTooManyRequests || status >= 500 {
		return true
	}
	if status == http.StatusForbidden {
		// 115 CDN 并发连接保护（如 "115 pmt 3-2"）属于瞬态限流，短退避或刷新直链即可恢复。
		msg := strings.ToLower(err.Error())
		if strings.Contains(msg, "pmt") || strings.Contains(msg, "too many") || strings.Contains(msg, "limit") {
			return true
		}
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "unexpected eof") ||
		strings.Contains(msg, "tls handshake") ||
		strings.Contains(msg, "eof")
}

func sleepChunkRetry(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (c *ChunkCache) fetchRangeStreamWithRetry(ctx context.Context, call *inflightCall, pickCode string, start, end int64, dst []byte, isPrefetch bool) error {
	urlRefreshed := false
	var lastErr error
	pos := int64(0)
	expect := int64(len(dst))
	stalledAttempts := 0
	totalHops := 0

	for pos < expect && stalledAttempts < 4 && totalHops < maxChunkResumeHops {
		totalHops++
		if err := ctx.Err(); err != nil {
			return err
		}
		target, err := c.api.DownloadURL(ctx, pickCode, urlRefreshed)
		if err != nil {
			lastErr = err
			stalledAttempts++
			if stalledAttempts < 4 && isRetryableChunkErr(0, err) {
				if sErr := sleepChunkRetry(ctx, time.Duration(250*(1<<(stalledAttempts-1)))*time.Millisecond); sErr != nil {
					return sErr
				}
				continue
			}
			return err
		}

		prevPos := pos
		var status int
		pos, status, err = c.fetchRangeStream(ctx, call, target, start, end, pos, dst, isPrefetch)
		if err == nil && pos == expect {
			return nil
		}
		lastErr = err

		if pos > prevPos {
			// 有正向推进时从断点继续 Range 续传，不浪费已拉取字节。
			stalledAttempts = 0
		} else {
			stalledAttempts++
		}

		if (status == http.StatusForbidden || status == http.StatusGone) && !urlRefreshed {
			c.api.InvalidateURL(pickCode)
			urlRefreshed = true
			if isRetryableChunkErr(status, err) {
				if sErr := sleepChunkRetry(ctx, 400*time.Millisecond); sErr != nil {
					return sErr
				}
			}
			continue
		}
		if stalledAttempts < 4 && isRetryableChunkErr(status, err) {
			if pos == prevPos {
				backoff := time.Duration(400*(1<<(stalledAttempts-1))) * time.Millisecond
				if sErr := sleepChunkRetry(ctx, backoff); sErr != nil {
					return sErr
				}
			}
			continue
		}
		if pos == prevPos || stalledAttempts >= 4 {
			return err
		}
	}
	if lastErr != nil {
		return lastErr
	}
	return errors.New("读取远端文件分片失败")
}

// parseContentRangeStart 解析形如 "bytes 1024-2047/4096" 的起始偏移。
func parseContentRangeStart(hdr string) (int64, bool) {
	hdr = strings.TrimSpace(hdr)
	if !strings.HasPrefix(strings.ToLower(hdr), "bytes ") {
		return 0, false
	}
	rest := strings.TrimSpace(hdr[len("bytes "):])
	dash := strings.IndexByte(rest, '-')
	if dash <= 0 {
		return 0, false
	}
	start, err := strconv.ParseInt(strings.TrimSpace(rest[:dash]), 10, 64)
	if err != nil || start < 0 {
		return 0, false
	}
	return start, true
}

func (c *ChunkCache) fetchRangeStream(ctx context.Context, call *inflightCall, target provider.DownloadTarget, start, end, pos int64, dst []byte, isPrefetch bool) (int64, int, error) {
	if err := c.acquireNet(ctx, isPrefetch); err != nil {
		return pos, 0, err
	}
	defer c.releaseNet()

	reqStart := start + pos
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.URL, nil)
	if err != nil {
		return pos, 0, err
	}
	for k, vals := range target.Headers {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", pan115.DefaultUA)
	}
	if target.Headers == nil && req.Header.Get("Referer") == "" {
		req.Header.Set("Referer", pan115.DefaultRef)
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", reqStart, end))

	resp, err := c.streamClient.Do(req)
	if err != nil {
		return pos, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		if reqStart > 0 {
			return pos, resp.StatusCode, fmt.Errorf("远端直链忽略 Range(start=%d) 并返回 HTTP 200，拒绝写入错位数据", reqStart)
		}
	} else if resp.StatusCode == http.StatusPartialContent {
		cr := resp.Header.Get("Content-Range")
		if cr == "" {
			if pos > 0 {
				return pos, resp.StatusCode, fmt.Errorf("断点续传响应缺少 Content-Range (start=%d)，拒绝写入未校验数据", reqStart)
			}
		} else {
			gotStart, ok := parseContentRangeStart(cr)
			if !ok || gotStart != reqStart {
				return pos, resp.StatusCode, fmt.Errorf("远端 Content-Range(%q) 与请求起始偏移 %d 不一致", cr, reqStart)
			}
		}
	} else {
		bodySnippet, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		host := ""
		if resp.Request != nil && resp.Request.URL != nil {
			host = resp.Request.URL.Host
		}
		return pos, resp.StatusCode, fmt.Errorf("远端直链返回 HTTP %d (host=%s, body=%q)", resp.StatusCode, host, strings.TrimSpace(string(bodySnippet)))
	}

	expect := int64(len(dst))
	lastPublished := pos
	for pos < expect {
		stepEnd := pos + streamStepSize
		if stepEnd > expect {
			stepEnd = expect
		}
		n, rErr := resp.Body.Read(dst[pos:stepEnd])
		if n > 0 {
			pos += int64(n)
			if pos < expect && (call.waiters.Load() > 0 || pos-lastPublished >= streamStepSize) {
				lastPublished = pos
				call.mu.Lock()
				if pos > call.filled {
					call.filled = pos
				}
				call.cond.Broadcast()
				call.mu.Unlock()
			}
		}
		if rErr != nil {
			if errors.Is(rErr, io.EOF) {
				if pos >= expect {
					return pos, resp.StatusCode, nil
				}
				return pos, resp.StatusCode, fmt.Errorf("远端分片提前截断(期望 %d 字节，实得 %d 字节): %w", expect, pos, io.ErrUnexpectedEOF)
			}
			return pos, resp.StatusCode, rErr
		}
	}
	return pos, resp.StatusCode, nil
}

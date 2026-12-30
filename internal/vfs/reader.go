package vfs

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/provider"
)

type chunkKey struct {
	pickCode string
	index    int64
}

type chunkEntry struct {
	key  chunkKey
	data []byte
}

type inflightCall struct {
	done chan struct{}
	data []byte
	err  error
}

// ChunkCache 提供 L1 内存 LRU + L2 磁盘（含头尾常驻）+ singleflight + 顺序预读 + 实时吞吐统计。
type ChunkCache struct {
	api          provider.Provider
	streamClient *http.Client
	disk         *DiskCache
	isThrottled  func() bool

	mu          sync.Mutex
	chunkSize   int64
	budgetBytes int64
	usedBytes   int64
	readAhead   int
	ll          *list.List
	items       map[chunkKey]*list.Element
	inflight    map[chunkKey]*inflightCall
	lastEnd     map[string]int64
	prefetchSem chan struct{}
	hits        uint64
	misses      uint64

	activeReads atomic.Int64
	speedMu     sync.Mutex
	speedWin    [5]int64
	speedSec    int64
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
	return &ChunkCache{
		api:          api,
		streamClient: streamClient,
		disk:         disk,
		chunkSize:    chunkSize,
		budgetBytes:  budgetBytes,
		readAhead:    readAhead,
		ll:           list.New(),
		items:        make(map[chunkKey]*list.Element),
		inflight:     make(map[chunkKey]*inflightCall),
		lastEnd:      make(map[string]int64),
		prefetchSem:  make(chan struct{}, 4),
	}
}

// SetThrottleCheck 注入限频检测函数（限频时暂停后台预读，保障前台播放）。
func (c *ChunkCache) SetThrottleCheck(fn func() bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.isThrottled = fn
}

// Disk 返回底层 L2 磁盘缓存实例。
func (c *ChunkCache) Disk() *DiskCache {
	return c.disk
}

// ChunkSize 返回当前分片大小（字节）。
func (c *ChunkCache) ChunkSize() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.chunkSize
}

// Configure 热更新缓存参数。
func (c *ChunkCache) Configure(chunkSize, budgetBytes int64, readAhead int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if chunkSize >= 64<<10 && chunkSize != c.chunkSize {
		c.chunkSize = chunkSize
		c.clearLocked()
	}
	if budgetBytes >= 8<<20 {
		c.budgetBytes = budgetBytes
		c.evictLocked()
	}
	if readAhead >= 0 {
		c.readAhead = readAhead
	}
}

// Clear 清空 L1 内存与 L2 磁盘缓存。
func (c *ChunkCache) Clear() {
	c.mu.Lock()
	c.clearLocked()
	c.mu.Unlock()
	if c.disk != nil {
		c.disk.Clear()
	}
}

func (c *ChunkCache) clearLocked() {
	c.ll.Init()
	clear(c.items)
	clear(c.lastEnd)
	c.usedBytes = 0
}

func (c *ChunkCache) recordReadBytes(n int) {
	if n <= 0 {
		return
	}
	nowSec := time.Now().Unix()
	c.speedMu.Lock()
	defer c.speedMu.Unlock()
	if c.speedSec == 0 {
		c.speedSec = nowSec
	}
	diff := nowSec - c.speedSec
	if diff > 0 {
		if diff >= 5 {
			c.speedWin = [5]int64{}
		} else {
			for i := int64(1); i <= diff; i++ {
				c.speedWin[(c.speedSec+i)%5] = 0
			}
		}
		c.speedSec = nowSec
	}
	c.speedWin[nowSec%5] += int64(n)
}

func (c *ChunkCache) currentReadSpeed() int64 {
	nowSec := time.Now().Unix()
	c.speedMu.Lock()
	defer c.speedMu.Unlock()
	if c.speedSec == 0 || nowSec-c.speedSec >= 5 {
		return 0
	}
	var sum int64
	for i := int64(0); i < 5; i++ {
		if nowSec-(c.speedSec-i) < 5 {
			sum += c.speedWin[(nowSec-i+5)%5]
		}
	}
	return sum / 5
}

// Stats 返回 L1 + L2 + 吞吐统计信息。
func (c *ChunkCache) Stats() CacheStats {
	c.mu.Lock()
	st := CacheStats{
		UsedBytes:       c.usedBytes,
		BudgetBytes:     c.budgetBytes,
		Chunks:          c.ll.Len(),
		Hits:            c.hits,
		Misses:          c.misses,
		ActiveReads:     c.activeReads.Load(),
		ReadBytesPerSec: c.currentReadSpeed(),
	}
	c.mu.Unlock()
	if c.disk != nil {
		st.Disk = c.disk.Stats()
	}
	return st
}

// ReadAt 从 pickCode 对应文件的 offset 位置读取最多 len(dst) 字节。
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
	c.activeReads.Add(1)
	defer c.activeReads.Add(-1)

	remaining := fileSize - offset
	toRead := int64(len(dst))
	if toRead > remaining {
		toRead = remaining
	}

	c.mu.Lock()
	chunkSize := c.chunkSize
	readAhead := c.readAhead
	prevEnd, seen := c.lastEnd[pickCode]
	sequential := (!seen && offset == 0) || (seen && offset >= prevEnd-chunkSize && offset <= prevEnd+chunkSize)
	c.lastEnd[pickCode] = offset + toRead
	throttledFn := c.isThrottled
	c.mu.Unlock()

	totalRead := 0
	for int64(totalRead) < toRead {
		curOffset := offset + int64(totalRead)
		idx := curOffset / chunkSize
		innerOffset := curOffset % chunkSize

		data, err := c.getChunk(ctx, pickCode, fileSize, idx, chunkSize)
		if err != nil {
			if totalRead > 0 {
				c.recordReadBytes(totalRead)
				return totalRead, nil
			}
			return 0, err
		}
		if innerOffset >= int64(len(data)) {
			break
		}
		n := copy(dst[totalRead:int(toRead)], data[innerOffset:])
		totalRead += n

		// 仅在顺序读取且未触发限频退避时触发并发预读。
		if sequential && readAhead > 0 && idx*chunkSize+int64(len(data)) < fileSize {
			if throttledFn == nil || !throttledFn() {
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
	c.recordReadBytes(totalRead)
	return totalRead, nil
}

func (c *ChunkCache) prefetch(pickCode string, fileSize, idx, chunkSize int64) {
	key := chunkKey{pickCode: pickCode, index: idx}
	c.mu.Lock()
	if _, ok := c.items[key]; ok {
		c.mu.Unlock()
		return
	}
	if _, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()

	select {
	case c.prefetchSem <- struct{}{}:
		go func() {
			defer func() { <-c.prefetchSem }()
			bgCtx := provider.WithPriority(context.Background(), provider.PriorityLow)
			_, _ = c.getChunk(bgCtx, pickCode, fileSize, idx, chunkSize)
		}()
	default:
	}
}

func isHeadOrTailChunk(fileSize, idx, chunkSize int64) bool {
	if idx == 0 {
		return true
	}
	return (idx+1)*chunkSize >= fileSize
}

func (c *ChunkCache) getChunk(ctx context.Context, pickCode string, fileSize, idx, chunkSize int64) ([]byte, error) {
	key := chunkKey{pickCode: pickCode, index: idx}
	pinned := isHeadOrTailChunk(fileSize, idx, chunkSize)

	// 1. 查询 L1 内存缓存
	c.mu.Lock()
	if elem, ok := c.items[key]; ok {
		c.ll.MoveToFront(elem)
		c.hits++
		data := elem.Value.(*chunkEntry).data
		c.mu.Unlock()
		return data, nil
	}
	if call, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-call.done:
			return call.data, call.err
		}
	}
	call := &inflightCall{done: make(chan struct{})}
	c.inflight[key] = call
	c.misses++
	c.mu.Unlock()

	// 2. 查询 L2 磁盘缓存（头尾常驻块重启后依然秒命中）
	var data []byte
	var err error
	fromDisk := false
	if c.disk != nil {
		if diskData, ok := c.disk.Get(pickCode, idx, pinned); ok {
			data = diskData
			fromDisk = true
		}
	}

	// 3. 回源 L3 远端 Range
	if !fromDisk {
		start := idx * chunkSize
		end := start + chunkSize - 1
		if end >= fileSize {
			end = fileSize - 1
		}
		data, err = c.fetchRangeWithRetry(ctx, pickCode, start, end)
	}

	c.mu.Lock()
	delete(c.inflight, key)
	call.data = data
	call.err = err
	close(call.done)
	if err == nil && len(data) > 0 {
		elem := c.ll.PushFront(&chunkEntry{key: key, data: data})
		c.items[key] = elem
		c.usedBytes += int64(len(data))
		c.evictLocked()
	}
	c.mu.Unlock()

	if !fromDisk && err == nil && len(data) > 0 && c.disk != nil {
		go c.disk.Put(pickCode, idx, data, pinned)
	}
	return data, err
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
		c.usedBytes -= int64(len(entry.data))
	}
}

func (c *ChunkCache) fetchRangeWithRetry(ctx context.Context, pickCode string, start, end int64) ([]byte, error) {
	for attempt := 0; attempt < 2; attempt++ {
		forceRefresh := attempt > 0
		dlURL, err := c.api.DownloadURL(ctx, pickCode, forceRefresh)
		if err != nil {
			return nil, err
		}
		data, status, err := c.fetchRange(ctx, dlURL, start, end)
		if err == nil {
			return data, nil
		}
		if attempt == 0 && (status == http.StatusForbidden || status == http.StatusGone) {
			c.api.InvalidateURL(pickCode)
			continue
		}
		return nil, err
	}
	return nil, errors.New("读取远端文件分片失败")
}

func (c *ChunkCache) fetchRange(ctx context.Context, dlURL string, start, end int64) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("User-Agent", pan115.DefaultUA)
	req.Header.Set("Referer", pan115.DefaultRef)
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))

	resp, err := c.streamClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode, fmt.Errorf("远端直链返回 HTTP %d", resp.StatusCode)
	}
	expect := end - start + 1
	data, err := io.ReadAll(io.LimitReader(resp.Body, expect))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return data, resp.StatusCode, nil
}

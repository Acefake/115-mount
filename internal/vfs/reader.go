package vfs

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"github.com/Acefake/115-mount/internal/pan115"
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

// ChunkCache 提供带 LRU 容量上限、singleflight 去重与顺序预读的 Range 分片缓存。
type ChunkCache struct {
	api          *pan115.CachedClient
	streamClient *http.Client
	mu           sync.Mutex
	chunkSize    int64
	budgetBytes  int64
	usedBytes    int64
	readAhead    int
	ll           *list.List
	items        map[chunkKey]*list.Element
	inflight     map[chunkKey]*inflightCall
	lastEnd      map[string]int64
	prefetchSem  chan struct{}
	hits         uint64
	misses       uint64
}

// CacheStats 记录分片缓存运行指标。
type CacheStats struct {
	UsedBytes   int64  `json:"used_bytes"`
	BudgetBytes int64  `json:"budget_bytes"`
	Chunks      int    `json:"chunks"`
	Hits        uint64 `json:"hits"`
	Misses      uint64 `json:"misses"`
}

// NewChunkCache 创建一个分片 LRU 缓存。
func NewChunkCache(api *pan115.CachedClient, chunkSize int64, budgetBytes int64, readAhead int) *ChunkCache {
	if chunkSize < 64<<10 {
		chunkSize = 4 << 20
	}
	if budgetBytes < 8<<20 {
		budgetBytes = 256 << 20
	}
	if readAhead < 0 {
		readAhead = 0
	}
	return &ChunkCache{
		api:          api,
		streamClient: api.Raw().StreamClient(),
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

// Clear 清空缓存。
func (c *ChunkCache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clearLocked()
}

func (c *ChunkCache) clearLocked() {
	c.ll.Init()
	clear(c.items)
	clear(c.lastEnd)
	c.usedBytes = 0
}

// Stats 返回缓存统计信息。
func (c *ChunkCache) Stats() CacheStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return CacheStats{
		UsedBytes:   c.usedBytes,
		BudgetBytes: c.budgetBytes,
		Chunks:      c.ll.Len(),
		Hits:        c.hits,
		Misses:      c.misses,
	}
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
	remaining := fileSize - offset
	toRead := int64(len(dst))
	if toRead > remaining {
		toRead = remaining
	}

	c.mu.Lock()
	chunkSize := c.chunkSize
	readAhead := c.readAhead
	prevEnd, seen := c.lastEnd[pickCode]
	sequential := !seen && offset == 0 || (seen && offset >= prevEnd-chunkSize && offset <= prevEnd+chunkSize)
	c.lastEnd[pickCode] = offset + toRead
	c.mu.Unlock()

	totalRead := 0
	for int64(totalRead) < toRead {
		curOffset := offset + int64(totalRead)
		idx := curOffset / chunkSize
		innerOffset := curOffset % chunkSize

		data, err := c.getChunk(ctx, pickCode, fileSize, idx, chunkSize)
		if err != nil {
			if totalRead > 0 {
				return totalRead, nil
			}
			return 0, err
		}
		if innerOffset >= int64(len(data)) {
			break
		}
		n := copy(dst[totalRead:int(toRead)], data[innerOffset:])
		totalRead += n

		// 仅在顺序读取时触发并发预读，避免随机 Seek 浪费带宽。
		if sequential && readAhead > 0 && idx*chunkSize+int64(len(data)) < fileSize {
			for ahead := 1; ahead <= readAhead; ahead++ {
				nextIdx := idx + int64(ahead)
				if nextIdx*chunkSize >= fileSize {
					break
				}
				c.prefetch(pickCode, fileSize, nextIdx, chunkSize)
			}
		}
	}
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
			_, _ = c.getChunk(context.Background(), pickCode, fileSize, idx, chunkSize)
		}()
	default:
		// 预读通道已满，避免挤占前台读取带宽。
	}
}

func (c *ChunkCache) getChunk(ctx context.Context, pickCode string, fileSize, idx, chunkSize int64) ([]byte, error) {
	key := chunkKey{pickCode: pickCode, index: idx}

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

	start := idx * chunkSize
	end := start + chunkSize - 1
	if end >= fileSize {
		end = fileSize - 1
	}

	data, err := c.fetchRangeWithRetry(ctx, pickCode, start, end)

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
		// 直链过期/失效（403/410）时清空缓存并重试一次。
		if attempt == 0 && (status == http.StatusForbidden || status == http.StatusGone) {
			c.api.InvalidateURL(pickCode)
			continue
		}
		return nil, err
	}
	return nil, errors.New("读取 115 文件分片失败")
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
		return nil, resp.StatusCode, fmt.Errorf("115 直链返回 HTTP %d", resp.StatusCode)
	}
	expect := end - start + 1
	data, err := io.ReadAll(io.LimitReader(resp.Body, expect))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return data, resp.StatusCode, nil
}

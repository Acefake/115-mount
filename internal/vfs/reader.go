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
	chunkFetchTimeout    = 45 * time.Second
	prefetchChunkTimeout = 30 * time.Second
	maxSeqFiles          = 256
	maxSeqStreamsPerFile = 4
)

type chunkKey struct {
	pickCode  string
	chunkSize int64
	index     int64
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

type seqStream struct {
	end     int64
	updated time.Time
}

type seqTrackEntry struct {
	pickCode string
	streams  []seqStream
	lruElem  *list.Element
}

// ChunkCache 提供 L1 内存 LRU + L2 磁盘（含头尾常驻）+ singleflight + 多流顺序预读 + 弱网重试与实时吞吐统计。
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
	seqMap          map[string]*seqTrackEntry
	seqLRU          *list.List
	prefetchCancels map[string]context.CancelFunc
	netSem          chan struct{}
	prefetchSem chan struct{}
	hits        uint64
	misses      uint64

	activeReads atomic.Int64
	speedMu     sync.Mutex
	speedWin    [5]int64
	speedSec    int64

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
		seqMap:          make(map[string]*seqTrackEntry),
		seqLRU:          list.New(),
		prefetchCancels: make(map[string]context.CancelFunc),
		netSem:          make(chan struct{}, 3),
		prefetchSem:  make(chan struct{}, 2),
		bgCtx:        bgCtx,
		bgCancel:     bgCancel,
	}
}

// Close 取消后台预读任务并关闭 L2 磁盘写队列，避免退出或测试清理残留后台写。
func (c *ChunkCache) Close() {
	c.closeOnce.Do(func() {
		c.bgCancel()
		c.wg.Wait()
		if c.disk != nil {
			c.disk.Close()
		}
	})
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
	clear(c.seqMap)
	c.seqLRU.Init()
	for k, cancelFn := range c.prefetchCancels {
		cancelFn()
		delete(c.prefetchCancels, k)
	}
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
	for offset := int64(0); offset < 5; offset++ {
		ts := c.speedSec - offset
		if nowSec-ts >= 0 && nowSec-ts < 5 {
			sum += c.speedWin[(ts%5+5)%5]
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

// ProbeAt 预热并校验 offset 所属分片是否可读（不更新顺序读状态，不触发后台预读）。
func (c *ChunkCache) ProbeAt(ctx context.Context, pickCode string, fileSize, offset int64) error {
	if pickCode == "" {
		return errors.New("文件缺少 pickCode")
	}
	if offset < 0 || offset >= fileSize {
		return nil
	}
	c.mu.Lock()
	chunkSize := c.chunkSize
	c.mu.Unlock()
	_, err := c.getChunk(ctx, pickCode, fileSize, offset/chunkSize, chunkSize, false)
	return err
}

func (c *ChunkCache) detectAndTrackSequentialLocked(pickCode string, offset, toRead, chunkSize int64) bool {
	now := time.Now()
	entry, ok := c.seqMap[pickCode]
	if !ok {
		entry = &seqTrackEntry{pickCode: pickCode}
		entry.lruElem = c.seqLRU.PushFront(entry)
		c.seqMap[pickCode] = entry
		for len(c.seqMap) > maxSeqFiles {
			back := c.seqLRU.Back()
			if back == nil {
				break
			}
			old := back.Value.(*seqTrackEntry)
			c.seqLRU.Remove(back)
			delete(c.seqMap, old.pickCode)
		}
	} else {
		c.seqLRU.MoveToFront(entry.lruElem)
	}

	newEnd := offset + toRead
	// 匹配任意一条正在顺序推进的读轨迹（支持同一大视频并发双流：音轨+视频轨或播放器+缩略图）。
	for i := range entry.streams {
		prevEnd := entry.streams[i].end
		if offset >= prevEnd-chunkSize && offset <= prevEnd+chunkSize {
			entry.streams[i].end = newEnd
			entry.streams[i].updated = now
			return true
		}
	}

	// 未命中既有轨迹：记录新轨迹（最多保留 4 条活跃流，淘汰最旧轨迹）。
	if len(entry.streams) < maxSeqStreamsPerFile {
		entry.streams = append(entry.streams, seqStream{end: newEnd, updated: now})
	} else {
		oldestIdx := 0
		for i := 1; i < len(entry.streams); i++ {
			if entry.streams[i].updated.Before(entry.streams[oldestIdx].updated) {
				oldestIdx = i
			}
		}
		entry.streams[oldestIdx] = seqStream{end: newEnd, updated: now}
	}
	return offset == 0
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
	sequential := c.detectAndTrackSequentialLocked(pickCode, offset, toRead, chunkSize)
	if !sequential {
		// 播放器发生跳转 seek 时立即取消该文件旧偏移的后台预读，释放 netSem 优先服务前台拖动。
		if cancelFn, ok := c.prefetchCancels[pickCode]; ok {
			cancelFn()
			delete(c.prefetchCancels, pickCode)
		}
	}
	throttledFn := c.isThrottled
	c.mu.Unlock()

	totalRead := 0
	for int64(totalRead) < toRead {
		curOffset := offset + int64(totalRead)
		idx := curOffset / chunkSize
		innerOffset := curOffset % chunkSize

		data, err := c.getChunk(ctx, pickCode, fileSize, idx, chunkSize, false)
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

		// 仅在顺序读取、处于分片起始或跨越分片边界且未触发限频退避时触发并发预读，避免 64KB 小读反复争抢 c.mu。
		if sequential && readAhead > 0 && (innerOffset == 0 || totalRead == n) && idx*chunkSize+int64(len(data)) < fileSize {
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
	if c.bgCtx.Err() != nil {
		return
	}
	key := chunkKey{pickCode: pickCode, chunkSize: chunkSize, index: idx}
	c.mu.Lock()
	if _, ok := c.items[key]; ok {
		c.mu.Unlock()
		return
	}
	if _, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		return
	}
	prefParent, prefCancel := context.WithCancel(c.bgCtx)
	if prev, ok := c.prefetchCancels[pickCode]; ok {
		// 保留链式取消：当 seek 取消当前文件预读时，新旧预读一并取消。
		prevFn := prev
		newFn := prefCancel
		c.prefetchCancels[pickCode] = func() {
			prevFn()
			newFn()
		}
	} else {
		c.prefetchCancels[pickCode] = prefCancel
	}
	c.mu.Unlock()

	select {
	case c.prefetchSem <- struct{}{}:
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			defer func() { <-c.prefetchSem }()
			defer prefCancel()
			bgCtx, cancel := context.WithTimeout(provider.WithPriority(prefParent, provider.PriorityLow), prefetchChunkTimeout)
			defer cancel()
			_, _ = c.getChunk(bgCtx, pickCode, fileSize, idx, chunkSize, true)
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

func (c *ChunkCache) getChunk(ctx context.Context, pickCode string, fileSize, idx, chunkSize int64, isPrefetch bool) ([]byte, error) {
	key := chunkKey{pickCode: pickCode, chunkSize: chunkSize, index: idx}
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

	// 单飞抓取在独立超时上下文中执行，防止某个读者的 seek 取消把整批并发读者一并毒化。
	go func() {
		var data []byte
		var err error
		fromDisk := false

		// 2. 查询 L2 磁盘缓存（头尾常驻块重启后依然秒命中）
		if c.disk != nil {
			if diskData, ok := c.disk.Get(pickCode, chunkSize, idx, pinned); ok {
				start := idx * chunkSize
				end := start + chunkSize - 1
				if end >= fileSize {
					end = fileSize - 1
				}
				expect := end - start + 1
				if int64(len(diskData)) == expect {
					data = diskData
					fromDisk = true
				}
			}
		}

		// 3. 回源 L3 远端 Range
		if !fromDisk {
			start := idx * chunkSize
			end := start + chunkSize - 1
			if end >= fileSize {
				end = fileSize - 1
			}
			timeout := chunkFetchTimeout
			prio := provider.PriorityHigh
			if isPrefetch {
				timeout = prefetchChunkTimeout
				prio = provider.PriorityLow
			}
			fetchCtx, cancel := context.WithTimeout(provider.WithPriority(c.bgCtx, prio), timeout)
			data, err = c.fetchRangeWithRetry(fetchCtx, pickCode, start, end)
			cancel()
		}

		c.mu.Lock()
		delete(c.inflight, key)
		call.data = data
		call.err = err
		close(call.done)
		if err == nil && len(data) > 0 {
			if elem, exists := c.items[key]; exists {
				c.usedBytes -= int64(len(elem.Value.(*chunkEntry).data))
				c.ll.Remove(elem)
			}
			elem := c.ll.PushFront(&chunkEntry{key: key, data: data})
			c.items[key] = elem
			c.usedBytes += int64(len(data))
			c.evictLocked()
		}
		c.mu.Unlock()

		if !fromDisk && err == nil && len(data) > 0 && c.disk != nil {
			c.disk.PutAsync(pickCode, chunkSize, idx, data, pinned)
		}
	}()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-call.done:
		return call.data, call.err
	}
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

func (c *ChunkCache) fetchRangeWithRetry(ctx context.Context, pickCode string, start, end int64) ([]byte, error) {
	urlRefreshed := false
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		target, err := c.api.DownloadURL(ctx, pickCode, urlRefreshed)
		if err != nil {
			lastErr = err
			if attempt < 3 && isRetryableChunkErr(0, err) {
				if sErr := sleepChunkRetry(ctx, time.Duration(250*(1<<attempt))*time.Millisecond); sErr != nil {
					return nil, sErr
				}
				continue
			}
			return nil, err
		}

		data, status, err := c.fetchRange(ctx, target, start, end)
		if err == nil {
			return data, nil
		}
		lastErr = err

		if (status == http.StatusForbidden || status == http.StatusGone) && !urlRefreshed {
			c.api.InvalidateURL(pickCode)
			urlRefreshed = true
			// 若是 115 CDN 并发限流（pmt），先短暂退避等待前一连接释放再重试。
			if isRetryableChunkErr(status, err) {
				if sErr := sleepChunkRetry(ctx, 400*time.Millisecond); sErr != nil {
					return nil, sErr
				}
			}
			continue
		}
		if attempt < 3 && isRetryableChunkErr(status, err) {
			backoff := time.Duration(400*(1<<attempt)) * time.Millisecond
			if sErr := sleepChunkRetry(ctx, backoff); sErr != nil {
				return nil, sErr
			}
			continue
		}
		return nil, err
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, errors.New("读取远端文件分片失败")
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

func (c *ChunkCache) fetchRange(ctx context.Context, target provider.DownloadTarget, start, end int64) ([]byte, int, error) {
	// 限制同时打向 115 CDN 的并发 Range 下载连接数（<=3），避免触发 115 CDN "115 pmt 3-2" 403 并发限流。
	select {
	case c.netSem <- struct{}{}:
		defer func() { <-c.netSem }()
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.URL, nil)
	if err != nil {
		return nil, 0, err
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
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))

	resp, err := c.streamClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		if start > 0 {
			return nil, resp.StatusCode, fmt.Errorf("远端直链忽略 Range(start=%d) 并返回 HTTP 200，拒绝写入错位数据", start)
		}
	} else if resp.StatusCode == http.StatusPartialContent {
		if cr := resp.Header.Get("Content-Range"); cr != "" {
			gotStart, ok := parseContentRangeStart(cr)
			if !ok || gotStart != start {
				return nil, resp.StatusCode, fmt.Errorf("远端 Content-Range(%q) 与请求起始偏移 %d 不一致", cr, start)
			}
		}
	} else {
		bodySnippet, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		host := ""
		if resp.Request != nil && resp.Request.URL != nil {
			host = resp.Request.URL.Host
		}
		return nil, resp.StatusCode, fmt.Errorf("远端直链返回 HTTP %d (host=%s, body=%q)", resp.StatusCode, host, strings.TrimSpace(string(bodySnippet)))
	}

	expect := end - start + 1
	buf := make([]byte, expect)
	n, err := io.ReadFull(resp.Body, buf)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, resp.StatusCode, fmt.Errorf("远端分片提前截断(期望 %d 字节，实得 %d 字节): %w", expect, n, io.ErrUnexpectedEOF)
		}
		return nil, resp.StatusCode, err
	}
	return buf, resp.StatusCode, nil
}

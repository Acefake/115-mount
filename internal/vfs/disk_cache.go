package vfs

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	diskPutWorkers     = 2
	diskPutQueueCap    = 64
	diskChtimesMinGap  = 60 * time.Second
	diskChtimesMaxKeys = 4096
)

// DiskCacheStats 描述 L2 磁盘分片缓存指标。
type DiskCacheStats struct {
	Enabled   bool   `json:"enabled"`
	Dir       string `json:"dir"`
	UsedBytes int64  `json:"used_bytes"`
	MaxBytes  int64  `json:"max_bytes"`
	Files     int    `json:"files"`
	Hits      uint64 `json:"hits"`
	Misses    uint64 `json:"misses"`
}

type diskPutJob struct {
	pickCode  string
	chunkSize int64
	idx       int64
	data      []byte
	pinned    bool
}

// DiskCache 实现带容量上限、分片尺寸隔离、有界异步写队列与媒体头尾常驻保护的 L2 磁盘分片缓存。
type DiskCache struct {
	mu        sync.Mutex
	opMu      sync.Mutex // 串行化 Clear 与 evict，避免目录操作与统计计数竞态
	dir       string
	maxBytes  int64
	usedBytes int64
	files     int
	hits      uint64
	misses    uint64
	evicting  bool

	lastTouch map[string]time.Time

	putCh     chan diskPutJob
	closeOnce sync.Once
	closed    bool
	wg        sync.WaitGroup
}

// NewDiskCache 初始化磁盘缓存目录并启动有界写入协程；maxBytes<=0 时禁用。
func NewDiskCache(dir string, maxBytes int64) *DiskCache {
	dc := &DiskCache{
		dir:       dir,
		maxBytes:  maxBytes,
		lastTouch: make(map[string]time.Time),
		putCh:     make(chan diskPutJob, diskPutQueueCap),
	}
	if dir != "" && maxBytes > 0 {
		_ = os.MkdirAll(dir, 0o755)
		dc.scanUsageAndCleanupTmp()
	}
	for i := 0; i < diskPutWorkers; i++ {
		dc.wg.Add(1)
		go dc.putWorker()
	}
	return dc
}

// Close 停止后台异步写队列并等待在途落盘与淘汰收敛。
func (d *DiskCache) Close() {
	d.closeOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		close(d.putCh)
		d.mu.Unlock()
		d.wg.Wait()
	})
}

func (d *DiskCache) putWorker() {
	defer d.wg.Done()
	for job := range d.putCh {
		d.putSync(job.pickCode, job.chunkSize, job.idx, job.data, job.pinned)
	}
}

// Configure 热更新磁盘缓存目录和上限。
func (d *DiskCache) Configure(dir string, maxBytes int64) {
	d.mu.Lock()
	d.dir = dir
	d.maxBytes = maxBytes
	clear(d.lastTouch)
	d.mu.Unlock()
	if dir != "" && maxBytes > 0 {
		_ = os.MkdirAll(dir, 0o755)
		d.scanUsageAndCleanupTmp()
		d.maybeEvictAsync()
	}
}

func (d *DiskCache) enabledLocked() bool {
	return d.dir != "" && d.maxBytes > 0
}

func keyPathForDir(dir, pickCode string, chunkSize, idx int64, pinned bool) (primary, alternate string) {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%d", pickCode, chunkSize, idx)))
	hexName := hex.EncodeToString(sum[:16])
	sub := filepath.Join(dir, hexName[:2])
	pinPath := filepath.Join(sub, hexName+".pin")
	binPath := filepath.Join(sub, hexName+".bin")
	if pinned {
		return pinPath, binPath
	}
	return binPath, pinPath
}

func (d *DiskCache) keyPath(pickCode string, chunkSize, idx int64, pinned bool) string {
	p, _ := keyPathForDir(d.dir, pickCode, chunkSize, idx, pinned)
	return p
}

// Get 尝试从 L2 磁盘缓存读取分片，命中时节流更新访问时间以维持 LRU。
func (d *DiskCache) Get(pickCode string, chunkSize, idx int64, pinned bool) ([]byte, bool) {
	d.mu.Lock()
	if !d.enabledLocked() {
		d.mu.Unlock()
		return nil, false
	}
	dir := d.dir
	d.mu.Unlock()

	p, alt := keyPathForDir(dir, pickCode, chunkSize, idx, pinned)

	data, err := os.ReadFile(p)
	target := p
	if err != nil {
		data, err = os.ReadFile(alt)
		target = alt
	}
	if err != nil {
		d.mu.Lock()
		d.misses++
		d.mu.Unlock()
		return nil, false
	}

	now := time.Now()
	shouldTouch := false
	d.mu.Lock()
	d.hits++
	if last, ok := d.lastTouch[target]; !ok || now.Sub(last) >= diskChtimesMinGap {
		if len(d.lastTouch) >= diskChtimesMaxKeys {
			clear(d.lastTouch)
		}
		d.lastTouch[target] = now
		shouldTouch = true
	}
	d.mu.Unlock()

	if shouldTouch {
		_ = os.Chtimes(target, now, now)
	}
	return data, true
}

// Put 将分片同步原子写入 L2 磁盘缓存，超限时异步淘汰。
func (d *DiskCache) Put(pickCode string, chunkSize, idx int64, data []byte, pinned bool) {
	d.putSync(pickCode, chunkSize, idx, data, pinned)
}

// PutAsync 将分片投入有界异步写队列（队列满或已关闭时安全丢弃，避免无界起协程）。
func (d *DiskCache) PutAsync(pickCode string, chunkSize, idx int64, data []byte, pinned bool) {
	if len(data) == 0 {
		return
	}
	d.mu.Lock()
	if d.closed || !d.enabledLocked() {
		d.mu.Unlock()
		return
	}
	select {
	case d.putCh <- diskPutJob{
		pickCode:  pickCode,
		chunkSize: chunkSize,
		idx:       idx,
		data:      data,
		pinned:    pinned,
	}:
	default:
	}
	d.mu.Unlock()
}

func (d *DiskCache) putSync(pickCode string, chunkSize, idx int64, data []byte, pinned bool) {
	if len(data) == 0 {
		return
	}
	d.mu.Lock()
	if !d.enabledLocked() {
		d.mu.Unlock()
		return
	}
	dst := d.keyPath(pickCode, chunkSize, idx, pinned)
	d.mu.Unlock()

	parentDir := filepath.Dir(dst)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return
	}
	if _, err := os.Stat(dst); err == nil {
		return
	}

	tmpFile, err := os.CreateTemp(parentDir, "chunk-*.tmp")
	if err != nil {
		return
	}
	tmpName := tmpFile.Name()
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
		return
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpName)
		return
	}
	if err := os.Rename(tmpName, dst); err != nil {
		_ = os.Remove(tmpName)
		return
	}

	d.mu.Lock()
	d.usedBytes += int64(len(data))
	d.files++
	needEvict := !d.closed && d.usedBytes > d.maxBytes && !d.evicting
	if needEvict {
		d.evicting = true
		d.wg.Add(1)
	}
	d.mu.Unlock()

	if needEvict {
		go d.evict()
	}
}

// Clear 清空所有磁盘缓存分片。
func (d *DiskCache) Clear() {
	d.opMu.Lock()
	defer d.opMu.Unlock()

	d.mu.Lock()
	dir := d.dir
	d.usedBytes = 0
	d.files = 0
	clear(d.lastTouch)
	d.mu.Unlock()
	if dir == "" {
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		_ = os.RemoveAll(filepath.Join(dir, e.Name()))
	}
}

// Stats 返回磁盘缓存统计指标。
func (d *DiskCache) Stats() DiskCacheStats {
	d.mu.Lock()
	defer d.mu.Unlock()
	return DiskCacheStats{
		Enabled:   d.enabledLocked(),
		Dir:       d.dir,
		UsedBytes: d.usedBytes,
		MaxBytes:  d.maxBytes,
		Files:     d.files,
		Hits:      d.hits,
		Misses:    d.misses,
	}
}

func (d *DiskCache) maybeEvictAsync() {
	d.mu.Lock()
	need := !d.closed && d.enabledLocked() && d.usedBytes > d.maxBytes && !d.evicting
	if need {
		d.evicting = true
		d.wg.Add(1)
	}
	d.mu.Unlock()
	if need {
		go d.evict()
	}
}

type diskFileMeta struct {
	path   string
	size   int64
	mod    time.Time
	pinned bool
}

func (d *DiskCache) scanUsageAndCleanupTmp() {
	d.opMu.Lock()
	defer d.opMu.Unlock()

	d.mu.Lock()
	dir := d.dir
	d.mu.Unlock()
	if dir == "" {
		return
	}
	var total int64
	var count int
	_ = filepath.WalkDir(dir, func(p string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(p)
			return nil
		}
		if !strings.HasSuffix(name, ".bin") && !strings.HasSuffix(name, ".pin") {
			return nil
		}
		if info, err := entry.Info(); err == nil {
			total += info.Size()
			count++
		}
		return nil
	})
	d.mu.Lock()
	d.usedBytes = total
	d.files = count
	d.mu.Unlock()
}

func (d *DiskCache) evict() {
	defer d.wg.Done()
	defer func() {
		d.mu.Lock()
		d.evicting = false
		d.mu.Unlock()
	}()

	d.opMu.Lock()
	defer d.opMu.Unlock()

	d.mu.Lock()
	dir := d.dir
	limit := d.maxBytes
	d.mu.Unlock()
	if dir == "" || limit <= 0 {
		return
	}
	target := int64(float64(limit) * 0.85)

	var items []diskFileMeta
	var total int64
	_ = filepath.WalkDir(dir, func(p string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			if info, err := entry.Info(); err == nil && time.Since(info.ModTime()) > 5*time.Minute {
				_ = os.Remove(p)
			}
			return nil
		}
		if !strings.HasSuffix(name, ".bin") && !strings.HasSuffix(name, ".pin") {
			return nil
		}
		if info, err := entry.Info(); err == nil {
			total += info.Size()
			items = append(items, diskFileMeta{
				path:   p,
				size:   info.Size(),
				mod:    info.ModTime(),
				pinned: strings.HasSuffix(name, ".pin"),
			})
		}
		return nil
	})

	// 优先淘汰非 pin（普通中间块），同级别按最久未访问顺序淘汰；头尾 .pin 块最后才淘汰。
	sort.Slice(items, func(i, j int) bool {
		if items[i].pinned != items[j].pinned {
			return !items[i].pinned
		}
		return items[i].mod.Before(items[j].mod)
	})

	removed := 0
	for _, it := range items {
		if total <= target {
			break
		}
		if os.Remove(it.path) == nil {
			total -= it.size
			removed++
		}
	}

	d.mu.Lock()
	d.usedBytes = total
	d.files = len(items) - removed
	d.mu.Unlock()
}

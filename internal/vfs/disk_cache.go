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

// DiskCache 实现带容量上限与媒体头尾常驻保护的 L2 磁盘分片缓存。
type DiskCache struct {
	mu        sync.Mutex
	dir       string
	maxBytes  int64
	usedBytes int64
	files     int
	hits      uint64
	misses    uint64
	evicting  bool
}

// NewDiskCache 初始化磁盘缓存目录；maxBytes<=0 时禁用。
func NewDiskCache(dir string, maxBytes int64) *DiskCache {
	dc := &DiskCache{
		dir:      dir,
		maxBytes: maxBytes,
	}
	if dir != "" && maxBytes > 0 {
		_ = os.MkdirAll(dir, 0o755)
		dc.scanUsage()
	}
	return dc
}

// Configure 热更新磁盘缓存目录和上限。
func (d *DiskCache) Configure(dir string, maxBytes int64) {
	d.mu.Lock()
	d.dir = dir
	d.maxBytes = maxBytes
	d.mu.Unlock()
	if dir != "" && maxBytes > 0 {
		_ = os.MkdirAll(dir, 0o755)
		d.scanUsage()
		d.maybeEvictAsync()
	}
}

func (d *DiskCache) enabledLocked() bool {
	return d.dir != "" && d.maxBytes > 0
}

func (d *DiskCache) keyPath(pickCode string, idx int64, pinned bool) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", pickCode, idx)))
	hexName := hex.EncodeToString(sum[:16])
	ext := ".bin"
	if pinned {
		ext = ".pin"
	}
	return filepath.Join(d.dir, hexName[:2], hexName+ext)
}

// Get 尝试从 L2 磁盘缓存读取分片，命中时更新访问时间以维持 LRU。
func (d *DiskCache) Get(pickCode string, idx int64, pinned bool) ([]byte, bool) {
	d.mu.Lock()
	if !d.enabledLocked() {
		d.mu.Unlock()
		return nil, false
	}
	p := d.keyPath(pickCode, idx, pinned)
	alt := d.keyPath(pickCode, idx, !pinned)
	d.mu.Unlock()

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
	_ = os.Chtimes(target, now, now)
	d.mu.Lock()
	d.hits++
	d.mu.Unlock()
	return data, true
}

// Put 将分片原子写入 L2 磁盘缓存，超限时异步淘汰。
func (d *DiskCache) Put(pickCode string, idx int64, data []byte, pinned bool) {
	if len(data) == 0 {
		return
	}
	d.mu.Lock()
	if !d.enabledLocked() {
		d.mu.Unlock()
		return
	}
	dst := d.keyPath(pickCode, idx, pinned)
	d.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return
	}
	if _, err := os.Stat(dst); err == nil {
		return
	}
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		_ = os.Remove(tmp)
		return
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return
	}

	d.mu.Lock()
	d.usedBytes += int64(len(data))
	d.files++
	needEvict := d.usedBytes > d.maxBytes && !d.evicting
	if needEvict {
		d.evicting = true
	}
	d.mu.Unlock()

	if needEvict {
		go d.evict()
	}
}

// Clear 清空所有磁盘缓存分片。
func (d *DiskCache) Clear() {
	d.mu.Lock()
	dir := d.dir
	d.usedBytes = 0
	d.files = 0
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
	need := d.enabledLocked() && d.usedBytes > d.maxBytes && !d.evicting
	if need {
		d.evicting = true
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

func (d *DiskCache) scanUsage() {
	d.mu.Lock()
	dir := d.dir
	d.mu.Unlock()
	if dir == "" {
		return
	}
	var total int64
	var count int
	_ = filepath.WalkDir(dir, func(_ string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".bin") && !strings.HasSuffix(entry.Name(), ".pin") {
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
	defer func() {
		d.mu.Lock()
		d.evicting = false
		d.mu.Unlock()
	}()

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

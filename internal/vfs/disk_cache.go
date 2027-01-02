package vfs

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	diskPutWorkers     = 2
	diskPutQueueCap    = 64
	diskPromoteMinGap  = 30 // 秒：读命中时节流晋升 LRU 头部，减少写锁竞争
	diskFDPoolCap      = 32 // 有界只读句柄缓存上限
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

type diskKey struct {
	pickCode  string
	chunkSize int64
	idx       int64
}

type diskEntry struct {
	hash        [16]byte
	key         diskKey
	hasKey      bool
	path        string
	size        int64
	pinned      bool
	removed     bool
	lruElem     *list.Element
	lastPromote atomic.Int64
}

type diskOpenFD struct {
	path          string
	file          *os.File
	refs          atomic.Int32
	closing       atomic.Bool
	closedOnce    bool // 仅在 fdMu.Lock() 内读写
	pendingRemove bool
	pooled        bool
	lruElem       *list.Element
	lastTouch     atomic.Int64
}

type diskPutJob struct {
	pickCode  string
	chunkSize int64
	idx       int64
	data      []byte
	pinned    bool
	onDone    func()
}

// DiskCache 实现带内存双索引（逻辑键 + 16 字节哈希）、O(k) LRU 淘汰、有界只读 FD 池、
// 异步写队列与媒体头尾常驻保护的 L2 磁盘分片缓存。
type DiskCache struct {
	mu        sync.RWMutex
	opMu      sync.Mutex // 串行化 Clear / scan / evict
	dir       string
	maxBytes  int64
	usedBytes int64
	files     int
	evicting  bool
	clearGen  uint64

	byKey        map[diskKey]*diskEntry
	byHash       map[[16]byte]*diskEntry
	unboundCount int // 磁盘扫描恢复但尚未绑定逻辑键的遗留条目数；为 0 时冷未命中可跳过 SHA-256
	normalLRU    *list.List
	pinnedLRU    *list.List

	// fdMu 锁序严格位于 mu 之后（不可在持 fdMu 时反向获取 mu）。
	fdMu    sync.RWMutex
	openFDs map[string]*diskOpenFD
	fdLRU   *list.List

	hits   atomic.Uint64
	misses atomic.Uint64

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
		byKey:     make(map[diskKey]*diskEntry),
		byHash:    make(map[[16]byte]*diskEntry),
		normalLRU: list.New(),
		pinnedLRU: list.New(),
		openFDs:   make(map[string]*diskOpenFD, diskFDPoolCap),
		fdLRU:     list.New(),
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

// Close 停止后台异步写队列、等待在途落盘与淘汰收敛，并关闭全部池化只读句柄。
func (d *DiskCache) Close() {
	d.closeOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		close(d.putCh)
		d.mu.Unlock()
		d.wg.Wait()

		toClose := d.detachAllFDs(false)
		for _, f := range toClose {
			_ = f.Close()
		}
	})
}

func (d *DiskCache) putWorker() {
	defer d.wg.Done()
	for job := range d.putCh {
		d.putSync(job.pickCode, job.chunkSize, job.idx, job.data, job.pinned)
		if job.onDone != nil {
			job.onDone()
		}
	}
}

// Configure 热更新磁盘缓存目录和上限。
func (d *DiskCache) Configure(dir string, maxBytes int64) {
	d.mu.Lock()
	sameDir := d.dir == dir
	d.dir = dir
	d.maxBytes = maxBytes
	var toClose []*os.File
	if !sameDir {
		d.clearGen++
		clear(d.byKey)
		clear(d.byHash)
		d.normalLRU.Init()
		d.pinnedLRU.Init()
		d.usedBytes = 0
		d.files = 0
		d.unboundCount = 0
		toClose = d.detachAllFDsLocked(false)
	}
	d.mu.Unlock()
	for _, f := range toClose {
		_ = f.Close()
	}
	if dir != "" && maxBytes > 0 {
		_ = os.MkdirAll(dir, 0o755)
		if !sameDir {
			d.scanUsageAndCleanupTmp()
		}
		d.maybeEvictAsync()
	}
}

func (d *DiskCache) enabledLocked() bool {
	return d.dir != "" && d.maxBytes > 0
}

// hashDiskKey 在栈缓冲上计算 pickCode:chunkSize:idx 的 SHA-256 前 16 字节，避免常规长度堆分配。
func hashDiskKey(pickCode string, chunkSize, idx int64) [16]byte {
	var stack [128]byte
	b := stack[:0]
	need := len(pickCode) + 42
	if need > len(stack) {
		b = make([]byte, 0, need)
	}
	b = append(b, pickCode...)
	b = append(b, ':')
	b = strconv.AppendInt(b, chunkSize, 10)
	b = append(b, ':')
	b = strconv.AppendInt(b, idx, 10)
	sum := sha256.Sum256(b)
	var out [16]byte
	copy(out[:], sum[:16])
	return out
}

func pathForHash(dir string, h [16]byte, pinned bool) string {
	var hexBuf [32]byte
	hex.Encode(hexBuf[:], h[:])
	ext := ".bin"
	if pinned {
		ext = ".pin"
	}
	var nameBuf [36]byte
	copy(nameBuf[:32], hexBuf[:])
	copy(nameBuf[32:], ext)
	return filepath.Join(dir, string(hexBuf[:2]), string(nameBuf[:]))
}

func keyPathForDir(dir, pickCode string, chunkSize, idx int64, pinned bool) (primary, alternate string) {
	h := hashDiskKey(pickCode, chunkSize, idx)
	pinPath := pathForHash(dir, h, true)
	binPath := pathForHash(dir, h, false)
	if pinned {
		return pinPath, binPath
	}
	return binPath, pinPath
}

func (d *DiskCache) listForPinnedLocked(pinned bool) *list.List {
	if pinned {
		return d.pinnedLRU
	}
	return d.normalLRU
}

func (d *DiskCache) lookupLocked(k diskKey) (entry *diskEntry, ok bool) {
	if !d.enabledLocked() {
		return nil, false
	}
	if e, exists := d.byKey[k]; exists && !e.removed {
		return e, true
	}
	if d.unboundCount == 0 {
		return nil, false
	}
	// 兼容进程重启后从磁盘扫描恢复、尚未绑定逻辑键的遗留 .bin/.pin 条目。
	h := hashDiskKey(k.pickCode, k.chunkSize, k.idx)
	if e, exists := d.byHash[h]; exists && !e.removed {
		return e, true
	}
	return nil, false
}

func (d *DiskCache) maybePromoteEntry(entry *diskEntry, nowSec int64) {
	prev := entry.lastPromote.Load()
	if nowSec-prev < diskPromoteMinGap || !entry.lastPromote.CompareAndSwap(prev, nowSec) {
		return
	}
	d.mu.Lock()
	if !entry.removed && entry.lruElem != nil {
		d.listForPinnedLocked(entry.pinned).MoveToFront(entry.lruElem)
	}
	d.mu.Unlock()
}

func (d *DiskCache) bindEntryKey(entry *diskEntry, k diskKey) {
	d.mu.Lock()
	if !entry.removed && !entry.hasKey {
		entry.key = k
		entry.hasKey = true
		d.byKey[k] = entry
		if d.unboundCount > 0 {
			d.unboundCount--
		}
	}
	d.mu.Unlock()
}

func (d *DiskCache) acquirePooledFDLocked(path string) (*diskOpenFD, bool) {
	d.fdMu.RLock()
	ofd, ok := d.openFDs[path]
	if ok && !ofd.closing.Load() {
		ofd.refs.Add(1)
		nowSec := time.Now().Unix()
		prev := ofd.lastTouch.Load()
		needPromote := nowSec-prev >= diskPromoteMinGap && ofd.lastTouch.CompareAndSwap(prev, nowSec)
		d.fdMu.RUnlock()
		return ofd, needPromote
	}
	d.fdMu.RUnlock()
	return nil, false
}

func (d *DiskCache) promoteFD(ofd *diskOpenFD) {
	d.fdMu.Lock()
	if ofd.pooled && !ofd.closing.Load() && ofd.lruElem != nil {
		d.fdLRU.MoveToFront(ofd.lruElem)
	}
	d.fdMu.Unlock()
}

func (d *DiskCache) acquireFD(entry *diskEntry, k diskKey, path string, h [16]byte) (*diskOpenFD, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	nowSec := time.Now().Unix()
	var toClose []*os.File
	d.mu.RLock()
	cur, still := d.byHash[h]
	if !still || cur != entry || cur.removed || cur.path != path || !d.enabledLocked() {
		d.mu.RUnlock()
		_ = f.Close()
		return nil, os.ErrNotExist
	}
	d.fdMu.Lock()
	if existing, ok := d.openFDs[path]; ok && !existing.closing.Load() {
		existing.refs.Add(1)
		if existing.lruElem != nil {
			d.fdLRU.MoveToFront(existing.lruElem)
		}
		existing.lastTouch.Store(nowSec)
		d.fdMu.Unlock()
		d.mu.RUnlock()
		_ = f.Close()
		return existing, nil
	}
	ofd := &diskOpenFD{
		path: path,
		file: f,
	}
	ofd.refs.Store(1)
	ofd.lastTouch.Store(nowSec)
	// 超出有界池容量时优先淘汰队尾空闲句柄；全部都在读写中时临时句柄用完即关。
	for len(d.openFDs) >= diskFDPoolCap {
		evicted := false
		for el := d.fdLRU.Back(); el != nil; el = el.Prev() {
			cand := el.Value.(*diskOpenFD)
			if cand.refs.Load() == 0 && !cand.closedOnce {
				cand.closing.Store(true)
				if cand.refs.Load() == 0 && !cand.closedOnce {
					cand.closedOnce = true
					d.fdLRU.Remove(el)
					cand.lruElem = nil
					cand.pooled = false
					delete(d.openFDs, cand.path)
					toClose = append(toClose, cand.file)
					evicted = true
					break
				}
				cand.closing.Store(false)
			}
		}
		if !evicted {
			break
		}
	}
	if len(d.openFDs) < diskFDPoolCap {
		ofd.pooled = true
		ofd.lruElem = d.fdLRU.PushFront(ofd)
		d.openFDs[path] = ofd
	} else {
		ofd.closing.Store(true)
	}
	d.fdMu.Unlock()
	d.mu.RUnlock()

	for _, cf := range toClose {
		_ = cf.Close()
	}
	return ofd, nil
}

func (d *DiskCache) releaseFD(ofd *diskOpenFD) {
	if ofd.refs.Add(-1) != 0 || !ofd.closing.Load() {
		return
	}
	var closeFile *os.File
	var removePath string

	d.fdMu.Lock()
	if ofd.refs.Load() == 0 && !ofd.closedOnce {
		ofd.closedOnce = true
		if ofd.pooled {
			delete(d.openFDs, ofd.path)
			if ofd.lruElem != nil {
				d.fdLRU.Remove(ofd.lruElem)
				ofd.lruElem = nil
			}
			ofd.pooled = false
		}
		closeFile = ofd.file
		if ofd.pendingRemove {
			removePath = ofd.path
		}
	}
	d.fdMu.Unlock()

	if closeFile != nil {
		_ = closeFile.Close()
	}
	if removePath != "" {
		_ = os.Remove(removePath)
	}
}

func (d *DiskCache) detachFDForDeleteLocked(path string) (closeFile *os.File, removeNow bool) {
	d.fdMu.Lock()
	defer d.fdMu.Unlock()
	ofd, ok := d.openFDs[path]
	if !ok {
		return nil, true
	}
	delete(d.openFDs, path)
	if ofd.lruElem != nil {
		d.fdLRU.Remove(ofd.lruElem)
		ofd.lruElem = nil
	}
	ofd.pooled = false
	ofd.pendingRemove = true
	ofd.closing.Store(true)
	if ofd.refs.Load() == 0 && !ofd.closedOnce {
		ofd.closedOnce = true
		return ofd.file, true
	}
	return nil, false
}

func (d *DiskCache) detachAllFDs(markRemove bool) []*os.File {
	d.fdMu.Lock()
	defer d.fdMu.Unlock()
	return d.detachAllFDsLocked(markRemove)
}

func (d *DiskCache) detachAllFDsLocked(markRemove bool) []*os.File {
	var toClose []*os.File
	for p, ofd := range d.openFDs {
		delete(d.openFDs, p)
		if ofd.lruElem != nil {
			d.fdLRU.Remove(ofd.lruElem)
			ofd.lruElem = nil
		}
		ofd.pooled = false
		if markRemove {
			ofd.pendingRemove = true
		}
		ofd.closing.Store(true)
		if ofd.refs.Load() == 0 && !ofd.closedOnce {
			ofd.closedOnce = true
			toClose = append(toClose, ofd.file)
		}
	}
	return toClose
}

func readAtFull(f *os.File, dst []byte, off int64) (int, error) {
	total := 0
	for total < len(dst) {
		n, err := f.ReadAt(dst[total:], off+int64(total))
		total += n
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrUnexpectedEOF
		}
	}
	return total, nil
}

func (d *DiskCache) openForRead(k diskKey) (entry *diskEntry, ofd *diskOpenFD, size int64, ok bool) {
	d.mu.RLock()
	entry, found := d.lookupLocked(k)
	if !found {
		d.mu.RUnlock()
		return nil, nil, 0, false
	}
	path := entry.path
	size = entry.size
	h := entry.hash
	needBind := !entry.hasKey
	// 持 RLock 查询并引用池化 FD，防止 evict/Clear 在查表与 refs++ 之间并发摘除或删盘。
	ofd, needPromote := d.acquirePooledFDLocked(path)
	d.mu.RUnlock()

	if needPromote {
		d.promoteFD(ofd)
	}
	if ofd == nil {
		var err error
		ofd, err = d.acquireFD(entry, k, path, h)
		if err != nil {
			return nil, nil, 0, false
		}
	}
	if needBind {
		d.bindEntryKey(entry, k)
	}
	return entry, ofd, size, true
}

// Get 尝试从 L2 磁盘缓存读取分片；未命中时零系统调用、零分配立即返回。
func (d *DiskCache) Get(pickCode string, chunkSize, idx int64, pinned bool) ([]byte, bool) {
	k := diskKey{pickCode: pickCode, chunkSize: chunkSize, idx: idx}
	entry, ofd, size, ok := d.openForRead(k)
	if !ok || size <= 0 {
		d.misses.Add(1)
		if ofd != nil {
			d.releaseFD(ofd)
		}
		return nil, false
	}
	buf := make([]byte, size)
	n, err := readAtFull(ofd.file, buf, 0)
	d.releaseFD(ofd)
	if err != nil || int64(n) != size {
		d.misses.Add(1)
		return nil, false
	}
	d.hits.Add(1)
	d.maybePromoteEntry(entry, time.Now().Unix())
	return buf, true
}

// GetInto 直接将命中的 L2 磁盘分片读入调用方提供的 dst 缓冲，实现零堆分配命中读取。
// 当 dst 容量不足或发生未命中/短读时返回 (0, false)。
func (d *DiskCache) GetInto(pickCode string, chunkSize, idx int64, pinned bool, dst []byte) (int, bool) {
	k := diskKey{pickCode: pickCode, chunkSize: chunkSize, idx: idx}
	entry, ofd, size, ok := d.openForRead(k)
	if !ok || size <= 0 || int64(len(dst)) < size {
		d.misses.Add(1)
		if ofd != nil {
			d.releaseFD(ofd)
		}
		return 0, false
	}
	n, err := readAtFull(ofd.file, dst[:size], 0)
	d.releaseFD(ofd)
	if err != nil || int64(n) != size {
		d.misses.Add(1)
		return 0, false
	}
	d.hits.Add(1)
	d.maybePromoteEntry(entry, time.Now().Unix())
	return n, true
}

// Put 将分片同步原子写入 L2 磁盘缓存，超限时异步淘汰。
func (d *DiskCache) Put(pickCode string, chunkSize, idx int64, data []byte, pinned bool) {
	d.putSync(pickCode, chunkSize, idx, data, pinned)
}

// PutAsync 将分片投入有界异步写队列（队列满或已关闭时安全丢弃）。
func (d *DiskCache) PutAsync(pickCode string, chunkSize, idx int64, data []byte, pinned bool) {
	d.PutAsyncWithDone(pickCode, chunkSize, idx, data, pinned, nil)
}

// PutAsyncWithDone 将分片投入有界异步写队列；无论写入完成、失败还是被丢弃，onDone 均会被恰好调用一次。
func (d *DiskCache) PutAsyncWithDone(pickCode string, chunkSize, idx int64, data []byte, pinned bool, onDone func()) {
	if len(data) == 0 {
		if onDone != nil {
			onDone()
		}
		return
	}
	enqueued := false
	d.mu.Lock()
	if !d.closed && d.enabledLocked() {
		select {
		case d.putCh <- diskPutJob{
			pickCode:  pickCode,
			chunkSize: chunkSize,
			idx:       idx,
			data:      data,
			pinned:    pinned,
			onDone:    onDone,
		}:
			enqueued = true
		default:
		}
	}
	d.mu.Unlock()
	if !enqueued && onDone != nil {
		onDone()
	}
}

func (d *DiskCache) putSync(pickCode string, chunkSize, idx int64, data []byte, pinned bool) {
	if len(data) == 0 {
		return
	}
	k := diskKey{pickCode: pickCode, chunkSize: chunkSize, idx: idx}
	h := hashDiskKey(pickCode, chunkSize, idx)

	d.mu.RLock()
	if !d.enabledLocked() {
		d.mu.RUnlock()
		return
	}
	if existing, ok := d.byHash[h]; ok && !existing.removed {
		d.mu.RUnlock()
		return
	}
	dir := d.dir
	gen := d.clearGen
	d.mu.RUnlock()

	dst := pathForHash(dir, h, pinned)
	parentDir := filepath.Dir(dst)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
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

	nowSec := time.Now().Unix()
	d.mu.Lock()
	if d.clearGen != gen || d.dir != dir || !d.enabledLocked() {
		d.mu.Unlock()
		_ = os.Remove(dst)
		return
	}
	if prev, ok := d.byHash[h]; ok && !prev.removed {
		d.mu.Unlock()
		return
	}
	entry := &diskEntry{
		hash:   h,
		key:    k,
		hasKey: true,
		path:   dst,
		size:   int64(len(data)),
		pinned: pinned,
	}
	entry.lastPromote.Store(nowSec)
	entry.lruElem = d.listForPinnedLocked(pinned).PushFront(entry)
	d.byHash[h] = entry
	d.byKey[k] = entry
	d.usedBytes += entry.size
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

// Clear 清空所有磁盘缓存分片与内存索引，并安全分离活跃只读句柄。
func (d *DiskCache) Clear() {
	d.opMu.Lock()
	defer d.opMu.Unlock()

	d.mu.Lock()
	dir := d.dir
	d.clearGen++
	for _, e := range d.byHash {
		e.removed = true
	}
	clear(d.byKey)
	clear(d.byHash)
	d.normalLRU.Init()
	d.pinnedLRU.Init()
	d.usedBytes = 0
	d.files = 0
	d.unboundCount = 0
	toClose := d.detachAllFDsLocked(true)
	d.mu.Unlock()

	for _, f := range toClose {
		_ = f.Close()
	}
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
	d.mu.RLock()
	defer d.mu.RUnlock()
	return DiskCacheStats{
		Enabled:   d.enabledLocked(),
		Dir:       d.dir,
		UsedBytes: d.usedBytes,
		MaxBytes:  d.maxBytes,
		Files:     d.files,
		Hits:      d.hits.Load(),
		Misses:    d.misses.Load(),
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

type scannedDiskFile struct {
	hash   [16]byte
	path   string
	size   int64
	mod    time.Time
	pinned bool
}

func (d *DiskCache) scanUsageAndCleanupTmp() {
	d.opMu.Lock()
	defer d.opMu.Unlock()

	d.mu.RLock()
	dir := d.dir
	d.mu.RUnlock()
	if dir == "" {
		return
	}

	var scanned []scannedDiskFile
	var total int64
	_ = filepath.WalkDir(dir, func(p string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(p)
			return nil
		}
		isPin := strings.HasSuffix(name, ".pin")
		if !isPin && !strings.HasSuffix(name, ".bin") {
			return nil
		}
		if len(name) != 36 {
			return nil
		}
		var h [16]byte
		if n, err := hex.Decode(h[:], []byte(name[:32])); err != nil || n != 16 {
			return nil
		}
		if info, err := entry.Info(); err == nil {
			total += info.Size()
			scanned = append(scanned, scannedDiskFile{
				hash:   h,
				path:   p,
				size:   info.Size(),
				mod:    info.ModTime(),
				pinned: isPin,
			})
		}
		return nil
	})

	// 按访问/修改时间升序依次 PushFront，使最新条目位于链表头、最旧条目位于链表尾。
	sort.Slice(scanned, func(i, j int) bool {
		return scanned[i].mod.Before(scanned[j].mod)
	})

	d.mu.Lock()
	if d.dir != dir {
		d.mu.Unlock()
		return
	}
	clear(d.byKey)
	clear(d.byHash)
	d.normalLRU.Init()
	d.pinnedLRU.Init()
	d.usedBytes = 0
	d.files = 0
	d.unboundCount = 0
	for _, it := range scanned {
		if prev, exists := d.byHash[it.hash]; exists {
			// 同哈希同时存在 .pin 与 .bin 时优先保留 .pin。
			if prev.pinned && !it.pinned {
				continue
			}
			d.removeEntryLocked(prev)
		}
		e := &diskEntry{
			hash:   it.hash,
			path:   it.path,
			size:   it.size,
			pinned: it.pinned,
		}
		e.lastPromote.Store(it.mod.Unix())
		e.lruElem = d.listForPinnedLocked(it.pinned).PushFront(e)
		d.byHash[it.hash] = e
		d.usedBytes += it.size
		d.files++
		d.unboundCount++
	}
	d.mu.Unlock()
}

func (d *DiskCache) removeEntryLocked(e *diskEntry) {
	if e.removed {
		return
	}
	e.removed = true
	if e.lruElem != nil {
		d.listForPinnedLocked(e.pinned).Remove(e.lruElem)
		e.lruElem = nil
	}
	if cur, ok := d.byHash[e.hash]; ok && cur == e {
		delete(d.byHash, e.hash)
	}
	if e.hasKey {
		if cur, ok := d.byKey[e.key]; ok && cur == e {
			delete(d.byKey, e.key)
		}
	} else if d.unboundCount > 0 {
		d.unboundCount--
	}
	d.usedBytes -= e.size
	if d.usedBytes < 0 {
		d.usedBytes = 0
	}
	if d.files > 0 {
		d.files--
	}
}

type evictTarget struct {
	path      string
	closeFile *os.File
	removeNow bool
}

// evict 直接从内存 LRU 链表尾部 O(k) 淘汰普通 .bin 分片，仅在仍超限时淘汰 .pin 分片，
// 完全避免遍历整个磁盘缓存目录与逐文件 os.Stat。
func (d *DiskCache) evict() {
	defer d.wg.Done()
	defer func() {
		d.mu.Lock()
		d.evicting = false
		d.mu.Unlock()
	}()

	d.opMu.Lock()
	defer d.opMu.Unlock()

	var targets []evictTarget
	d.mu.Lock()
	if !d.enabledLocked() {
		d.mu.Unlock()
		return
	}
	target := int64(float64(d.maxBytes) * 0.85)
	drain := func(ll *list.List) {
		for d.usedBytes > target && ll.Len() > 0 {
			back := ll.Back()
			if back == nil {
				break
			}
			e := back.Value.(*diskEntry)
			d.removeEntryLocked(e)
			cf, rmNow := d.detachFDForDeleteLocked(e.path)
			targets = append(targets, evictTarget{
				path:      e.path,
				closeFile: cf,
				removeNow: rmNow,
			})
		}
	}
	drain(d.normalLRU)
	if d.usedBytes > target {
		drain(d.pinnedLRU)
	}
	d.mu.Unlock()

	for _, t := range targets {
		if t.closeFile != nil {
			_ = t.closeFile.Close()
		}
		if t.removeNow {
			_ = os.Remove(t.path)
		}
	}
}

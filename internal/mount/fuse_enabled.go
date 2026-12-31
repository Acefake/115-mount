//go:build cgo || windows

package mount

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"os"
	"path"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/winfsp/cgofuse/fuse"

	"github.com/Acefake/115-mount/internal/provider"
	"github.com/Acefake/115-mount/internal/upload"
	"github.com/Acefake/115-mount/internal/vfs"
)

func fuseSupported() bool {
	return true
}

func tryMountWindowsFallback(m *Manager, spec Spec) (activeMount, string, error) {
	var smbErr error
	if fb, err := tryMountSMBFallback(m, spec); err == nil {
		return fb, "smb-win", nil
	} else {
		smbErr = err
		log.Printf("[mount] Windows 本地 SMB3 挂载不可用 (%s)，回退至 WebDAV: %v", spec.MountPoint, err)
	}
	fb, davErr := tryMountWebDAVFallback(m, spec)
	if davErr == nil {
		return fb, "webdav-win", nil
	}
	return nil, "", fmt.Errorf("SMB3(%v); WebDAV(%v)", smbErr, davErr)
}

// MountSpec 按规格挂载一个本地盘符/目录，支持多挂载点、独立只读锁与 Windows 三层回退（WinFsp -> SMB3 -> WebDAV）。
func (m *Manager) MountSpec(spec Spec) error {
	spec.MountPoint = NormalizeMountPoint(spec.MountPoint)
	if spec.MountPoint == "" {
		return errors.New("请先填写挂载路径（macOS 如 ~/YM-DRIVE，Windows 如 X:）")
	}
	if spec.ID == "" {
		spec.ID = "default"
	}
	if spec.Name == "" {
		spec.Name = "YM-DRIVE"
	}
	if spec.RootCID == "" {
		spec.RootCID = "0"
	}
	drv := DetectDriver()
	if !drv.Installed && runtime.GOOS != "windows" {
		m.recordErr(spec.ID, drv.Hint)
		return fmt.Errorf("%w: %s", ErrDriverMissing, drv.Hint)
	}

	m.mu.Lock()
	if rec, ok := m.records[spec.ID]; ok && (rec.mounted || rec.mounting) {
		m.mu.Unlock()
		return fmt.Errorf("挂载点 %s 已挂载或正在挂载中 (%s)", spec.ID, rec.spec.MountPoint)
	}
	for otherID, other := range m.records {
		if otherID != spec.ID && (other.mounted || other.mounting) && strings.EqualFold(other.spec.MountPoint, spec.MountPoint) {
			m.mu.Unlock()
			return fmt.Errorf("挂载路径 %s 已被挂载点 %s 占用", spec.MountPoint, other.spec.Name)
		}
	}
	rec := &mountRecord{spec: spec, mounting: true}
	m.records[spec.ID] = rec
	m.lastErr = ""
	m.mu.Unlock()

	clearMounting := func() {
		m.mu.Lock()
		if cur, ok := m.records[spec.ID]; ok && cur == rec {
			cur.mounting = false
		}
		m.mu.Unlock()
	}

	commitFallback := func(fb activeMount, backend string) error {
		m.mu.Lock()
		if cur, ok := m.records[spec.ID]; ok && cur == rec {
			rec.mounting = false
			rec.mounted = true
			rec.backend = backend
			rec.lastErr = ""
			rec.active = fb
			m.lastErr = ""
			m.mu.Unlock()
			return nil
		}
		m.mu.Unlock()
		_ = fb.Unmount()
		return errors.New("挂载状态已变更，已自动取消回退挂载")
	}

	// Windows 未安装 WinFsp 时，直接走免驱动 SMB3 -> WebDAV 回退链路（零驱动即开即用）。
	if runtime.GOOS == "windows" && !drv.Installed {
		fb, backend, fbErr := tryMountWindowsFallback(m, spec)
		if fbErr == nil {
			log.Printf("[mount] 未检测到 WinFsp，已自动使用 %s 免驱动挂载 %s", backend, spec.MountPoint)
			return commitFallback(fb, backend)
		}
		clearMounting()
		msg := fmt.Sprintf("%s；免驱动回退亦失败：%v", drv.Hint, fbErr)
		m.recordErr(spec.ID, msg)
		return fmt.Errorf("%w: %s", ErrDriverMissing, msg)
	}

	var preMountDev uint64
	var hasPreMountDev bool
	if runtime.GOOS != "windows" {
		if err := os.MkdirAll(spec.MountPoint, 0o755); err != nil {
			clearMounting()
			m.recordErr(spec.ID, err.Error())
			return err
		}
		preMountDev, hasPreMountDev = mountPointDev(spec.MountPoint)
	}

	view := m.fs.CloneForMount(spec.RootCID, spec.ReadOnly)
	ffs := newFuseFS(view, m.uploads)
	host := fuse.NewFileSystemHost(ffs)
	host.SetCapReaddirPlus(true)

	opts := buildFuseMountOpts(runtime.GOOS, drv.Name, spec)

	// 串行化侧栏固定与卸载清理：保证清理在 Unmount() 返回前完成，且不会误删后续重挂的同名侧栏项。
	var sidebarMu sync.Mutex
	var pinnedPath string
	var sidebarClosed bool
	pinSidebar := func() {
		if runtime.GOOS != "darwin" || drv.Name != "FUSE-T" {
			return
		}
		sidebarMu.Lock()
		defer sidebarMu.Unlock()
		if sidebarClosed {
			return
		}
		if p, added := pinFinderSidebarFavorite(spec.MountPoint, spec.Name); added {
			pinnedPath = p
		}
	}
	cleanupSidebar := func() {
		sidebarMu.Lock()
		defer sidebarMu.Unlock()
		if sidebarClosed {
			return
		}
		sidebarClosed = true
		if pinnedPath != "" {
			unpinFinderSidebarFavorite(pinnedPath)
			pinnedPath = ""
		}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cleanupSidebar()
		defer func() {
			if r := recover(); r != nil {
				m.recordErr(spec.ID, fmt.Sprintf("挂载驱动异常: %v", r))
			}
		}()
		ok := host.Mount(spec.MountPoint, opts)
		m.mu.Lock()
		defer m.mu.Unlock()
		if r, exists := m.records[spec.ID]; exists && r == rec {
			if !ok {
				r.lastErr = mountExitHint(drv, spec.MountPoint)
				m.lastErr = r.lastErr
			}
			r.mounted = false
			r.active = nil
			r.backend = ""
		}
	}()

	// 最多等待 3s（macOS FUSE-T 启本地 NFS 服务通常需 0.5-1.5s），优先通过 Init() 就绪信号或盘符/设备号变化确认挂上。
	readyDeadline := time.NewTimer(3 * time.Second)
	defer readyDeadline.Stop()
	probeTicker := time.NewTicker(40 * time.Millisecond)
	defer probeTicker.Stop()

	exitedEarly := false
waitLoop:
	for {
		select {
		case <-done:
			exitedEarly = true
			break waitLoop
		case <-ffs.readyCh:
			break waitLoop
		case <-readyDeadline.C:
			break waitLoop
		case <-probeTicker.C:
			if runtime.GOOS == "windows" {
				probePath := spec.MountPoint
				if len(probePath) == 2 && probePath[1] == ':' {
					probePath += `\`
				}
				if _, err := os.Stat(probePath); err == nil {
					break waitLoop
				}
				continue
			}
			if hasPreMountDev {
				if curDev, ok := mountPointDev(spec.MountPoint); ok && curDev != preMountDev {
					break waitLoop
				}
			} else if _, err := os.Stat(spec.MountPoint); err == nil {
				break waitLoop
			}
		}
	}

	if !exitedEarly {
		m.mu.Lock()
		select {
		case <-done:
			exitedEarly = true
			m.mu.Unlock()
		default:
			committed := false
			if cur, ok := m.records[spec.ID]; ok && cur == rec {
				rec.mounting = false
				rec.mounted = true
				rec.backend = "fuse"
				rec.active = &cgofuseActive{
					host: host,
					done: done,
					preUnmount: func() {
						ffs.mountStop()
						cleanupSidebar()
					},
					postUnmount: cleanupSidebar,
				}
				committed = true
			}
			m.mu.Unlock()
			if committed {
				pinSidebar()
			}
			return nil
		}
	}

	m.mu.Lock()
	errMsg := rec.lastErr
	m.mu.Unlock()
	// Windows 上若 WinFsp 被安全软件/企业防泄密拦截无法启动，自动无缝切换 SMB3（优先）或 WebDAV 回退挂载。
	if runtime.GOOS == "windows" {
		if fb, backend, fbErr := tryMountWindowsFallback(m, spec); fbErr == nil {
			log.Printf("[mount] WinFsp 启动受阻，已自动切换 Windows %s 挂载 %s", backend, spec.MountPoint)
			return commitFallback(fb, backend)
		} else {
			log.Printf("[mount] Windows 免驱动回退失败 (%s): %v", spec.MountPoint, fbErr)
			if errMsg != "" {
				errMsg = fmt.Sprintf("%s；免驱动回退亦失败：%v", errMsg, fbErr)
			} else {
				errMsg = fbErr.Error()
			}
			m.recordErr(spec.ID, errMsg)
		}
	}
	clearMounting()
	if errMsg == "" {
		errMsg = "挂载立即退出，请确认挂载点未被占用且已安装对应驱动"
	}
	return errors.New(errMsg)
}

func mountExitHint(drv DriverInfo, mountPoint string) string {
	if !drv.Installed {
		return "未检测到本地挂载驱动：" + drv.Hint
	}
	switch runtime.GOOS {
	case "windows":
		return fmt.Sprintf("挂载 %s 失败（%s 已安装但驱动启动被拒绝或盘符不可用；请检查安全软件/火绒是否拦截了 WinFsp 驱动，或重启电脑后再试）", mountPoint, drv.Name)
	case "darwin":
		return fmt.Sprintf("挂载 %s 失败（%s 已安装但挂载立即退出；请确认目标目录存在且可写、或换用 ~/YM-DRIVE 并检查“隐私与安全性 -> 文件与文件夹”权限）", mountPoint, drv.Name)
	default:
		return fmt.Sprintf("挂载 %s 失败（%s 进程退出，请确认目录为空且具备 /dev/fuse 访问权限）", mountPoint, drv.Name)
	}
}

// UnmountID 卸载指定 ID 的挂载点。卸载失败时保留活跃句柄状态以便用户关闭占用程序后重试，避免僵尸盘符。
func (m *Manager) UnmountID(id string) error {
	m.mu.Lock()
	rec, ok := m.records[id]
	if !ok || !rec.mounted || rec.active == nil {
		m.mu.Unlock()
		return nil
	}
	active := rec.active
	m.mu.Unlock()
	err := active.Unmount()
	if err != nil {
		m.recordErr(id, err.Error())
		return err
	}
	m.mu.Lock()
	if cur, exists := m.records[id]; exists && cur.active == active {
		cur.mounted = false
		cur.active = nil
		cur.backend = ""
		cur.lastErr = ""
	}
	m.mu.Unlock()
	return nil
}

// UnmountAll 并行卸载全部活跃挂载点，提升多挂载点一键卸载与关机退出速度。
func (m *Manager) UnmountAll() error {
	type target struct {
		id     string
		active activeMount
	}
	m.mu.Lock()
	var targets []target
	for id, r := range m.records {
		if r.mounted && r.active != nil {
			targets = append(targets, target{id: id, active: r.active})
		}
	}
	m.mu.Unlock()
	if len(targets) == 0 {
		return nil
	}
	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for _, t := range targets {
		wg.Add(1)
		go func(t target) {
			defer wg.Done()
			if err := t.active.Unmount(); err != nil {
				m.recordErr(t.id, err.Error())
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
				return
			}
			m.mu.Lock()
			if cur, exists := m.records[t.id]; exists && cur.active == t.active {
				cur.mounted = false
				cur.active = nil
				cur.backend = ""
				cur.lastErr = ""
			}
			m.mu.Unlock()
		}(t)
	}
	wg.Wait()
	return firstErr
}

func (m *Manager) recordErr(id, msg string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastErr = msg
	if r, ok := m.records[id]; ok {
		r.lastErr = msg
	}
}

type cgofuseActive struct {
	host        *fuse.FileSystemHost
	done        chan struct{}
	preUnmount  func()
	postUnmount func()
}

func (c *cgofuseActive) Unmount() error {
	// 先在卷仍在线时移除 Finder 侧栏收藏，避免卸载后 LSSharedFileList 无法解析书签路径。
	if c.preUnmount != nil {
		c.preUnmount()
	}
	if !c.host.Unmount() {
		return errors.New("卸载失败，请确认没有程序正在占用挂载目录")
	}
	select {
	case <-c.done:
	case <-time.After(5 * time.Second):
		return errors.New("卸载超时，仍有程序正在占用挂载目录，请关闭占用窗口后重试")
	}
	if c.postUnmount != nil {
		c.postUnmount()
	}
	return nil
}

type openHandle struct {
	mu           sync.Mutex
	isWrite      bool
	isProbeSink  bool // OS 虚拟元数据文件（._* / .DS_Store 等）的内存黑洞句柄：返回成功但绝不落盘或上传
	probePath    string
	appendMode   bool
	stagedID     string
	localPath    string
	file         *os.File
	readerRel    func()
	entry        provider.Entry // 远端/初始元信息
	parentCID    string
	fileName     string
	size         int64
	modTime      time.Time
	materialized bool
	dirty        bool
}

type probeMeta struct {
	size      int64
	modTime   time.Time
	expiresAt time.Time
	openRefs  int
}

const (
	probeMetaTTL        = 10 * time.Second
	probeMetaMaxEntries = 512
)

type fuseMatLock struct {
	mu   sync.Mutex
	refs int
}

type fuseFS struct {
	fuse.FileSystemBase
	vfs        *vfs.FS
	uploads    *upload.Queue
	mu         sync.Mutex
	nextFH     uint64
	handles    map[uint64]*openHandle
	probeFiles map[string]*probeMeta // 仅记录刚被 Create/打开的 OS 虚拟元数据路径，供 FUSE-T 按路径 Getattr/二次 Open 兼容
	matLocks   map[string]*fuseMatLock
	uid        uint32
	gid        uint32
	readyOnce  sync.Once
	readyCh    chan struct{}
	mountCtx   context.Context
	mountStop  context.CancelFunc
}

func newFuseFS(v *vfs.FS, uploads *upload.Queue) *fuseFS {
	mCtx, mStop := context.WithCancel(context.Background())
	return &fuseFS{
		vfs:        v,
		uploads:    uploads,
		nextFH:     1,
		handles:    make(map[uint64]*openHandle),
		probeFiles: make(map[string]*probeMeta),
		matLocks:   make(map[string]*fuseMatLock),
		uid:        uint32(os.Getuid()),
		gid:        uint32(os.Getgid()),
		readyCh:    make(chan struct{}),
		mountCtx:   mCtx,
		mountStop:  mStop,
	}
}

// Init 在 FUSE 文件系统就绪时立即通知挂载调用方，消除固定等待延迟。
func (f *fuseFS) Init() {
	f.readyOnce.Do(func() {
		close(f.readyCh)
	})
}

func (f *fuseFS) acquireMatLock(stagedID string) func() {
	f.mu.Lock()
	lk, ok := f.matLocks[stagedID]
	if !ok {
		lk = &fuseMatLock{}
		f.matLocks[stagedID] = lk
	}
	lk.refs++
	f.mu.Unlock()

	lk.mu.Lock()
	return func() {
		lk.mu.Unlock()
		f.mu.Lock()
		lk.refs--
		if lk.refs <= 0 && f.matLocks[stagedID] == lk {
			delete(f.matLocks, stagedID)
		}
		f.mu.Unlock()
	}
}

func (f *fuseFS) staging() *vfs.StagingStore {
	return f.vfs.Staging()
}

func fuseStableIno(entry provider.Entry) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(entry.ID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(entry.Name))
	v := h.Sum64()
	if v == 0 {
		return 1
	}
	return v
}

func (f *fuseFS) fillStat(stat *fuse.Stat_t, entry provider.Entry) {
	stat.Ino = fuseStableIno(entry)
	if entry.IsDir {
		if f.vfs.ReadOnly() {
			stat.Mode = fuse.S_IFDIR | 0o555
		} else {
			stat.Mode = fuse.S_IFDIR | 0o755
		}
		stat.Nlink = 2
	} else {
		if f.vfs.ReadOnly() {
			stat.Mode = fuse.S_IFREG | 0o444
		} else {
			stat.Mode = fuse.S_IFREG | 0o644
		}
		stat.Nlink = 1
		stat.Size = entry.Size
	}
	stat.Uid = f.uid
	stat.Gid = f.gid
	mod := entry.ModTime
	if mod.IsZero() {
		mod = time.Unix(0, 0)
	}
	ts := fuse.NewTimespec(mod)
	stat.Mtim = ts
	stat.Atim = ts
	stat.Ctim = ts
}

// Destroy 在卸载时取消在途远端拉取并释放全部残留文件句柄与暂存引用计数，避免 FD 与文件锁泄漏。
func (f *fuseFS) Destroy() {
	if f.mountStop != nil {
		f.mountStop()
	}
	f.mu.Lock()
	remaining := make([]*openHandle, 0, len(f.handles))
	for _, h := range f.handles {
		remaining = append(remaining, h)
	}
	clear(f.handles)
	clear(f.probeFiles)
	f.mu.Unlock()

	st := f.staging()
	for _, h := range remaining {
		h.mu.Lock()
		fp := h.file
		h.file = nil
		isWrite := h.isWrite
		stagedID := h.stagedID
		rel := h.readerRel
		h.readerRel = nil
		h.mu.Unlock()
		if fp != nil {
			_ = fp.Close()
		}
		if isWrite {
			if st != nil && stagedID != "" {
				closed, needUpload := st.CloseWriter(stagedID)
				if needUpload && f.uploads != nil {
					f.uploads.EnqueueStaged(closed, true)
				}
			}
		} else if rel != nil {
			rel()
		}
	}
}

func (f *fuseFS) allocHandle(h *openHandle) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	fh := f.nextFH
	f.nextFH++
	f.handles[fh] = h
	return fh
}

func (f *fuseFS) sweepExpiredProbesLocked(now time.Time) {
	for k, m := range f.probeFiles {
		if m.openRefs <= 0 && !now.Before(m.expiresAt) {
			delete(f.probeFiles, k)
		}
	}
	if len(f.probeFiles) > probeMetaMaxEntries {
		for k, m := range f.probeFiles {
			if m.openRefs <= 0 {
				delete(f.probeFiles, k)
				if len(f.probeFiles) <= probeMetaMaxEntries/2 {
					break
				}
			}
		}
	}
}

func (f *fuseFS) newProbeHandle(p string, isWrite, appendMode, trunc bool) uint64 {
	now := time.Now()
	clean := vfs.CleanPath(p)
	name := path.Base(clean)

	f.mu.Lock()
	if len(f.probeFiles) >= probeMetaMaxEntries {
		f.sweepExpiredProbesLocked(now)
	}
	meta, exists := f.probeFiles[clean]
	if !exists || (meta.openRefs <= 0 && !now.Before(meta.expiresAt)) {
		meta = &probeMeta{modTime: now}
		f.probeFiles[clean] = meta
	}
	if trunc {
		meta.size = 0
		meta.modTime = now
	}
	meta.openRefs++
	meta.expiresAt = now.Add(probeMetaTTL)
	initSize := meta.size
	initMod := meta.modTime
	fh := f.nextFH
	f.nextFH++
	f.handles[fh] = &openHandle{
		isWrite:     isWrite,
		isProbeSink: true,
		probePath:   clean,
		appendMode:  appendMode,
		entry: provider.Entry{
			ID:      "probe:" + clean,
			Name:    name,
			Size:    initSize,
			ModTime: initMod,
		},
		fileName: name,
		size:     initSize,
		modTime:  initMod,
	}
	f.mu.Unlock()
	return fh
}

func (f *fuseFS) lookupProbeMeta(p string) (provider.Entry, bool) {
	clean := vfs.CleanPath(p)
	now := time.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	meta, ok := f.probeFiles[clean]
	if !ok {
		return provider.Entry{}, false
	}
	if meta.openRefs <= 0 && !now.Before(meta.expiresAt) {
		delete(f.probeFiles, clean)
		return provider.Entry{}, false
	}
	return provider.Entry{
		ID:      "probe:" + clean,
		Name:    path.Base(clean),
		Size:    meta.size,
		ModTime: meta.modTime,
	}, true
}

func (f *fuseFS) updateProbeMeta(clean string, size int64, modTime time.Time) {
	if clean == "" {
		return
	}
	f.mu.Lock()
	if meta, ok := f.probeFiles[clean]; ok {
		if size >= 0 {
			meta.size = size
		}
		if !modTime.IsZero() {
			meta.modTime = modTime
		}
		meta.expiresAt = time.Now().Add(probeMetaTTL)
	}
	f.mu.Unlock()
}

func (f *fuseFS) releaseProbeHandle(clean string) {
	if clean == "" {
		return
	}
	f.mu.Lock()
	if meta, ok := f.probeFiles[clean]; ok {
		if meta.openRefs > 0 {
			meta.openRefs--
		}
		meta.expiresAt = time.Now().Add(probeMetaTTL)
	}
	f.mu.Unlock()
}

func (f *fuseFS) getHandle(fh uint64) (*openHandle, bool) {
	if fh == ^uint64(0) {
		return nil, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	h, ok := f.handles[fh]
	return h, ok
}

func (f *fuseFS) ensureMaterialized(h *openHandle) error {
	h.mu.Lock()
	stagedID := h.stagedID
	already := h.materialized
	h.mu.Unlock()
	if already {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.file == nil && h.localPath != "" {
			fp, err := os.OpenFile(h.localPath, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				return err
			}
			h.file = fp
		}
		return nil
	}

	// 对同一 stagedID 的物化过程串行化，防止多个 O_RDWR 句柄并发时后者 O_TRUNC 抹除先写者数据。
	if stagedID != "" {
		release := f.acquireMatLock(stagedID)
		defer release()
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.materialized {
		if h.file == nil && h.localPath != "" {
			fp, err := os.OpenFile(h.localPath, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				return err
			}
			h.file = fp
		}
		return nil
	}
	if st := f.staging(); st != nil && h.stagedID != "" {
		if cur, ok := st.GetByID(h.stagedID); ok && cur.Materialized {
			fp, err := os.OpenFile(cur.LocalPath, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				return err
			}
			h.file = fp
			h.localPath = cur.LocalPath
			h.size = cur.Size
			h.materialized = true
			return nil
		}
	}
	if h.file == nil {
		fp, err := os.OpenFile(h.localPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		h.file = fp
	}
	// 仅在真正修改远端已有文件时流式拉取内容到本地暂存盘（Lazy CoW），绑定挂载上下文便于卸载时立即中止。
	if h.entry.PickCode != "" && h.entry.Size > 0 {
		parentCtx := f.mountCtx
		if parentCtx == nil {
			parentCtx = context.Background()
		}
		ctx, cancel := context.WithTimeout(parentCtx, 10*time.Minute)
		defer cancel()
		const bufSize = 4 << 20
		buf := make([]byte, bufSize)
		var off int64
		for off < h.entry.Size {
			toRead := h.entry.Size - off
			if toRead > int64(len(buf)) {
				toRead = int64(len(buf))
			}
			n, err := f.vfs.ReadAt(ctx, h.entry, buf[:toRead], off)
			if n > 0 {
				if _, wErr := h.file.WriteAt(buf[:n], off); wErr != nil {
					_ = h.file.Close()
					h.file = nil
					return wErr
				}
				off += int64(n)
			}
			if err != nil && !errors.Is(err, io.EOF) {
				_ = h.file.Close()
				h.file = nil
				return err
			}
			if n == 0 {
				break
			}
		}
		h.size = off
	}
	h.materialized = true
	if st := f.staging(); st != nil && h.stagedID != "" {
		st.MarkMaterialized(h.stagedID, h.size)
	}
	return nil
}

func (f *fuseFS) Getattr(p string, stat *fuse.Stat_t, fh uint64) int {
	if h, ok := f.getHandle(fh); ok {
		h.mu.Lock()
		stEntry := h.entry
		stEntry.Size = h.size
		if !h.modTime.IsZero() {
			stEntry.ModTime = h.modTime
		}
		stagedID := h.stagedID
		mat := h.materialized
		h.mu.Unlock()
		if mat && stagedID != "" {
			if st := f.staging(); st != nil {
				if cur, exists := st.GetByID(stagedID); exists && !cur.Deleted && cur.Materialized {
					stEntry.Size = cur.Size
					if !cur.ModTime.IsZero() {
						stEntry.ModTime = cur.ModTime
					}
				}
			}
		}
		f.fillStat(stat, stEntry)
		return 0
	}
	if vfs.IsOSProbePath(p) {
		if entry, ok := f.lookupProbeMeta(p); ok {
			f.fillStat(stat, entry)
			return 0
		}
		return -fuse.ENOENT
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	node, err := f.vfs.Resolve(ctx, p)
	if err != nil {
		if errors.Is(err, vfs.ErrNotFound) {
			return -fuse.ENOENT
		}
		return -fuse.EIO
	}
	f.fillStat(stat, node.Entry)
	return 0
}

func (f *fuseFS) Open(p string, flags int) (int, uint64) {
	wantWrite := flags&(fuse.O_WRONLY|fuse.O_RDWR|fuse.O_CREAT|fuse.O_TRUNC|fuse.O_APPEND) != 0
	appendMode := flags&fuse.O_APPEND != 0
	if vfs.IsOSProbePath(p) {
		trunc := flags&fuse.O_TRUNC != 0
		if wantWrite && flags&fuse.O_CREAT != 0 {
			if f.vfs.ReadOnly() || f.uploads == nil {
				return -fuse.EROFS, ^uint64(0)
			}
			return 0, f.newProbeHandle(p, true, appendMode, trunc)
		}
		if _, alive := f.lookupProbeMeta(p); alive {
			if wantWrite {
				if f.vfs.ReadOnly() || f.uploads == nil {
					return -fuse.EROFS, ^uint64(0)
				}
				return 0, f.newProbeHandle(p, true, appendMode, trunc)
			}
			return 0, f.newProbeHandle(p, false, false, false)
		}
		return -fuse.ENOENT, ^uint64(0)
	}
	if wantWrite {
		if f.vfs.ReadOnly() {
			return -fuse.EROFS, ^uint64(0)
		}
		if flags&(fuse.O_CREAT|fuse.O_EXCL) == (fuse.O_CREAT | fuse.O_EXCL) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			_, err := f.vfs.Resolve(ctx, vfs.CleanPath(p))
			cancel()
			if err == nil {
				return -fuse.EEXIST, ^uint64(0)
			}
		}
		if flags&fuse.O_TRUNC != 0 {
			return f.Create(p, flags, 0o644)
		}
		clean := vfs.CleanPath(p)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		node, err := f.vfs.Resolve(ctx, clean)
		if err != nil {
			if errors.Is(err, vfs.ErrNotFound) {
				if flags&fuse.O_CREAT != 0 {
					return f.Create(p, flags, 0o644)
				}
				return -fuse.ENOENT, ^uint64(0)
			}
			return -fuse.EIO, ^uint64(0)
		}
		if node.Entry.IsDir {
			return -fuse.EISDIR, ^uint64(0)
		}
		st := f.staging()
		if st == nil {
			return f.Create(p, flags, 0o644)
		}
		if se, ok := st.Lookup(node.ParentCID, node.Entry.Name); ok && !se.Deleted && se.Materialized {
			se, err = st.CreateOrReplace(node.ParentCID, node.Entry.Name, se.RemoteID, false)
			if err != nil {
				if errors.Is(err, vfs.ErrStagingFull) {
					return -fuse.ENOSPC, ^uint64(0)
				}
				return -fuse.EIO, ^uint64(0)
			}
			fp, err := os.OpenFile(se.LocalPath, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				st.CloseWriter(se.ID)
				return -fuse.EIO, ^uint64(0)
			}
			return 0, f.allocHandle(&openHandle{
				isWrite:      true,
				appendMode:   appendMode,
				stagedID:     se.ID,
				localPath:    se.LocalPath,
				file:         fp,
				entry:        node.Entry,
				parentCID:    node.ParentCID,
				fileName:     node.Entry.Name,
				size:         se.Size,
				modTime:      se.ModTime,
				materialized: true,
			})
		}
		se, err := st.BeginLazyCopy(node.ParentCID, node.Entry.Name, node.Entry)
		if err != nil {
			return -fuse.EIO, ^uint64(0)
		}
		return 0, f.allocHandle(&openHandle{
			isWrite:      true,
			appendMode:   appendMode,
			stagedID:     se.ID,
			localPath:    se.LocalPath,
			entry:        node.Entry,
			parentCID:    node.ParentCID,
			fileName:     node.Entry.Name,
			size:         node.Entry.Size,
			modTime:      node.Entry.ModTime,
			materialized: se.Materialized,
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	node, err := f.vfs.Resolve(ctx, p)
	if err != nil {
		if errors.Is(err, vfs.ErrNotFound) {
			return -fuse.ENOENT, ^uint64(0)
		}
		return -fuse.EIO, ^uint64(0)
	}
	if node.Entry.IsDir {
		return -fuse.EISDIR, ^uint64(0)
	}
	h := &openHandle{
		entry:     node.Entry,
		parentCID: node.ParentCID,
		fileName:  node.Entry.Name,
		size:      node.Entry.Size,
		modTime:   node.Entry.ModTime,
	}
	if st := f.staging(); st != nil {
		if se, ok := st.Lookup(node.ParentCID, node.Entry.Name); ok && !se.Deleted && se.Materialized {
			if pinned, release, ok := st.OpenReader(se.ID); ok {
				h.stagedID = pinned.ID
				h.localPath = pinned.LocalPath
				h.readerRel = release
				h.size = pinned.Size
				h.modTime = pinned.ModTime
				h.materialized = true
				// 复用本地只读 *os.File，避免高频 Read 每次重复 Open/Close。
				if rf, oErr := os.Open(pinned.LocalPath); oErr == nil {
					h.file = rf
				}
			}
		}
	}
	return 0, f.allocHandle(h)
}

func (f *fuseFS) Create(p string, flags int, _ uint32) (int, uint64) {
	if f.vfs.ReadOnly() || f.uploads == nil {
		return -fuse.EROFS, ^uint64(0)
	}
	if vfs.IsOSProbePath(p) {
		// macOS Finder 经 FUSE-T 拷贝文件时会伴生创建 ._* / .DS_Store；
		// 返回内存虚拟成功句柄避免 Finder 报 -36 错误，同时彻底杜绝落盘与污染上传队列。
		return 0, f.newProbeHandle(p, true, flags&fuse.O_APPEND != 0, true)
	}
	st := f.staging()
	if st == nil {
		return -fuse.EIO, ^uint64(0)
	}
	clean := vfs.CleanPath(p)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	parent, err := f.vfs.Resolve(ctx, path.Dir(clean))
	if err != nil || !parent.Entry.IsDir {
		return -fuse.ENOENT, ^uint64(0)
	}
	fileName := path.Base(clean)
	var remoteID string
	if existing, err := f.vfs.Resolve(ctx, clean); err == nil {
		if flags&fuse.O_EXCL != 0 {
			return -fuse.EEXIST, ^uint64(0)
		}
		if existing.Entry.IsDir {
			return -fuse.EISDIR, ^uint64(0)
		}
		if !strings.HasPrefix(existing.Entry.ID, "staged:") {
			remoteID = existing.Entry.ID
		}
	}
	se, err := st.CreateOrReplace(parent.Entry.ID, fileName, remoteID, true)
	if err != nil {
		if errors.Is(err, vfs.ErrStagingFull) {
			return -fuse.ENOSPC, ^uint64(0)
		}
		return -fuse.EIO, ^uint64(0)
	}
	fp, err := os.OpenFile(se.LocalPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		st.CloseWriter(se.ID)
		return -fuse.EIO, ^uint64(0)
	}
	return 0, f.allocHandle(&openHandle{
		isWrite:      true,
		appendMode:   flags&fuse.O_APPEND != 0,
		stagedID:     se.ID,
		localPath:    se.LocalPath,
		file:         fp,
		entry:        se.ToProviderEntry(),
		parentCID:    parent.Entry.ID,
		fileName:     fileName,
		size:         0,
		modTime:      se.ModTime,
		materialized: true,
		dirty:        true,
	})
}

func (f *fuseFS) Write(_ string, buff []byte, ofst int64, fh uint64) int {
	h, ok := f.getHandle(fh)
	if !ok || !h.isWrite {
		return -fuse.EBADF
	}
	if h.isProbeSink {
		now := time.Now()
		h.mu.Lock()
		writeOff := ofst
		if h.appendMode {
			writeOff = h.size
		}
		if writeOff < 0 {
			h.mu.Unlock()
			return -fuse.EINVAL
		}
		if end := writeOff + int64(len(buff)); end > h.size {
			h.size = end
		}
		h.modTime = now
		newSize := h.size
		probePath := h.probePath
		h.mu.Unlock()
		f.updateProbeMeta(probePath, newSize, now)
		return len(buff)
	}
	if err := f.ensureMaterialized(h); err != nil {
		return -fuse.EIO
	}
	h.mu.Lock()
	// 若并发句柄触发了 CoW 截断切换到新版本路径，自动重绑 h.file 防止写入旧孤儿文件（P1）。
	if st := f.staging(); st != nil && h.stagedID != "" {
		if cur, ok := st.GetByID(h.stagedID); ok && cur.LocalPath != "" && cur.LocalPath != h.localPath {
			if nf, oErr := os.OpenFile(cur.LocalPath, os.O_CREATE|os.O_RDWR, 0o600); oErr == nil {
				if h.file != nil {
					_ = h.file.Close()
				}
				h.file = nf
				h.localPath = cur.LocalPath
			}
		}
	}
	writeOff := ofst
	if h.appendMode {
		writeOff = h.size
	}
	n, err := h.file.WriteAt(buff, writeOff)
	if err != nil {
		h.mu.Unlock()
		return -fuse.EIO
	}
	if end := writeOff + int64(n); end > h.size {
		h.size = end
	}
	h.modTime = time.Now()
	h.dirty = true
	size := h.size
	stagedID := h.stagedID
	h.mu.Unlock()

	if st := f.staging(); st != nil && stagedID != "" {
		st.RecordWrite(stagedID, size)
	}
	return n
}

func (f *fuseFS) Truncate(p string, size int64, fh uint64) int {
	if f.vfs.ReadOnly() {
		return -fuse.EROFS
	}
	if size < 0 {
		return -fuse.EINVAL
	}
	if h, ok := f.getHandle(fh); ok && h.isWrite {
		if h.isProbeSink {
			now := time.Now()
			h.mu.Lock()
			h.size = size
			h.modTime = now
			probePath := h.probePath
			h.mu.Unlock()
			f.updateProbeMeta(probePath, size, now)
			return 0
		}
		st := f.staging()
		if size > 0 {
			if err := f.ensureMaterialized(h); err != nil {
				return -fuse.EIO
			}
		}
		h.mu.Lock()
		stagedID := h.stagedID
		h.mu.Unlock()

		var unlockMat func()
		if stagedID != "" {
			unlockMat = f.acquireMatLock(stagedID)
			defer unlockMat()
		}

		if st != nil && stagedID != "" {
			updated, err := st.RecordTruncate(stagedID, size)
			if err != nil {
				return -fuse.EIO
			}
			h.mu.Lock()
			if h.file == nil || h.localPath != updated.LocalPath {
				if h.file != nil {
					_ = h.file.Close()
					h.file = nil
				}
				fp, oErr := os.OpenFile(updated.LocalPath, os.O_CREATE|os.O_RDWR, 0o600)
				if oErr != nil {
					h.mu.Unlock()
					return -fuse.EIO
				}
				h.file = fp
				h.localPath = updated.LocalPath
			}
			h.size = size
			h.materialized = true
			h.dirty = true
			h.modTime = updated.ModTime
			h.mu.Unlock()
			return 0
		}

		h.mu.Lock()
		if h.file == nil {
			fp, err := os.OpenFile(h.localPath, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				h.mu.Unlock()
				return -fuse.EIO
			}
			h.file = fp
		}
		if err := h.file.Truncate(size); err != nil {
			h.mu.Unlock()
			return -fuse.EIO
		}
		h.size = size
		h.materialized = true
		h.dirty = true
		h.modTime = time.Now()
		h.mu.Unlock()
		return 0
	}

	if vfs.IsOSProbePath(p) {
		f.updateProbeMeta(vfs.CleanPath(p), size, time.Now())
		return 0
	}
	st := f.staging()
	if st == nil {
		return -fuse.EIO
	}
	clean := vfs.CleanPath(p)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	node, err := f.vfs.Resolve(ctx, clean)
	if err != nil {
		if errors.Is(err, vfs.ErrNotFound) {
			return -fuse.ENOENT
		}
		return -fuse.EIO
	}
	if node.Entry.IsDir {
		return -fuse.EISDIR
	}
	if size == 0 {
		remoteID := node.Entry.ID
		if strings.HasPrefix(remoteID, "staged:") {
			remoteID = ""
		}
		se, err := st.CreateOrReplace(node.ParentCID, node.Entry.Name, remoteID, true)
		if err != nil {
			if errors.Is(err, vfs.ErrStagingFull) {
				return -fuse.ENOSPC
			}
			return -fuse.EIO
		}
		closed, needUpload := st.CloseWriter(se.ID)
		if needUpload && f.uploads != nil {
			f.uploads.EnqueueStaged(closed, true)
		}
		return 0
	}
	if se, ok := st.Lookup(node.ParentCID, node.Entry.Name); ok && !se.Deleted && se.Materialized {
		updated, err := st.RecordTruncate(se.ID, size)
		if err != nil {
			return -fuse.EIO
		}
		if f.uploads != nil && updated.OpenWriters == 0 {
			f.uploads.EnqueueStaged(updated, true)
		}
		return 0
	}
	se, err := st.BeginLazyCopy(node.ParentCID, node.Entry.Name, node.Entry)
	if err != nil {
		return -fuse.EIO
	}
	tmpH := &openHandle{
		isWrite:      true,
		stagedID:     se.ID,
		localPath:    se.LocalPath,
		entry:        node.Entry,
		parentCID:    node.ParentCID,
		fileName:     node.Entry.Name,
		size:         node.Entry.Size,
		materialized: se.Materialized,
	}
	err = f.ensureMaterialized(tmpH)
	tmpH.mu.Lock()
	if tmpH.file != nil {
		_ = tmpH.file.Close()
		tmpH.file = nil
	}
	tmpH.mu.Unlock()
	if err != nil {
		st.CloseWriter(se.ID)
		return -fuse.EIO
	}
	if _, err := st.RecordTruncate(se.ID, size); err != nil {
		st.CloseWriter(se.ID)
		return -fuse.EIO
	}
	closed, needUpload := st.CloseWriter(se.ID)
	if needUpload && f.uploads != nil {
		f.uploads.EnqueueStaged(closed, true)
	}
	return 0
}

func (f *fuseFS) Flush(_ string, _ uint64) int {
	// Flush 在每次 close() 都会被调用；不要在这里强行 fsync 本地暂存文件，
	// 否则 macOS Finder 批量复制上千小文件时会触发数千次 APFS 同步刷盘导致卡死。
	// 显式落盘由 Fsync 负责，数据关闭后立即可被同机上传器读取。
	return 0
}

func (f *fuseFS) Fsync(_ string, _ bool, fh uint64) int {
	h, ok := f.getHandle(fh)
	if !ok {
		return 0
	}
	h.mu.Lock()
	fp := h.file
	isWrite := h.isWrite
	h.mu.Unlock()
	if fp != nil && isWrite {
		_ = fp.Sync()
	}
	return 0
}

func (f *fuseFS) Utimens(p string, tmsp []fuse.Timespec) int {
	if f.vfs.ReadOnly() {
		return -fuse.EROFS
	}
	if vfs.IsOSProbePath(p) {
		if len(tmsp) >= 2 && tmsp[1].Sec >= 0 {
			f.updateProbeMeta(vfs.CleanPath(p), -1, tmsp[1].Time())
		}
		return 0
	}
	if len(tmsp) >= 2 && tmsp[1].Sec >= 0 {
		mod := tmsp[1].Time()
		if st := f.staging(); st != nil {
			clean := vfs.CleanPath(p)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if parent, err := f.vfs.Resolve(ctx, path.Dir(clean)); err == nil && parent.Entry.IsDir {
				st.SetModTime(parent.Entry.ID, path.Base(clean), mod)
			}
		}
	}
	return 0
}

func (f *fuseFS) Chmod(_ string, _ uint32) int {
	if f.vfs.ReadOnly() {
		return -fuse.EROFS
	}
	return 0
}

func (f *fuseFS) Chown(_ string, _ uint32, _ uint32) int {
	if f.vfs.ReadOnly() {
		return -fuse.EROFS
	}
	return 0
}

func (f *fuseFS) Release(_ string, fh uint64) int {
	f.mu.Lock()
	h, ok := f.handles[fh]
	delete(f.handles, fh)
	f.mu.Unlock()
	if !ok {
		return 0
	}
	h.mu.Lock()
	fp := h.file
	h.file = nil
	isWrite := h.isWrite
	isProbe := h.isProbeSink
	probePath := h.probePath
	stagedID := h.stagedID
	rel := h.readerRel
	h.readerRel = nil
	h.mu.Unlock()
	if isProbe {
		f.releaseProbeHandle(probePath)
		return 0
	}
	if fp != nil {
		_ = fp.Close()
	}
	if isWrite {
		if st := f.staging(); st != nil && stagedID != "" {
			closed, needUpload := st.CloseWriter(stagedID)
			if needUpload && f.uploads != nil {
				f.uploads.EnqueueStaged(closed, true)
			}
		}
	} else if rel != nil {
		rel()
	}
	return 0
}

func (f *fuseFS) Read(_ string, buff []byte, ofst int64, fh uint64) int {
	h, ok := f.getHandle(fh)
	if !ok {
		return -fuse.EBADF
	}
	if h.isProbeSink {
		return 0
	}
	h.mu.Lock()
	mat := h.materialized
	fp := h.file
	stagedID := h.stagedID
	size := h.size
	entry := h.entry
	localPath := h.localPath
	h.mu.Unlock()

	if mat {
		if st := f.staging(); st != nil && stagedID != "" {
			if cur, exists := st.GetByID(stagedID); exists && !cur.Deleted && cur.Materialized {
				size = cur.Size
				if cur.LocalPath != localPath {
					// 若该文件在并发截断/覆写中切换了版本路径，从最新路径读取。
					n, err := st.ReadAt(stagedID, buff, ofst)
					if err != nil && !errors.Is(err, io.EOF) && n == 0 {
						return -fuse.EIO
					}
					return n
				}
			}
		}
		if ofst >= size {
			return 0
		}
		if fp != nil {
			h.mu.Lock()
			var n int
			var err error
			if h.file != nil {
				n, err = h.file.ReadAt(buff, ofst)
			} else {
				err = io.EOF
			}
			h.mu.Unlock()
			if err != nil && !errors.Is(err, io.EOF) && n == 0 {
				return -fuse.EIO
			}
			return n
		}
		if st := f.staging(); st != nil && stagedID != "" {
			n, err := st.ReadAt(stagedID, buff, ofst)
			if err == nil {
				return n
			}
		}
	}

	if ofst >= entry.Size {
		return 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	n, err := f.vfs.ReadAt(ctx, entry, buff, ofst)
	if err != nil && n == 0 {
		return -fuse.EIO
	}
	return n
}

func (f *fuseFS) Mkdir(p string, _ uint32) int {
	if f.vfs.ReadOnly() {
		return -fuse.EROFS
	}
	if vfs.IsOSProbePath(p) {
		return -fuse.EACCES
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := f.vfs.Mkdir(ctx, p); err != nil {
		return -fuse.EIO
	}
	return 0
}

func (f *fuseFS) Rename(oldpath, newpath string) int {
	if f.vfs.ReadOnly() {
		return -fuse.EROFS
	}
	oldClean := vfs.CleanPath(oldpath)
	newClean := vfs.CleanPath(newpath)
	oldProbe := vfs.IsOSProbePath(oldClean)
	newProbe := vfs.IsOSProbePath(newClean)
	if oldProbe && newProbe {
		f.mu.Lock()
		if m, ok := f.probeFiles[oldClean]; ok {
			delete(f.probeFiles, oldClean)
			m.expiresAt = time.Now().Add(probeMetaTTL)
			f.probeFiles[newClean] = m
		}
		f.mu.Unlock()
		return 0
	}
	if oldProbe {
		return -fuse.ENOENT
	}
	if newProbe {
		return -fuse.EACCES
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if st := f.staging(); st != nil {
		oldParent, oldErr := f.vfs.Resolve(ctx, path.Dir(oldClean))
		newParent, newErr := f.vfs.Resolve(ctx, path.Dir(newClean))
		if oldErr == nil && newErr == nil && oldParent.Entry.IsDir && newParent.Entry.IsDir {
			oldName := path.Base(oldClean)
			newName := path.Base(newClean)
			if se, ok := st.Lookup(oldParent.Entry.ID, oldName); ok && !se.Deleted && se.Materialized {
				if se.State == vfs.StagedClean && se.RemoteID != "" && !strings.HasPrefix(se.RemoteID, "staged:") {
					if err := f.vfs.RenameOrMove(ctx, oldClean, newClean); err != nil {
						return -fuse.EIO
					}
					renamed, _, _ := st.Rename(oldParent.Entry.ID, oldName, newParent.Entry.ID, newName, se.RemoteID)
					st.MarkClean(renamed.ID, renamed.Generation, se.RemoteID, se.RemotePick)
					return 0
				}
				var dstRemoteID string
				if e, found, lErr := f.vfs.API().LookupEntry(ctx, newParent.Entry.ID, newName); lErr == nil && found && !e.IsDir {
					dstRemoteID = e.ID
				}
				oldRemoteID := se.RemoteID
				oldTaskID := se.UploadTaskID
				renamed, replacedTaskID, renOK := st.Rename(oldParent.Entry.ID, oldName, newParent.Entry.ID, newName, dstRemoteID)
				if renOK {
					if oldRemoteID != "" && !strings.HasPrefix(oldRemoteID, "staged:") && oldRemoteID != dstRemoteID {
						_ = f.vfs.API().Delete(ctx, oldParent.Entry.ID, oldRemoteID)
					}
					if f.uploads != nil {
						f.uploads.CancelByStagedID(renamed.ID)
						if oldTaskID != "" {
							_ = f.uploads.Cancel(oldTaskID)
						}
						if replacedTaskID != "" {
							_ = f.uploads.Cancel(replacedTaskID)
						}
						if renamed.OpenWriters == 0 && renamed.State == vfs.StagedDirty {
							f.uploads.EnqueueStaged(renamed, true)
						}
					}
					return 0
				}
			}
			if dstSE, dstOK := st.Remove(newParent.Entry.ID, newName); dstOK && f.uploads != nil {
				f.uploads.CancelByStagedID(dstSE.ID)
			}
		}
	}

	if err := f.vfs.RenameOrMove(ctx, oldClean, newClean); err != nil {
		return -fuse.EIO
	}
	return 0
}

func (f *fuseFS) Unlink(p string) int {
	if f.vfs.ReadOnly() {
		return -fuse.EROFS
	}
	if vfs.IsOSProbePath(p) {
		clean := vfs.CleanPath(p)
		f.mu.Lock()
		delete(f.probeFiles, clean)
		f.mu.Unlock()
		return 0
	}
	clean := vfs.CleanPath(p)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var isStagedOnly bool
	if st := f.staging(); st != nil {
		if parent, err := f.vfs.Resolve(ctx, path.Dir(clean)); err == nil && parent.Entry.IsDir {
			name := path.Base(clean)
			if se, ok := st.Remove(parent.Entry.ID, name); ok {
				if f.uploads != nil {
					f.uploads.CancelByStagedID(se.ID)
				}
				if se.RemoteID == "" || strings.HasPrefix(se.RemoteID, "staged:") {
					if _, remoteExists, lErr := f.vfs.API().LookupEntry(ctx, parent.Entry.ID, name); lErr == nil && !remoteExists {
						isStagedOnly = true
					}
				}
			}
		}
	}
	if isStagedOnly {
		return 0
	}
	if err := f.vfs.Delete(ctx, clean); err != nil {
		if errors.Is(err, vfs.ErrNotFound) {
			return -fuse.ENOENT
		}
		return -fuse.EIO
	}
	return 0
}

func (f *fuseFS) Rmdir(p string) int {
	if f.vfs.ReadOnly() {
		return -fuse.EROFS
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	target, err := f.vfs.Resolve(ctx, p)
	if err != nil {
		if errors.Is(err, vfs.ErrNotFound) {
			return -fuse.ENOENT
		}
		return -fuse.EIO
	}
	if !target.Entry.IsDir {
		return -fuse.ENOTDIR
	}
	children, err := f.vfs.ListNode(ctx, target)
	if err != nil {
		return -fuse.EIO
	}
	if len(children) > 0 {
		return -fuse.ENOTEMPTY
	}
	if st := f.staging(); st != nil {
		for _, child := range st.RemoveByParentCID(target.Entry.ID) {
			if f.uploads != nil {
				f.uploads.CancelByStagedID(child.ID)
			}
		}
	}
	if err := f.vfs.Delete(ctx, p); err != nil {
		if errors.Is(err, vfs.ErrNotFound) {
			return -fuse.ENOENT
		}
		return -fuse.EIO
	}
	return 0
}

func (f *fuseFS) Readdir(p string, fill func(name string, stat *fuse.Stat_t, ofst int64) bool, _ int64, _ uint64) int {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	entries, err := f.vfs.List(ctx, p)
	if err != nil {
		if errors.Is(err, vfs.ErrNotFound) {
			return -fuse.ENOENT
		}
		return -fuse.EIO
	}
	if !fill(".", nil, 0) || !fill("..", nil, 0) {
		return 0
	}
	for _, entry := range entries {
		var st fuse.Stat_t
		f.fillStat(&st, entry)
		if !fill(entry.Name, &st, 0) {
			break
		}
	}
	return 0
}

func (f *fuseFS) Statfs(_ string, stat *fuse.Statfs_t) int {
	const blockSize = 4096
	stat.Bsize = blockSize
	stat.Frsize = blockSize
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sp, err := f.vfs.API().Space(ctx)
	if err == nil && sp.Total > 0 {
		stat.Blocks = uint64(sp.Total / blockSize)
		stat.Bfree = uint64(sp.Remain / blockSize)
		stat.Bavail = stat.Bfree
	}
	return 0
}

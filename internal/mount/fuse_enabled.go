//go:build cgo || windows

package mount

import (
	"context"
	"errors"
	"fmt"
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

// MountSpec 按规格挂载一个本地盘符/目录，支持多挂载点与独立只读锁。
func (m *Manager) MountSpec(spec Spec) error {
	spec.MountPoint = NormalizeMountPoint(spec.MountPoint)
	if spec.MountPoint == "" {
		return errors.New("请先填写挂载路径（macOS 如 ~/115，Windows 如 X:）")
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
	// 在触碰 cgofuse 前必须先确认驱动已安装，防止 cgofuse 首次初始化失败或缓存空句柄。
	drv := DetectDriver()
	if !drv.Installed {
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

	if runtime.GOOS != "windows" {
		if err := os.MkdirAll(spec.MountPoint, 0o755); err != nil {
			clearMounting()
			m.recordErr(spec.ID, err.Error())
			return err
		}
	}

	view := m.fs.CloneForMount(spec.RootCID, spec.ReadOnly)
	ffs := newFuseFS(view, m.uploads)
	host := fuse.NewFileSystemHost(ffs)
	host.SetCapReaddirPlus(true)

	opts := []string{"-o", "volname=" + spec.Name}
	if spec.ReadOnly {
		opts = append(opts, "-o", "ro")
	}
	// 可读写挂载缩短内核元数据缓存至 1s，避免资源管理器/剪辑软件看到旧大小或假 ENOENT。
	attrTimeout := "60"
	entryTimeout := "60"
	negTimeout := "15"
	winTimeout := "60000"
	if !spec.ReadOnly {
		attrTimeout = "1"
		entryTimeout = "1"
		negTimeout = "1"
		winTimeout = "1000"
	}
	switch runtime.GOOS {
	case "darwin":
		if drv.Name == "FUSE-T" {
			opts = append(opts,
				"-o", "attr_timeout="+attrTimeout,
				"-o", "entry_timeout="+entryTimeout,
				"-o", "negative_timeout="+negTimeout,
			)
		} else {
			opts = append(opts,
				"-o", "local",
				"-o", "noappledouble",
				"-o", "noapplexattr",
				"-o", "attr_timeout="+attrTimeout,
				"-o", "entry_timeout="+entryTimeout,
				"-o", "negative_timeout="+negTimeout,
			)
		}
	case "windows":
		opts = append(opts,
			"-o", "FileInfoTimeout="+winTimeout,
			"-o", "DirInfoTimeout="+winTimeout,
			"-o", "VolumeInfoTimeout="+winTimeout,
			"-o", "ThreadCount=16",
		)
	case "linux":
		opts = append(opts,
			"-o", "default_permissions",
			"-o", "kernel_cache",
			"-o", "attr_timeout="+attrTimeout,
			"-o", "entry_timeout="+entryTimeout,
			"-o", "negative_timeout="+negTimeout,
			"-o", "max_readahead=16777216",
		)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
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

	select {
	case <-done:
		m.mu.Lock()
		errMsg := rec.lastErr
		m.mu.Unlock()
		// Windows 上若 WinFsp 被安全软件/企业防泄密拦截无法启动，自动无缝回退到系统内置免驱动 WebDAV 盘符映射。
		if runtime.GOOS == "windows" {
			if fb, fbErr := tryMountWebDAVFallback(m, spec); fbErr == nil {
				log.Printf("[mount] WinFsp 启动受阻，已自动切换 Windows 免驱动 WebDAV 挂载 %s", spec.MountPoint)
				m.mu.Lock()
				if cur, ok := m.records[spec.ID]; ok && cur == rec {
					rec.mounting = false
					rec.mounted = true
					rec.backend = "webdav-win"
					rec.lastErr = ""
					rec.active = fb
					m.lastErr = ""
					m.mu.Unlock()
					return nil
				}
				m.mu.Unlock()
				_ = fb.Unmount()
				return errors.New("挂载状态已变更，已自动取消回退挂载")
			} else {
				log.Printf("[mount] Windows 免驱动 WebDAV 回退也失败 (%s): %v", spec.MountPoint, fbErr)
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
	case <-time.After(400 * time.Millisecond):
	}

	m.mu.Lock()
	select {
	case <-done:
		errMsg := rec.lastErr
		if cur, ok := m.records[spec.ID]; ok && cur == rec {
			cur.mounting = false
		}
		m.mu.Unlock()
		if errMsg == "" {
			errMsg = "挂载立即退出，请确认挂载点未被占用且已安装对应驱动"
		}
		return errors.New(errMsg)
	default:
	}
	if cur, ok := m.records[spec.ID]; ok && cur == rec {
		rec.mounting = false
		rec.mounted = true
		rec.backend = "fuse"
		rec.active = &cgofuseActive{host: host, done: done}
	}
	m.mu.Unlock()
	return nil
}

func mountExitHint(drv DriverInfo, mountPoint string) string {
	if !drv.Installed {
		return "未检测到本地挂载驱动：" + drv.Hint
	}
	switch runtime.GOOS {
	case "windows":
		return fmt.Sprintf("挂载 %s 失败（%s 已安装但驱动启动被拒绝或盘符不可用；请检查安全软件/火绒是否拦截了 WinFsp 驱动，或重启电脑后再试）", mountPoint, drv.Name)
	case "darwin":
		return fmt.Sprintf("挂载 %s 失败（%s 已安装但挂载立即退出；请确认目标目录存在且可写、或换用 ~/115 并检查“隐私与安全性 -> 文件与文件夹”权限）", mountPoint, drv.Name)
	default:
		return fmt.Sprintf("挂载 %s 失败（%s 进程退出，请确认目录为空且具备 /dev/fuse 访问权限）", mountPoint, drv.Name)
	}
}

// UnmountID 卸载指定 ID 的挂载点。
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
	m.mu.Lock()
	if cur, exists := m.records[id]; exists && cur.active == active {
		cur.mounted = false
		cur.active = nil
		cur.backend = ""
	}
	m.mu.Unlock()
	return err
}

// UnmountAll 卸载全部活跃挂载点。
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
	var firstErr error
	for _, t := range targets {
		if err := t.active.Unmount(); err != nil && firstErr == nil {
			firstErr = err
		}
		m.mu.Lock()
		if cur, exists := m.records[t.id]; exists && cur.active == t.active {
			cur.mounted = false
			cur.active = nil
			cur.backend = ""
		}
		m.mu.Unlock()
	}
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
	host *fuse.FileSystemHost
	done chan struct{}
}

func (c *cgofuseActive) Unmount() error {
	if !c.host.Unmount() {
		return errors.New("卸载失败，请确认没有程序正在占用挂载目录")
	}
	select {
	case <-c.done:
	case <-time.After(5 * time.Second):
	}
	return nil
}

type openHandle struct {
	mu           sync.Mutex
	isWrite      bool
	stagedID     string
	localPath    string
	file         *os.File
	entry        provider.Entry // 远端/初始元信息
	parentCID    string
	fileName     string
	size         int64
	modTime      time.Time
	materialized bool
	dirty        bool
}

type fuseFS struct {
	fuse.FileSystemBase
	vfs      *vfs.FS
	uploads  *upload.Queue
	mu       sync.Mutex
	nextFH   uint64
	handles  map[uint64]*openHandle
	matLocks map[string]*sync.Mutex
	uid      uint32
	gid      uint32
}

func newFuseFS(v *vfs.FS, uploads *upload.Queue) *fuseFS {
	return &fuseFS{
		vfs:      v,
		uploads:  uploads,
		nextFH:   1,
		handles:  make(map[uint64]*openHandle),
		matLocks: make(map[string]*sync.Mutex),
		uid:      uint32(os.Getuid()),
		gid:      uint32(os.Getgid()),
	}
}

func (f *fuseFS) matLock(stagedID string) *sync.Mutex {
	f.mu.Lock()
	defer f.mu.Unlock()
	lk, ok := f.matLocks[stagedID]
	if !ok {
		lk = &sync.Mutex{}
		f.matLocks[stagedID] = lk
	}
	return lk
}

func (f *fuseFS) staging() *vfs.StagingStore {
	return f.vfs.Staging()
}

func (f *fuseFS) fillStat(stat *fuse.Stat_t, entry provider.Entry) {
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

func (f *fuseFS) allocHandle(h *openHandle) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	fh := f.nextFH
	f.nextFH++
	f.handles[fh] = h
	return fh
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
		lk := f.matLock(stagedID)
		lk.Lock()
		defer lk.Unlock()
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
	// 仅在真正修改远端已有文件时流式拉取内容到本地暂存盘（Lazy CoW）。
	if h.entry.PickCode != "" && h.entry.Size > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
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
					return wErr
				}
				off += int64(n)
			}
			if err != nil && !errors.Is(err, io.EOF) {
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
		h.mu.Unlock()
		f.fillStat(stat, stEntry)
		return 0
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
	if wantWrite {
		if f.vfs.ReadOnly() {
			return -fuse.EROFS, ^uint64(0)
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
		// 如果已在暂存视图且物化，直接复用本地文件，避免丢内容。
		if se, ok := st.Lookup(node.ParentCID, node.Entry.Name); ok && !se.Deleted && se.Materialized {
			se, err = st.CreateOrReplace(node.ParentCID, node.Entry.Name, se.RemoteID, false)
			if err != nil {
				return -fuse.EIO, ^uint64(0)
			}
			fp, err := os.OpenFile(se.LocalPath, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				st.CloseWriter(se.ID)
				return -fuse.EIO, ^uint64(0)
			}
			return 0, f.allocHandle(&openHandle{
				isWrite:      true,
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
		// 远端已有文件以 O_RDWR/O_WRONLY 打开（未 O_TRUNC）：使用 Lazy CoW，未真实写入前不拉取远端。
		se, err := st.BeginLazyCopy(node.ParentCID, node.Entry.Name, node.Entry)
		if err != nil {
			return -fuse.EIO, ^uint64(0)
		}
		return 0, f.allocHandle(&openHandle{
			isWrite:      true,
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
			if pinned, ok := st.OpenReader(se.ID); ok {
				h.stagedID = pinned.ID
				h.localPath = pinned.LocalPath
				h.size = pinned.Size
				h.modTime = pinned.ModTime
				h.materialized = true
			}
		}
	}
	return 0, f.allocHandle(h)
}

func (f *fuseFS) Create(p string, _ int, _ uint32) (int, uint64) {
	if f.vfs.ReadOnly() || f.uploads == nil {
		return -fuse.EROFS, ^uint64(0)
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
		if existing.Entry.IsDir {
			return -fuse.EISDIR, ^uint64(0)
		}
		if !strings.HasPrefix(existing.Entry.ID, "staged:") {
			remoteID = existing.Entry.ID
		}
	}
	se, err := st.CreateOrReplace(parent.Entry.ID, fileName, remoteID, true)
	if err != nil {
		return -fuse.EIO, ^uint64(0)
	}
	fp, err := os.OpenFile(se.LocalPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		st.CloseWriter(se.ID)
		return -fuse.EIO, ^uint64(0)
	}
	return 0, f.allocHandle(&openHandle{
		isWrite:      true,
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
	if err := f.ensureMaterialized(h); err != nil {
		return -fuse.EIO
	}
	h.mu.Lock()
	n, err := h.file.WriteAt(buff, ofst)
	if err != nil {
		h.mu.Unlock()
		return -fuse.EIO
	}
	if end := ofst + int64(n); end > h.size {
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
	if h, ok := f.getHandle(fh); ok && h.isWrite {
		if size == 0 {
			h.mu.Lock()
			if h.file == nil {
				fp, err := os.OpenFile(h.localPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
				if err != nil {
					h.mu.Unlock()
					return -fuse.EIO
				}
				h.file = fp
			} else if err := h.file.Truncate(0); err != nil {
				h.mu.Unlock()
				return -fuse.EIO
			}
			h.size = 0
			h.materialized = true
			h.dirty = true
			h.modTime = time.Now()
			stagedID := h.stagedID
			h.mu.Unlock()
			if st := f.staging(); st != nil && stagedID != "" {
				_, _ = st.RecordTruncate(stagedID, 0)
			}
			return 0
		}
		if err := f.ensureMaterialized(h); err != nil {
			return -fuse.EIO
		}
		h.mu.Lock()
		if err := h.file.Truncate(size); err != nil {
			h.mu.Unlock()
			return -fuse.EIO
		}
		h.size = size
		h.dirty = true
		h.modTime = time.Now()
		stagedID := h.stagedID
		h.mu.Unlock()
		if st := f.staging(); st != nil && stagedID != "" {
			_, _ = st.RecordTruncate(stagedID, size)
		}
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
	// 非零路径截断远端未缓存文件：先拉取到本地再截断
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
	if tmpH.file != nil {
		_ = tmpH.file.Close()
		tmpH.file = nil
	}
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

func (f *fuseFS) Flush(_ string, fh uint64) int {
	h, ok := f.getHandle(fh)
	if !ok {
		return 0
	}
	h.mu.Lock()
	fp := h.file
	h.mu.Unlock()
	if fp != nil {
		_ = fp.Sync()
	}
	return 0
}

func (f *fuseFS) Fsync(_ string, _ bool, fh uint64) int {
	return f.Flush("", fh)
}

func (f *fuseFS) Utimens(p string, tmsp []fuse.Timespec) int {
	if f.vfs.ReadOnly() {
		return -fuse.EROFS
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
	stagedID := h.stagedID
	h.mu.Unlock()
	if fp != nil {
		_ = fp.Close()
	}
	if st := f.staging(); st != nil && stagedID != "" {
		if isWrite {
			closed, needUpload := st.CloseWriter(stagedID)
			if needUpload && f.uploads != nil {
				f.uploads.EnqueueStaged(closed, true)
			}
		} else {
			st.CloseReader(stagedID)
		}
	}
	return 0
}

func (f *fuseFS) Read(_ string, buff []byte, ofst int64, fh uint64) int {
	h, ok := f.getHandle(fh)
	if !ok {
		return -fuse.EBADF
	}
	h.mu.Lock()
	mat := h.materialized
	fp := h.file
	localPath := h.localPath
	stagedID := h.stagedID
	size := h.size
	entry := h.entry
	h.mu.Unlock()

	if mat {
		if ofst >= size {
			return 0
		}
		if fp != nil {
			n, err := fp.ReadAt(buff, ofst)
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
		if localPath != "" {
			if rf, err := os.Open(localPath); err == nil {
				n, rErr := rf.ReadAt(buff, ofst)
				_ = rf.Close()
				if rErr == nil || errors.Is(rErr, io.EOF) {
					return n
				}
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
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if st := f.staging(); st != nil {
		oldParent, oldErr := f.vfs.Resolve(ctx, path.Dir(oldClean))
		newParent, newErr := f.vfs.Resolve(ctx, path.Dir(newClean))
		if oldErr == nil && newErr == nil && oldParent.Entry.IsDir && newParent.Entry.IsDir {
			oldName := path.Base(oldClean)
			newName := path.Base(newClean)
			if se, ok := st.Lookup(oldParent.Entry.ID, oldName); ok && !se.Deleted && se.Materialized {
				// 已同步到远端的 clean 文件重命名：直接走远端 RenameOrMove 避免留下旧名重复文件。
				if se.State == vfs.StagedClean && se.RemoteID != "" && !strings.HasPrefix(se.RemoteID, "staged:") {
					if err := f.vfs.RenameOrMove(ctx, oldClean, newClean); err != nil {
						return -fuse.EIO
					}
					renamed, _, _ := st.Rename(oldParent.Entry.ID, oldName, newParent.Entry.ID, newName, se.RemoteID)
					st.MarkClean(renamed.ID, renamed.Generation, se.RemoteID, se.RemotePick)
					return 0
				}
				// 原子保存 .tmp -> 正式名：零拷贝改键名并保留目标远端 ID，合并防抖上传不污染 115 远端。
				var dstRemoteID string
				if entries, err := f.vfs.API().ListDir(ctx, newParent.Entry.ID); err == nil {
					for _, e := range entries {
						if !e.IsDir && e.Name == newName {
							dstRemoteID = e.ID
							break
						}
					}
				}
				oldTaskID := se.UploadTaskID
				renamed, replacedTaskID, renOK := st.Rename(oldParent.Entry.ID, oldName, newParent.Entry.ID, newName, dstRemoteID)
				if renOK {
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
			// 源为纯远端文件，若目标恰好有本地暂存条目，先取消并移除避免被旧上传反覆盖。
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
					// 若无法确认远端不存在同名文件，仍向远端检查一次避免误删复活。
					remoteExists := false
					if entries, lErr := f.vfs.API().ListDir(ctx, parent.Entry.ID); lErr == nil {
						for _, e := range entries {
							if !e.IsDir && e.Name == name {
								remoteExists = true
								break
							}
						}
					}
					if !remoteExists {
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

//go:build cgo || windows

package mount

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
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
	if spec.MountPoint == "" {
		return errors.New("请先填写挂载路径（macOS 如 /Volumes/115，Windows 如 X:）")
	}
	if spec.ID == "" {
		spec.ID = "default"
	}
	if spec.Name == "" {
		spec.Name = "115"
	}
	if spec.RootCID == "" {
		spec.RootCID = "0"
	}

	m.mu.Lock()
	if rec, ok := m.records[spec.ID]; ok && rec.mounted {
		m.mu.Unlock()
		return fmt.Errorf("挂载点 %s 已挂载在 %s", spec.ID, rec.spec.MountPoint)
	}
	rec := &mountRecord{spec: spec}
	m.records[spec.ID] = rec
	m.lastErr = ""
	m.mu.Unlock()

	if runtime.GOOS != "windows" {
		if err := os.MkdirAll(spec.MountPoint, 0o755); err != nil {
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
	switch runtime.GOOS {
	case "darwin":
		opts = append(opts,
			"-o", "local",
			"-o", "noappledouble",
			"-o", "noapplexattr",
			"-o", "attr_timeout=60",
			"-o", "entry_timeout=60",
			"-o", "negative_timeout=15",
		)
	case "windows":
		opts = append(opts,
			"-o", "FileInfoTimeout=60000",
			"-o", "DirInfoTimeout=60000",
			"-o", "VolumeInfoTimeout=60000",
			"-o", "ThreadCount=16",
		)
	case "linux":
		opts = append(opts,
			"-o", "default_permissions",
			"-o", "kernel_cache",
			"-o", "attr_timeout=60",
			"-o", "entry_timeout=60",
			"-o", "negative_timeout=15",
			"-o", "max_readahead=16777216",
		)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		ok := host.Mount(spec.MountPoint, opts)
		m.mu.Lock()
		defer m.mu.Unlock()
		if r, exists := m.records[spec.ID]; exists {
			if !ok {
				r.lastErr = "挂载进程退出，请确认已安装 " + DriverHint()
				m.lastErr = r.lastErr
			}
			r.mounted = false
			r.active = nil
		}
	}()

	select {
	case <-done:
		m.mu.Lock()
		errMsg := m.records[spec.ID].lastErr
		m.mu.Unlock()
		if errMsg == "" {
			errMsg = "挂载立即退出，请确认挂载点未被占用且已安装对应驱动"
		}
		return errors.New(errMsg)
	case <-time.After(400 * time.Millisecond):
	}

	m.mu.Lock()
	rec.mounted = true
	rec.active = &cgofuseActive{host: host, done: done}
	m.mu.Unlock()
	return nil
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
	return active.Unmount()
}

// UnmountAll 卸载全部活跃挂载点。
func (m *Manager) UnmountAll() error {
	m.mu.Lock()
	var actives []activeMount
	for _, r := range m.records {
		if r.mounted && r.active != nil {
			actives = append(actives, r.active)
		}
	}
	m.mu.Unlock()
	var firstErr error
	for _, a := range actives {
		if err := a.Unmount(); err != nil && firstErr == nil {
			firstErr = err
		}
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
	entry     provider.Entry
	writeFile *os.File
	tempPath  string
	parentCID string
	fileName  string
	size      int64
}

type fuseFS struct {
	fuse.FileSystemBase
	vfs     *vfs.FS
	uploads *upload.Queue
	mu      sync.Mutex
	nextFH  uint64
	handles map[uint64]*openHandle
	uid     uint32
	gid     uint32
}

func newFuseFS(v *vfs.FS, uploads *upload.Queue) *fuseFS {
	return &fuseFS{
		vfs:     v,
		uploads: uploads,
		nextFH:  1,
		handles: make(map[uint64]*openHandle),
		uid:     uint32(os.Getuid()),
		gid:     uint32(os.Getgid()),
	}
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

func (f *fuseFS) Getattr(p string, stat *fuse.Stat_t, fh uint64) int {
	if fh != ^uint64(0) {
		f.mu.Lock()
		h, ok := f.handles[fh]
		f.mu.Unlock()
		if ok {
			if h.writeFile != nil {
				st := provider.Entry{Name: h.fileName, Size: h.size, ModTime: time.Now()}
				f.fillStat(stat, st)
				return 0
			}
			f.fillStat(stat, h.entry)
			return 0
		}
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
	if flags&(fuse.O_WRONLY|fuse.O_RDWR|fuse.O_CREAT|fuse.O_TRUNC|fuse.O_APPEND) != 0 {
		if f.vfs.ReadOnly() {
			return -fuse.EROFS, ^uint64(0)
		}
		return f.Create(p, flags, 0o644)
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
	f.mu.Lock()
	fh := f.nextFH
	f.nextFH++
	f.handles[fh] = &openHandle{entry: node.Entry}
	f.mu.Unlock()
	return 0, fh
}

func (f *fuseFS) Create(p string, _ int, _ uint32) (int, uint64) {
	if f.vfs.ReadOnly() || f.uploads == nil {
		return -fuse.EROFS, ^uint64(0)
	}
	clean := vfs.CleanPath(p)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	parent, err := f.vfs.Resolve(ctx, path.Dir(clean))
	if err != nil || !parent.Entry.IsDir {
		return -fuse.ENOENT, ^uint64(0)
	}
	tmpDir := filepath.Join(os.TempDir(), "115-mount-staging")
	_ = os.MkdirAll(tmpDir, 0o700)
	tmpFile, err := os.CreateTemp(tmpDir, "upload-*")
	if err != nil {
		return -fuse.EIO, ^uint64(0)
	}
	f.mu.Lock()
	fh := f.nextFH
	f.nextFH++
	f.handles[fh] = &openHandle{
		writeFile: tmpFile,
		tempPath:  tmpFile.Name(),
		parentCID: parent.Entry.ID,
		fileName:  path.Base(clean),
	}
	f.mu.Unlock()
	return 0, fh
}

func (f *fuseFS) Write(_ string, buff []byte, ofst int64, fh uint64) int {
	f.mu.Lock()
	h, ok := f.handles[fh]
	f.mu.Unlock()
	if !ok || h.writeFile == nil {
		return -fuse.EBADF
	}
	n, err := h.writeFile.WriteAt(buff, ofst)
	if err != nil {
		return -fuse.EIO
	}
	if end := ofst + int64(n); end > h.size {
		h.size = end
	}
	return n
}

func (f *fuseFS) Release(_ string, fh uint64) int {
	f.mu.Lock()
	h, ok := f.handles[fh]
	delete(f.handles, fh)
	f.mu.Unlock()
	if ok && h.writeFile != nil {
		_ = h.writeFile.Close()
		if f.uploads != nil && h.size > 0 {
			f.uploads.Enqueue(h.parentCID, h.fileName, h.tempPath, h.size)
		} else {
			_ = os.Remove(h.tempPath)
		}
	}
	return 0
}

func (f *fuseFS) Read(_ string, buff []byte, ofst int64, fh uint64) int {
	f.mu.Lock()
	h, ok := f.handles[fh]
	f.mu.Unlock()
	if !ok {
		return -fuse.EBADF
	}
	if h.writeFile != nil {
		n, _ := h.writeFile.ReadAt(buff, ofst)
		return n
	}
	if ofst >= h.entry.Size {
		return 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	n, err := f.vfs.ReadAt(ctx, h.entry, buff, ofst)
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
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := f.vfs.RenameOrMove(ctx, oldpath, newpath); err != nil {
		return -fuse.EIO
	}
	return 0
}

func (f *fuseFS) Unlink(p string) int {
	if f.vfs.ReadOnly() {
		return -fuse.EROFS
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := f.vfs.Delete(ctx, p); err != nil {
		return -fuse.EIO
	}
	return 0
}

func (f *fuseFS) Rmdir(p string) int {
	return f.Unlink(p)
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

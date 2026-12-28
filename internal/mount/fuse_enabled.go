//go:build cgo || windows

package mount

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/winfsp/cgofuse/fuse"

	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/vfs"
)

func fuseSupported() bool {
	return true
}

// Mount 将 115 虚拟文件系统挂载到本地路径（macOS/Linux 目录，Windows 盘符如 X:）。
func (m *Manager) Mount(mountPoint string) error {
	if mountPoint == "" {
		return errors.New("请先填写挂载路径（macOS 如 /Volumes/115，Windows 如 X:）")
	}
	m.mu.Lock()
	if m.mounted {
		m.mu.Unlock()
		return fmt.Errorf("已挂载在 %s，请先卸载", m.mountPoint)
	}
	m.lastErr = ""
	m.mu.Unlock()

	if runtime.GOOS != "windows" {
		if err := os.MkdirAll(mountPoint, 0o755); err != nil {
			m.setErr(err.Error())
			return err
		}
	}

	rofs := newFuseFS(m.fs)
	host := fuse.NewFileSystemHost(rofs)
	host.SetCapReaddirPlus(true)

	opts := []string{"-o", "ro", "-o", "volname=115"}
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
		ok := host.Mount(mountPoint, opts)
		m.mu.Lock()
		defer m.mu.Unlock()
		if !ok && m.mounted {
			m.lastErr = "挂载进程异常退出，请确认已安装 " + DriverHint()
		} else if !ok {
			m.lastErr = "挂载失败，请确认已安装 " + DriverHint()
		}
		m.mounted = false
		m.active = nil
	}()

	// 给宿主一点时间检测驱动加载是否立刻失败。
	select {
	case <-done:
		m.mu.Lock()
		errMsg := m.lastErr
		m.mu.Unlock()
		if errMsg == "" {
			errMsg = "挂载立即退出，请确认挂载点未被占用且已安装对应驱动"
		}
		return errors.New(errMsg)
	case <-time.After(400 * time.Millisecond):
	}

	m.mu.Lock()
	m.mounted = true
	m.mountPoint = mountPoint
	m.active = &cgofuseActive{host: host, done: done}
	m.mu.Unlock()
	return nil
}

// Unmount 卸载当前挂载点。
func (m *Manager) Unmount() error {
	m.mu.Lock()
	active := m.active
	if !m.mounted || active == nil {
		m.mu.Unlock()
		return nil
	}
	m.mu.Unlock()
	return active.Unmount()
}

func (m *Manager) setErr(msg string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastErr = msg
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

type fuseFS struct {
	fuse.FileSystemBase
	vfs     *vfs.FS
	mu      sync.Mutex
	nextFH  uint64
	handles map[uint64]pan115.Entry
	uid     uint32
	gid     uint32
}

func newFuseFS(v *vfs.FS) *fuseFS {
	return &fuseFS{
		vfs:     v,
		nextFH:  1,
		handles: make(map[uint64]pan115.Entry),
		uid:     uint32(os.Getuid()),
		gid:     uint32(os.Getgid()),
	}
}

func (f *fuseFS) fillStat(stat *fuse.Stat_t, entry pan115.Entry) {
	if entry.IsDir {
		stat.Mode = fuse.S_IFDIR | 0o555
		stat.Nlink = 2
	} else {
		stat.Mode = fuse.S_IFREG | 0o444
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

func (f *fuseFS) Getattr(path string, stat *fuse.Stat_t, fh uint64) int {
	if fh != ^uint64(0) {
		f.mu.Lock()
		entry, ok := f.handles[fh]
		f.mu.Unlock()
		if ok {
			f.fillStat(stat, entry)
			return 0
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	node, err := f.vfs.Resolve(ctx, path)
	if err != nil {
		if errors.Is(err, vfs.ErrNotFound) {
			return -fuse.ENOENT
		}
		return -fuse.EIO
	}
	f.fillStat(stat, node.Entry)
	return 0
}

func (f *fuseFS) Open(path string, flags int) (int, uint64) {
	if flags&(fuse.O_WRONLY|fuse.O_RDWR|fuse.O_CREAT|fuse.O_TRUNC|fuse.O_APPEND) != 0 {
		return -fuse.EROFS, ^uint64(0)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	node, err := f.vfs.Resolve(ctx, path)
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
	f.handles[fh] = node.Entry
	f.mu.Unlock()
	return 0, fh
}

func (f *fuseFS) Release(_ string, fh uint64) int {
	f.mu.Lock()
	delete(f.handles, fh)
	f.mu.Unlock()
	return 0
}

func (f *fuseFS) Read(_ string, buff []byte, ofst int64, fh uint64) int {
	f.mu.Lock()
	entry, ok := f.handles[fh]
	f.mu.Unlock()
	if !ok {
		return -fuse.EBADF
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

func (f *fuseFS) Readdir(path string, fill func(name string, stat *fuse.Stat_t, ofst int64) bool, _ int64, _ uint64) int {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	entries, err := f.vfs.List(ctx, path)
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
	sp, err := f.vfs.API().Raw().Space(ctx)
	if err == nil && sp.Total > 0 {
		stat.Blocks = uint64(sp.Total / blockSize)
		stat.Bfree = uint64(sp.Remain / blockSize)
		stat.Bavail = stat.Bfree
	}
	return 0
}

package vfs

import (
	"context"
	"errors"
	"io/fs"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
)

// ErrNotFound 表示路径不存在。
var ErrNotFound = fs.ErrNotExist

// ErrReadOnly 表示当前挂载点启用了只读保护锁。
var ErrReadOnly = errors.New("当前挂载点处于只读模式（防误删保护已开启）")

// Node 表示虚拟文件系统中的一个节点。
type Node struct {
	Path      string
	ParentCID string
	Entry     provider.Entry
	IsRoot    bool
}

// FS 是构建在统一 Provider 与二级分片缓存之上的虚拟文件系统，支持按挂载点独立只读锁。
type FS struct {
	api      provider.Provider
	chunks   *ChunkCache
	mu       sync.RWMutex
	root     string
	readOnly bool
}

// New 创建虚拟文件系统。
func New(api provider.Provider, rootCID string, chunks *ChunkCache, readOnly bool) *FS {
	if rootCID == "" {
		rootCID = "0"
	}
	return &FS{
		api:      api,
		chunks:   chunks,
		root:     rootCID,
		readOnly: readOnly,
	}
}

// CloneForMount 为某个多挂载点创建独立根 CID 和只读锁的视图，共享同一份缓存。
func (f *FS) CloneForMount(rootCID string, readOnly bool) *FS {
	if rootCID == "" {
		rootCID = f.RootCID()
	}
	return &FS{
		api:      f.api,
		chunks:   f.chunks,
		root:     rootCID,
		readOnly: readOnly,
	}
}

// ReadOnly 返回当前视图是否只读。
func (f *FS) ReadOnly() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.readOnly
}

// SetReadOnly 动态切换只读锁。
func (f *FS) SetReadOnly(ro bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readOnly = ro
}

// RootCID 返回当前挂载根文件夹 CID。
func (f *FS) RootCID() string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.root
}

// SetRootCID 动态切换挂载根目录。
func (f *FS) SetRootCID(cid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if cid == "" {
		cid = "0"
	}
	f.root = cid
}

// Chunks 返回底层分片缓存。
func (f *FS) Chunks() *ChunkCache {
	return f.chunks
}

// API 返回底层存储 Provider。
func (f *FS) API() provider.Provider {
	return f.api
}

// CleanPath 规范化路径为以 / 开头的 POSIX 路径。
func CleanPath(p string) string {
	if p == "" {
		return "/"
	}
	p = strings.ReplaceAll(p, `\`, "/")
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return path.Clean(p)
}

// Resolve 解析路径对应的节点信息（含父目录 ID，便于写操作）。
func (f *FS) Resolve(ctx context.Context, rawPath string) (Node, error) {
	clean := CleanPath(rawPath)
	rootCID := f.RootCID()
	if clean == "/" {
		return Node{
			Path:      "/",
			ParentCID: rootCID,
			Entry: provider.Entry{
				ID:      rootCID,
				Name:    "",
				IsDir:   true,
				ModTime: time.Unix(0, 0),
			},
			IsRoot: true,
		}, nil
	}

	parts := strings.Split(strings.TrimPrefix(clean, "/"), "/")
	currentCID := rootCID
	var parentCID string
	var found provider.Entry

	for i, seg := range parts {
		entries, err := f.api.ListDir(ctx, currentCID)
		if err != nil {
			return Node{}, err
		}
		matched := false
		for _, e := range entries {
			if e.Name == seg {
				found = e
				matched = true
				break
			}
		}
		if !matched {
			return Node{}, ErrNotFound
		}
		parentCID = currentCID
		if i < len(parts)-1 {
			if !found.IsDir {
				return Node{}, ErrNotFound
			}
			currentCID = found.ID
		}
	}

	return Node{
		Path:      clean,
		ParentCID: parentCID,
		Entry:     found,
	}, nil
}

// List 列出目录路径下的所有子节点。
func (f *FS) List(ctx context.Context, rawPath string) ([]provider.Entry, error) {
	node, err := f.Resolve(ctx, rawPath)
	if err != nil {
		return nil, err
	}
	if !node.Entry.IsDir {
		return nil, errors.New("目标不是文件夹")
	}
	return f.api.ListDir(ctx, node.Entry.ID)
}

// ReadAt 从指定文件按偏移读取字节，自动走三级缓存。
func (f *FS) ReadAt(ctx context.Context, entry provider.Entry, dst []byte, offset int64) (int, error) {
	if entry.IsDir {
		return 0, errors.New("无法读取目录")
	}
	if offset >= entry.Size || len(dst) == 0 {
		return 0, nil
	}
	return f.chunks.ReadAt(ctx, entry.PickCode, entry.Size, dst, offset)
}

// Mkdir 在指定路径新建文件夹（受只读锁保护）。
func (f *FS) Mkdir(ctx context.Context, rawPath string) (string, error) {
	if f.ReadOnly() {
		return "", ErrReadOnly
	}
	clean := CleanPath(rawPath)
	if clean == "/" {
		return "", errors.New("不能创建根目录")
	}
	parentNode, err := f.Resolve(ctx, path.Dir(clean))
	if err != nil {
		return "", err
	}
	if !parentNode.Entry.IsDir {
		return "", errors.New("父路径不是文件夹")
	}
	return f.api.Mkdir(ctx, parentNode.Entry.ID, path.Base(clean))
}

// RenameOrMove 重命名或移动节点（受只读锁保护）。
func (f *FS) RenameOrMove(ctx context.Context, oldPath, newPath string) error {
	if f.ReadOnly() {
		return ErrReadOnly
	}
	oldClean := CleanPath(oldPath)
	newClean := CleanPath(newPath)
	if oldClean == "/" || newClean == "/" {
		return errors.New("不能移动或重命名根目录")
	}
	srcNode, err := f.Resolve(ctx, oldClean)
	if err != nil {
		return err
	}
	oldDir, oldBase := path.Dir(oldClean), path.Base(oldClean)
	newDir, newBase := path.Dir(newClean), path.Base(newClean)

	if oldDir != newDir {
		dstParent, err := f.Resolve(ctx, newDir)
		if err != nil {
			return err
		}
		if !dstParent.Entry.IsDir {
			return errors.New("目标父路径不是文件夹")
		}
		if err := f.api.Move(ctx, srcNode.Entry.ID, dstParent.Entry.ID); err != nil {
			return err
		}
	}
	if oldBase != newBase {
		if err := f.api.Rename(ctx, srcNode.Entry.ID, newBase); err != nil {
			return err
		}
	}
	return nil
}

// Delete 将文件或文件夹移入回收站（受只读锁保护）。
func (f *FS) Delete(ctx context.Context, rawPath string) error {
	if f.ReadOnly() {
		return ErrReadOnly
	}
	clean := CleanPath(rawPath)
	if clean == "/" {
		return errors.New("不能删除根目录")
	}
	node, err := f.Resolve(ctx, clean)
	if err != nil {
		return err
	}
	return f.api.Delete(ctx, node.ParentCID, node.Entry.ID)
}

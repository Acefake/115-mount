package vfs

import (
	"context"
	"errors"
	"io/fs"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
)

// ErrNotFound 表示路径不存在。
var ErrNotFound = fs.ErrNotExist

// Node 表示虚拟文件系统中的一个节点。
type Node struct {
	Path    string
	Entry   pan115.Entry
	IsRoot  bool
}

// FS 是构建在 115 只读缓存客户端之上的虚拟文件系统。
type FS struct {
	api    *pan115.CachedClient
	chunks *ChunkCache
	mu     sync.RWMutex
	root   string
}

// New 创建虚拟文件系统。
func New(api *pan115.CachedClient, rootCID string, chunks *ChunkCache) *FS {
	if rootCID == "" {
		rootCID = "0"
	}
	return &FS{
		api:    api,
		chunks: chunks,
		root:   rootCID,
	}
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

// API 返回底层缓存客户端。
func (f *FS) API() *pan115.CachedClient {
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

// Resolve 解析路径对应的节点信息。
func (f *FS) Resolve(ctx context.Context, rawPath string) (Node, error) {
	clean := CleanPath(rawPath)
	rootCID := f.RootCID()
	if clean == "/" {
		return Node{
			Path: "/",
			Entry: pan115.Entry{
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
	var found pan115.Entry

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
		if i < len(parts)-1 {
			if !found.IsDir {
				return Node{}, ErrNotFound
			}
			currentCID = found.ID
		}
	}

	return Node{
		Path:  clean,
		Entry: found,
	}, nil
}

// List 列出目录路径下的所有子节点。
func (f *FS) List(ctx context.Context, rawPath string) ([]pan115.Entry, error) {
	node, err := f.Resolve(ctx, rawPath)
	if err != nil {
		return nil, err
	}
	if !node.Entry.IsDir {
		return nil, errors.New("目标不是文件夹")
	}
	return f.api.ListDir(ctx, node.Entry.ID)
}

// ReadAt 从指定文件按偏移读取字节，自动走分片缓存、预读和直链过期重取。
func (f *FS) ReadAt(ctx context.Context, entry pan115.Entry, dst []byte, offset int64) (int, error) {
	if entry.IsDir {
		return 0, errors.New("无法读取目录")
	}
	if offset >= entry.Size || len(dst) == 0 {
		return 0, nil
	}
	return f.chunks.ReadAt(ctx, entry.PickCode, entry.Size, dst, offset)
}

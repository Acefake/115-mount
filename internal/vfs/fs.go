package vfs

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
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

// FS 是构建在统一 Provider、二级分片缓存与本地写回暂存视图之上的虚拟文件系统，支持按挂载点独立只读锁。
type FS struct {
	api      provider.Provider
	chunks   *ChunkCache
	staging  *StagingStore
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

// SetStaging 绑定共享的本地高速写回暂存视图。
func (f *FS) SetStaging(s *StagingStore) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.staging = s
}

// Staging 返回底层共享的本地写回暂存视图。
func (f *FS) Staging() *StagingStore {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.staging
}

// CloneForMount 为某个多挂载点创建独立根 CID 和只读锁的视图，共享同一份缓存与暂存盘。
func (f *FS) CloneForMount(rootCID string, readOnly bool) *FS {
	if rootCID == "" {
		rootCID = f.RootCID()
	}
	return &FS{
		api:      f.api,
		chunks:   f.chunks,
		staging:  f.Staging(),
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

type dirViewProvider interface {
	ListDirView(ctx context.Context, cid string) ([]provider.Entry, error)
}

// IsOSProbeName 识别 Windows/macOS 资源管理器频繁探测的虚拟元数据文件，
// 在 FUSE / SMB / WebDAV 三层统一短路，避免在冷启动或异常时反复穿透到 115 接口。
func IsOSProbeName(name string) bool {
	start, end := 0, len(name)
	for start < end && (name[start] == ' ' || name[start] == '\t' || name[start] == '\r' || name[start] == '\n') {
		start++
	}
	for end > start && (name[end-1] == ' ' || name[end-1] == '\t' || name[end-1] == '\r' || name[end-1] == '\n') {
		end--
	}
	if start >= end {
		return false
	}
	base := name[start:end]
	switch base[0] {
	case '.':
		if len(base) >= 2 && base[1] == '_' {
			return true
		}
		return strings.EqualFold(base, ".ds_store") ||
			strings.EqualFold(base, ".spotlight-v100") ||
			strings.EqualFold(base, ".trashes") ||
			strings.EqualFold(base, ".fseventsd")
	case 'd', 'D':
		return strings.EqualFold(base, "desktop.ini")
	case 'a', 'A':
		return strings.EqualFold(base, "autorun.inf")
	case 't', 'T':
		return strings.EqualFold(base, "thumbs.db")
	default:
		return false
	}
}

// IsOSProbePath 判断整条路径的末段是否为 OS 虚拟探测文件。
func IsOSProbePath(rawPath string) bool {
	clean := CleanPath(rawPath)
	if clean == "/" {
		return false
	}
	return IsOSProbeName(path.Base(clean))
}

func isAlreadyCleanPath(p string) bool {
	if len(p) == 0 || p[0] != '/' {
		return false
	}
	if len(p) == 1 {
		return true
	}
	if p[len(p)-1] == '/' {
		return false
	}
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c == '\\' {
			return false
		}
		if c == '/' && i+1 < len(p) {
			next := p[i+1]
			if next == '/' || next == '.' {
				return false
			}
		}
	}
	return true
}

// CleanPath 规范化路径为以 / 开头的 POSIX 路径。
func CleanPath(p string) string {
	if p == "" {
		return "/"
	}
	if isAlreadyCleanPath(p) {
		return p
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

	rest := clean[1:]
	currentCID := rootCID
	var parentCID string
	var found provider.Entry
	st := f.Staging()

	for {
		slash := strings.IndexByte(rest, '/')
		var seg string
		isLast := slash < 0
		if isLast {
			seg = rest
		} else {
			seg = rest[:slash]
			rest = rest[slash+1:]
		}
		if isLast && st != nil {
			if se, ok := st.Lookup(currentCID, seg); ok {
				if se.Deleted {
					return Node{}, ErrNotFound
				}
				if se.Materialized {
					return Node{
						Path:      clean,
						ParentCID: currentCID,
						Entry:     se.ToProviderEntry(),
					}, nil
				}
			}
		}
		var ok bool
		var err error
		found, ok, err = f.api.LookupEntry(ctx, currentCID, seg)
		if err != nil {
			return Node{}, err
		}
		if !ok {
			return Node{}, ErrNotFound
		}
		parentCID = currentCID
		if isLast {
			break
		}
		if !found.IsDir {
			return Node{}, ErrNotFound
		}
		currentCID = found.ID
	}

	return Node{
		Path:      clean,
		ParentCID: parentCID,
		Entry:     found,
	}, nil
}

// List 列出目录路径下的所有子节点（叠加本地 StagingStore 热覆盖视图）。
func (f *FS) List(ctx context.Context, rawPath string) ([]provider.Entry, error) {
	node, err := f.Resolve(ctx, rawPath)
	if err != nil {
		return nil, err
	}
	return f.ListNode(ctx, node)
}

// IsDirEmptyForRemove 判断目录在删除语义下是否为空：
// 若目录中仅残留已被各协议层 Unlink 短路吸收的 OS 虚拟元数据文件（如 .DS_Store / ._* / Thumbs.db / desktop.ini），
// 视为用户可见内容已空，允许 Rmdir 将目录连同垃圾元数据一并移入 115 回收站，避免递归删目录总是漏留空文件夹。
func (f *FS) IsDirEmptyForRemove(ctx context.Context, node Node) (bool, error) {
	children, err := f.ListNode(ctx, node)
	if err != nil {
		return false, err
	}
	for _, ch := range children {
		if ch.IsDir || !IsOSProbeName(ch.Name) {
			return false, nil
		}
	}
	return true, nil
}

// ListNode 直接列出已解析目录节点的子节点，避免调用方重复 Resolve；无本地暂存覆盖时走零拷贝视图。
func (f *FS) ListNode(ctx context.Context, node Node) ([]provider.Entry, error) {
	if !node.Entry.IsDir {
		return nil, errors.New("目标不是文件夹")
	}
	var entries []provider.Entry
	var err error
	if vp, ok := f.api.(dirViewProvider); ok {
		entries, err = vp.ListDirView(ctx, node.Entry.ID)
	} else {
		entries, err = f.api.ListDir(ctx, node.Entry.ID)
	}
	if err != nil {
		return nil, err
	}
	st := f.Staging()
	if st == nil {
		return entries, nil
	}
	staged := st.ListDir(node.Entry.ID)
	if len(staged) == 0 {
		return entries, nil
	}
	merged := make(map[string]provider.Entry, len(entries)+len(staged))
	order := make([]string, 0, len(entries)+len(staged))
	for _, e := range entries {
		merged[e.Name] = e
		order = append(order, e.Name)
	}
	for _, se := range staged {
		if se.Deleted {
			delete(merged, se.Name)
			continue
		}
		if !se.Materialized {
			continue
		}
		if _, exists := merged[se.Name]; !exists {
			order = append(order, se.Name)
		}
		merged[se.Name] = se.ToProviderEntry()
	}
	out := make([]provider.Entry, 0, len(merged))
	for _, name := range order {
		if e, ok := merged[name]; ok {
			out = append(out, e)
		}
	}
	return out, nil
}

// ReadAt 从指定文件按偏移读取字节，优先命中本地 StagingStore 热副本，未命中回落三级缓存。
func (f *FS) ReadAt(ctx context.Context, entry provider.Entry, dst []byte, offset int64) (int, error) {
	if entry.IsDir {
		return 0, errors.New("无法读取目录")
	}
	if offset >= entry.Size || len(dst) == 0 {
		return 0, nil
	}
	return f.chunks.ReadAt(ctx, entry.PickCode, entry.Size, dst, offset)
}

// ProbeAtNode 校验节点在 offset 处的首个分片可读（本地暂存直接通过，不更新顺序预读状态）。
func (f *FS) ProbeAtNode(ctx context.Context, node Node, offset int64) error {
	if node.Entry.IsDir {
		return errors.New("无法读取目录")
	}
	if offset < 0 || offset >= node.Entry.Size {
		return nil
	}
	if st := f.Staging(); st != nil {
		if se, ok := st.Lookup(node.ParentCID, node.Entry.Name); ok && !se.Deleted && se.Materialized {
			return nil
		}
	}
	if f.chunks == nil {
		return nil
	}
	return f.chunks.ProbeAt(ctx, node.Entry.PickCode, node.Entry.Size, offset)
}

// ReadAtNode 按路径节点读取字节，优先直读本地 StagingStore 热副本（0 网络延迟）。
func (f *FS) ReadAtNode(ctx context.Context, node Node, dst []byte, offset int64) (int, error) {
	if node.Entry.IsDir {
		return 0, errors.New("无法读取目录")
	}
	if offset >= node.Entry.Size || len(dst) == 0 {
		return 0, nil
	}
	if st := f.Staging(); st != nil {
		if se, ok := st.Lookup(node.ParentCID, node.Entry.Name); ok && !se.Deleted && se.Materialized {
			if pinned, release, ok := st.OpenReader(se.ID); ok {
				defer release()
				fObj, err := os.Open(pinned.LocalPath)
				if err == nil {
					defer fObj.Close()
					n, rErr := fObj.ReadAt(dst, offset)
					if errors.Is(rErr, io.EOF) && n > 0 {
						rErr = nil
					}
					return n, rErr
				}
				return st.ReadAt(pinned.ID, dst, offset)
			}
		}
	}
	return f.chunks.ReadAt(ctx, node.Entry.PickCode, node.Entry.Size, dst, offset)
}

const minPinMediaBytes = 8 << 20 // 8 MiB 以下小文件单次拉取极快，无需写入头尾 .pin 占用系统盘

// IsMediaFileName 判断文件名扩展名是否属于音视频或光盘镜像媒体文件（适合沉淀头尾 .pin 加速起播与拖拽）。
func IsMediaFileName(name string) bool {
	ext := strings.ToLower(path.Ext(strings.TrimSpace(name)))
	switch ext {
	case ".mp4", ".mkv", ".mov", ".avi", ".ts", ".m2ts", ".flv", ".webm", ".wmv", ".rmvb", ".m4v", ".mpg", ".mpeg", ".3gp", ".iso",
		".flac", ".wav", ".ape", ".dsf", ".dff", ".mp3", ".m4a", ".aac", ".ogg", ".opus":
		return true
	default:
		return false
	}
}

// ShouldPinOnUpload 判断上传完成的文件是否应沉淀头尾分片到 L2 磁盘 .pin 缓存。
// 仅对 >= 8 MiB 的音视频/媒体文件启用，避免万级文档/图片/日志把 L2 缓存撑满系统盘。
func ShouldPinOnUpload(fileName string, size int64) bool {
	return size >= minPinMediaBytes && IsMediaFileName(fileName)
}

// PinHeadTailAsync 在上传成功后将大媒体文件的头尾分片沉淀到 L2 磁盘 .pin 常驻缓存
// （由上传队列在 OpenFileSnapshot 引用保护下的后台协程中同步调用，避免文件被提前淘汰删除）。
func (f *FS) PinHeadTailAsync(fileName, localPath, pickCode string, size int64) {
	if !ShouldPinOnUpload(fileName, size) || pickCode == "" || f.chunks == nil || localPath == "" {
		return
	}
	disk := f.chunks.Disk()
	if disk == nil {
		return
	}
	chunkSize := f.chunks.ChunkSize()
	file, err := os.Open(localPath)
	if err != nil {
		return
	}
	defer file.Close()
	pinIdx := func(idx int64) {
		start := idx * chunkSize
		if start >= size {
			return
		}
		length := chunkSize
		if start+length > size {
			length = size - start
		}
		buf := make([]byte, length)
		n, err := file.ReadAt(buf, start)
		if n > 0 && (err == nil || errors.Is(err, io.EOF)) {
			disk.Put(pickCode, chunkSize, idx, buf[:n], true)
		}
	}
	pinIdx(0)
	lastIdx := (size - 1) / chunkSize
	if lastIdx > 0 {
		pinIdx(lastIdx)
	}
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

// RenameOrMove 重命名或移动节点（受只读锁保护；目标已存在同名文件时自动覆写替换）。
func (f *FS) RenameOrMove(ctx context.Context, oldPath, newPath string) error {
	if f.ReadOnly() {
		return ErrReadOnly
	}
	oldClean := CleanPath(oldPath)
	newClean := CleanPath(newPath)
	if oldClean == "/" || newClean == "/" {
		return errors.New("不能移动或重命名根目录")
	}
	if oldClean == newClean {
		return nil
	}
	srcNode, err := f.Resolve(ctx, oldClean)
	if err != nil {
		return err
	}
	oldDir, oldBase := path.Dir(oldClean), path.Base(oldClean)
	newDir, newBase := path.Dir(newClean), path.Base(newClean)

	dstParentID := srcNode.ParentCID
	if oldDir != newDir {
		dstParent, err := f.Resolve(ctx, newDir)
		if err != nil {
			return err
		}
		if !dstParent.Entry.IsDir {
			return errors.New("目标父路径不是文件夹")
		}
		dstParentID = dstParent.Entry.ID
	}

	// 若目标已存在同名远端文件（非目录且非自身），先移入回收站以保证 POSIX/Windows 原子覆写语义。
	if existing, exists, lErr := f.api.LookupEntry(ctx, dstParentID, newBase); lErr == nil && exists && existing.ID != srcNode.Entry.ID {
		if existing.IsDir != srcNode.Entry.IsDir {
			return errors.New("目标已存在同名异类条目")
		}
		if !existing.IsDir {
			if err := f.api.Delete(ctx, dstParentID, existing.ID); err != nil {
				return err
			}
		}
	}

	if oldDir != newDir {
		if err := f.api.Move(ctx, srcNode.ParentCID, srcNode.Entry.ID, dstParentID); err != nil {
			return err
		}
	}
	if oldBase != newBase {
		if err := f.api.Rename(ctx, dstParentID, srcNode.Entry.ID, newBase); err != nil {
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

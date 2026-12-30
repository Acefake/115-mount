package provider

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// ErrUnsupported 表示当前存储驱动不支持该操作。
var ErrUnsupported = errors.New("当前存储驱动不支持此操作")

// DownloadTarget 描述一次文件直链下载的目标地址及必带请求头（如 115 CDN 绑定的 UA 与 Cookie）。
type DownloadTarget struct {
	URL     string
	Headers http.Header
}

// Entry 表示远端存储中的一个文件或文件夹。
type Entry struct {
	ID       string    `json:"id"`
	Name     string    `json:"name"`
	Size     int64     `json:"size"`
	IsDir    bool      `json:"is_dir"`
	PickCode string    `json:"pick_code,omitempty"`
	ModTime  time.Time `json:"mod_time"`
}

// SpaceInfo 表示存储空间容量（字节）。
type SpaceInfo struct {
	Total  int64 `json:"total"`
	Remain int64 `json:"remain"`
}

// Priority 定义请求调度优先级：前台播放 > 用户浏览 > 后台预读/扫库。
type Priority int

const (
	PriorityLow    Priority = 0
	PriorityNormal Priority = 1
	PriorityHigh   Priority = 2
)

type priorityKey struct{}

// WithPriority 在 context 中附加调度优先级。
func WithPriority(ctx context.Context, p Priority) context.Context {
	return context.WithValue(ctx, priorityKey{}, p)
}

// PriorityFromContext 读取 context 中的调度优先级，默认 PriorityNormal。
func PriorityFromContext(ctx context.Context) Priority {
	if p, ok := ctx.Value(priorityKey{}).(Priority); ok {
		return p
	}
	return PriorityNormal
}

// Provider 定义统一的网盘/远程存储后端接口，方便扩展 115 以外的存储源。
type Provider interface {
	ListDir(ctx context.Context, dirID string) ([]Entry, error)
	// LookupEntry 在目录 dirID 中按名称 O(1) 查表，避免拷贝整目录切片。
	LookupEntry(ctx context.Context, dirID, name string) (Entry, bool, error)
	DownloadURL(ctx context.Context, pickCode string, forceRefresh bool) (DownloadTarget, error)
	InvalidateURL(pickCode string)
	InvalidateDir(dirID string)
	Space(ctx context.Context) (SpaceInfo, error)

	// 可选写操作（Rename/Move 携带父目录 ID 以支持精准局部缓存失效）
	Mkdir(ctx context.Context, parentID, name string) (string, error)
	Rename(ctx context.Context, parentID, entryID, newName string) error
	Move(ctx context.Context, oldParentID, entryID, targetParentID string) error
	Delete(ctx context.Context, parentID, entryID string) error

	ClearCache()
	Stats() (dirCount, urlCount int)
	DirHitStats() (hits, misses uint64)
}

package pan115

import (
	"context"
	"sync"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
)

var _ provider.Provider = (*CachedClient)(nil)

type dirCacheItem struct {
	entries    []Entry
	freshUntil time.Time
	staleUntil time.Time
	refreshing bool
}

type urlCacheItem struct {
	url       string
	expiresAt time.Time
}

type dirInflight struct {
	done    chan struct{}
	entries []Entry
	err     error
}

// CachedClient 实现 provider.Provider，提供 singleflight、SWR 后台刷新与写后精准失效。
type CachedClient struct {
	client     *Client
	mu         sync.RWMutex
	dirTTL     time.Duration
	staleTTL   time.Duration
	urlTTL     time.Duration
	dirs       map[string]*dirCacheItem
	dirFlights map[string]*dirInflight
	urls       map[string]urlCacheItem
	dirHits    uint64
	dirMisses  uint64
}

// NewCachedClient 包装 Client，启用目录 SWR 缓存与直链缓存。
func NewCachedClient(client *Client, dirTTL, urlTTL time.Duration) *CachedClient {
	if dirTTL <= 0 {
		dirTTL = 60 * time.Second
	}
	if urlTTL <= 0 {
		urlTTL = time.Hour
	}
	return &CachedClient{
		client:     client,
		dirTTL:     dirTTL,
		staleTTL:   dirTTL * 5,
		urlTTL:     urlTTL,
		dirs:       make(map[string]*dirCacheItem),
		dirFlights: make(map[string]*dirInflight),
		urls:       make(map[string]urlCacheItem),
	}
}

// Raw 返回底层 Client。
func (cc *CachedClient) Raw() *Client {
	return cc.client
}

// SetTTLs 更新缓存过期时间。
func (cc *CachedClient) SetTTLs(dirTTL, urlTTL time.Duration) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if dirTTL > 0 {
		cc.dirTTL = dirTTL
		cc.staleTTL = dirTTL * 5
	}
	if urlTTL > 0 {
		cc.urlTTL = urlTTL
	}
}

// ListDir 优先读取目录缓存；支持 singleflight 与 SWR 后台刷新。
func (cc *CachedClient) ListDir(ctx context.Context, cid string) ([]Entry, error) {
	if cid == "" {
		cid = "0"
	}
	now := time.Now()
	cc.mu.Lock()
	if item, ok := cc.dirs[cid]; ok {
		if now.Before(item.freshUntil) {
			cc.dirHits++
			out := cloneEntries(item.entries)
			cc.mu.Unlock()
			return out, nil
		}
		if now.Before(item.staleUntil) {
			cc.dirHits++
			out := cloneEntries(item.entries)
			if !item.refreshing {
				item.refreshing = true
				go cc.refreshDirAsync(cid)
			}
			cc.mu.Unlock()
			return out, nil
		}
	}

	if flight, ok := cc.dirFlights[cid]; ok {
		cc.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-flight.done:
			if flight.err != nil {
				return nil, flight.err
			}
			return cloneEntries(flight.entries), nil
		}
	}

	flight := &dirInflight{done: make(chan struct{})}
	cc.dirFlights[cid] = flight
	cc.dirMisses++
	cc.mu.Unlock()

	entries, err := cc.client.ListDir(ctx, cid)

	cc.mu.Lock()
	delete(cc.dirFlights, cid)
	flight.entries = entries
	flight.err = err
	close(flight.done)
	if err == nil {
		now = time.Now()
		cc.dirs[cid] = &dirCacheItem{
			entries:    cloneEntries(entries),
			freshUntil: now.Add(cc.dirTTL),
			staleUntil: now.Add(cc.staleTTL),
		}
	}
	cc.mu.Unlock()

	if err != nil {
		return nil, err
	}
	return cloneEntries(entries), nil
}

func (cc *CachedClient) refreshDirAsync(cid string) {
	ctx, cancel := context.WithTimeout(provider.WithPriority(context.Background(), provider.PriorityLow), 20*time.Second)
	defer cancel()
	entries, err := cc.client.ListDir(ctx, cid)

	cc.mu.Lock()
	defer cc.mu.Unlock()
	if err == nil {
		now := time.Now()
		cc.dirs[cid] = &dirCacheItem{
			entries:    cloneEntries(entries),
			freshUntil: now.Add(cc.dirTTL),
			staleUntil: now.Add(cc.staleTTL),
		}
	} else if item, ok := cc.dirs[cid]; ok {
		item.refreshing = false
	}
}

// DownloadURL 优先读取直链缓存；forceRefresh=true 时强制重新取链。
func (cc *CachedClient) DownloadURL(ctx context.Context, pickCode string, forceRefresh bool) (string, error) {
	if !forceRefresh {
		now := time.Now()
		cc.mu.RLock()
		item, ok := cc.urls[pickCode]
		cc.mu.RUnlock()
		if ok && now.Before(item.expiresAt) {
			return item.url, nil
		}
	}

	u, err := cc.client.DownloadURL(ctx, pickCode)
	if err != nil {
		return "", err
	}
	cc.mu.Lock()
	cc.urls[pickCode] = urlCacheItem{
		url:       u,
		expiresAt: time.Now().Add(cc.urlTTL),
	}
	cc.mu.Unlock()
	return u, nil
}

// InvalidateURL 在直链返回 403/410 时失效对应 pickCode。
func (cc *CachedClient) InvalidateURL(pickCode string) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	delete(cc.urls, pickCode)
}

// InvalidateDir 在写操作后失效指定目录缓存。
func (cc *CachedClient) InvalidateDir(cid string) {
	if cid == "" {
		cid = "0"
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	delete(cc.dirs, cid)
}

// Space 查询存储空间。
func (cc *CachedClient) Space(ctx context.Context) (SpaceInfo, error) {
	return cc.client.Space(ctx)
}

// Mkdir 新建文件夹并失效父目录缓存。
func (cc *CachedClient) Mkdir(ctx context.Context, parentID, name string) (string, error) {
	cid, err := cc.client.Mkdir(ctx, parentID, name)
	if err == nil {
		cc.InvalidateDir(parentID)
	}
	return cid, err
}

// Rename 重命名条目并清空相关目录缓存。
func (cc *CachedClient) Rename(ctx context.Context, entryID, newName string) error {
	if err := cc.client.Rename(ctx, entryID, newName); err != nil {
		return err
	}
	cc.mu.Lock()
	clear(cc.dirs)
	cc.mu.Unlock()
	return nil
}

// Move 移动条目并清空相关目录缓存。
func (cc *CachedClient) Move(ctx context.Context, entryID, targetParentID string) error {
	if err := cc.client.Move(ctx, entryID, targetParentID); err != nil {
		return err
	}
	cc.mu.Lock()
	clear(cc.dirs)
	cc.mu.Unlock()
	return nil
}

// Delete 将条目移入回收站并失效父目录缓存。
func (cc *CachedClient) Delete(ctx context.Context, parentID, entryID string) error {
	if err := cc.client.Delete(ctx, parentID, entryID); err != nil {
		return err
	}
	cc.InvalidateDir(parentID)
	return nil
}

// ClearCache 清空所有目录和直链缓存。
func (cc *CachedClient) ClearCache() {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	clear(cc.dirs)
	clear(cc.urls)
}

// Clear 兼容旧调用名。
func (cc *CachedClient) Clear() {
	cc.ClearCache()
}

// Stats 返回当前缓存条目数。
func (cc *CachedClient) Stats() (dirCount, urlCount int) {
	cc.mu.RLock()
	defer cc.mu.RUnlock()
	return len(cc.dirs), len(cc.urls)
}

// DirHitStats 返回目录缓存命中/未命中次数。
func (cc *CachedClient) DirHitStats() (hits, misses uint64) {
	cc.mu.RLock()
	defer cc.mu.RUnlock()
	return cc.dirHits, cc.dirMisses
}

func cloneEntries(in []Entry) []Entry {
	out := make([]Entry, len(in))
	copy(out, in)
	return out
}

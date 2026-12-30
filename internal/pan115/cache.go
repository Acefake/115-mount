package pan115

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
)

var _ provider.Provider = (*CachedClient)(nil)

const (
	maxCachedDirs       = 2000
	maxCachedURLs       = 4096
	maxAsyncRefreshes   = 4
	dirFetchTimeout     = 120 * time.Second
	urlFetchTimeout     = 25 * time.Second
	spaceCacheTTL       = 30 * time.Second
	spaceFetchTimeout   = 15 * time.Second
)

type dirVer struct {
	global uint64
	local  uint64
}

type dirCacheItem struct {
	cid        string
	entries    []Entry
	byName     map[string]Entry
	cookieGen  uint64
	dirGen     dirVer
	freshUntil time.Time
	staleUntil time.Time
	refreshing bool
	lruElem    *list.Element
	lastTouch  atomic.Int64
}

type urlCacheItem struct {
	target    provider.DownloadTarget
	cookieGen uint64
	expiresAt time.Time
}

type dirInflight struct {
	done    chan struct{}
	entries []Entry
	byName  map[string]Entry
	err     error
}

type urlInflight struct {
	done   chan struct{}
	target provider.DownloadTarget
	err    error
}

type spaceInflight struct {
	done chan struct{}
	info SpaceInfo
	err  error
}

// CachedClient 实现 provider.Provider，提供 O(1) 目录查表、有界 LRU、代际防脏、singleflight 与空间缓存。
type CachedClient struct {
	client     *Client
	mu         sync.RWMutex
	dirTTL     time.Duration
	staleTTL   time.Duration
	urlTTL     time.Duration
	dirs       map[string]*dirCacheItem
	dirLRU     *list.List
	dirGens    map[string]uint64
	globalGen  uint64
	dirFlights map[string]*dirInflight
	urls       map[string]urlCacheItem
	urlGens    map[string]uint64
	urlGlobal  uint64
	urlFlights map[string]*urlInflight
	refreshSem chan struct{}

	spaceMu     sync.Mutex
	spaceCached SpaceInfo
	spaceExp    time.Time
	spaceGen    uint64
	spaceFlight *spaceInflight

	dirHits   atomic.Uint64
	dirMisses atomic.Uint64

	closeOnce sync.Once
	bgCtx     context.Context
	bgCancel  context.CancelFunc
}

// NewCachedClient 包装 Client，启用目录 SWR 缓存、直链缓存与空间缓存。
func NewCachedClient(client *Client, dirTTL, urlTTL time.Duration) *CachedClient {
	if dirTTL <= 0 {
		dirTTL = 60 * time.Second
	}
	if urlTTL <= 0 {
		urlTTL = time.Hour
	}
	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &CachedClient{
		client:     client,
		dirTTL:     dirTTL,
		staleTTL:   dirTTL * 5,
		urlTTL:     urlTTL,
		dirs:       make(map[string]*dirCacheItem),
		dirLRU:     list.New(),
		dirGens:    make(map[string]uint64),
		dirFlights: make(map[string]*dirInflight),
		urls:       make(map[string]urlCacheItem),
		urlGens:    make(map[string]uint64),
		urlFlights: make(map[string]*urlInflight),
		refreshSem: make(chan struct{}, maxAsyncRefreshes),
		bgCtx:      bgCtx,
		bgCancel:   bgCancel,
	}
}

// Close 取消所有在途后台刷新与单飞请求。
func (cc *CachedClient) Close() {
	cc.closeOnce.Do(func() {
		cc.bgCancel()
	})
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

func buildByName(entries []Entry) map[string]Entry {
	idx := make(map[string]Entry, len(entries))
	for _, e := range entries {
		idx[e.Name] = e
	}
	return idx
}

func (cc *CachedClient) dirVersionLocked(cid string) dirVer {
	return dirVer{global: cc.globalGen, local: cc.dirGens[cid]}
}

func (cc *CachedClient) urlVersionLocked(pickCode string) dirVer {
	return dirVer{global: cc.urlGlobal, local: cc.urlGens[pickCode]}
}

// loadDirItem 获取目录快照（优先走 RLock 零写锁新鲜命中；否则 SWR 或 singleflight 隔离取消拉取）。
func (cc *CachedClient) loadDirItem(ctx context.Context, cid string) ([]Entry, map[string]Entry, error) {
	if cid == "" {
		cid = "0"
	}
	now := time.Now()
	nowSec := now.Unix()
	cGen := cc.client.CookieGen()

	// 快速热路径：仅持 RLock，零写锁竞争；每 10 秒限频晋升热点目录至 LRU 头部防止被冷目录淘汰。
	cc.mu.RLock()
	if item, ok := cc.dirs[cid]; ok && item.cookieGen == cGen {
		if now.Before(item.freshUntil) {
			entries, byName := item.entries, item.byName
			prevTouch := item.lastTouch.Load()
			needPromote := nowSec-prevTouch >= 10 && item.lastTouch.CompareAndSwap(prevTouch, nowSec)
			cc.mu.RUnlock()
			if needPromote {
				cc.mu.Lock()
				if cur, still := cc.dirs[cid]; still && cur == item && cur.lruElem != nil {
					cc.dirLRU.MoveToFront(cur.lruElem)
				}
				cc.mu.Unlock()
			}
			cc.dirHits.Add(1)
			return entries, byName, nil
		}
	}
	cc.mu.RUnlock()

	cc.mu.Lock()
	if item, ok := cc.dirs[cid]; ok && item.cookieGen == cGen {
		if now.Before(item.freshUntil) {
			cc.dirLRU.MoveToFront(item.lruElem)
			item.lastTouch.Store(nowSec)
			entries, byName := item.entries, item.byName
			cc.mu.Unlock()
			cc.dirHits.Add(1)
			return entries, byName, nil
		}
		if now.Before(item.staleUntil) {
			cc.dirLRU.MoveToFront(item.lruElem)
			item.lastTouch.Store(nowSec)
			entries, byName := item.entries, item.byName
			if !item.refreshing {
				item.refreshing = true
				cc.scheduleRefreshLocked(cid, cGen, cc.dirVersionLocked(cid))
			}
			cc.mu.Unlock()
			cc.dirHits.Add(1)
			return entries, byName, nil
		}
		cc.removeDirItemLocked(item)
	}

	if flight, ok := cc.dirFlights[cid]; ok {
		cc.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-flight.done:
			if flight.err != nil {
				return nil, nil, flight.err
			}
			return flight.entries, flight.byName, nil
		}
	}

	flight := &dirInflight{done: make(chan struct{})}
	cc.dirFlights[cid] = flight
	dGen := cc.dirVersionLocked(cid)
	cc.mu.Unlock()
	cc.dirMisses.Add(1)

	// 单飞上游拉取与首个调用方取消隔离（但响应 cc.Close），避免一个请求取消导致所有并发等待者一起失败。
	go func() {
		fetchCtx, cancel := context.WithTimeout(provider.WithPriority(cc.bgCtx, provider.PriorityFromContext(ctx)), dirFetchTimeout)
		defer cancel()

		entries, err := cc.client.ListDir(fetchCtx, cid)
		var byName map[string]Entry
		if err == nil {
			byName = buildByName(entries)
		}

		cc.mu.Lock()
		delete(cc.dirFlights, cid)
		flight.entries = entries
		flight.byName = byName
		flight.err = err
		if err == nil && cc.client.CookieGen() == cGen && cc.dirVersionLocked(cid) == dGen {
			cc.putDirItemLocked(cid, entries, byName, cGen, dGen)
		}
		close(flight.done)
		cc.mu.Unlock()
	}()

	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-flight.done:
		if flight.err != nil {
			return nil, nil, flight.err
		}
		return flight.entries, flight.byName, nil
	}
}

func (cc *CachedClient) putDirItemLocked(cid string, entries []Entry, byName map[string]Entry, cGen uint64, dGen dirVer) {
	if old, ok := cc.dirs[cid]; ok {
		cc.removeDirItemLocked(old)
	}
	now := time.Now()
	item := &dirCacheItem{
		cid:        cid,
		entries:    entries,
		byName:     byName,
		cookieGen:  cGen,
		dirGen:     dGen,
		freshUntil: now.Add(cc.dirTTL),
		staleUntil: now.Add(cc.staleTTL),
	}
	item.lastTouch.Store(now.Unix())
	item.lruElem = cc.dirLRU.PushFront(item)
	cc.dirs[cid] = item
	for len(cc.dirs) > maxCachedDirs {
		back := cc.dirLRU.Back()
		if back == nil {
			break
		}
		cc.removeDirItemLocked(back.Value.(*dirCacheItem))
	}
}

func (cc *CachedClient) removeDirItemLocked(item *dirCacheItem) {
	if item.lruElem != nil {
		cc.dirLRU.Remove(item.lruElem)
		item.lruElem = nil
	}
	delete(cc.dirs, item.cid)
}

func (cc *CachedClient) scheduleRefreshLocked(cid string, cGen uint64, dGen dirVer) {
	if cc.bgCtx.Err() != nil {
		if item, ok := cc.dirs[cid]; ok {
			item.refreshing = false
		}
		return
	}
	select {
	case cc.refreshSem <- struct{}{}:
		go cc.refreshDirAsync(cid, cGen, dGen)
	default:
		if item, ok := cc.dirs[cid]; ok {
			item.refreshing = false
		}
	}
}

func (cc *CachedClient) refreshDirAsync(cid string, cGen uint64, dGen dirVer) {
	defer func() { <-cc.refreshSem }()

	ctx, cancel := context.WithTimeout(provider.WithPriority(cc.bgCtx, provider.PriorityLow), dirFetchTimeout)
	defer cancel()

	entries, err := cc.client.ListDir(ctx, cid)
	var byName map[string]Entry
	if err == nil {
		byName = buildByName(entries)
	}

	cc.mu.Lock()
	defer cc.mu.Unlock()
	if err == nil {
		if cc.client.CookieGen() == cGen && cc.dirVersionLocked(cid) == dGen {
			cc.putDirItemLocked(cid, entries, byName, cGen, dGen)
		}
	} else if item, ok := cc.dirs[cid]; ok {
		item.refreshing = false
	}
}

// ListDir 优先读取目录缓存；支持 singleflight 与 SWR 后台刷新。
func (cc *CachedClient) ListDir(ctx context.Context, cid string) ([]Entry, error) {
	entries, _, err := cc.loadDirItem(ctx, cid)
	if err != nil {
		return nil, err
	}
	return cloneEntries(entries), nil
}

// LookupEntry 在目录 cid 中按名称 O(1) 查表，不拷贝整目录切片。
func (cc *CachedClient) LookupEntry(ctx context.Context, cid, name string) (Entry, bool, error) {
	_, byName, err := cc.loadDirItem(ctx, cid)
	if err != nil {
		return Entry{}, false, err
	}
	e, ok := byName[name]
	return e, ok, nil
}

// DownloadURL 优先读取直链缓存；支持 singleflight 去重、forceRefresh 强刷与登录态代际校验。
func (cc *CachedClient) DownloadURL(ctx context.Context, pickCode string, forceRefresh bool) (provider.DownloadTarget, error) {
	gen := cc.client.CookieGen()
	if !forceRefresh {
		now := time.Now()
		cc.mu.RLock()
		item, ok := cc.urls[pickCode]
		cc.mu.RUnlock()
		if ok && item.cookieGen == gen && now.Before(item.expiresAt) {
			return cloneDownloadTarget(item.target), nil
		}
	}

	cc.mu.Lock()
	if !forceRefresh {
		now := time.Now()
		if item, ok := cc.urls[pickCode]; ok && item.cookieGen == gen && now.Before(item.expiresAt) {
			cc.mu.Unlock()
			return cloneDownloadTarget(item.target), nil
		}
	}
	if flight, ok := cc.urlFlights[pickCode]; ok && !forceRefresh {
		cc.mu.Unlock()
		select {
		case <-ctx.Done():
			return provider.DownloadTarget{}, ctx.Err()
		case <-flight.done:
			if flight.err != nil {
				return provider.DownloadTarget{}, flight.err
			}
			return cloneDownloadTarget(flight.target), nil
		}
	}
	if forceRefresh {
		cc.urlGens[pickCode]++
		delete(cc.urls, pickCode)
	}
	uVer := cc.urlVersionLocked(pickCode)
	flight := &urlInflight{done: make(chan struct{})}
	cc.urlFlights[pickCode] = flight
	cc.mu.Unlock()

	go func() {
		fetchCtx, cancel := context.WithTimeout(provider.WithPriority(cc.bgCtx, provider.PriorityHigh), urlFetchTimeout)
		defer cancel()

		target, err := cc.client.DownloadURL(fetchCtx, pickCode)

		cc.mu.Lock()
		if cur, ok := cc.urlFlights[pickCode]; ok && cur == flight {
			delete(cc.urlFlights, pickCode)
		}
		flight.target = target
		flight.err = err
		if err == nil && cc.client.CookieGen() == gen && cc.urlVersionLocked(pickCode) == uVer {
			cc.putURLItemLocked(pickCode, target, gen)
		}
		close(flight.done)
		cc.mu.Unlock()
	}()

	select {
	case <-ctx.Done():
		return provider.DownloadTarget{}, ctx.Err()
	case <-flight.done:
		if flight.err != nil {
			return provider.DownloadTarget{}, flight.err
		}
		return cloneDownloadTarget(flight.target), nil
	}
}

func (cc *CachedClient) putURLItemLocked(pickCode string, target provider.DownloadTarget, gen uint64) {
	now := time.Now()
	if len(cc.urls) >= maxCachedURLs {
		for k, v := range cc.urls {
			if !now.Before(v.expiresAt) || v.cookieGen != gen {
				delete(cc.urls, k)
			}
		}
		// 仍超限时裁剪一批最接近过期的项，保持严格有界。
		if len(cc.urls) >= maxCachedURLs {
			evict := len(cc.urls) - maxCachedURLs + 128
			for k := range cc.urls {
				delete(cc.urls, k)
				evict--
				if evict <= 0 {
					break
				}
			}
		}
	}
	cc.urls[pickCode] = urlCacheItem{
		target:    cloneDownloadTarget(target),
		cookieGen: gen,
		expiresAt: now.Add(cc.urlTTL),
	}
}

func cloneDownloadTarget(t provider.DownloadTarget) provider.DownloadTarget {
	if t.Headers != nil {
		t.Headers = t.Headers.Clone()
	}
	return t
}

// InvalidateURL 在直链返回 403/410 时失效对应 pickCode 并递增版本防止旧 flight 覆盖。
func (cc *CachedClient) InvalidateURL(pickCode string) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.urlGens[pickCode]++
	delete(cc.urls, pickCode)
}

// InvalidateDir 在写操作后失效指定目录缓存并递增其代际，阻断在途旧快照回写。
func (cc *CachedClient) InvalidateDir(cid string) {
	if cid == "" {
		cid = "0"
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.dirGens[cid]++
	if item, ok := cc.dirs[cid]; ok {
		cc.removeDirItemLocked(item)
	}
}

func (cc *CachedClient) invalidateSpace() {
	cc.spaceMu.Lock()
	cc.spaceExp = time.Time{}
	cc.spaceMu.Unlock()
}

// Space 查询存储空间（内置 30s TTL 与 singleflight，防止 Statfs 轮询打满 115 限频）。
func (cc *CachedClient) Space(ctx context.Context) (SpaceInfo, error) {
	gen := cc.client.CookieGen()
	now := time.Now()

	cc.spaceMu.Lock()
	if cc.spaceGen == gen && now.Before(cc.spaceExp) {
		info := cc.spaceCached
		cc.spaceMu.Unlock()
		return info, nil
	}
	if cc.spaceFlight != nil {
		flight := cc.spaceFlight
		cc.spaceMu.Unlock()
		select {
		case <-ctx.Done():
			return SpaceInfo{}, ctx.Err()
		case <-flight.done:
			return flight.info, flight.err
		}
	}
	flight := &spaceInflight{done: make(chan struct{})}
	cc.spaceFlight = flight
	cc.spaceMu.Unlock()

	go func() {
		fetchCtx, cancel := context.WithTimeout(cc.bgCtx, spaceFetchTimeout)
		defer cancel()
		info, err := cc.client.Space(fetchCtx)

		cc.spaceMu.Lock()
		cc.spaceFlight = nil
		flight.info = info
		flight.err = err
		if err == nil && cc.client.CookieGen() == gen {
			cc.spaceCached = info
			cc.spaceGen = gen
			cc.spaceExp = time.Now().Add(spaceCacheTTL)
		}
		close(flight.done)
		cc.spaceMu.Unlock()
	}()

	select {
	case <-ctx.Done():
		return SpaceInfo{}, ctx.Err()
	case <-flight.done:
		return flight.info, flight.err
	}
}

// Mkdir 新建文件夹并精准失效父目录缓存。
func (cc *CachedClient) Mkdir(ctx context.Context, parentID, name string) (string, error) {
	cid, err := cc.client.Mkdir(ctx, parentID, name)
	if err == nil {
		cc.InvalidateDir(parentID)
	}
	return cid, err
}

// Rename 重命名条目并精准失效父目录缓存（不再清空全局目录树）。
func (cc *CachedClient) Rename(ctx context.Context, parentID, entryID, newName string) error {
	if err := cc.client.Rename(ctx, entryID, newName); err != nil {
		return err
	}
	if parentID != "" {
		cc.InvalidateDir(parentID)
	} else {
		cc.clearDirsOnly()
	}
	return nil
}

// Move 移动条目并精准失效源父目录与目标父目录缓存。
func (cc *CachedClient) Move(ctx context.Context, oldParentID, entryID, targetParentID string) error {
	if err := cc.client.Move(ctx, entryID, targetParentID); err != nil {
		return err
	}
	if oldParentID != "" {
		cc.InvalidateDir(oldParentID)
	}
	if targetParentID != "" {
		cc.InvalidateDir(targetParentID)
	}
	if oldParentID == "" && targetParentID == "" {
		cc.clearDirsOnly()
	}
	return nil
}

// Delete 将条目移入回收站并精准失效父目录及空间缓存。
func (cc *CachedClient) Delete(ctx context.Context, parentID, entryID string) error {
	if err := cc.client.Delete(ctx, parentID, entryID); err != nil {
		return err
	}
	cc.InvalidateDir(parentID)
	cc.invalidateSpace()
	return nil
}

func (cc *CachedClient) clearDirsOnly() {
	cc.mu.Lock()
	cc.globalGen++
	clear(cc.dirGens)
	clear(cc.dirs)
	cc.dirLRU.Init()
	cc.mu.Unlock()
}

// ClearCache 清空所有目录、直链与空间缓存，并递增代际阻断在途旧快照回写。
func (cc *CachedClient) ClearCache() {
	cc.mu.Lock()
	cc.globalGen++
	cc.urlGlobal++
	clear(cc.dirGens)
	clear(cc.urlGens)
	clear(cc.dirs)
	cc.dirLRU.Init()
	clear(cc.urls)
	cc.mu.Unlock()
	cc.invalidateSpace()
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
	return cc.dirHits.Load(), cc.dirMisses.Load()
}

func cloneEntries(in []Entry) []Entry {
	out := make([]Entry, len(in))
	copy(out, in)
	return out
}

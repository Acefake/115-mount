package pan115

import (
	"container/list"
	"context"
	"fmt"
	"strings"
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
	indexByNm  map[string]int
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

func buildByName(entries []Entry) (map[string]Entry, map[string]int) {
	idx := make(map[string]Entry, len(entries))
	pos := make(map[string]int, len(entries))
	for i, e := range entries {
		idx[e.Name] = e
		pos[e.Name] = i
	}
	return idx, pos
}

func (cc *CachedClient) dirVersionLocked(cid string) dirVer {
	return dirVer{global: cc.globalGen, local: cc.dirGens[cid]}
}

func (cc *CachedClient) urlVersionLocked(pickCode string) dirVer {
	return dirVer{global: cc.urlGlobal, local: cc.urlGens[pickCode]}
}

// loadDirSnapshot 统一处理目录读取：needEntries=true 时仅克隆 entries（供 ListDir）；
// needEntries=false 时仅在锁内 O(1) 查询 lookupName（供 LookupEntry），零整目录拷贝。
func (cc *CachedClient) loadDirSnapshot(ctx context.Context, cid string, needEntries bool, lookupName string) ([]Entry, Entry, bool, error) {
	if cid == "" {
		cid = "0"
	}
	now := time.Now()
	nowSec := now.Unix()
	cGen := cc.client.CookieGen()

	// 快速热路径：仅持 RLock，零写锁竞争；每 10 秒限频晋升热点目录至 LRU 头部防止被冷目录淘汰。
	cc.mu.RLock()
	if item, ok := cc.dirs[cid]; ok && item.cookieGen == cGen && now.Before(item.freshUntil) {
		var entries []Entry
		var found Entry
		var hit bool
		if needEntries {
			entries = cloneEntries(item.entries)
		} else {
			found, hit = item.byName[lookupName]
		}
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
		return entries, found, hit, nil
	}
	cc.mu.RUnlock()

	cc.mu.Lock()
	if item, ok := cc.dirs[cid]; ok && item.cookieGen == cGen {
		if now.Before(item.freshUntil) {
			cc.dirLRU.MoveToFront(item.lruElem)
			item.lastTouch.Store(nowSec)
			var entries []Entry
			var found Entry
			var hit bool
			if needEntries {
				entries = cloneEntries(item.entries)
			} else {
				found, hit = item.byName[lookupName]
			}
			cc.mu.Unlock()
			cc.dirHits.Add(1)
			return entries, found, hit, nil
		}
		if now.Before(item.staleUntil) {
			cc.dirLRU.MoveToFront(item.lruElem)
			item.lastTouch.Store(nowSec)
			var entries []Entry
			var found Entry
			var hit bool
			if needEntries {
				entries = cloneEntries(item.entries)
			} else {
				found, hit = item.byName[lookupName]
			}
			if !item.refreshing {
				item.refreshing = true
				cc.scheduleRefreshLocked(cid, cGen, cc.dirVersionLocked(cid))
			}
			cc.mu.Unlock()
			cc.dirHits.Add(1)
			return entries, found, hit, nil
		}
		cc.removeDirItemLocked(item)
	}

	if flight, ok := cc.dirFlights[cid]; ok {
		cc.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, Entry{}, false, ctx.Err()
		case <-flight.done:
			if flight.err != nil {
				return nil, Entry{}, false, flight.err
			}
			if needEntries {
				return cloneEntries(flight.entries), Entry{}, false, nil
			}
			e, exists := flight.byName[lookupName]
			return nil, e, exists, nil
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
		var pos map[string]int
		var cachedEntries []Entry
		var cachedByName map[string]Entry
		if err == nil {
			byName, pos = buildByName(entries)
			// 提前在锁外克隆缓存快照，避免万级目录拷贝阻塞全局 cc.mu。
			cachedEntries = cloneEntries(entries)
			cachedByName = cloneByName(byName)
		}

		cc.mu.Lock()
		delete(cc.dirFlights, cid)
		flight.entries = entries
		flight.byName = byName
		flight.err = err
		if err == nil && cc.client.CookieGen() == cGen && cc.dirVersionLocked(cid) == dGen {
			cc.putDirItemLocked(cid, cachedEntries, cachedByName, pos, cGen, dGen)
		}
		close(flight.done)
		cc.mu.Unlock()
	}()

	select {
	case <-ctx.Done():
		return nil, Entry{}, false, ctx.Err()
	case <-flight.done:
		if flight.err != nil {
			return nil, Entry{}, false, flight.err
		}
		if needEntries {
			return cloneEntries(flight.entries), Entry{}, false, nil
		}
		e, exists := flight.byName[lookupName]
		return nil, e, exists, nil
	}
}

func (cc *CachedClient) putDirItemLocked(cid string, entries []Entry, byName map[string]Entry, indexByNm map[string]int, cGen uint64, dGen dirVer) {
	if old, ok := cc.dirs[cid]; ok {
		cc.removeDirItemLocked(old)
	}
	now := time.Now()
	item := &dirCacheItem{
		cid:        cid,
		entries:    entries,
		byName:     byName,
		indexByNm:  indexByNm,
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
	var pos map[string]int
	if err == nil {
		byName, pos = buildByName(entries)
	}

	cc.mu.Lock()
	defer cc.mu.Unlock()
	if err == nil {
		if cc.client.CookieGen() == cGen && cc.dirVersionLocked(cid) == dGen {
			cc.putDirItemLocked(cid, entries, byName, pos, cGen, dGen)
		} else if item, ok := cc.dirs[cid]; ok {
			item.refreshing = false
		}
	} else if item, ok := cc.dirs[cid]; ok {
		item.refreshing = false
	}
}

// ListDir 优先读取目录缓存；支持 singleflight 与 SWR 后台刷新。
func (cc *CachedClient) ListDir(ctx context.Context, cid string) ([]Entry, error) {
	entries, _, _, err := cc.loadDirSnapshot(ctx, cid, true, "")
	if err != nil {
		return nil, err
	}
	return entries, nil
}

// LookupEntry 在目录 cid 中按名称 O(1) 查表，不拷贝整目录切片或索引表。
func (cc *CachedClient) LookupEntry(ctx context.Context, cid, name string) (Entry, bool, error) {
	_, e, ok, err := cc.loadDirSnapshot(ctx, cid, false, name)
	return e, ok, err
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

// UpsertDirEntry 在锁保护下 O(1) 原地写入或更新已缓存目录中的单条记录，
// 避免批量上传成千上万文件时每传一个就 InvalidateDir 引发 O(N²) 全量翻页风暴。
// 无论目录当前是否已缓存，都会递增局部代际以阻断已发出的旧在途拉取回写过期快照。
func (cc *CachedClient) UpsertDirEntry(cid string, entry Entry) {
	if cid == "" {
		cid = "0"
	}
	if entry.Name == "" {
		return
	}
	cGen := cc.client.CookieGen()
	cc.mu.Lock()
	defer cc.mu.Unlock()
	// 先递增局部代际，阻断尚在途中的旧 ListDir / singleflight 回写过期列表。
	cc.dirGens[cid]++
	item, ok := cc.dirs[cid]
	if !ok || item.cookieGen != cGen {
		return
	}
	if item.byName == nil {
		item.byName = make(map[string]Entry)
	}
	if item.indexByNm == nil {
		item.indexByNm = make(map[string]int, len(item.entries))
		for i, e := range item.entries {
			item.indexByNm[e.Name] = i
		}
	}
	if idx, exists := item.indexByNm[entry.Name]; exists && idx >= 0 && idx < len(item.entries) {
		item.entries[idx] = entry
	} else {
		item.indexByNm[entry.Name] = len(item.entries)
		item.entries = append(item.entries, entry)
	}
	item.byName[entry.Name] = entry
	item.dirGen = cc.dirVersionLocked(cid)
	now := time.Now()
	if now.Add(cc.dirTTL).After(item.freshUntil) {
		item.freshUntil = now.Add(cc.dirTTL)
	}
	if now.Add(cc.staleTTL).After(item.staleUntil) {
		item.staleUntil = now.Add(cc.staleTTL)
	}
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

// resolveRealEntryID 将秒传缓存占位 ID（"pc:<pickcode>"）按需解析为真实 115 fid；
// 优先仅请求最新单页（1 次 API），未命中时回退全量列表，避免普通写操作与批量秒传冲突。
func (cc *CachedClient) resolveRealEntryID(ctx context.Context, parentID, entryID string) (string, error) {
	if !strings.HasPrefix(entryID, "pc:") {
		return entryID, nil
	}
	pickCode := strings.TrimPrefix(entryID, "pc:")
	if pickCode == "" {
		return "", fmt.Errorf("无效的 115 文件占位标识: %s", entryID)
	}
	if parentID == "" {
		parentID = "0"
	}
	if recent, err := cc.client.ListDirRecent(ctx, parentID, 50); err == nil {
		for _, e := range recent {
			if !e.IsDir && e.PickCode == pickCode && e.ID != "" {
				return e.ID, nil
			}
		}
	}
	entries, err := cc.client.ListDir(ctx, parentID)
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		if !e.IsDir && e.PickCode == pickCode && e.ID != "" {
			return e.ID, nil
		}
	}
	return "", fmt.Errorf("未找到文件 pickcode=%s 对应的 115 文件 ID", pickCode)
}

// Rename 重命名条目并精准失效父目录缓存（不再清空全局目录树）。
func (cc *CachedClient) Rename(ctx context.Context, parentID, entryID, newName string) error {
	realID, err := cc.resolveRealEntryID(ctx, parentID, entryID)
	if err != nil {
		return err
	}
	if err := cc.client.Rename(ctx, realID, newName); err != nil {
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
	realID, err := cc.resolveRealEntryID(ctx, oldParentID, entryID)
	if err != nil {
		return err
	}
	if err := cc.client.Move(ctx, realID, targetParentID); err != nil {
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
	realID, err := cc.resolveRealEntryID(ctx, parentID, entryID)
	if err != nil {
		return err
	}
	if err := cc.client.Delete(ctx, parentID, realID); err != nil {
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

func cloneByName(in map[string]Entry) map[string]Entry {
	out := make(map[string]Entry, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

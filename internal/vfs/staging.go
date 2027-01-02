package vfs

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
)

// ErrStagingFull 表示暂存区未上传脏数据已达到容量上限。
var ErrStagingFull = errors.New("本地暂存区已满，请等待后台上传释放空间或调大暂存容量上限")

// StagedState 描述本地暂存条目的同步生命周期状态。
type StagedState string

const (
	StagedWriting   StagedState = "writing"
	StagedDirty     StagedState = "dirty"
	StagedUploading StagedState = "uploading"
	StagedClean     StagedState = "clean"
	StagedError     StagedState = "error"

	manifestFlushDelay = 500 * time.Millisecond
)

// StagedEntry 描述一条由本地高速暂存盘托管的文件覆盖记录。
type StagedEntry struct {
	ID           string      `json:"id"`
	ParentCID    string      `json:"parent_cid"`
	Name         string      `json:"name"`
	LocalPath    string      `json:"local_path"`
	Size         int64       `json:"size"`
	ModTime      time.Time   `json:"mod_time"`
	State        StagedState `json:"state"`
	Generation   uint64      `json:"generation"`
	OpenWriters  int         `json:"open_writers"`
	OpenReaders  int         `json:"open_readers"`
	RemoteID     string      `json:"remote_id,omitempty"`
	RemotePick   string      `json:"remote_pick,omitempty"`
	LastAccessAt time.Time   `json:"last_access_at"`
	UploadTaskID string      `json:"upload_task_id,omitempty"`
	LastError    string      `json:"last_error,omitempty"`
	Materialized bool        `json:"materialized"` // false 表示处于 Lazy CoW 尚未拉取远端数据
	Deleted      bool        `json:"deleted,omitempty"`
}

// StagingStats 暴露给管理页的暂存热缓存统计指标。
type StagingStats struct {
	Dir        string `json:"dir"`
	UsedBytes  int64  `json:"used_bytes"`
	MaxBytes   int64  `json:"max_bytes"`
	Entries    int    `json:"entries"`
	DirtyCount int    `json:"dirty_count"`
	CleanCount int    `json:"clean_count"`
	ErrorCount int    `json:"error_count"`
}

type stageKey struct {
	parentCID string
	name      string
}

type stagingManifest struct {
	Entries []StagedEntry `json:"entries"`
}

// StagingStore 管理共享的本地高速写回暂存盘视图（FUSE、SMB3、WebDAV 与上传队列共用）。
// 所有数据文件采用版本化路径 (<id>-g<gen>.dat) + 按路径引用计数延迟删除，
// 保障 Windows 共享文件锁安全，并避免上传读与新版本写相互破坏。
type StagingStore struct {
	mu           sync.Mutex
	dir          string
	maxBytes     int64
	byID         map[string]*StagedEntry
	byKey        map[stageKey]*StagedEntry
	byParent     map[string]map[string]*StagedEntry // parentCID -> name -> entry，保障 ListDir / RemoveByParentCID 为 O(目录条目数)
	pathRefs     map[string]int                     // localPath -> 活跃只读快照/读句柄引用数
	pendingDel   map[string]bool                    // 等待 pathRefs 归零后删除的旧版本文件路径
	manifestPath     string
	evicting         bool
	purgeAfterUpload bool

	// 增量维护的容量与状态统计，保障 Stats() 与未超限时的 checkCapacityForWriteLocked / EvictIfNeeded 为 O(1)。
	dirtyBytes int64
	cleanBytes int64
	entriesCnt int
	dirtyCnt   int
	cleanCnt   int
	errorCnt   int

	manifestMu      sync.Mutex
	manifestSeq     uint64
	writtenSeq      uint64
	manifestWG      sync.WaitGroup
	manifestDirty   bool
	manifestTimer   *time.Timer
	manifestCorrupt bool
	closed          bool
}

// NewStagingStore 初始化暂存目录、从 manifest.json 恢复未完成条目，并清理孤儿 .dat/.tmp 文件。
func NewStagingStore(dir string, maxBytes int64) *StagingStore {
	if dir == "" {
		dir = filepath.Join(os.TempDir(), "115-mount-staging")
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	_ = os.MkdirAll(dir, 0o700)
	s := &StagingStore{
		dir:          dir,
		maxBytes:     maxBytes,
		byID:         make(map[string]*StagedEntry),
		byKey:        make(map[stageKey]*StagedEntry),
		byParent:     make(map[string]map[string]*StagedEntry),
		pathRefs:     make(map[string]int),
		pendingDel:   make(map[string]bool),
		manifestPath: filepath.Join(dir, "manifest.json"),
	}
	s.loadManifest()
	if !s.manifestCorrupt {
		s.sweepOrphans()
	}
	return s
}

func (s *StagingStore) indexPutLocked(e *StagedEntry) {
	k := stageKey{parentCID: e.ParentCID, name: e.Name}
	s.byKey[k] = e
	sub := s.byParent[e.ParentCID]
	if sub == nil {
		sub = make(map[string]*StagedEntry)
		s.byParent[e.ParentCID] = sub
	}
	sub[e.Name] = e
}

func (s *StagingStore) indexDeleteLocked(parentCID, name, expectID string) {
	k := stageKey{parentCID: parentCID, name: name}
	if expectID != "" {
		if cur, ok := s.byKey[k]; !ok || cur.ID != expectID {
			return
		}
	}
	delete(s.byKey, k)
	if sub := s.byParent[parentCID]; sub != nil {
		if expectID == "" {
			delete(sub, name)
		} else if cur, ok := sub[name]; ok && cur.ID == expectID {
			delete(sub, name)
		}
		if len(sub) == 0 {
			delete(s.byParent, parentCID)
		}
	}
}

func (s *StagingStore) accountEntryLocked(e *StagedEntry, sign int64) {
	if e == nil || e.Deleted || !e.Materialized {
		return
	}
	s.entriesCnt += int(sign)
	if e.State == StagedClean {
		s.cleanBytes += sign * e.Size
		s.cleanCnt += int(sign)
	} else {
		s.dirtyBytes += sign * e.Size
		switch e.State {
		case StagedDirty, StagedWriting, StagedUploading:
			s.dirtyCnt += int(sign)
		case StagedError:
			s.errorCnt += int(sign)
		}
	}
}

func (s *StagingStore) mutateEntryLocked(e *StagedEntry, fn func()) {
	s.accountEntryLocked(e, -1)
	fn()
	s.accountEntryLocked(e, 1)
}

func (s *StagingStore) removeByIDLocked(e *StagedEntry) {
	if e == nil {
		return
	}
	if _, ok := s.byID[e.ID]; ok {
		s.accountEntryLocked(e, -1)
		delete(s.byID, e.ID)
	}
}

// Close 立即停止防抖定时器、等待在途异步落盘完成，并将最新 manifest 同步刷盘。
func (s *StagingStore) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	if s.manifestTimer != nil {
		s.manifestTimer.Stop()
		s.manifestTimer = nil
	}
	seq, entries := s.snapshotManifestLocked()
	s.manifestDirty = false
	s.mu.Unlock()

	s.manifestWG.Wait()
	if data := marshalManifestEntries(entries); data != nil {
		s.writeManifestFile(seq, data)
	}
}

// Dir 返回暂存目录路径。
func (s *StagingStore) Dir() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dir
}

// Configure 热更新暂存盘容量上限（staging_dir 变更需重启生效，避免新旧 manifest 混写）。
func (s *StagingStore) Configure(_ string, maxBytes int64) {
	s.mu.Lock()
	if maxBytes >= 0 {
		s.maxBytes = maxBytes
	}
	s.mu.Unlock()
	s.EvictIfNeeded()
}

// SetPurgeAfterUpload 热更新「上传完成后立即释放本地暂存」开关；
// 开启时立即清理当前无活跃引用的已同步 clean 条目，返回本次清理的条数。
func (s *StagingStore) SetPurgeAfterUpload(enabled bool) int {
	s.mu.Lock()
	s.purgeAfterUpload = enabled
	s.mu.Unlock()
	if enabled {
		return s.PurgeClean()
	}
	return 0
}

// PurgeClean 立即释放所有无活跃读/写句柄与快照引用的 StagedClean 副本，归还宿主机磁盘空间。
func (s *StagingStore) PurgeClean() int {
	s.mu.Lock()
	var toRemove []string
	purged := 0
	for _, e := range s.byID {
		if e.Deleted || !e.Materialized || e.State != StagedClean {
			continue
		}
		if e.OpenReaders > 0 || e.OpenWriters > 0 || s.pathRefs[e.LocalPath] > 0 {
			continue
		}
		if p := s.releasePathLocked(e.LocalPath); p != "" {
			toRemove = append(toRemove, p)
		}
		s.removeByIDLocked(e)
		s.indexDeleteLocked(e.ParentCID, e.Name, e.ID)
		purged++
	}
	if purged > 0 {
		s.scheduleManifestSaveLocked()
	}
	s.mu.Unlock()
	removeFilesBestEffort(toRemove...)
	return purged
}

func normalizeCID(cid string) string {
	if cid == "" {
		return "0"
	}
	return cid
}

var (
	stageIDPrefix [16]byte
	stageIDSeq    atomic.Uint64
)

func init() {
	var b [8]byte
	_, _ = rand.Read(b[:])
	hex.Encode(stageIDPrefix[:], b[:])
}

func newStageID() string {
	var buf [64]byte
	b := append(buf[:0], "st-"...)
	b = strconv.AppendInt(b, time.Now().UnixMilli(), 10)
	b = append(b, '-')
	b = append(b, stageIDPrefix[:]...)
	b = append(b, '-')
	b = strconv.AppendUint(b, stageIDSeq.Add(1), 10)
	return string(b)
}

func (s *StagingStore) versionedPath(id string, gen uint64) string {
	var buf [128]byte
	need := len(s.dir) + 1 + len(id) + 2 + 20 + 4
	var b []byte
	if need <= len(buf) {
		b = buf[:0]
	} else {
		b = make([]byte, 0, need)
	}
	b = append(b, s.dir...)
	if len(s.dir) > 0 {
		last := s.dir[len(s.dir)-1]
		if last != filepath.Separator && last != '/' {
			b = append(b, filepath.Separator)
		}
	}
	b = append(b, id...)
	b = append(b, '-', 'g')
	b = strconv.AppendUint(b, gen, 10)
	b = append(b, ".dat"...)
	return string(b)
}

func (s *StagingStore) releasePathLocked(p string) string {
	if p == "" {
		return ""
	}
	if s.pathRefs[p] > 0 {
		s.pendingDel[p] = true
		return ""
	}
	delete(s.pendingDel, p)
	return p
}

func removeFilesBestEffort(paths ...string) {
	for _, p := range paths {
		if p == "" {
			continue
		}
		_ = os.Remove(p)
	}
}

func (s *StagingStore) loadManifest() {
	data, err := os.ReadFile(s.manifestPath)
	if err != nil {
		return
	}
	var m stagingManifest
	if err := json.Unmarshal(data, &m); err != nil {
		// manifest.json 损坏时备份并跳过 sweepOrphans，避免清空用户未上传的 .dat 数据（P1）。
		s.manifestCorrupt = true
		backupPath := fmt.Sprintf("%s.corrupt-%d", s.manifestPath, time.Now().Unix())
		_ = os.Rename(s.manifestPath, backupPath)
		log.Printf("[staging] 警告：manifest.json 解析失败（%v），已备份为 %s 并保留暂存 .dat 文件", err, backupPath)
		return
	}
	changed := false
	purgedProbe := 0
	for i := range m.Entries {
		eVal := m.Entries[i]
		e := &eVal
		if e.ID == "" || e.Name == "" {
			continue
		}
		e.ParentCID = normalizeCID(e.ParentCID)
		if e.Deleted {
			continue
		}
		if e.LocalPath == "" {
			e.LocalPath = filepath.Join(s.dir, e.ID+".dat")
		}
		// 清理历史遗留的 OS 虚拟元数据文件（如 macOS FUSE-T 伴生的 ._* / .DS_Store），
		// 避免重启后堵塞上传队列并污染远端网盘。
		if IsOSProbeName(e.Name) {
			_ = os.Remove(e.LocalPath)
			purgedProbe++
			changed = true
			continue
		}
		info, err := os.Stat(e.LocalPath)
		if err != nil {
			changed = true
			continue
		}
		e.Size = info.Size()
		e.OpenReaders = 0
		e.OpenWriters = 0
		// 崩溃/重启恢复：未完成的写入、上传以及历史失败条目统一转为 dirty，等待队列重新调度。
		if e.State == StagedWriting || e.State == StagedUploading || e.State == StagedError {
			e.State = StagedDirty
			e.LastError = ""
			e.UploadTaskID = ""
			changed = true
		}
		if !e.Materialized && e.State != StagedClean {
			_ = os.Remove(e.LocalPath)
			changed = true
			continue
		}
		// 防止异常 manifest 中同 ID 或同 (ParentCID, Name) 重复记录造成计数与索引漂移。
		if prev, dupID := s.byID[e.ID]; dupID {
			s.indexDeleteLocked(prev.ParentCID, prev.Name, prev.ID)
			s.removeByIDLocked(prev)
			changed = true
		}
		if prev, dupKey := s.byKey[stageKey{parentCID: e.ParentCID, name: e.Name}]; dupKey {
			s.indexDeleteLocked(prev.ParentCID, prev.Name, prev.ID)
			s.removeByIDLocked(prev)
			changed = true
		}
		s.byID[e.ID] = e
		s.indexPutLocked(e)
		s.accountEntryLocked(e, 1)
	}
	if purgedProbe > 0 {
		log.Printf("[staging] 启动自动清理 %d 个系统元数据垃圾暂存条目（._* / .DS_Store 等）", purgedProbe)
	}
	if changed {
		s.flushManifestNowLocked()
	}
}

// sweepOrphans 启动时清理不在 manifest 中的孤儿 .dat/.tmp 文件，防止异常退出后磁盘泄漏。
func (s *StagingStore) sweepOrphans() {
	active := make(map[string]struct{}, len(s.byID))
	for _, e := range s.byID {
		if e.LocalPath != "" {
			active[filepath.Clean(e.LocalPath)] = struct{}{}
		}
	}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return
	}
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if name == "manifest.json" {
			continue
		}
		if strings.HasSuffix(name, ".tmp") || strings.HasSuffix(name, ".dat") {
			full := filepath.Clean(filepath.Join(s.dir, name))
			if _, ok := active[full]; !ok {
				_ = os.Remove(full)
			}
		}
	}
}

func (s *StagingStore) cloneManifestEntriesLocked() []StagedEntry {
	entries := make([]StagedEntry, 0, len(s.byID))
	for _, e := range s.byID {
		if e.Deleted {
			continue
		}
		entries = append(entries, *e)
	}
	return entries
}

func marshalManifestEntries(entries []StagedEntry) []byte {
	// 使用紧凑 JSON，将万级暂存条目的 manifest 体积与序列化耗时降低约 3 倍。
	data, err := json.Marshal(stagingManifest{Entries: entries})
	if err != nil {
		return nil
	}
	return data
}

func (s *StagingStore) snapshotManifestLocked() (uint64, []StagedEntry) {
	s.manifestSeq++
	return s.manifestSeq, s.cloneManifestEntriesLocked()
}

func (s *StagingStore) writeManifestFile(seq uint64, data []byte) {
	if len(data) == 0 {
		return
	}
	s.manifestMu.Lock()
	defer s.manifestMu.Unlock()
	if seq < s.writtenSeq {
		return
	}

	tmpFile, err := os.CreateTemp(s.dir, "manifest-*.tmp")
	if err != nil {
		return
	}
	tmpName := tmpFile.Name()
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
		return
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
		return
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpName)
		return
	}
	// Windows 下并发杀软/读取扫描偶发短暂锁住 manifest.json，做 3 次短重试。
	var renameErr error
	for attempt := 0; attempt < 3; attempt++ {
		if renameErr = os.Rename(tmpName, s.manifestPath); renameErr == nil {
			s.writtenSeq = seq
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	_ = os.Remove(tmpName)
}

// scheduleManifestSaveLocked 防抖 500ms 异步落盘 manifest（高频元操作在锁外序列化并写盘，通过单调序号防止旧快照覆盖新状态）。
func (s *StagingStore) scheduleManifestSaveLocked() {
	if s.closed {
		return
	}
	s.manifestDirty = true
	if s.manifestTimer != nil {
		return
	}
	s.manifestTimer = time.AfterFunc(manifestFlushDelay, func() {
		s.mu.Lock()
		s.manifestTimer = nil
		if s.closed || !s.manifestDirty {
			s.mu.Unlock()
			return
		}
		s.manifestDirty = false
		seq, entries := s.snapshotManifestLocked()
		s.manifestWG.Add(1)
		s.mu.Unlock()
		defer s.manifestWG.Done()
		if data := marshalManifestEntries(entries); data != nil {
			s.writeManifestFile(seq, data)
		}
	})
}

// flushManifestNowLocked 仅在启动恢复修复阶段同步落盘，避免常规写入路径持锁写盘。
func (s *StagingStore) flushManifestNowLocked() {
	if s.manifestTimer != nil {
		s.manifestTimer.Stop()
		s.manifestTimer = nil
	}
	s.manifestDirty = false
	seq, entries := s.snapshotManifestLocked()
	if data := marshalManifestEntries(entries); data != nil {
		s.writeManifestFile(seq, data)
	}
}

func cloneStaged(e *StagedEntry) StagedEntry {
	return *e
}

// ToProviderEntry 将暂存条目转换为对外暴露的 provider.Entry。
func (e StagedEntry) ToProviderEntry() provider.Entry {
	id := e.RemoteID
	if id == "" {
		id = "staged:" + e.ID
	}
	return provider.Entry{
		ID:       id,
		Name:     e.Name,
		Size:     e.Size,
		IsDir:    false,
		PickCode: e.RemotePick,
		ModTime:  e.ModTime,
	}
}

// Lookup 按 (parentCID, name) 查询暂存条目（含墓碑判断）。
func (s *StagingStore) Lookup(parentCID, name string) (StagedEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byKey[stageKey{parentCID: normalizeCID(parentCID), name: name}]
	if !ok {
		return StagedEntry{}, false
	}
	return cloneStaged(e), true
}

// GetByID 按暂存 ID 查询条目。
func (s *StagingStore) GetByID(id string) (StagedEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byID[id]
	if !ok {
		return StagedEntry{}, false
	}
	return cloneStaged(e), true
}

// LocalPathByID 仅返回暂存条目的当前版本路径，避免热点写路径拷贝完整 StagedEntry。
func (s *StagingStore) LocalPathByID(id string) (string, bool) {
	s.mu.Lock()
	e, ok := s.byID[id]
	if !ok {
		s.mu.Unlock()
		return "", false
	}
	p := e.LocalPath
	s.mu.Unlock()
	return p, true
}

// ListDir 返回某目录下所有暂存覆盖条目（包含 Deleted 墓碑，供 Overlay 合并；O(当前目录条目数)）。
func (s *StagingStore) ListDir(parentCID string) []StagedEntry {
	parentCID = normalizeCID(parentCID)
	s.mu.Lock()
	defer s.mu.Unlock()
	sub := s.byParent[parentCID]
	if len(sub) == 0 {
		return nil
	}
	out := make([]StagedEntry, 0, len(sub))
	for _, e := range sub {
		out = append(out, cloneStaged(e))
	}
	return out
}

// ListDirty 返回所有待上传的 dirty 条目（按 ParentCID/Name 稳定排序，提升重启恢复时的目录缓存局部性）。
func (s *StagingStore) ListDirty() []StagedEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []StagedEntry
	for _, e := range s.byID {
		if !e.Deleted && e.Materialized && e.State == StagedDirty {
			out = append(out, cloneStaged(e))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ParentCID != out[j].ParentCID {
			return out[i].ParentCID < out[j].ParentCID
		}
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// checkCapacityForWriteLocked 检查未上传脏数据是否超过 maxBytes，必要时先同步淘汰 clean 热缓存。
// 热路径利用增量维护的 dirtyBytes/cleanBytes 实现 O(1) 判断，仅在触达容量上限时才扫描淘汰 clean 候选项。
func (s *StagingStore) checkCapacityForWriteLocked(additionalBytes int64) (toRemove []string, err error) {
	if s.maxBytes <= 0 {
		return nil, nil
	}
	if s.dirtyBytes+s.cleanBytes+additionalBytes <= s.maxBytes {
		return nil, nil
	}
	if s.cleanBytes > 0 {
		var cleanCandidates []*StagedEntry
		for _, e := range s.byID {
			if e.Deleted || !e.Materialized || e.State != StagedClean {
				continue
			}
			if e.OpenReaders == 0 && e.OpenWriters == 0 && s.pathRefs[e.LocalPath] == 0 {
				cleanCandidates = append(cleanCandidates, e)
			}
		}
		if len(cleanCandidates) > 0 {
			sort.Slice(cleanCandidates, func(i, j int) bool {
				return cleanCandidates[i].LastAccessAt.Before(cleanCandidates[j].LastAccessAt)
			})
			for _, c := range cleanCandidates {
				if s.dirtyBytes+s.cleanBytes+additionalBytes <= s.maxBytes {
					break
				}
				if p := s.releasePathLocked(c.LocalPath); p != "" {
					toRemove = append(toRemove, p)
				}
				s.removeByIDLocked(c)
				s.indexDeleteLocked(c.ParentCID, c.Name, c.ID)
			}
		}
	}
	if s.dirtyBytes+additionalBytes > s.maxBytes {
		return toRemove, ErrStagingFull
	}
	return toRemove, nil
}

// CreateOrReplace 创建新文件或打开覆盖写句柄（truncate=true 或旧路径正被只读快照/上传持有时自动分配新版本路径，避免破坏在途快照）。
func (s *StagingStore) CreateOrReplace(parentCID, name, remoteID string, truncate bool) (StagedEntry, error) {
	cp, f, err := s.CreateOrReplaceOpen(parentCID, name, remoteID, truncate)
	if f != nil {
		_ = f.Close()
	}
	return cp, err
}

// CreateOrReplaceOpen 与 CreateOrReplace 语义相同，但直接返回已打开的可写文件句柄，避免调用方重复 open/close。
func (s *StagingStore) CreateOrReplaceOpen(parentCID, name, remoteID string, truncate bool) (StagedEntry, *os.File, error) {
	parentCID = normalizeCID(parentCID)
	now := time.Now()
	s.mu.Lock()
	evictPaths, capErr := s.checkCapacityForWriteLocked(0)
	if capErr != nil {
		s.mu.Unlock()
		removeFilesBestEffort(evictPaths...)
		return StagedEntry{}, nil, capErr
	}

	k := stageKey{parentCID: parentCID, name: name}
	existing, ok := s.byKey[k]
	if ok && !existing.Deleted {
		var oldToDelete string
		var openFile *os.File
		writerReserved := false
		needCoW := !truncate && existing.Materialized && (s.pathRefs[existing.LocalPath] > 0 || existing.State == StagedUploading)
		if truncate {
			nextGen := existing.Generation + 1
			newPath := s.versionedPath(existing.ID, nextGen)
			f, err := os.OpenFile(newPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
			if err != nil {
				s.mu.Unlock()
				removeFilesBestEffort(evictPaths...)
				return StagedEntry{}, nil, err
			}
			openFile = f
			oldPath := existing.LocalPath
			s.mutateEntryLocked(existing, func() {
				existing.LocalPath = newPath
				existing.Size = 0
				existing.Materialized = true
				existing.RemotePick = ""
				existing.Generation = nextGen
				existing.ModTime = now
				existing.State = StagedWriting
				existing.LastError = ""
			})
			if oldPath != newPath {
				oldToDelete = s.releasePathLocked(oldPath)
			}
		} else if needCoW {
			oldPath := existing.LocalPath
			oldSize := existing.Size
			nextGen := existing.Generation + 1
			newPath := s.versionedPath(existing.ID, nextGen)
			origExisting := existing
			// 保护源路径在锁外复制期间不被删除，并预占写句柄阻断并发 MarkClean 立即释放
			s.pathRefs[oldPath]++
			origExisting.OpenWriters++
			writerReserved = true
			s.mu.Unlock()

			copyErr := copyFilePrefix(oldPath, newPath, oldSize)

			s.mu.Lock()
			if s.pathRefs[oldPath] > 0 {
				s.pathRefs[oldPath]--
			}
			var deferredOld string
			if s.pathRefs[oldPath] == 0 {
				delete(s.pathRefs, oldPath)
				if s.pendingDel[oldPath] {
					delete(s.pendingDel, oldPath)
					deferredOld = oldPath
				}
			}
			releaseOrigWriter := func() string {
				if origExisting.OpenWriters > 0 {
					origExisting.OpenWriters--
				}
				if origExisting.Deleted && origExisting.OpenWriters == 0 && origExisting.OpenReaders == 0 {
					s.removeByIDLocked(origExisting)
					return s.releasePathLocked(origExisting.LocalPath)
				}
				return ""
			}
			if copyErr != nil {
				extraDel := releaseOrigWriter()
				s.mu.Unlock()
				removeFilesBestEffort(append(evictPaths, newPath, deferredOld, extraDel)...)
				return StagedEntry{}, nil, copyErr
			}
			cur, stillOK := s.byKey[k]
			if !stillOK || cur.Deleted {
				extraDel := releaseOrigWriter()
				s.mu.Unlock()
				removeFilesBestEffort(append(evictPaths, newPath, deferredOld, extraDel)...)
				return StagedEntry{}, nil, ErrNotFound
			}
			if cur != origExisting {
				if extraDel := releaseOrigWriter(); extraDel != "" {
					evictPaths = append(evictPaths, extraDel)
				}
				writerReserved = false
			}
			existing = cur
			if existing.LocalPath == oldPath {
				s.mutateEntryLocked(existing, func() {
					existing.LocalPath = newPath
					existing.Generation = nextGen
					existing.State = StagedWriting
					existing.ModTime = now
					existing.LastError = ""
				})
				oldToDelete = s.releasePathLocked(oldPath)
			} else {
				evictPaths = append(evictPaths, newPath)
			}
			if deferredOld != "" && deferredOld != oldToDelete {
				evictPaths = append(evictPaths, deferredOld)
			}
		}
		if remoteID != "" && existing.RemoteID == "" {
			existing.RemoteID = remoteID
		}
		if !writerReserved {
			existing.OpenWriters++
		}
		existing.LastAccessAt = now
		s.scheduleManifestSaveLocked()
		cp := cloneStaged(existing)
		s.mu.Unlock()
		removeFilesBestEffort(append(evictPaths, oldToDelete)...)
		if openFile == nil {
			f, err := os.OpenFile(cp.LocalPath, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				s.CloseWriter(cp.ID)
				return StagedEntry{}, nil, err
			}
			openFile = f
		}
		return cp, openFile, nil
	}

	id := newStageID()
	localPath := s.versionedPath(id, 1)
	f, err := os.OpenFile(localPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		s.mu.Unlock()
		removeFilesBestEffort(evictPaths...)
		return StagedEntry{}, nil, err
	}

	e := &StagedEntry{
		ID:           id,
		ParentCID:    parentCID,
		Name:         name,
		LocalPath:    localPath,
		Size:         0,
		ModTime:      now,
		State:        StagedWriting,
		Generation:   1,
		OpenWriters:  1,
		RemoteID:     remoteID,
		LastAccessAt: now,
		Materialized: true,
	}
	s.byID[id] = e
	s.indexPutLocked(e)
	s.accountEntryLocked(e, 1)
	s.scheduleManifestSaveLocked()
	cp := cloneStaged(e)
	s.mu.Unlock()
	removeFilesBestEffort(evictPaths...)
	return cp, f, nil
}

// BeginLazyCopy 为远端已有文件注册惰性写时复制句柄；若已物化且正被快照/上传引用则先写时复制到新版本路径。
func (s *StagingStore) BeginLazyCopy(parentCID, name string, remote provider.Entry) (StagedEntry, error) {
	parentCID = normalizeCID(parentCID)
	now := time.Now()
	s.mu.Lock()

	k := stageKey{parentCID: parentCID, name: name}
	if existing, ok := s.byKey[k]; ok && !existing.Deleted {
		if existing.Materialized && (s.pathRefs[existing.LocalPath] > 0 || existing.State == StagedUploading) {
			oldPath := existing.LocalPath
			oldSize := existing.Size
			nextGen := existing.Generation + 1
			newPath := s.versionedPath(existing.ID, nextGen)
			origExisting := existing
			s.pathRefs[oldPath]++
			origExisting.OpenWriters++
			s.mu.Unlock()

			copyErr := copyFilePrefix(oldPath, newPath, oldSize)

			var toRemove []string
			s.mu.Lock()
			if s.pathRefs[oldPath] > 0 {
				s.pathRefs[oldPath]--
			}
			if s.pathRefs[oldPath] == 0 {
				delete(s.pathRefs, oldPath)
				if s.pendingDel[oldPath] {
					delete(s.pendingDel, oldPath)
					toRemove = append(toRemove, oldPath)
				}
			}
			releaseOrigWriter := func() {
				if origExisting.OpenWriters > 0 {
					origExisting.OpenWriters--
				}
				if origExisting.Deleted && origExisting.OpenWriters == 0 && origExisting.OpenReaders == 0 {
					s.removeByIDLocked(origExisting)
					if p := s.releasePathLocked(origExisting.LocalPath); p != "" {
						toRemove = append(toRemove, p)
					}
				}
			}
			if copyErr != nil {
				releaseOrigWriter()
				s.mu.Unlock()
				removeFilesBestEffort(append(toRemove, newPath)...)
				return StagedEntry{}, copyErr
			}
			cur, stillOK := s.byKey[k]
			if !stillOK || cur.Deleted {
				releaseOrigWriter()
				s.mu.Unlock()
				removeFilesBestEffort(append(toRemove, newPath)...)
				return StagedEntry{}, ErrNotFound
			}
			writerReserved := true
			if cur != origExisting {
				releaseOrigWriter()
				writerReserved = false
			}
			existing = cur
			if existing.LocalPath == oldPath {
				s.mutateEntryLocked(existing, func() {
					existing.LocalPath = newPath
					existing.Generation = nextGen
					existing.State = StagedWriting
					existing.ModTime = now
					existing.LastError = ""
				})
				if p := s.releasePathLocked(oldPath); p != "" {
					toRemove = append(toRemove, p)
				}
			} else {
				toRemove = append(toRemove, newPath)
			}
			if !writerReserved {
				existing.OpenWriters++
			}
			existing.LastAccessAt = now
			if existing.RemoteID == "" && remote.ID != "" {
				existing.RemoteID = remote.ID
			}
			if existing.RemotePick == "" && remote.PickCode != "" {
				existing.RemotePick = remote.PickCode
			}
			s.scheduleManifestSaveLocked()
			cp := cloneStaged(existing)
			s.mu.Unlock()
			removeFilesBestEffort(toRemove...)
			return cp, nil
		}
		existing.OpenWriters++
		existing.LastAccessAt = now
		if existing.RemoteID == "" && remote.ID != "" {
			existing.RemoteID = remote.ID
		}
		if existing.RemotePick == "" && remote.PickCode != "" {
			existing.RemotePick = remote.PickCode
		}
		cp := cloneStaged(existing)
		s.mu.Unlock()
		return cp, nil
	}

	id := newStageID()
	localPath := s.versionedPath(id, 0)
	f, err := os.OpenFile(localPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		s.mu.Unlock()
		return StagedEntry{}, err
	}
	_ = f.Close()

	e := &StagedEntry{
		ID:           id,
		ParentCID:    parentCID,
		Name:         name,
		LocalPath:    localPath,
		Size:         remote.Size,
		ModTime:      remote.ModTime,
		State:        StagedClean,
		Generation:   0,
		OpenWriters:  1,
		RemoteID:     remote.ID,
		RemotePick:   remote.PickCode,
		LastAccessAt: now,
		Materialized: false,
	}
	s.byID[id] = e
	s.indexPutLocked(e)
	s.accountEntryLocked(e, 1)
	cp := cloneStaged(e)
	s.mu.Unlock()
	return cp, nil
}

// ReplaceFromFile 用已经完整写入的本地临时文件原子替换目标暂存条目（避免 PUT 中途断连损坏现有文件）。
func (s *StagingStore) ReplaceFromFile(parentCID, name, remoteID, srcTempPath string, size int64) (StagedEntry, string, error) {
	parentCID = normalizeCID(parentCID)
	now := time.Now()
	s.mu.Lock()
	evictPaths, capErr := s.checkCapacityForWriteLocked(size)
	if capErr != nil {
		s.mu.Unlock()
		removeFilesBestEffort(evictPaths...)
		return StagedEntry{}, "", capErr
	}

	k := stageKey{parentCID: parentCID, name: name}
	var replacedTaskID string
	var oldToDelete string
	if existing, ok := s.byKey[k]; ok && !existing.Deleted {
		replacedTaskID = existing.UploadTaskID
		if remoteID == "" {
			remoteID = existing.RemoteID
		}
		s.mutateEntryLocked(existing, func() {
			existing.Deleted = true
		})
		if existing.OpenReaders == 0 && existing.OpenWriters == 0 {
			s.removeByIDLocked(existing)
			oldToDelete = s.releasePathLocked(existing.LocalPath)
		}
	}

	id := newStageID()
	dstPath := s.versionedPath(id, 1)
	if err := os.Rename(srcTempPath, dstPath); err != nil {
		s.mu.Unlock()
		removeFilesBestEffort(append(evictPaths, oldToDelete)...)
		return StagedEntry{}, replacedTaskID, err
	}
	e := &StagedEntry{
		ID:           id,
		ParentCID:    parentCID,
		Name:         name,
		LocalPath:    dstPath,
		Size:         size,
		ModTime:      now,
		State:        StagedDirty,
		Generation:   1,
		RemoteID:     remoteID,
		LastAccessAt: now,
		Materialized: true,
	}
	s.byID[id] = e
	s.indexPutLocked(e)
	s.accountEntryLocked(e, 1)
	s.scheduleManifestSaveLocked()
	cp := cloneStaged(e)
	s.mu.Unlock()
	removeFilesBestEffort(append(evictPaths, oldToDelete)...)
	return cp, replacedTaskID, nil
}

// MarkMaterialized 标记 Lazy CoW 条目已成功从远端物化到本地文件。
func (s *StagingStore) MarkMaterialized(id string, size int64) (StagedEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byID[id]
	if !ok {
		return StagedEntry{}, false
	}
	s.mutateEntryLocked(e, func() {
		e.Materialized = true
		e.Size = size
	})
	e.LastAccessAt = time.Now()
	s.scheduleManifestSaveLocked()
	return cloneStaged(e), true
}

// RecordWrite 记录一次本地写入成功，更新大小、修改时间、状态与 Generation。
func (s *StagingStore) RecordWrite(id string, newSize int64) (StagedEntry, bool) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byID[id]
	if !ok || e.Deleted {
		return StagedEntry{}, false
	}
	s.mutateEntryLocked(e, func() {
		if newSize > e.Size {
			e.Size = newSize
		}
		e.Materialized = true
		e.State = StagedWriting
	})
	e.Generation++
	e.ModTime = now
	e.LastAccessAt = now
	e.LastError = ""
	return cloneStaged(e), true
}

// RecordTruncate 截断暂存文件；若当前路径正被只读快照/上传持有则自动写时复制到新版本路径。
func (s *StagingStore) RecordTruncate(id string, size int64) (StagedEntry, error) {
	if size < 0 {
		return StagedEntry{}, errors.New("截断大小不能为负数")
	}
	now := time.Now()
	s.mu.Lock()
	e, ok := s.byID[id]
	if !ok || e.Deleted {
		s.mu.Unlock()
		return StagedEntry{}, ErrNotFound
	}
	curPath := e.LocalPath
	needCopy := s.pathRefs[curPath] > 0 || e.State == StagedUploading
	nextGen := e.Generation + 1
	targetPath := curPath
	if needCopy {
		targetPath = s.versionedPath(e.ID, nextGen)
		s.pathRefs[curPath]++
	}
	// 锁外复制/截断期间预占写句柄，阻断并发 MarkClean / PurgeClean / EvictIfNeeded 摘除或删盘
	e.OpenWriters++
	origEntry := e
	s.mu.Unlock()

	var ioErr error
	if needCopy {
		ioErr = copyFilePrefix(curPath, targetPath, size)
	} else {
		f, err := os.OpenFile(targetPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			ioErr = err
		} else {
			ioErr = f.Truncate(size)
			if closeErr := f.Close(); ioErr == nil {
				ioErr = closeErr
			}
		}
	}

	var toRemove []string
	s.mu.Lock()
	if origEntry.OpenWriters > 0 {
		origEntry.OpenWriters--
	}
	if needCopy {
		if s.pathRefs[curPath] > 0 {
			s.pathRefs[curPath]--
		}
		if s.pathRefs[curPath] == 0 {
			delete(s.pathRefs, curPath)
			if s.pendingDel[curPath] {
				delete(s.pendingDel, curPath)
				toRemove = append(toRemove, curPath)
			}
		}
	}
	cleanupDeletedOrig := func() {
		if origEntry.Deleted && origEntry.OpenWriters == 0 && origEntry.OpenReaders == 0 {
			s.removeByIDLocked(origEntry)
			if p := s.releasePathLocked(origEntry.LocalPath); p != "" {
				toRemove = append(toRemove, p)
			}
		}
	}
	if ioErr != nil {
		cleanupDeletedOrig()
		s.mu.Unlock()
		if needCopy {
			toRemove = append(toRemove, targetPath)
		}
		removeFilesBestEffort(toRemove...)
		return StagedEntry{}, ioErr
	}
	e, ok = s.byID[id]
	if !ok || e.Deleted {
		cleanupDeletedOrig()
		s.mu.Unlock()
		if needCopy {
			toRemove = append(toRemove, targetPath)
		}
		removeFilesBestEffort(toRemove...)
		return StagedEntry{}, ErrNotFound
	}
	if needCopy && e.LocalPath != targetPath {
		if old := s.releasePathLocked(e.LocalPath); old != "" {
			toRemove = append(toRemove, old)
		}
		e.LocalPath = targetPath
	}
	s.mutateEntryLocked(e, func() {
		e.Size = size
		e.Materialized = true
		if e.OpenWriters == 0 {
			e.State = StagedDirty
		} else {
			e.State = StagedWriting
		}
	})
	e.Generation = nextGen
	e.ModTime = now
	e.LastAccessAt = now
	e.LastError = ""
	s.scheduleManifestSaveLocked()
	cp := cloneStaged(e)
	s.mu.Unlock()
	removeFilesBestEffort(toRemove...)
	return cp, nil
}

func copyFilePrefix(srcPath, dstPath string, limit int64) error {
	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer dst.Close()
	if limit == 0 {
		return nil
	}
	src, err := os.Open(srcPath)
	if err != nil {
		if os.IsNotExist(err) {
			return dst.Truncate(limit)
		}
		return err
	}
	defer src.Close()
	if _, err := io.CopyN(dst, src, limit); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return dst.Truncate(limit)
}

// SetModTime 更新暂存条目修改时间。
func (s *StagingStore) SetModTime(parentCID, name string, mod time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byKey[stageKey{parentCID: normalizeCID(parentCID), name: name}]
	if !ok || e.Deleted {
		return false
	}
	e.ModTime = mod
	_ = os.Chtimes(e.LocalPath, mod, mod)
	return true
}

// CloseWriter 释放一个写句柄；当最后一个写句柄关闭且存在未上传修改时转为 dirty 并返回 needUpload=true。
func (s *StagingStore) CloseWriter(id string) (entry StagedEntry, needUpload bool) {
	now := time.Now()
	s.mu.Lock()
	e, ok := s.byID[id]
	if !ok {
		s.mu.Unlock()
		return StagedEntry{}, false
	}
	if e.OpenWriters > 0 {
		e.OpenWriters--
	}
	e.LastAccessAt = now
	if e.Deleted {
		var removePath string
		if e.OpenWriters == 0 && e.OpenReaders == 0 {
			removePath = s.releasePathLocked(e.LocalPath)
			s.removeByIDLocked(e)
		}
		cp := cloneStaged(e)
		s.mu.Unlock()
		removeFilesBestEffort(removePath)
		return cp, false
	}

	// Lazy CoW 打开但从未实际写入/截断：直接释放占位项，不触发上传。
	if !e.Materialized && e.Generation == 0 {
		var removePath string
		if e.OpenWriters == 0 && e.OpenReaders == 0 {
			s.removeByIDLocked(e)
			s.indexDeleteLocked(e.ParentCID, e.Name, e.ID)
			removePath = s.releasePathLocked(e.LocalPath)
		}
		cp := cloneStaged(e)
		s.mu.Unlock()
		removeFilesBestEffort(removePath)
		return cp, false
	}

	var statSize int64
	hasStat := false
	if info, err := os.Stat(e.LocalPath); err == nil {
		statSize = info.Size()
		hasStat = true
	}
	s.mutateEntryLocked(e, func() {
		if hasStat {
			e.Size = statSize
		}
		if e.OpenWriters == 0 && (e.State == StagedWriting || e.State == StagedDirty) {
			e.State = StagedDirty
			needUpload = true
		}
	})
	if needUpload {
		s.scheduleManifestSaveLocked()
	}
	cp := cloneStaged(e)
	s.mu.Unlock()
	return cp, needUpload
}

// OpenFileSnapshot 为后台上传器或 PinHeadTailAsync 锁定一个不可变的本地路径引用，
// 防止在上传或沉淀头尾分片期间文件被 LRU 淘汰、覆写或延迟删除；调用方必须调用返回的 release 函数。
func (s *StagingStore) OpenFileSnapshot(id string, expectedGen uint64) (localPath string, size int64, release func(), ok bool) {
	s.mu.Lock()
	e, exists := s.byID[id]
	if !exists || e.Deleted || !e.Materialized {
		s.mu.Unlock()
		return "", 0, nil, false
	}
	if expectedGen != 0 && e.Generation != expectedGen {
		s.mu.Unlock()
		return "", 0, nil, false
	}
	p := e.LocalPath
	sz := e.Size
	e.OpenReaders++
	s.pathRefs[p]++
	e.LastAccessAt = time.Now()
	s.mu.Unlock()

	var once sync.Once
	rel := func() {
		once.Do(func() {
			s.releaseSnapshotRef(id, p)
		})
	}
	return p, sz, rel, true
}

func (s *StagingStore) releaseSnapshotRef(id, p string) {
	var toRemove string
	s.mu.Lock()
	if s.pathRefs[p] > 0 {
		s.pathRefs[p]--
	}
	if s.pathRefs[p] == 0 {
		delete(s.pathRefs, p)
		if s.pendingDel[p] {
			delete(s.pendingDel, p)
			toRemove = p
		}
	}
	if e, ok := s.byID[id]; ok {
		if e.OpenReaders > 0 {
			e.OpenReaders--
		}
		e.LastAccessAt = time.Now()
		if e.Deleted && e.OpenReaders == 0 && e.OpenWriters == 0 {
			s.removeByIDLocked(e)
			if extra := s.releasePathLocked(e.LocalPath); extra != "" && extra != toRemove {
				s.mu.Unlock()
				removeFilesBestEffort(toRemove, extra)
				return
			}
		}
	}
	s.mu.Unlock()
	removeFilesBestEffort(toRemove)
}

// OpenReader 增加读句柄引用并绑定当前版本路径，防止本地热缓存文件在读取中被 LRU 淘汰或在版本切换后释放错路径。
func (s *StagingStore) OpenReader(id string) (entry StagedEntry, release func(), ok bool) {
	s.mu.Lock()
	e, exists := s.byID[id]
	if !exists || e.Deleted || !e.Materialized {
		s.mu.Unlock()
		return StagedEntry{}, nil, false
	}
	p := e.LocalPath
	e.OpenReaders++
	s.pathRefs[p]++
	e.LastAccessAt = time.Now()
	cp := cloneStaged(e)
	s.mu.Unlock()

	var once sync.Once
	rel := func() {
		once.Do(func() {
			s.releaseSnapshotRef(id, p)
		})
	}
	return cp, rel, true
}

// ReadAt 直接从已物化的本地 SSD 暂存文件按偏移读取。
func (s *StagingStore) ReadAt(id string, dst []byte, offset int64) (int, error) {
	localPath, _, release, ok := s.OpenFileSnapshot(id, 0)
	if !ok {
		return 0, ErrNotFound
	}
	defer release()

	f, err := os.Open(localPath)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	n, err := f.ReadAt(dst, offset)
	if errors.Is(err, io.EOF) {
		return n, nil
	}
	return n, err
}

// Rename 原子替换暂存视图中的键名（用于 .tmp -> rename 零拷贝保存）。
func (s *StagingStore) Rename(srcParentCID, srcName, dstParentCID, dstName, dstRemoteID string) (newEntry StagedEntry, replacedTaskID string, ok bool) {
	srcParentCID = normalizeCID(srcParentCID)
	dstParentCID = normalizeCID(dstParentCID)
	srcKey := stageKey{parentCID: srcParentCID, name: srcName}
	dstKey := stageKey{parentCID: dstParentCID, name: dstName}

	var toRemove string
	s.mu.Lock()
	src, exists := s.byKey[srcKey]
	if !exists || src.Deleted {
		s.mu.Unlock()
		return StagedEntry{}, "", false
	}
	if srcKey == dstKey {
		cp := cloneStaged(src)
		s.mu.Unlock()
		return cp, "", true
	}

	prevRemoteID := dstRemoteID
	if dst, dstExists := s.byKey[dstKey]; dstExists && dst.ID != src.ID {
		if dst.UploadTaskID != "" {
			replacedTaskID = dst.UploadTaskID
		}
		if dst.RemoteID != "" {
			prevRemoteID = dst.RemoteID
		}
		s.mutateEntryLocked(dst, func() {
			dst.Deleted = true
		})
		if dst.OpenReaders == 0 && dst.OpenWriters == 0 {
			s.removeByIDLocked(dst)
			toRemove = s.releasePathLocked(dst.LocalPath)
		}
	}

	s.indexDeleteLocked(srcParentCID, srcName, src.ID)
	src.ParentCID = dstParentCID
	src.Name = dstName
	src.RemoteID = prevRemoteID
	src.RemotePick = ""
	src.Generation++
	src.ModTime = time.Now()
	src.LastAccessAt = src.ModTime
	if src.Materialized && src.State != StagedWriting {
		s.mutateEntryLocked(src, func() {
			src.State = StagedDirty
		})
	}
	s.indexPutLocked(src)
	s.scheduleManifestSaveLocked()
	cp := cloneStaged(src)
	s.mu.Unlock()
	removeFilesBestEffort(toRemove)
	return cp, replacedTaskID, true
}

// Remove 移除暂存视图中的条目（若还有句柄或上传快照打开则延迟物理删除）。
func (s *StagingStore) Remove(parentCID, name string) (StagedEntry, bool) {
	parentCID = normalizeCID(parentCID)
	k := stageKey{parentCID: parentCID, name: name}
	s.mu.Lock()
	e, ok := s.byKey[k]
	if !ok {
		s.mu.Unlock()
		return StagedEntry{}, false
	}
	cp := cloneStaged(e)
	s.indexDeleteLocked(parentCID, name, e.ID)
	s.mutateEntryLocked(e, func() {
		e.Deleted = true
	})
	var removePath string
	if e.OpenReaders == 0 && e.OpenWriters == 0 {
		s.removeByIDLocked(e)
		removePath = s.releasePathLocked(e.LocalPath)
	}
	s.scheduleManifestSaveLocked()
	s.mu.Unlock()
	removeFilesBestEffort(removePath)
	return cp, true
}

// RemoveByParentCID 在目录被删除时级联清理该目录下所有暂存条目（O(当前目录条目数)），返回被清理的条目列表以便取消在途上传。
func (s *StagingStore) RemoveByParentCID(parentCID string) []StagedEntry {
	parentCID = normalizeCID(parentCID)
	s.mu.Lock()
	sub := s.byParent[parentCID]
	if len(sub) == 0 {
		s.mu.Unlock()
		return nil
	}
	removed := make([]StagedEntry, 0, len(sub))
	var removePaths []string
	for name, e := range sub {
		removed = append(removed, cloneStaged(e))
		delete(s.byKey, stageKey{parentCID: parentCID, name: name})
		s.mutateEntryLocked(e, func() {
			e.Deleted = true
		})
		if e.OpenReaders == 0 && e.OpenWriters == 0 {
			s.removeByIDLocked(e)
			if p := s.releasePathLocked(e.LocalPath); p != "" {
				removePaths = append(removePaths, p)
			}
		}
	}
	delete(s.byParent, parentCID)
	if len(removed) > 0 {
		s.scheduleManifestSaveLocked()
	}
	s.mu.Unlock()
	removeFilesBestEffort(removePaths...)
	return removed
}

// MarkUploading 标记某一代暂存文件开始上传。
func (s *StagingStore) MarkUploading(id string, gen uint64, taskID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byID[id]
	if !ok || e.Deleted || e.Generation != gen || e.OpenWriters > 0 {
		return false
	}
	s.mutateEntryLocked(e, func() {
		e.State = StagedUploading
	})
	e.UploadTaskID = taskID
	e.LastError = ""
	s.scheduleManifestSaveLocked()
	return true
}

// MarkClean 仅当 Generation 未变更且无活跃写句柄时标记为已同步热缓存（防止旧上传覆盖新写入）。
// 若开启 purgeAfterUpload，立即从目录视图摘除并在所有活跃快照/读引用归零后物理删除本地 .dat。
func (s *StagingStore) MarkClean(id string, gen uint64, remoteID, remotePick string) bool {
	s.mu.Lock()
	e, ok := s.byID[id]
	if !ok || e.Deleted || e.Generation != gen || e.OpenWriters > 0 {
		s.mu.Unlock()
		return false
	}
	if s.purgeAfterUpload {
		s.indexDeleteLocked(e.ParentCID, e.Name, e.ID)
		s.mutateEntryLocked(e, func() {
			e.Deleted = true
		})
		var removePath string
		if e.OpenReaders == 0 && e.OpenWriters == 0 {
			s.removeByIDLocked(e)
			removePath = s.releasePathLocked(e.LocalPath)
		}
		s.scheduleManifestSaveLocked()
		s.mu.Unlock()
		removeFilesBestEffort(removePath)
		return true
	}
	s.mutateEntryLocked(e, func() {
		e.State = StagedClean
	})
	e.RemoteID = remoteID
	e.RemotePick = remotePick
	e.LastError = ""
	e.LastAccessAt = time.Now()
	s.scheduleManifestSaveLocked()
	s.mu.Unlock()
	s.EvictIfNeeded()
	return true
}

// MarkDirty 将条目重置为 dirty（如取消上传后重新等待或重排）。
func (s *StagingStore) MarkDirty(id string, gen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byID[id]
	if !ok || e.Deleted || e.Generation != gen {
		return false
	}
	if e.OpenWriters == 0 {
		s.mutateEntryLocked(e, func() {
			e.State = StagedDirty
		})
		s.scheduleManifestSaveLocked()
	}
	return true
}

// MarkError 记录上传失败原因，保留本地文件以便继续读写和重试。
func (s *StagingStore) MarkError(id string, gen uint64, msg string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byID[id]
	if !ok || e.Deleted || e.Generation != gen {
		return false
	}
	s.mutateEntryLocked(e, func() {
		e.State = StagedError
	})
	e.LastError = msg
	s.scheduleManifestSaveLocked()
	return true
}

// EvictIfNeeded 按 LRU 仅淘汰无活跃句柄或快照引用的 clean 热缓存条目至上限 85%。
// 未超限时利用增量字节统计 O(1) 返回，避免每完成一个文件都全表扫描万级条目。
func (s *StagingStore) EvictIfNeeded() {
	s.mu.Lock()
	if s.maxBytes <= 0 || s.evicting || s.dirtyBytes+s.cleanBytes <= s.maxBytes {
		s.mu.Unlock()
		return
	}
	var candidates []*StagedEntry
	for _, e := range s.byID {
		if e.Deleted || !e.Materialized {
			continue
		}
		if e.State == StagedClean && e.OpenReaders == 0 && e.OpenWriters == 0 && s.pathRefs[e.LocalPath] == 0 {
			candidates = append(candidates, e)
		}
	}
	if len(candidates) == 0 {
		s.mu.Unlock()
		return
	}
	s.evicting = true
	target := int64(float64(s.maxBytes) * 0.85)
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].LastAccessAt.Before(candidates[j].LastAccessAt)
	})
	var toRemove []string
	for _, e := range candidates {
		if s.dirtyBytes+s.cleanBytes <= target {
			break
		}
		if p := s.releasePathLocked(e.LocalPath); p != "" {
			toRemove = append(toRemove, p)
		}
		s.removeByIDLocked(e)
		s.indexDeleteLocked(e.ParentCID, e.Name, e.ID)
	}
	if len(toRemove) > 0 {
		s.scheduleManifestSaveLocked()
	}
	s.evicting = false
	s.mu.Unlock()

	removeFilesBestEffort(toRemove...)
}

// Stats 返回暂存热缓存统计指标（O(1)）。
func (s *StagingStore) Stats() StagingStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return StagingStats{
		Dir:        s.dir,
		UsedBytes:  s.dirtyBytes + s.cleanBytes,
		MaxBytes:   s.maxBytes,
		Entries:    s.entriesCnt,
		DirtyCount: s.dirtyCnt,
		CleanCount: s.cleanCnt,
		ErrorCount: s.errorCnt,
	}
}

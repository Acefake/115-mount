package vfs

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
)

// StagedState 描述本地暂存条目的同步生命周期状态。
type StagedState string

const (
	StagedWriting   StagedState = "writing"
	StagedDirty     StagedState = "dirty"
	StagedUploading StagedState = "uploading"
	StagedClean     StagedState = "clean"
	StagedError     StagedState = "error"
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
	Entries []*StagedEntry `json:"entries"`
}

// StagingStore 管理共享的本地高速写回暂存盘视图（FUSE、WebDAV 与上传队列共用）。
type StagingStore struct {
	mu           sync.Mutex
	dir          string
	maxBytes     int64
	byID         map[string]*StagedEntry
	byKey        map[stageKey]*StagedEntry
	manifestPath string
	evicting     bool
}

// NewStagingStore 初始化暂存目录并从 manifest.json 恢复未完成的写入条目。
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
		manifestPath: filepath.Join(dir, "manifest.json"),
	}
	s.loadManifest()
	return s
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

func normalizeCID(cid string) string {
	if cid == "" {
		return "0"
	}
	return cid
}

func newStageID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return fmt.Sprintf("st-%d-%s", time.Now().UnixMilli(), hex.EncodeToString(b))
}

func (s *StagingStore) loadManifest() {
	data, err := os.ReadFile(s.manifestPath)
	if err != nil {
		return
	}
	var m stagingManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return
	}
	changed := false
	for _, e := range m.Entries {
		if e == nil || e.ID == "" || e.Name == "" {
			continue
		}
		e.ParentCID = normalizeCID(e.ParentCID)
		if e.Deleted {
			continue
		}
		if e.LocalPath == "" {
			e.LocalPath = filepath.Join(s.dir, e.ID+".dat")
		}
		info, err := os.Stat(e.LocalPath)
		if err != nil {
			changed = true
			continue
		}
		e.Size = info.Size()
		e.OpenReaders = 0
		e.OpenWriters = 0
		// 崩溃恢复：未完成的写入/上传统一转为 dirty，等待队列重新调度。
		if e.State == StagedWriting || e.State == StagedUploading {
			e.State = StagedDirty
			changed = true
		}
		if !e.Materialized && e.State != StagedClean {
			// 未物化的 Lazy CoW 临时项无需恢复
			_ = os.Remove(e.LocalPath)
			changed = true
			continue
		}
		s.byID[e.ID] = e
		s.byKey[stageKey{parentCID: e.ParentCID, name: e.Name}] = e
	}
	if changed {
		s.saveManifestLocked()
	}
}

func (s *StagingStore) saveManifestLocked() {
	entries := make([]*StagedEntry, 0, len(s.byID))
	for _, e := range s.byID {
		if e.Deleted {
			continue
		}
		cp := *e
		entries = append(entries, &cp)
	}
	data, err := json.MarshalIndent(stagingManifest{Entries: entries}, "", "  ")
	if err != nil {
		return
	}
	tmp := s.manifestPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		_ = os.Remove(tmp)
		return
	}
	_ = os.Rename(tmp, s.manifestPath)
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

// ListDir 返回某目录下所有暂存覆盖条目（包含 Deleted 墓碑，供 Overlay 合并）。
func (s *StagingStore) ListDir(parentCID string) []StagedEntry {
	parentCID = normalizeCID(parentCID)
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []StagedEntry
	for _, e := range s.byKey {
		if e.ParentCID == parentCID {
			out = append(out, cloneStaged(e))
		}
	}
	return out
}

// ListDirty 返回所有待上传的 dirty 条目（用于启动恢复调度）。
func (s *StagingStore) ListDirty() []StagedEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []StagedEntry
	for _, e := range s.byID {
		if !e.Deleted && e.Materialized && e.State == StagedDirty {
			out = append(out, cloneStaged(e))
		}
	}
	return out
}

// CreateOrReplace 创建新文件或打开覆盖写句柄（truncate=true 时立即清空为 0 字节并物化）。
func (s *StagingStore) CreateOrReplace(parentCID, name, remoteID string, truncate bool) (StagedEntry, error) {
	parentCID = normalizeCID(parentCID)
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()

	k := stageKey{parentCID: parentCID, name: name}
	existing, ok := s.byKey[k]
	if ok && !existing.Deleted {
		if truncate {
			f, err := os.OpenFile(existing.LocalPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
			if err != nil {
				return StagedEntry{}, err
			}
			_ = f.Close()
			existing.Size = 0
			existing.Materialized = true
			existing.RemotePick = ""
			existing.Generation++
			existing.ModTime = now
			existing.State = StagedWriting
			existing.LastError = ""
		}
		if remoteID != "" && existing.RemoteID == "" {
			existing.RemoteID = remoteID
		}
		existing.OpenWriters++
		existing.LastAccessAt = now
		s.saveManifestLocked()
		return cloneStaged(existing), nil
	}

	id := newStageID()
	localPath := filepath.Join(s.dir, id+".dat")
	f, err := os.OpenFile(localPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return StagedEntry{}, err
	}
	_ = f.Close()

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
	s.byKey[k] = e
	s.saveManifestLocked()
	return cloneStaged(e), nil
}

// BeginLazyCopy 为远端已有文件注册惰性写时复制句柄；未发生真实写入前不会下载远端数据。
func (s *StagingStore) BeginLazyCopy(parentCID, name string, remote provider.Entry) (StagedEntry, error) {
	parentCID = normalizeCID(parentCID)
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()

	k := stageKey{parentCID: parentCID, name: name}
	if existing, ok := s.byKey[k]; ok && !existing.Deleted {
		existing.OpenWriters++
		existing.LastAccessAt = now
		if existing.RemoteID == "" && remote.ID != "" {
			existing.RemoteID = remote.ID
		}
		if existing.RemotePick == "" && remote.PickCode != "" {
			existing.RemotePick = remote.PickCode
		}
		return cloneStaged(existing), nil
	}

	id := newStageID()
	localPath := filepath.Join(s.dir, id+".dat")
	f, err := os.OpenFile(localPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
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
	s.byKey[k] = e
	return cloneStaged(e), nil
}

// ReplaceFromFile 用已经完整写入的本地临时文件原子替换目标暂存条目（避免 PUT 中途断连损坏现有文件）。
func (s *StagingStore) ReplaceFromFile(parentCID, name, remoteID, srcTempPath string, size int64) (StagedEntry, string, error) {
	parentCID = normalizeCID(parentCID)
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()

	k := stageKey{parentCID: parentCID, name: name}
	var replacedTaskID string
	if existing, ok := s.byKey[k]; ok && !existing.Deleted {
		replacedTaskID = existing.UploadTaskID
		if remoteID == "" {
			remoteID = existing.RemoteID
		}
		existing.Deleted = true
		if existing.OpenReaders == 0 && existing.OpenWriters == 0 {
			delete(s.byID, existing.ID)
			_ = os.Remove(existing.LocalPath)
		}
	}

	id := newStageID()
	dstPath := filepath.Join(s.dir, id+".dat")
	if err := os.Rename(srcTempPath, dstPath); err != nil {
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
	s.byKey[k] = e
	s.saveManifestLocked()
	return cloneStaged(e), replacedTaskID, nil
}

// MarkMaterialized 标记 Lazy CoW 条目已成功从远端物化到本地文件。
func (s *StagingStore) MarkMaterialized(id string, size int64) (StagedEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byID[id]
	if !ok {
		return StagedEntry{}, false
	}
	e.Materialized = true
	e.Size = size
	e.LastAccessAt = time.Now()
	s.saveManifestLocked()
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
	if newSize > e.Size {
		e.Size = newSize
	}
	e.Materialized = true
	e.State = StagedWriting
	e.Generation++
	e.ModTime = now
	e.LastAccessAt = now
	e.LastError = ""
	return cloneStaged(e), true
}

// RecordTruncate 截断暂存文件（若尚未物化则直接置为已物化并由调用方决定是否先拷贝前段）。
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
	localPath := e.LocalPath
	s.mu.Unlock()

	f, err := os.OpenFile(localPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return StagedEntry{}, err
	}
	if err := f.Truncate(size); err != nil {
		_ = f.Close()
		return StagedEntry{}, err
	}
	_ = f.Close()

	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok = s.byID[id]
	if !ok {
		return StagedEntry{}, ErrNotFound
	}
	e.Size = size
	e.Materialized = true
	e.State = StagedWriting
	e.Generation++
	e.ModTime = now
	e.LastAccessAt = now
	e.LastError = ""
	s.saveManifestLocked()
	return cloneStaged(e), nil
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
		if e.OpenWriters == 0 && e.OpenReaders == 0 {
			localPath := e.LocalPath
			delete(s.byID, id)
			s.mu.Unlock()
			_ = os.Remove(localPath)
			return StagedEntry{}, false
		}
		cp := cloneStaged(e)
		s.mu.Unlock()
		return cp, false
	}

	// Lazy CoW 打开但从未实际写入/截断：直接释放占位项，不触发上传。
	if !e.Materialized && e.Generation == 0 {
		if e.OpenWriters == 0 && e.OpenReaders == 0 {
			delete(s.byID, id)
			delete(s.byKey, stageKey{parentCID: e.ParentCID, name: e.Name})
			localPath := e.LocalPath
			s.mu.Unlock()
			_ = os.Remove(localPath)
			return StagedEntry{}, false
		}
		cp := cloneStaged(e)
		s.mu.Unlock()
		return cp, false
	}

	if info, err := os.Stat(e.LocalPath); err == nil {
		e.Size = info.Size()
	}
	if e.OpenWriters == 0 && e.State == StagedWriting {
		e.State = StagedDirty
		needUpload = true
		s.saveManifestLocked()
	}
	cp := cloneStaged(e)
	s.mu.Unlock()
	return cp, needUpload
}

// OpenReader 增加读句柄引用，防止本地热缓存文件在读取中被 LRU 淘汰。
func (s *StagingStore) OpenReader(id string) (StagedEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byID[id]
	if !ok || e.Deleted || !e.Materialized {
		return StagedEntry{}, false
	}
	e.OpenReaders++
	e.LastAccessAt = time.Now()
	return cloneStaged(e), true
}

// CloseReader 释放读句柄引用。
func (s *StagingStore) CloseReader(id string) {
	s.mu.Lock()
	e, ok := s.byID[id]
	if !ok {
		s.mu.Unlock()
		return
	}
	if e.OpenReaders > 0 {
		e.OpenReaders--
	}
	e.LastAccessAt = time.Now()
	if e.Deleted && e.OpenReaders == 0 && e.OpenWriters == 0 {
		localPath := e.LocalPath
		delete(s.byID, id)
		s.mu.Unlock()
		_ = os.Remove(localPath)
		return
	}
	s.mu.Unlock()
}

// ReadAt 直接从已物化的本地 SSD 暂存文件按偏移读取。
func (s *StagingStore) ReadAt(id string, dst []byte, offset int64) (int, error) {
	s.mu.Lock()
	e, ok := s.byID[id]
	if !ok || e.Deleted || !e.Materialized {
		s.mu.Unlock()
		return 0, ErrNotFound
	}
	localPath := e.LocalPath
	e.LastAccessAt = time.Now()
	s.mu.Unlock()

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

	s.mu.Lock()
	defer s.mu.Unlock()
	src, exists := s.byKey[srcKey]
	if !exists || src.Deleted {
		return StagedEntry{}, "", false
	}
	if srcKey == dstKey {
		return cloneStaged(src), "", true
	}

	prevRemoteID := dstRemoteID
	if dst, dstExists := s.byKey[dstKey]; dstExists && dst.ID != src.ID {
		if dst.UploadTaskID != "" {
			replacedTaskID = dst.UploadTaskID
		}
		if dst.RemoteID != "" {
			prevRemoteID = dst.RemoteID
		}
		dst.Deleted = true
		if dst.OpenReaders == 0 && dst.OpenWriters == 0 {
			delete(s.byID, dst.ID)
			_ = os.Remove(dst.LocalPath)
		}
	}

	delete(s.byKey, srcKey)
	src.ParentCID = dstParentCID
	src.Name = dstName
	if prevRemoteID != "" {
		src.RemoteID = prevRemoteID
	}
	src.RemotePick = ""
	src.Generation++
	src.ModTime = time.Now()
	src.LastAccessAt = src.ModTime
	if src.Materialized && src.State != StagedWriting {
		src.State = StagedDirty
	}
	s.byKey[dstKey] = src
	s.saveManifestLocked()
	return cloneStaged(src), replacedTaskID, true
}

// Remove 移除暂存视图中的条目（若还有句柄打开则延迟物理删除）。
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
	delete(s.byKey, k)
	e.Deleted = true
	var removePath string
	if e.OpenReaders == 0 && e.OpenWriters == 0 {
		delete(s.byID, e.ID)
		removePath = e.LocalPath
	}
	s.saveManifestLocked()
	s.mu.Unlock()
	if removePath != "" {
		_ = os.Remove(removePath)
	}
	return cp, true
}

// MarkUploading 标记某一代暂存文件开始上传。
func (s *StagingStore) MarkUploading(id string, gen uint64, taskID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byID[id]
	if !ok || e.Deleted || e.Generation != gen || e.OpenWriters > 0 {
		return false
	}
	e.State = StagedUploading
	e.UploadTaskID = taskID
	e.LastError = ""
	s.saveManifestLocked()
	return true
}

// MarkClean 仅当 Generation 未变更且无活跃写句柄时标记为已同步热缓存（防止旧上传覆盖新写入）。
func (s *StagingStore) MarkClean(id string, gen uint64, remoteID, remotePick string) bool {
	s.mu.Lock()
	e, ok := s.byID[id]
	if !ok || e.Deleted || e.Generation != gen || e.OpenWriters > 0 {
		s.mu.Unlock()
		return false
	}
	e.State = StagedClean
	e.RemoteID = remoteID
	e.RemotePick = remotePick
	e.LastError = ""
	e.LastAccessAt = time.Now()
	s.saveManifestLocked()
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
		e.State = StagedDirty
		s.saveManifestLocked()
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
	e.State = StagedError
	e.LastError = msg
	s.saveManifestLocked()
	return true
}

// EvictIfNeeded 按 LRU 仅淘汰无活跃句柄占用的 clean 热缓存条目至上限 85%。
func (s *StagingStore) EvictIfNeeded() {
	s.mu.Lock()
	if s.maxBytes <= 0 || s.evicting {
		s.mu.Unlock()
		return
	}
	var total int64
	var candidates []*StagedEntry
	for _, e := range s.byID {
		if e.Deleted || !e.Materialized {
			continue
		}
		total += e.Size
		if e.State == StagedClean && e.OpenReaders == 0 && e.OpenWriters == 0 {
			candidates = append(candidates, e)
		}
	}
	if total <= s.maxBytes {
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
		if total <= target {
			break
		}
		total -= e.Size
		toRemove = append(toRemove, e.LocalPath)
		delete(s.byID, e.ID)
		k := stageKey{parentCID: e.ParentCID, name: e.Name}
		if cur, ok := s.byKey[k]; ok && cur.ID == e.ID {
			delete(s.byKey, k)
		}
	}
	if len(toRemove) > 0 {
		s.saveManifestLocked()
	}
	s.evicting = false
	s.mu.Unlock()

	for _, p := range toRemove {
		_ = os.Remove(p)
	}
}

// Stats 返回暂存热缓存统计指标。
func (s *StagingStore) Stats() StagingStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := StagingStats{
		Dir:      s.dir,
		MaxBytes: s.maxBytes,
	}
	for _, e := range s.byID {
		if e.Deleted || !e.Materialized {
			continue
		}
		st.Entries++
		st.UsedBytes += e.Size
		switch e.State {
		case StagedDirty, StagedWriting, StagedUploading:
			st.DirtyCount++
		case StagedClean:
			st.CleanCount++
		case StagedError:
			st.ErrorCount++
		}
	}
	return st
}

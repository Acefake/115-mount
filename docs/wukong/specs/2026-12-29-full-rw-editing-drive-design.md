# 全功能可读写剪辑盘设计规格

| 下游消费者 | 消费章节 |
| --- | --- |
| `write-plan` | 第 1–5 节（架构、核心数据结构、模块边界与错误处理） |
| `run-plan` | 第 2–5 节（接口签名、并发/安全不变量、验证矩阵） |
| `ask-review` | 第 3–5 节（同名无损替换、Lazy CoW、STS 刷新、回滚与边界） |

## 1. 目标与背景

当前 `115-mount` 默认开启只读防误删锁，且写路径存在两大缺口：
1. 后台上传仅实现旧版简化秒传（`sampleinitupload.php`），缺少 115 v4.0 EC115 秒传（含 `sign_key`/`sign_val` 区间二次校验）与阿里云 OSS 常规分片上传。
2. FUSE/WinFsp 缺少 `Truncate` / `Flush` / `Fsync` / `Utimens` / `Chmod` / `Chown` 回调，不支持修改已有文件、0 字节文件会被丢弃，新创建未上传文件在 `Getattr` 中返回 `ENOENT`。

本设计目标是将 `115-mount` 升级为面向**视频剪辑高频高速读写**的全功能读写盘：
- 剪辑软件与资源管理器写入直接落本地高速 SSD 暂存盘（同步 0ms 返回）。
- 读写共享同一份本地写回暂存视图 `StagingStore`，写入中/待上传/已上传热缓存均走本地 SSD 直读。
- 后台防抖合并高频保存与 `.tmp → rename` 原子保存，并发上传先走 115 v4.0 秒传，未命中则走自研高速 OSS 分片管道。
- 管理页支持一键切换挂载点只读/可读写、编辑已有挂载点、查看上传进度/速率并支持取消/重试/清空已完成。

## 2. 总体架构与数据流

```
FUSE/WinFsp & WebDAV
        │
        ▼
  vfs.FS + StagingStore (按 (ParentCID, Name) 索引 + manifest.json)
   ├─ 写：直接落 <staging_dir>/<id>.dat → 句柄全关闭后防抖 → 通知 upload.Queue
   ├─ 读：优先命中 StagingStore 本地热副本（writing/dirty/uploading/clean），未命中回落 L1 → L2(.pin) → L3 Range
   └─ 沉淀：上传成功后置 clean 保留热缓存（LRU 淘汰仅针对无句柄占用的 clean 项），异步将首尾 4MB 写入 L2 .pin
        │
        ▼
  upload.Queue (多文件并发工作池 + 防抖 + 取消 + 实时速率)
        │
        ▼
  pan115.UploadBackend (DriverUploader)
   ├─ 复用 github.com/SheltonZhu/115driver 协议层：CredentialFromCookie / RapidUpload / GetOSSToken / OssOption
   ├─ 同名无损替换：远端已存在同名文件时先传临时名 .__115m_<short>_<name> → 删旧移回收站 → 重命名
   └─ 自研 OSS 分片上传器：<=16MB 单次 PutObject；大文件 InitiateMultipartUpload (EnableSha1 + Sequential)，
      自适应大分片（默认 16MB，确保 <=10000 片）+ 双缓冲预读 + STS 过期自动重建客户端重试 + ctx 取消 Abort
```

## 3. 核心数据结构与接口

### 3.1 `internal/vfs/staging.go`

```go
type StagedState string

const (
	StagedWriting   StagedState = "writing"
	StagedDirty     StagedState = "dirty"
	StagedUploading StagedState = "uploading"
	StagedClean     StagedState = "clean"
	StagedError     StagedState = "error"
)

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
	Deleted      bool        `json:"deleted,omitempty"` // 墓碑标记：本地已删但远端可能仍存在或正在删除
}
```

关键方法：
- `NewStagingStore(dir string, maxBytes int64) *StagingStore`：初始化目录并从 `manifest.json` 恢复；崩溃前的 `writing` / `dirty` / `uploading` 统一恢复为 `dirty`（`OpenWriters=0`, `OpenReaders=0`）。
- `Lookup(parentCID, name string) (StagedEntry, bool)` / `ListDir(parentCID string) []StagedEntry`
- `CreateOrReplace(parentCID, name, remoteID string, truncate bool) (StagedEntry, error)`
- `BeginLazyCopy(parentCID, name string, remote provider.Entry) (StagedEntry, error)`（仅供写句柄创建，未调用 `Materialize` 前不拉取远端数据）
- `WriteAt / ReadAt / Truncate / SetModTime / OpenReader / CloseReader / CloseWriter`
- `Rename(srcParentCID, srcName, dstParentCID, dstName string) (oldEntry, newEntry StagedEntry, ok bool, err error)`
- `Remove(parentCID, name string) (StagedEntry, bool)`
- `MarkUploading(id string, gen uint64, taskID string) bool`
- `MarkClean(id string, gen uint64, remoteID, remotePick string) bool`（仅当 `Generation == gen` 时生效，防止旧上传覆盖新写入）
- `MarkError(id string, gen uint64, msg string) bool`
- `EvictIfNeeded()`：仅淘汰 `State == StagedClean && OpenReaders == 0 && OpenWriters == 0`，按 `LastAccessAt` LRU 淘汰至 85% 上限。
- `Stats() StagingStats`：`UsedBytes`, `MaxBytes`, `Entries`, `DirtyCount`, `CleanCount`, `ErrorCount`。

### 3.2 `internal/pan115/uploader.go`

```go
type UploadProgress struct {
	Stage    string `json:"stage"` // hashing | rapid_check | uploading | completing
	Uploaded int64  `json:"uploaded"`
	Total    int64  `json:"total"`
	SpeedBPS int64  `json:"speed_bps"`
}

type UploadResult struct {
	FileID   string
	PickCode string
	SHA1     string
	RapidHit bool
}

type UploadBackend interface {
	UploadFile(ctx context.Context, parentCID, fileName, localPath string,
		onProgress func(UploadProgress)) (UploadResult, error)
}
```

### 3.3 `internal/config/config.go` 新增字段

- `StagingDir string`（`staging_dir`，默认与 `disk_cache_dir` 同级 `staging` 目录）
- `StagingMaxGB int`（`staging_max_gb`，默认 `50`）
- `UploadConcurrency int`（`upload_concurrency`，默认 `2`）
- `UploadPartMB int`（`upload_part_mb`，默认 `16`）
- `UploadDebounceMS int`（`upload_debounce_ms`，默认 `2000`）
- `UseInternalOSS bool`（`use_internal_oss`，默认 `false`）

## 4. 关键边界与不变量

1. **同名无损替换**：上传前检测目标 `parentCID` 是否已有同名远端文件 `oldID`（注意跳过本次上传用的临时名）。若存在，先以 `.__115m_<8hex>_<fileName>` 上传并确认拿到 `newID`，再 `Delete(parentCID, oldID)`（移入回收站），再 `Rename(newID, fileName)`，最后失效 `parentCID` 目录缓存。若无同名，直接以原名上传。
2. **Generation 防竞争**：每次写入/截断/重命名均递增 `Generation`。上传完成回调仅当 `entry.Generation == task.Generation` 时才置 `clean` 并触发头尾 `.pin` 沉淀；否则保留 `dirty` 等待新版本上传。
3. **OSS 分片上传可靠性**：
   - 分片大小默认 `upload_part_mb`（16MB），若 `fileSize / partSize > 10000` 自动向上按 1MB 对齐放大，且单片不小于 100KB。
   - 双缓冲预读：读盘下一片与上传当前片并行。
   - STS Token 超过 45 分钟或收到 403 `SecurityTokenExpired` 时自动重新 `GetOSSToken()` 并**重建 `oss.Client`** 重试当前分片。
   - 监听 `ctx.Done()`，取消/错误退出时调用 `AbortMultipartUpload` 避免产生孤儿碎片。
4. **FUSE/WinFsp 回调完整性**：
   - 补齐 `Truncate`、`Ftruncate`、`Flush`、`Fsync`、`Utimens`、`Chmod`、`Chown`。
   - 保留 0 字节文件（可写盘允许创建空文件与锁文件）。
   - **Lazy CoW**：`O_RDWR` 未带 `O_TRUNC` 打开已有远端文件时仅记录远程元信息，不立即下载；仅在第一次 `Write` 或非零 `Truncate` 时流式物化到本地暂存文件。
   - 可写挂载将 WinFsp `FileInfoTimeout`/`DirInfoTimeout`/`VolumeInfoTimeout` 与 macOS/Linux `attr_timeout`/`entry_timeout`/`negative_timeout` 降为 `1s`（只读保持 `60s`）。
5. **管理页挂载模式切换**：
   - `POST /api/mounts/{id}/mode`：接收 `{"read_only": bool}`。若当前已挂载，先尝试卸载再以新模式重挂；若卸载或重挂失败，回滚配置并返回明确错误。

## 5. 测试与验收

- `internal/vfs`：覆盖 `StagingStore` 持久化恢复、`Generation` 竞争、Overlay `Resolve`/`List`/`ReadAt`、Lazy CoW、`Rename` 原子替换、LRU 淘汰保护活跃句柄。
- `internal/pan115`：覆盖自适应分片大小计算、mock OSS 分片上传与进度、STS Token 过期重建客户端重试、取消中止分片、同名无损替换调用顺序。
- `internal/upload`：覆盖防抖合并、并发限制、取消/重试/清空已完成、启动恢复 `dirty` 条目。
- `internal/webdav`：覆盖 `PUT` 走 `StagingStore` 后立即 `PROPFIND`/`GET` 可读。
- `internal/admin`：覆盖 `POST /api/mounts/{id}/mode` 切换与失败回滚、`POST /api/uploads/{id}/cancel`、`POST /api/uploads/clear`。
- 全量 `go test ./...` 与跨平台 `go build` 验证（Windows / Linux / macOS）。

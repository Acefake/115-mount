# v0.4.5 设计规格：上传后立即释放暂存、大媒体专属 `.pin` 与并发热生效

| 章节 | 下游消费者 |
| --- | --- |
| 1. 背景与目标 | `write-plan` / `ask-review` |
| 2. 核心类型与接口变更 | `write-plan` / `run-plan` / `ask-review` |
| 3. 模块行为与边界 | `write-plan` / `run-plan` / `ask-review` |
| 4. 错误处理与反向压力核验 | `ask-review` |

## 1. 背景与目标

真实 macOS 小系统盘批量迁移（26,000+ 文件 / 35 GB+）暴露出三个资源与体验短板：
1. `StagingStore` 上传完成后将文件保留为 `StagedClean` 直到触及 `staging_max_gb`（默认 50 GB），导致小系统盘迅速被已传完的本地副本撑满。
2. `PinHeadTailAsync` 不分文件类型和大小，把每个 10 KB 的 JSON/图片/日志都再复制一份 `.pin` 写入 L2 `chunks` 目录，既浪费 GB 级系统盘空间又制造上万无意义的碎文件写盘。
3. 修改 `upload_concurrency` 需要重启进程才能生效，用户批量传输中无法即时调大并发。

目标：
- 新增可热切换的「上传后立即释放本地暂存」（`staging_purge_after_upload`，默认开启），上传完成且无活跃读者/快照引用时立即释放本地 `.dat`。
- `PinHeadTailAsync` 仅对 `>= 8 MiB` 且扩展名属于音视频/镜像媒体的文件沉淀头尾 `.pin`。
- `upload.Queue` 支持运行时热扩缩并发 worker（`1..8`），保存设置后立即生效，缩容不中断在途上传，且与 `Close()` 严格无竞态。

## 2. 核心类型与接口变更

1. `internal/config/config.go`
   - `Config` 新增 `StagingPurgeAfterUpload bool` (`json:"staging_purge_after_upload"`)，`Default()` 中置为 `true`（旧配置文件未含该字段时，经 `Default()` + `json.Unmarshal` 自动平滑继承为 `true`；显式关闭后持久化为 `false`）。
2. `internal/vfs/staging.go`
   - `StagingStore` 新增字段 `purgeAfterUpload bool`（`NewStagingStore` 默认 `false` 保持单测可控，生产入口 `cmd/115-mount/main.go` 显式调用 `SetPurgeAfterUpload(cfg.StagingPurgeAfterUpload)`）。
   - 新增方法 `SetPurgeAfterUpload(enabled bool) int`：更新开关，开启时顺带调用 `PurgeClean()` 清理当前无活跃引用的 `StagedClean` 条目并返回清理条数。
   - 新增方法 `PurgeClean() int`：移除所有无活跃读/写句柄与快照引用（`OpenReaders == 0 && OpenWriters == 0 && pathRefs[LocalPath] == 0`）的 `StagedClean` 条目并物理删除 `.dat`。
3. `internal/vfs/fs.go`
   - 新增导出判定函数 `IsMediaFileName(name string) bool` 与 `ShouldPinOnUpload(fileName string, size int64) bool`（`size >= 8<<20 && IsMediaFileName(fileName)`）。
   - `FS.PinHeadTailAsync(fileName, localPath, pickCode string, size int64)` 首行校验 `ShouldPinOnUpload(fileName, size)`，不满足则直接返回。
4. `internal/upload/queue.go`
   - `Config.OnUploaded` 签名更新为 `func(fileName, localPath, pickCode string, size int64)`。
   - `Queue.Configure(concurrency int, debounce time.Duration)` 支持并发数与防抖窗口同时热更新；在 `pendingMu` 锁内维护 `targetWorkers` / `liveWorkers`。
5. `internal/admin/server.go` & `internal/admin/static/index.html`
   - `/api/status` 返回 `config.staging_purge_after_upload`。
   - `POST /api/settings` 接收 `staging_purge_after_upload`，热调用 `st.SetPurgeAfterUpload(...)` 与 `uploads.Configure(cfg.UploadConcurrency, ...)`。
   - 设置页新增「上传后立即释放本地暂存」开关，并发数说明改为「保存后立即热生效」。

## 3. 模块行为与边界

- **`MarkClean` 立即释放路径安全**：
  - 当 `purgeAfterUpload == true` 时，`MarkClean` 在校验 `Generation` 和 `OpenWriters == 0` 后，先从 `byKey`/`byParent` 移除并标记 `e.Deleted = true`（同步扣除增量统计）。
  - 若此时仍有活跃读句柄或上传/pin 快照引用（`e.OpenReaders > 0`，例如 `Queue.process` 持有的 `defer releaseSnapshot()`），条目暂留在 `byID`；待最后一个 `releaseSnapshotRef` 将 `OpenReaders` 与 `pathRefs[p]` 归零后，由既有延迟清理逻辑移除 `byID` 并物理删除 `.dat`，彻底避免 Windows/macOS 删正在打开的文件。
  - 由于 `DriverUploader.UploadFile` 已在返回前调用 `UpsertDirEntry` 回填目录缓存，清除暂存后紧随的 `Getattr`/`Readdir` 可直接命中 115 目录缓存。
- **动态 Worker 扩缩容与 `Close()` 同步**：
  - `SetConcurrency` / `Configure` 在持有 `pendingMu` 时检查 `pendingClosed`；未关闭时若 `liveWorkers < targetWorkers`，在锁内 `q.wg.Add(1)` 并启动新 worker；同时更新 `q.mu` 下的 `q.concurrency`。
  - 缩容时仅降低 `targetWorkers` 并 `pendingCond.Broadcast()`：正在上传的 worker 完成当前文件后再回到 `popPending()` 发现 `liveWorkers > targetWorkers` 自动退出，绝不中途打断在途上传。
  - `Close()` 在 `pendingMu` 下置 `pendingClosed = true` 后才释放锁并调用 `q.wg.Wait()`，保证与 `wg.Add(1)` 严格 happens-before，零竞态。

## 4. 错误处理与反向压力核验

- **并发修改并发数 + 立即关闭**：全部 worker 增减均受 `pendingMu` 序列化，不会发生 `WaitGroup` 竞态或 goroutine 泄漏。
- **上传完成瞬间有 FUSE 读句柄正在读取本地暂存文件**：`OpenReader` 持有 `OpenReaders` 与 `pathRefs`，`MarkClean` 不删除物理文件，直到读句柄关闭才释放。
- **上传完成瞬间同一路径被重新写入新版本**：`MarkClean` 已先从 `byKey`/`byParent` 摘除旧条目，新写入会分配新 `ID` 与新版本路径，与旧条目的延迟删除互不干扰。
- **大量小文件（10,000+）连续上传**：非媒体或 `< 8 MiB` 文件跳过 L2 磁盘 `.pin` 写入，`chunks/` 保持干净；`staging/` 在 `purgeAfterUpload=true` 下仅占用当前在途文件空间。

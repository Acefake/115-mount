# v0.4.5 实现计划：上传后立即释放暂存、大媒体专属 `.pin` 与并发热生效

- **设计规格**：`docs/wukong/specs/2026-12-31-staging-purge-pin-hot-concurrency-design.md`
- **全局约束**：保持现有接口最小侵入、零外部新增依赖、全量 `go vet ./...` 与 `go test -count=1 ./...` 通过，并经独立只读代码评审后发布 `v0.4.5`。

## 任务清单

### 任务 1：配置与 `StagingStore` 上传后立即释放机制
- **文件**：
  - `internal/config/config.go`
  - `internal/vfs/staging.go`
  - `internal/vfs/staging_test.go`
- **改动**：
  1. `Config` 增加 `StagingPurgeAfterUpload bool` (`json:"staging_purge_after_upload"`)，`Default()` 置为 `true`。
  2. `StagingStore` 增加 `purgeAfterUpload bool`、`SetPurgeAfterUpload(enabled bool) int`、`PurgeClean() int`；`MarkClean` 在 `purgeAfterUpload == true` 时立即摘除索引并标记 `Deleted = true`（无活跃引用时直接删除 `.dat`，有快照/读引用时由 `releaseSnapshotRef` 自动延迟删盘）。
- **验证**：`go test -v -count=1 -run TestStagingStore_PurgeAfterUpload ./internal/vfs` 通过，验证有/无活跃快照引用下的自动清理、统计归零与磁盘文件删除。

### 任务 2：大媒体专属 `.pin` 筛选
- **文件**：
  - `internal/vfs/fs.go`
  - `internal/vfs/fs_test.go`（或并入 `internal/vfs/staging_test.go`）
  - `cmd/115-mount/main.go`
- **改动**：
  1. `internal/vfs/fs.go` 实现 `IsMediaFileName(name string) bool`、`ShouldPinOnUpload(fileName string, size int64) bool`（`>= 8 MiB` 且媒体扩展名），更新 `PinHeadTailAsync(fileName, localPath, pickCode string, size int64)`。
  2. `cmd/115-mount/main.go` 初始化 `staging.SetPurgeAfterUpload(cfg.StagingPurgeAfterUpload)`，并将 `OnUploaded: fs.PinHeadTailAsync` 对齐新签名。
- **验证**：`go test -v -count=1 -run TestShouldPinOnUpload ./internal/vfs` 通过，验证小图片/JSON/小视频不写 `.pin`，`>= 8 MiB` 的 `.mp4`/`.mkv`/`.flac` 触发写 `.pin`。

### 任务 3：`upload.Queue` 并发数热生效
- **文件**：
  - `internal/upload/queue.go`
  - `internal/upload/queue_test.go`
- **改动**：
  1. `Config.OnUploaded` 更新为 `func(fileName, localPath, pickCode string, size int64)`，调用处传入 `fileName`。
  2. `Queue` 在 `pendingMu` 下维护 `targetWorkers` / `liveWorkers`，实现 `Configure(concurrency int, debounce time.Duration)` 运行时热扩缩 worker（扩容锁内 `wg.Add(1)`，缩容通过 `Broadcast()` 优雅退出且不中断在途任务）。
- **验证**：`go test -v -count=1 -run TestQueue_HotConfigureConcurrency ./internal/upload` 通过，验证并发从 `1 -> 4 -> 1` 实时生效且 `Close()` 无泄漏。

### 任务 4：管理面板 API、UI 与版本发布准备
- **文件**：
  - `internal/admin/server.go`
  - `internal/admin/server_test.go`
  - `internal/admin/static/index.html`
  - `cmd/115-mount/main.go`、`Dockerfile`、`README.md`
- **改动**：
  1. `handleStatus` 暴露 `staging_purge_after_upload`；`handleSettings` 接受并热生效 `staging_purge_after_upload` 与 `upload_concurrency`。
  2. `index.html` 新增「上传后立即释放本地暂存」开关，更新并发路数「保存后立即热生效」文案。
  3. 补充 `admin/server_test.go` 对 `POST /api/settings` 热生效并发与暂存自动释放的回归测试。
  4. 升级版本号到 `0.4.5`，执行全量测试、跨平台编译、自审、独立评审，随后提交、打标 `v0.4.5`、推送发布并更新本机 Windows 客户端。
- **验证**：`go vet ./... && go test -count=1 ./...` 全部 11 个包通过，`darwin/arm64` 内部包及 `linux/amd64` 交叉编译通过。

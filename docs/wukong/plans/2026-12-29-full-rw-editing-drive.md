# 全功能可读写剪辑盘实现计划

- **对应规格**：[2026-12-29-full-rw-editing-drive-design.md](../specs/2026-12-29-full-rw-editing-drive-design.md)
- **目标**：补齐 115 v4.0 秒传 + 自研 OSS 分片上传、面向视频剪辑高速读写的 `StagingStore` 写回暂存视图与 FUSE/WinFsp 完整回调、WebDAV 暂存整合、以及管理页读写模式切换与上传队列控制。
- **全局约束**：
  - Go 1.26，保持现有中文注释与错误提示风格。
  - 引入 `github.com/SheltonZhu/115driver@v1.3.5`（含 `github.com/aliyun/aliyun-oss-go-sdk/oss`）仅用于 115 协议层与 OSS 客户端。
  - 所有对外配置向后兼容，新增字段在 `normalize()` 中补全默认值。
  - 交付前完成 `go test ./...`、构建检查、自审与独立只读 subagent 评审。

## 任务列表

### Task 1：配置扩展与 `internal/vfs/staging.go` 本地写回暂存视图
- **文件**：
  - 修改 `internal/config/config.go`（新增 `StagingDir`, `StagingMaxGB`, `UploadConcurrency`, `UploadPartMB`, `UploadDebounceMS`, `UseInternalOSS` 及默认值与 `normalize`）
  - 新增 `internal/vfs/staging.go`（实现 `StagedEntry`, `StagingStore`, `manifest.json` 原子持久化与崩溃恢复、LRU 淘汰）
  - 修改 `internal/vfs/fs.go`（挂载共享 `StagingStore`；`Resolve` / `List` 叠加暂存覆盖视图；`ReadAt` 优先本地直读；新增 `PinHeadTailAsync` 供上传完成后沉淀 L2 `.pin`）
  - 新增 `internal/vfs/staging_test.go`
- **验证**：`go test ./internal/config ./internal/vfs -v` 全部通过。

### Task 2：115 v4.0 秒传 + 自研 OSS 分片上传引擎
- **文件**：
  - 修改 `go.mod` / `go.sum`（引入 `github.com/SheltonZhu/115driver@v1.3.5`）
  - 新增 `internal/pan115/uploader.go`（实现 `UploadProgress`, `UploadResult`, `UploadBackend`, `DriverUploader`：复用 `115driver` 协议层，自研自适应大分片 OSS 上传、双缓冲预读、STS 刷新重建客户端、`ctx` 取消 `AbortMultipartUpload`、同名无损临时名上传+删旧+重命名）
  - 新增 `internal/pan115/uploader_test.go`
- **验证**：`go test ./internal/pan115 -v` 全部通过。

### Task 3：升级异步上传队列 `internal/upload/queue.go`
- **文件**：
  - 重写 `internal/upload/queue.go`（注入 `UploadBackend` 与 `StagingStore`；防抖调度；并发工作池；`Generation` 校验；取消/重试/清空已完成；实时总上传速率统计；启动恢复 `dirty` 项；上传成功后触发头尾 `.pin` 沉淀）
  - 新增 `internal/upload/queue_test.go`
- **验证**：`go test ./internal/upload -v` 全部通过。

### Task 4：完善 FUSE/WinFsp 回调与 WebDAV 暂存整合
- **文件**：
  - 修改 `internal/mount/fuse_enabled.go`（对接 `StagingStore` 与 `UploadQueue`；Lazy CoW；补齐 `Truncate`/`Ftruncate`/`Flush`/`Fsync`/`Utimens`/`Chmod`/`Chown`；保留 0 字节文件；`Rename` 原子替换；可写挂载 1s 内核缓存超时）
  - 修改 `internal/mount/mount.go`（传递 `StagingStore` 或经 `vfs.FS` 获取）
  - 修改 `internal/webdav/server.go`（`PUT` 写入 `StagingStore` 并提交队列，写完立即可被 `PROPFIND`/`GET` 读到）
  - 修改 `internal/webdav/server_test.go`（补充 `PUT` → `PROPFIND` → `GET` 测试）
- **验证**：`go test ./internal/mount ./internal/webdav -v` 全部通过。

### Task 5：管理页读写切换、配置表单、上传控制与 `main.go` 接线
- **文件**：
  - 修改 `cmd/115-mount/main.go`（初始化 `StagingStore`、`DriverUploader`、升级版 `upload.Queue`，注入 `vfs.FS` 与 `admin.Deps`）
  - 修改 `internal/admin/server.go`（新增 `POST /api/mounts/{id}/mode`、`POST /api/uploads/{id}/cancel`、`POST /api/uploads/clear`；`/api/status` 返回 `staging` 与 `upload_speed_bps` 与新配置项；`/api/settings` 支持热更新新配置）
  - 修改 `internal/admin/static/index.html`（总览增加暂存热缓存与上传速率卡片；挂载点列表支持一键切换只读/可读写与编辑；上传队列增加阶段/进度条/速率/取消/清空已完成；设置页增加暂存与上传参数）
  - 新增 `internal/admin/server_test.go`
- **验证**：`go test ./internal/admin -v` 全部通过。

### Task 6：全量测试、跨平台构建验证、自审与独立评审
- 运行 `go test -race ./...`（若无 CGO gcc 环境则运行 `go test ./...`）及 `go vet ./...`
- 验证 `go build ./cmd/115-mount` 及 `GOOS=linux`、`GOOS=darwin`（stub/无 CGO）语法与构建
- 完成后按 `code-style` 自审 diff 并派只读 subagent 按 `ask-review` 核验需求与边界。

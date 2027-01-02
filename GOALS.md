# 项目目标

项目和子系统均需说明指标、基线、目标值、约束和测量方法。按优先级排序。保留英文字段供校验器读取。

## Project goals（项目目标）

### G1 — 本地磁盘级的目录浏览与大文件秒开拖动速度

- **Metric:** 热目录枚举 P95 延迟（ms）、10 GB 级视频直开首帧与拖动至 50% 耗时（ms）
- **Baseline:** 2026-12-30 Windows 11 Build 26300 优化前实测（`webdav-win`）：热目录枚举 13–20 ms（对比本地 SSD 2 ms），1.1–8.7 GB MP4/MKV 直接打开失败；v0.4.x 已切换至 O(1) 目录索引与本地 SMB 3.1.1 / FUSE，最新真机盘符 P95 读数待补测
- **Target:** 热目录枚举 P95 ≤ 10 ms、10 GB 级视频直开首帧与 50% 拖动 ≤ 1,500 ms（公网带宽 ≥ 100 Mbps 下），在 v0.5.0 前达到
- **Guardrail:** 206 Range 校验失败或截断分片写入缓存数 = 0（遵循 P1）；L1 内存占用不超过配置上限（默认 256 MB，遵循 P4）
- **Method:** 挂载本地盘符后，用计时脚本连续 20 次枚举根/深层/百项目录统计 P50/P95，并用 `ffprobe` 与 64 KB 随机偏移读取实测 1–10 GB MP4/MKV 首帧与 50%/95% 拖动耗时

### G2 — 零丢单、零静默损坏的高速写入与批量上传

- **Metric:** 批量写入与上传的零丢单率（%）、端到端 SHA1 一致率（%）及上传完成后无引用暂存残留（MB）
- **Baseline:** 2026-12-31 `go test -count=1 ./internal/vfs ./internal/upload ./internal/pan115` 3/3 包通过（含 8,000 条目暂存压测 `TestStagingStore_Scale8000EntriesAndStatsConsistency` 9.41 s、250+ 排队零丢单、版本化暂存防写损、上传后即释与并发热扩缩）；真机万级小文件端到端吞吐待补采基线
- **Target:** 1,000+ 混合文件批量写入上传零丢单率 = 100%、远端 SHA1 一致率 = 100%、上传完成且无活跃引用后本地暂存残留 = 0 MB，在 v0.5.0 前达到
- **Guardrail:** `staging/` 总占用永不超过 `staging_max_gb`（默认 50 GB）；非大媒体（`< 8 MiB` 或非音视频）写入 L2 `.pin` 文件数 = 0（遵循 P4）
- **Method:** 运行 `go test -count=1 ./internal/vfs ./internal/upload ./internal/pan115`，并在挂载盘测试目录批量写入 220+ 随机内容文件，核对远端数量、SHA1 及 `GET /api/status` 的 `staging` / `uploads` 统计

### G3 — 长时间高并发与弱网环境下的极高运行稳定性

- **Metric:** 全量自动化与竞态测试通过率（%）、高并发压测零崩溃率及回收后内存/句柄净增量
- **Baseline:** 2027-01-02 Linux 4 核 Xeon `CGO_ENABLED=1 go test -race -count=1 ./...` 全部包通过（含修复 `internal/upload/queue.go` `enqueueInternal` 数据竞态后的 `internal/upload` 与 `internal/admin`）；2026-12-30 Windows 启动空闲基线约 50 MB RSS / 473 句柄
- **Target:** `go test -count=1 ./...` 与 `CGO_ENABLED=1 go test -race -count=1 ./...` 100% 通过；8 路并发读 + 批量写连续压测 30 分钟零崩溃、压测结束回收后 RSS 净增 ≤ 64 MB、句柄净增 ≤ 50，在 v0.5.0 前达到
- **Guardrail:** 弱网（403/429/5xx/断流）自动重试期间不得返回截断数据或无限阻塞（单分片请求超时 ≤ 45 s，遵循 P1）
- **Method:** 运行 `go test -count=1 ./...` 与 `CGO_ENABLED=1 go test -race -count=1 ./...`，并在实机 30 分钟并发压测前后采集 `Get-Process 115-mount | Select WorkingSet64, HandleCount` 与 `GET /api/status`

### G4 — 跨平台一键挂载与一键卸载的极速闭环

- **Metric:** 已登录状态下一键挂载/一键卸载的操作步数、成功率（%）与完成耗时（s）
- **Baseline:** 2026-12-31 `go test -count=1 ./internal/mount ./internal/admin` 2/2 包通过（覆盖 `POST /api/mount/quick`、缺驱动 202 自动安装续挂、`POST /api/unmount` 与 `POST /api/mounts/{id}/unmount`）；真机连续 10 轮挂载/卸载耗时待补采
- **Target:** 驱动/回退链路就绪时一键挂载与一键卸载均 1 次点击完成、连续 10 轮成功率 = 100%、挂载耗时 ≤ 3 s、卸载耗时 ≤ 2 s，在 v0.5.0 前达到
- **Guardrail:** 卸载后零残留僵尸盘符映射、零未关闭本地暂存文件句柄；未安装 WinFsp 时绝不触发 `cgofuse` `sync.Once` 锁死（遵循 P3）
- **Method:** 运行 `go test -count=1 ./internal/mount ./internal/admin`，并在 Windows（WinFsp 与无 WinFsp SMB3）及 macOS 连续执行 10 轮「一键挂载 → 读写校验 → 一键卸载」记录耗时并检查残留盘符与句柄

## Subsystem goals（子系统目标）

### 索引与三级缓存（pan115 / vfs） → serves G1

- **Metric:** 目录 `LookupEntry` 复杂度与热命中率（%）、多流顺序预读命中率（%）
- **Baseline:** 2027-01-02 Linux 4 核 Xeon 实测：`LookupEntry_10kDir` 41.0 ns/op（0 allocs）、`ChunkCache_ReadAtHot64KB` 20,290 MB/s（4 核 71,189 MB/s，约 80% 4 核 memcpy）、`ChunkCache_TTFR_Simulated100Mbps` 9.42 ms、`DiskCache_GetMiss` 39.4 ns（0 allocs）、`DiskCache_GetInto64KB_Parallel` 29,903 MB/s（0 allocs）、`ParseDirEntries_10k` 10.3 ms / 241 allocs；`CGO_ENABLED=1 go test -race -count=1 ./internal/pan115 ./internal/vfs` 全部通过
- **Target:** 热目录 `LookupEntry` 单次耗时 ≤ 0.1 ms、大视频连续顺序播放 L1/L2 缓存命中率 ≥ 85%，在 v0.5.0 前达到
- **Guardrail:** 目录缓存 ≤ 2,000 项、直链缓存 ≤ 4,096 项、L2 异步落盘队列 ≤ 64 项（遵循 P4）
- **Method:** 运行 `go test -run=NONE -bench=. -benchmem ./internal/pan115 ./internal/vfs` 并读取 `GET /api/status` 的 `dir_hits` / `cache` 统计

### 暂存与上传引擎（StagingStore / upload） → serves G2

- **Metric:** 批量入队吞吐、同文件并发覆写零写损通过率（%）与并发热调生效延迟（ms）
- **Baseline:** 2026-12-31 `go test -count=1 ./internal/upload ./internal/vfs` 通过，8,000 条目暂存一致性压测 9.41 s，支持 1–8 并发热扩缩与上传后立即释放无引用 `.dat`
- **Target:** 并发上传路数热调整 ≤ 200 ms 生效、覆写正在上传的文件 100% 串行隔离且无 Windows 共享锁报错，在 v0.5.0 前达到
- **Guardrail:** 缩容绝不中断在途上传任务，`Close()` 退出零 goroutine 泄漏（遵循 P1、P7）
- **Method:** 运行 `go test -v ./internal/upload ./internal/vfs` 中的并发覆写、热调并发与 `MarkClean` 延迟释放用例

### 协议接入层（FUSE / SMB3 / WebDAV） → serves G3

- **Metric:** 多协议单测通过率（%）、10 GB+ 大偏移读写兼容性与连接/句柄退出回收率（%）
- **Baseline:** 2027-01-02 Linux 4 核 Xeon 实测：`SMB_ReadLoopback_1MB` 432.9 MB/s、`VerifySMB2Signature_1MB_CachedSigner` 694.0 MB/s（0 allocs）、`SMB_QueryDirectory_10k_Append` 911.3 µs（0 allocs）、`WebDAV_Propfind_10k_Streaming` 2.97 ms（264 B / 8 allocs）；`CGO_ENABLED=1 go test -race -count=1 ./internal/smbserver ./internal/webdav ./internal/mount` 全部通过
- **Target:** SMB 3.1.1 / FUSE / WebDAV 对 ≥ 10 GB 文件任意 64 位偏移读写 100% 通过，断连或卸载后句柄回收率 = 100%，在 v0.5.0 前达到
- **Guardrail:** OS 探针文件（`._*`/`.DS_Store`/`desktop.ini` 等）100% 由统一 VFS 层短路拦截、零落盘零入队（遵循 P2、P6）
- **Method:** 运行 `go test -count=1 ./internal/smbserver ./internal/webdav ./internal/mount` 并对大偏移读取与卸载 `Destroy()` 清理进行回归验证

### 一键挂载、卸载与驱动自愈（mount / admin / tray） → serves G4

- **Metric:** 管理页/托盘一键挂载与一键卸载状态一致性（%）、防重入与失败可重试通过率（%）
- **Baseline:** 2026-12-31 `go test -count=1 ./internal/mount ./internal/admin` 通过（已验证 `TestAdmin_QuickMountFlow`、`TestDriverInstaller_SuccessAndReentrancy`、`TestDriverInstaller_FailureCanRetry`）
- **Target:** 管理页与系统托盘均支持一键挂载与一键卸载、重复点击防重入 100% 幂等、WinFsp 被拦截时 ≤ 2 s 自动平滑切换至内置 SMB 3.1.1 挂载，在 v0.5.0 前达到
- **Guardrail:** 卸载失败或盘符冲突时必须返回明确可读错误且不破坏已有 `config.json`（遵循 P3、P7）
- **Method:** 运行 `go test -v ./internal/mount ./internal/admin` 及实机验证托盘/管理页一键挂载与一键卸载闭环

## Met goals（已达成）

<!-- 保留达成日期与最终实测值，便于追溯。 -->

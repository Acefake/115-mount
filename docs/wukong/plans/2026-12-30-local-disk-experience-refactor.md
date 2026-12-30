# YM-DRIVE 本地磁盘级体验全链路重构实现计划

> 对应规格：`docs/wukong/specs/2026-12-30-local-disk-experience-refactor-design.md`  
> 目标版本：`v0.4.0`  
> 技术栈：Go 1.26、标准库 + 已有依赖（`golang.org/x/crypto`、`golang.org/x/sys`、`github.com/SheltonZhu/115driver`、`github.com/winfsp/cgofuse`）

## 全局约束
- 不引入重型外部依赖；保持现有配置路径（`%APPDATA%\115-mount\config.json`）、本地目录兼容与旧版热更新包名兼容。
- 每个任务完成后必须运行对应包 `go test -count=1` 与 `go vet ./...` 确认绿色再推进。
- 所有核心并发模块必须通过 `-race`（或 Windows 下并发压力单测）与真实 `X:\` 盘符端到端验证。

---

## 任务拆分与验证矩阵

### 任务 1：核心接口、O(1) 目录缓存、精准失效、空间缓存与公平限流
- **涉及文件**：
  - `internal/provider/provider.go`
  - `internal/pan115/client.go`
  - `internal/pan115/cache.go`
  - `internal/pan115/cache_test.go`
  - `internal/vfs/fs.go`
  - `internal/vfs/staging_test.go`
  - `internal/webdav/server.go`
- **关键改动**：
  1. `provider.Provider` 新增 `LookupEntry(ctx, dirID, name) (Entry, bool, error)`；`Rename(ctx, parentID, entryID, newName)` 与 `Move(ctx, oldParentID, entryID, targetParentID)` 显式携带父目录 ID。
  2. `pan115.Client`：`doRequestURL` 使用 `json.NewDecoder` + `UseNumber()` 防止大整型 ID 经 float64 丢精度；`waitRateLimit` 改为公平优先级队列（取消不占位，`PriorityHigh` 优先于 `PriorityLow`）；`newStreamHTTPClient` 补齐 `DialContext(10s)` 与 `TLSHandshakeTimeout(10s)`。
  3. `pan115.CachedClient`：
     - `dirs` 改用 `RWMutex` + 2,000 目录 LRU + `byName map[string]Entry` O(1) 索引；新增 `LookupEntry` 读路径走 `RLock` 无整切片拷贝。
     - 引入 `(cookieGen, dirGen)` 代际校验防脏回写；`Rename`/`Move` 精准失效受影响父目录（移除全局 `clear(cc.dirs)`）。
     - `dirFlights` 与新增 `urlFlights` 单飞隔离调用方取消（独立 120s/25s 背景超时）；`refreshDirAsync` 改用有界 4 并发槽位与可取消上下文；`urls` 容量上限 4,096 + 清理过期项；`Space()` 增加 30s TTL + singleflight 缓存。
  4. `vfs.FS`：新增 `IsOSProbeName` 与 `ListNode`；`Resolve` 改用 `LookupEntry`；`RenameOrMove` 处理覆写目标与父目录精确失效；WebDAV `handlePropfind` 复用 `ListNode` 与 `vfs.IsOSProbeName`。
- **验证**：`go test -count=1 ./internal/pan115 ./internal/vfs ./internal/webdav` 全绿，覆盖 O(1) 查表、LRU、代际防脏、精准失效、URL 单飞、Space 缓存。

### 任务 2：流式读取防损、弱网重试、多流顺序预读与有界 L2 磁盘缓存
- **涉及文件**：
  - `internal/vfs/reader.go`
  - `internal/vfs/disk_cache.go`
  - `internal/vfs/reader_test.go`
- **关键改动**：
  1. `ChunkCache.fetchRange`：当 `start > 0` 时仅接受 `206` 并校验 `Content-Range` 起始偏移 `== start`；校验实读长度 `== expect`（提前截断返回 `io.ErrUnexpectedEOF`，绝不写入 L1/L2）。
  2. `fetchRangeWithRetry`：单次分片超时 45s；403/410 刷新直链重试；瞬态网络错误/`io.ErrUnexpectedEOF`/429/5xx 最多 3 次指数退避重试；单飞网络请求使用独立超时 context 避免一处 seek 取消毒化其他读者。
  3. 多流顺序检测：用有界 LRU（256 文件 × 4 活跃轨迹）替代全局单一 `lastEnd[pickCode]`；`prefetch` 绑定 30s 超时与 `Close()` 取消信号。
  4. `DiskCache`：键纳入 `chunkSize`（`pickCode:chunkSize:idx`）；固定 2-worker 有界异步写队列（cap 64）替代无界 `go c.disk.Put`；使用 `os.CreateTemp` 原子写防 `.tmp` 竞态；`Get` mtime 更新 60s 节流；`evict` 与 `Put`/`Clear` 互斥保护；启动清理残留 `.tmp`。
- **验证**：`go test -count=1 ./internal/vfs` 全绿，新增 Range-200 拒绝、截断分片拒绝缓存、瞬态错误重试、chunkSize 隔离与并发 Put 单测。

### 任务 3：版本化暂存、上传队列零丢单、自动重试与覆写一致性
- **涉及文件**：
  - `internal/vfs/staging.go`
  - `internal/vfs/staging_test.go`
  - `internal/upload/queue.go`
  - `internal/upload/queue_test.go`
  - `internal/pan115/uploader.go`
  - `internal/pan115/uploader_test.go`
  - `internal/webdav/server.go`
  - `cmd/115-mount/main.go`
- **关键改动**：
  1. `StagingStore`：版本化文件路径 `<id>-g<gen>.dat` + 按路径引用计数延迟删除（根治并发写损与 Windows 共享锁泄漏）；新增 `OpenFileSnapshot(id)` 给上传器只读持有快照；清单防抖异步落盘（200ms + `Close()` 强制刷盘 + Windows Rename 3×30ms 重试）；启动清扫孤儿 `.dat`/`.tmp`；`StagingMaxGB` 脏数据背压；目录删除级联清理暂存子项；脏文件改名正确处理原 `RemoteID`。
  2. `upload.Queue`：`trimHistoryLocked` 仅裁剪终态任务（绝不误杀 `Queued`/`Uploading`）；同一 `stagedID` 上传严格串行；新增瞬态/限频错误 3 次退避自动重试；`PinHeadTailAsync` 在 `MarkClean` 淘汰前持读引用完成；`Close()` 等待 worker 收敛。
  3. `DriverUploader`：网络调用不长持互斥锁；`Configure` 同步 `drv.UseInternalUpload`；`uploadMultipartOSS` 预读发送响应 `prefetchCtx.Done()`；`useTempSwap` 重命名失败自动重试 3 次；优先复用缓存查询。
  4. `cmd/115-mount/main.go`：补齐 `http.Server` `ReadHeaderTimeout: 10s`、`IdleTimeout: 120s`，优雅关闭时调用 `staging.Close()` 与 `chunks.Close()`。
- **验证**：`go test -count=1 ./internal/vfs ./internal/upload ./internal/pan115 ./internal/webdav` 全绿，包含 250 文件排队零丢单、并发写时上传隔离与重试单测。

### 任务 4：纯 Go 本地 SMB 3.1.1 / 2.1 服务端（`internal/smbserver`）
- **涉及文件**：
  - `internal/smbserver/crypto.go`（SPNEGO/NTLMv2 认证、NTProofStr 校验、SP800-108 KDF、HMAC-SHA256 & AES-128-CMAC 签名）
  - `internal/smbserver/protocol.go`（SMB1 升级握手、SMB2 头编解码、Compound 请求串联、NTSTATUS 常量与工具函数）
  - `internal/smbserver/info.go`（`QUERY_DIRECTORY` 全部常用 InfoClass、`QUERY_INFO` 文件/卷信息编码、通配符匹配）
  - `internal/smbserver/server.go`（TCP 回环监听、连接/会话/树/文件句柄状态机、`NEGOTIATE`/`SESSION_SETUP`/`TREE_CONNECT`/`CREATE`/`CLOSE`/`FLUSH`/`READ`/`WRITE`/`QUERY_DIRECTORY`/`QUERY_INFO`/`SET_INFO`/`IOCTL`/`CHANGE_NOTIFY`/`ECHO`/`CANCEL`）
  - `internal/smbserver/server_test.go`（协议握手、NTLMv2、签名、读写大偏移、目录枚举、重命名/删除单元测试）
- **关键改动**：
  - 支持 SMB 3.1.1（SHA-512 Preauth Integrity + AES-128-CMAC）与 SMB 2.1（HMAC-SHA256），完全满足 Win11 24H2+ `RequireSecuritySignature=True` 与 `EnableInsecureGuestLogons=False`。
  - 64 位任意偏移 `READ`/`WRITE` 直通 `vfs.FS` + `ChunkCache` + `StagingStore`，单次读支持至 4MB，零本地拷贝秒开 10GB+ MP4/MKV。
- **验证**：`go test -count=1 ./internal/smbserver` 全绿 + 本机 `net use Z: \\127.0.0.1\YM-DRIVE <pass> /USER:... /TCPPORT:<port>` 实机真连验证！

### 任务 5：Windows 三层挂载链路 + FUSE 6 项修复 + 管理页状态展示
- **涉及文件**：
  - `internal/mount/fuse_enabled.go`
  - `internal/mount/smb_mount_windows.go`
  - `internal/mount/smb_mount_other.go`
  - `internal/mount/webdav_mount_windows.go`
  - `internal/mount/driver_install_windows_test.go`
  - `internal/admin/static/index.html`
- **关键改动**：
  1. FUSE 修复：引用计数 `matLocks`、`Open(O_RDONLY)` 复用暂存 `*os.File`、`Destroy()` 释放所有句柄与引用、`Truncate` 加锁与动态大小、稳定非零 `Ino`、`O_EXCL`/`O_APPEND`、`IsOSProbeName` 短路、Windows `-o uid=-1,gid=-1`、启动就绪探测最长 2s。
  2. Windows 三层挂载：`WinFsp (fuse)` -> `SMB3 (smb-win，Build ≥ 26100)` -> `WebDAV (webdav-win)`；移除“无 WinFsp 时提前拒绝回退”的限制；卸载与启动时自动清理残留回环 SMB/WebDAV 盘符及 `MountPoints2` 卷标（确保资源管理器始终显示 **`YM-DRIVE (X:)`**）。
  3. 管理页后端标签清晰区分 `WinFsp` / `SMB3 本地直连` / `WebDAV 兼容（50MB 限制）`。
- **验证**：`go vet ./...`、`go test -count=1 ./...` 跨平台编译检查全部通过。

### 任务 6：全面实机压测、独立评审、代码去味与优化前后数据验收报告
- 重编译并重启本机 `YM-DRIVE`（确认 `backend = smb-win`，资源管理器显示 `YM-DRIVE (X:)`）。
- 在真实 `X:\` 盘符上对比本地 `D:\` SSD 跑完整验收脚本：
  1. 目录导航（根/深层/140+ 项冷热、连续 20 次往返 P50/P95）
  2. 直接通过 `X:\` 打开 & `ffprobe` 校验 & 随机拖动 13.89MB MP4、1.1GB 4K MKV、5.51GB 4K MKV、8.05GB MP4，并实测顺序读取吞吐量（MB/s）
  3. 在 `X:\` 真实执行新建目录、写入、同名覆盖、重命名、跨目录移动、删除一致性测试
  4. 高并发 8 路读取 + 220 文件批量写入零丢单测试 + 压测前后内存/句柄/协程数对比
  5. 弱网/异常恢复验证
- 按 `deslop` 与 `ask-review` 执行自审 + 独立只读子代理评审，修完所有 P0/P1 后复测。
- 视用户确认决定是否立即提交并发布 `v0.4.0`。

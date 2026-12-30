# YM-DRIVE 本地磁盘级体验全链路重构设计规格

> 编制日期：2026-12-30  
> 适用分支：`Acefake/investigate-read-only-limitation`  
> 目标版本：`v0.4.0`（兼容现有配置目录、缓存格式与自动更新链路）

## 下游消费索引

| 章节 | 主要消费者 | 消费要点 |
| --- | --- | --- |
| §1 目标与基线 | `write-plan` / `ask-review` | 验收标准、对比基线、不可妥协约束 |
| §2 总体架构与核心类型 | `write-plan` / `run-plan` | 先落地的核心数据结构与跨层接口契约 |
| §3 索引、缓存与调度层重构 | `run-plan` | O(1) 目录查表、精确失效、代际防脏、单飞取消隔离、空间缓存 |
| §4 流式读取与二级缓存加固 | `run-plan` | 206/截断防损、chunkSize 分片键、有界落盘、弱网重试与超时 |
| §5 写入、暂存与上传一致性 | `run-plan` | 版本化本地文件防写损、>200 队列防丢、覆写恢复、背压与清理 |
| §6 Windows 免驱动 SMB3 挂载与 FUSE 修复 | `run-plan` | Tiered 挂载链路、`internal/smbserver` 协议子集、FUSE 6 项修复 |
| §7 长稳边界与错误处理 | `run-plan` / `ask-review` | 有界 Map、协程回收、优雅关闭、弱网/异常恢复契约 |
| §8 测试与实机压测验收计划 | `write-plan` / `ask-review` | 单元测试矩阵、本地 SSD vs `X:` 实机对比基准脚本与指标表 |

---

## 1. 目标与基线

### 1.1 核心目标
让用户在 Windows（即使企业防泄密拦截 WinFsp）、macOS 与 Linux 下访问 `YM-DRIVE` 时，日常浏览、打开、拖动播放 10GB+ 视频、复制/移动/重命名/删除与批量文件操作的体验尽可能接近本地磁盘，且长时间高并发与弱网环境下不损坏数据、不丢任务、不内存泄漏。

### 1.2 优化前本机实测基线（Windows 11 26H2 Build 26300，企业环境 WinFsp 被拦截）

| 指标 / 场景 | 本地 SSD (`D:\`) | 优化前 `X:\` (`v0.3.2` / `webdav-win`) | 核心瓶颈 |
| --- | --- | --- | --- |
| 目录枚举（根/深层热/大目录） | 2 ms | 18 ms / 13 ms / 20 ms（冷 538 ms） | `Resolve` 逐级拷贝整目录 + O(N) 线性扫描；大目录并发下呈 O(N²) |
| 打开 13.89 MB MP4 | < 5 ms | `v0.3.2` 返回 0 字节打不开（`0.3.3-dev` 已修） | 旧下载接口 403 `no cookie` |
| `X:\` 直接打开 1.1 GB ~ 8.7 GB MP4/MKV | < 10 ms 秒开拖动 | **直接失败**（`The file size exceeds the limit allowed`） | Windows `WebClient` 50 MB 默认上限 / 4 GB 硬上限且整文件缓存 |
| 批量写入 > 200 文件 | 正常 | 早期排队任务被 `trimHistoryLocked` 静默杀死 | 上传历史裁剪误删活跃任务 |
| 并发覆写/截断正在上传的文件 | 正常 | 原地截断导致上传混合损坏数据 & Windows 共享锁泄漏 | 暂存与上传共享可变路径且未持读锁 |
| 内存 / 句柄基线 | — | 启动 50 MB / 473 句柄（随运行持续增长） | `matLocks`/`lastEnd`/`dirs`/`urls` 无界增长 |

### 1.3 兼容性与非目标约束
- **严格向后兼容**：保留现有配置路径（`%APPDATA%\115-mount\config.json`）、本地缓存/暂存目录与旧版更新产物命名；`go.mod` 不引入重型外部框架（仅复用标准库与已有依赖 `golang.org/x/crypto`、`115driver`、`cgofuse`、`golang.org/x/sys`）。
- **明确边界**：物理公网带宽、115 官方接口限频与冷启动首次拉取远端元数据耗时属于外部客观约束，验收报告须如实量化与本地 SSD 的残余差距。

---

## 2. 总体架构与核心类型

### 2.1 分层架构

```
Explorer / PotPlayer / VLC / 剪辑软件 / CLI
   │
   ├── Tier 1: FUSE (WinFsp / FUSE-T / macFUSE / libfuse)       [internal/mount/fuse_enabled.go]
   ├── Tier 2: Localhost SMB 3.1.1/2.1 (/TCPPORT, Win11 24H2+)  [internal/smbserver + mount/smb_mount_windows.go]
   ├── Tier 3: WebDAV Loopback (Win10/旧Win11兜底)               [internal/webdav + mount/webdav_mount_windows.go]
   └── HTTP WebDAV (/dav) & Stream Proxy (/stream)              [internal/webdav + internal/admin]
           │
           ▼
   Unified VFS Overlay (O(1) Lookup + OS Probe Filter + Versioned Staging)  [internal/vfs]
           ├── ChunkCache (L1 Bounded LRU + Multi-Stream ReadAhead + Singleflight + Timeout/Retry)
           ├── DiskCache  (L2 chunkSize-keyed + Atomic Temp + Bounded Put Queue + Throttled Atimes)
           └── StagingStore (Versioned File-Per-Gen + Debounced Manifest + Backpressure + Orphan Sweep)
                   │                                           │
                   ▼                                           ▼
        CachedClient (RLock + ByName Index + LRU +       UploadQueue (Safe History Trim +
          DirGen/CookieGen + Singleflight + SpaceTTL)      Per-Staged Serialization + Auto-Retry)
                   │                                           │
                   ▼                                           ▼
             pan115.Client (ProAPI Encrypted DownURL +    DriverUploader (Ctx-Aware +
               Fair Priority RateLimiter + UseNumber)       Resumable Temp-Swap Overwrite)
```

### 2.2 核心数据结构与接口契约（先定类型）

1. **`internal/provider/provider.go`**
   ```go
   type DownloadTarget struct {
       URL     string
       Headers http.Header
   }

   type Provider interface {
       ListDir(ctx context.Context, dirID string) ([]Entry, error)
       // LookupEntry 在目录 dirID 中按名称 O(1) 查表，避免拷贝整个目录切片。
       LookupEntry(ctx context.Context, dirID, name string) (Entry, bool, error)
       DownloadURL(ctx context.Context, pickCode string, forceRefresh bool) (DownloadTarget, error)
       InvalidateURL(pickCode string)
       InvalidateDir(dirID string)
       Space(ctx context.Context) (SpaceInfo, error)

       Mkdir(ctx context.Context, parentID, name string) (string, error)
       // Rename / Move 显式携带父目录 ID，支持精准局部失效而非全局清缓存。
       Rename(ctx context.Context, parentID, entryID, newName string) error
       Move(ctx context.Context, oldParentID, entryID, targetParentID string) error
       Delete(ctx context.Context, parentID, entryID string) error

       ClearCache()
       Stats() (dirCount, urlCount int)
       DirHitStats() (hits, misses uint64)
   }
   ```
2. **`internal/pan115/cache.go` 目录与直链缓存结构**
   ```go
   type dirCacheItem struct {
       cid        string
       entries    []Entry          // 只读共享快照（返回前仅在需要时浅切片/不原地修改）
       byName     map[string]Entry // O(1) 名称索引
       cookieGen  uint64
       dirGen     uint64
       freshUntil time.Time
       staleUntil time.Time
       refreshing bool
       lruElem    *list.Element
   }

   type urlInflight struct {
       done   chan struct{}
       target provider.DownloadTarget
       err    error
   }
   ```
3. **`internal/vfs/staging.go` 版本化暂存条目**
   - 每次 `CreateOrReplace(truncate=true)` / `ReplaceFromFile` / 覆写正在上传的文件时，分配新版本文件 `fmt.Sprintf("%s-g%d.dat", id, generation)`；旧上传任务继续只读持有旧快照（通过 `OpenReader`），完成后按引用计数自动删除旧文件，彻底消除原地写损与 Windows `ERROR_SHARING_VIOLATION`。
4. **`internal/smbserver` 接口**
   - `smbserver.New(fs *vfs.FS, uploads *upload.Queue, cfg Config) *Server`
   - `Config{ShareName, Username, Password string, ReadOnly bool}`
   - 仅监听 `127.0.0.1:0`，强校验 `net.ParseIP(host).IsLoopback()`，无状态复用 `vfs.FS` + `StagingStore` + `upload.Queue`。

---

## 3. 索引、缓存与调度层重构

### 3.1 O(1) 目录解析与读路径无锁化
- `CachedClient.dirs` 使用 `RWMutex` + 双向链表 LRU（上限 2,000 目录）：
  - 新鲜命中走 `RLock`（原子递增 `dirHits`，定期或写锁更新 LRU，读热路径零排他锁竞争）。
  - `LookupEntry(ctx, dirID, name)` 直接在 `item.byName[name]` O(1) 查表，不拷贝整目录 `[]Entry`；`FS.Resolve` 全程调用 `LookupEntry`，将 10,000 文件目录的批量 `Getattr` 从 O(N²) 降为 O(N)。
  - `FS.ListNode(ctx, node)` 供 WebDAV/FUSE/SMB 在已持有 `Node` 时直接列目录，消除双重 `Resolve`。

### 3.2 精准缓存失效与代际防脏
- `CachedClient` 维护 `dirGens map[string]uint64`（随 `InvalidateDir` / `ClearCache` 递增）。
- `ListDir` 与后台 `refreshDirAsync` 在发起远端请求前快照 `(cookieGen, dirGen)`；请求返回写回前比对两者，若任意变化则放弃写回，彻底防止过期 SWR/在途响应覆盖刚完成的 `Mkdir`/`Delete`/`Rename`/`Move`/`Upload` 或切号后的新账号数据。
- `Rename`/`Move` 仅失效 `oldParentID` 与 `targetParentID`（以及被移动目录自身若需刷新），移除 `clear(cc.dirs)` 全局雪崩。

### 3.3 Singleflight 取消隔离与超大目录分页
- `dirFlights` 与新增的 `urlFlights` 发起上游调用时使用独立背景 context（基于 `context.WithoutCancel(ctx)` 加动态超时，单次 `ListDir` 超时 120s，允许 50,000+ 文件目录完整分页），单个前端调用方取消时仅解除自身等待，不毒化同飞的其他等待者。
- `refreshDirAsync` 通过有界工作池（容量 4）调度并绑定可取消的生命周期上下文，防止后台刷新风暴与协程泄漏。

### 3.4 空间缓存、OS 探测过滤与公平限流
- `CachedClient.Space(ctx)` 增加 30s TTL + singleflight 缓存（写/删操作可主动标记过期），消除 `Statfs` / Explorer 频繁查询挤占限频额度。
- 将 `IsOSProbeName(name)` 下沉到 `internal/vfs`，FUSE `Getattr`/`Open`、SMB3 `CREATE`、WebDAV `PROPFIND`/`GET` 统一短路返回 `ErrNotFound`。
- `Client.waitRateLimit` 改为令牌桶/优先级通道调度（取消时不保留未来槽位，`PriorityHigh` 播放取链优先于 `PriorityLow` 预读）；`doRequestURL` 改用 `json.NewDecoder` + `UseNumber()` 防止大整型 `fid`/`cid` 经 `float64` 丢精度。

---

## 4. 流式读取与二级缓存加固

### 4.1 杜绝静默数据损坏
- `ChunkCache.fetchRange`：
  - 当 `start > 0` 时，**只接受 `206 Partial Content`**，并解析校验 `Content-Range: bytes <sStart>-<sEnd>/<total>` 必须满足 `sStart == start`；若远端误返回 `200 OK` 或起始偏移不匹配，直接返回错误并拒绝写入缓存。
  - `start == 0` 接受 `206` 或 `200`，同样校验实际读取字节数 `int64(len(data)) == expect`（遇到提前断流返回 `io.ErrUnexpectedEOF`，绝不将半截分片写入 L1/L2 缓存）。
- `DiskCache.keyPath` 纳入 `chunkSize`（`fmt.Sprintf("%s:%d:%d", pickCode, chunkSize, idx)`），调整分片大小后自动隔离旧缓存文件。

### 4.2 弱网超时、重试与单飞隔离
- `newStreamHTTPClient()` 显式配置：
  - `DialContext: (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext`
  - `TLSHandshakeTimeout: 10 * time.Second`
  - `ResponseHeaderTimeout: 20 * time.Second`
- 单次分片下载使用独立超时 context（45s）+ `fetchRangeWithRetry`：
  - 对 403/410 失效直链并刷新重试；
  - 对瞬态网络错误、`io.ErrUnexpectedEOF`、429、5xx 自动指数退避重试（最多 3 次：200ms / 600ms / 1.5s）；
  - `getChunk` 单飞网络请求使用独立超时 context（与单请求取消解耦），避免某客户端 seek 取消拖垮其他读请求。
- `prefetch` 后台预读绑定 30s 超时且响应 `ChunkCache.Close()` 退出信号，永不永久占死 `prefetchSem`。

### 4.3 多流并发顺序检测与 L2 有界落盘
- `ChunkCache` 将单一 `lastEnd[pickCode]` 替换为有界（上限 256 个文件，每文件最多追踪 4 条活跃流轨迹）的顺序检测器：音视频双轨并发读取互不打断顺序预读，且内存严格有界。
- `DiskCache.Put`：
  - 通过固定大小异步队列（cap 64，2 个落盘 worker）替代每 miss 起协程；队列满时丢弃非 pinned 块的后台落盘（L1 仍有效），确保内存严格受控；
  - 使用 `os.CreateTemp(subDir, ".tmp-*")` 避免同键并发写 `.tmp` 竞态；
  - `Get` 的 `os.Chtimes` 节流为每文件至少间隔 60s 再更新 mtime，减少磁盘写放大；`evict` 维护互斥保护避免覆盖并发 `Put`/`Clear` 计数。

---

## 5. 写入、暂存与上传一致性

### 5.1 版本化暂存与写时隔离（根治写损 & Windows 共享锁）
- `StagingStore` 每次截断创建或覆写已进入 `StagedUploading` 状态的条目时：
  1. 递增 `Generation`，为新版本分配独立文件路径 `<id>-g<gen>.dat`；
  2. 旧文件若仍被上传器或读句柄引用（`fileRefs[path] > 0`），延迟到最后一个读者释放后自动 `os.Remove`；
  3. 同步通知 `upload.Queue.CancelByStagedID(id)`，且上传器在打开本地文件前必须调用 `staging.OpenFileSnapshot(id)` 获取路径与引用计数（关闭时释放）。
- 同一 `stagedID` 的上传任务在 `upload.Queue` 内严格串行（等待旧 worker 退出后再启动新版本上传），避免双版本并发抢写 115。

### 5.2 上传队列零丢单、自动重试与无损覆写
- `trimHistoryLocked` **仅扫描并裁剪处于终态（`StateDone` / `StateCanceled` / `StateError`）的历史记录**，绝不停止或删除 `StateQueued` / `StateUploading` 任务；同时在任务终止/清理时准确移除 `activeByStg`。
- `Queue.process` 增加可重试错误自动指数退避重试（最多 3 次：2s / 6s / 15s，遇到 `ErrRateLimited` 遵循退避窗口），不因一次抖动永久卡死在失败状态。
- `DriverUploader.UploadFile`：
  - `driverClient()` 与 `getOSSToken()` 不在持锁期间阻塞外部网络请求（或使用带超时的独立请求 + 状态写回）；`Configure` 同步更新缓存 `drv.UseInternalUpload`；
  - `uploadMultipartOSS` 预读协程发送 `prefCh` 时使用 `select { case prefCh <- ...: case <-prefetchCtx.Done(): return }`，消除取消死锁；
  - `useTempSwap` 覆写阶段若删旧成功但重命名临时文件失败，自动重试重命名（最多 3 次），最大限度避免原文件消失与残留 `.__115m_*`。

### 5.3 暂存防抖落盘、背压与覆盖一致性
- `StagingStore` 清单持久化改为防抖异步刷盘（200ms 合并 + `Close()` 强制刷盘），Windows 重命名失败时带短暂重试（3×30ms）兼容 Defender 扫描锁；启动时清扫孤儿 `.dat` / `.dav-put-*.tmp`。
- `PinHeadTailAsync` 在调用 `MarkClean`（触发淘汰）**之前**先 `OpenReader` 固定本地文件，读完头尾分片再 `CloseReader`，消除淘汰竞态。
- 当 `StagingStore` 脏数据占用达到 `maxBytes`（默认 50GB）时，新写入返回明确背压错误（或短时等待清出空间），不写爆系统盘。
- 统一 `Rename`/`Move`/`Delete`/`Rmdir` 语义：
  - 覆写移动/重命名若目标存在远端文件，先安全移除目标旧远端与目标旧暂存再移动；
  - 重命名脏暂存文件到新名时，若源有 `RemoteID`，同步记录/删除旧远端避免幽灵副本；
  - `Rmdir` 校验空目录（含远端与暂存子项），非空返回 `ENOTEMPTY`；目录删除级联取消并清理下级暂存条目。

---

## 6. Windows 免驱动 SMB3 挂载与 FUSE 修复

### 6.1 Windows 三层智能挂载链路
改造 `MountSpec`（移除“未装 WinFsp 直接报错阻断回退”的早退逻辑，并修复 400ms 慢退出竞态）：
1. **Tier 1 — WinFsp (`fuse`)**：当 WinFsp 已安装且驱动成功拉起时优先使用。增加主动探测（如轮询盘符就绪最长 2s，而非盲等 400ms；若在 2s 内退出自动无缝落入 Tier 2）。
2. **Tier 2 — 内置本地 SMB 3.1.1 / 2.1 服务端 (`smb-win`，Win11 24H2+ Build ≥ 26100)**：
   - 监听 `127.0.0.1:0`，每次挂载生成随机用户名与 128-bit 强密码，仅接受 loopback 连接。
   - 使用隐藏进程执行 `net use X: \\127.0.0.1\<volName> <pass> /USER:<user> /TCPPORT:<port> /PERSISTENT:NO`，并写入 `HKCU\...\MountPoints2` `_LabelFromReg = <volName>`（卸载时自动清理），确保资源管理器干净显示 **`YM-DRIVE (X:)`**。
   - 若系统版本低于 Build 26100 或企业策略 `BlockNTLM` 拦截，自动平滑落入 Tier 3。
3. **Tier 3 — 本地 WebDAV (`webdav-win`)**：作为 Win10 / 旧版 Win11 最终兜底，管理页状态栏明确提示当前后端类型与 50MB WebClient 上限建议。

### 6.2 `internal/smbserver` 核心协议设计（纯 Go、零新增重依赖）
- **帧与安全层**：
  - 4 字节 NetBIOS TCP 帧 + Compound 请求（`NextCommand` 串联执行 + `RELATED_OPERATIONS` 继承 SessionID/TreeID/FileID）。
  - 支持 SMB1 升级握手（`0xFF SMB` -> `0x02FF`）与原生 SMB2 `NEGOTIATE`。
  - 协商 **SMB 3.1.1 (`0x0311`)**（SHA-512 Preauth Integrity Context + AES-128-CMAC Signing）与 **SMB 2.1 (`0x0210`)**（HMAC-SHA256 Signing），完全满足 Windows 11 24H2+ `RequireSecuritySignature=True` 与 `EnableInsecureGuestLogons=False`。
  - SPNEGO + **NTLMv2** 认证（基于 `golang.org/x/crypto/md4` + 标准库 `hmac`/`sha256`/`sha512`/`aes`）：校验客户端 NTProofStr 并派生 `ExportedSessionKey` -> SP800-108 KDF `SigningKey`，所有签发响应按协商算法签名。
- **文件系统操作集（1:1 复用 `vfs.FS` + `StagingStore` + `upload.Queue`）**：
  - `TREE_CONNECT`（共享卷 + `IPC$`）/ `TREE_DISCONNECT` / `LOGOFF` / `ECHO` / `CANCEL`
  - `CREATE`：路径规范化、OS 探测文件快速返回 `STATUS_OBJECT_NAME_NOT_FOUND`、只读锁检查、打开文件/目录、创建/覆写/截断、维护打开句柄表（读句柄共享只读 `*os.File` 若为暂存文件；写句柄绑定 `StagingStore` 并维护 `DeleteOnClose` 标记）。
  - `CLOSE` / `FLUSH`：提交写入关闭（`CloseWriter` + 入队上传）、执行 `DeleteOnClose`、释放句柄与引用。
  - `READ`：支持最大 1MB–4MB 单次读与任意 64 位偏移，直接调用 `vfs.ReadAtNode`（或打开的暂存文件 `ReadAt`），**零本地落盘拷贝即可秒开拖动 10GB+ MP4/MKV**。
  - `WRITE`：支持任意 64 位偏移写入本地暂存文件并 `RecordWrite`。
  - `QUERY_DIRECTORY`：实现 `FileDirectoryInformation(1)`、`FileFullDirectoryInformation(2)`、`FileBothDirectoryInformation(3)`、`FileNamesInformation(12)`、`FileIdBothDirectoryInformation(37)`、`FileIdFullDirectoryInformation(38)`，按句柄维护游标与通配符（`*`, `*.mp4`, `?`）匹配。
  - `QUERY_INFO`：文件信息（Basic/Standard/Internal/EA/Access/Position/Mode/Alignment/Name/All/NetworkOpen/AttributeTag/Stream）与卷信息（FsVolume/FsSize/FsDevice/FsAttribute/FsFullSize/FsSectorSize，空间数据来自缓存 `Space()`）。
  - `SET_INFO`：Basic（忽略无害时间戳更新返回成功）、Disposition（标记删除）、EndOfFile/Allocation（截断/扩展）、Rename（调用统一覆盖重命名/移动逻辑）。
  - `IOCTL`：`FSCTL_VALIDATE_NEGOTIATE_INFO`（SMB 2.1/3.0 兼容）、`FSCTL_GET_REPARSE_POINT`（返回 `STATUS_NOT_A_REPARSE_POINT`）、`FSCTL_QUERY_ALLOCATED_RANGES`（返回整文件范围）。
  - `CHANGE_NOTIFY`：挂起等待目录变更通知或客户端 `CANCEL`/断连，防止 Explorer 盲轮询。

### 6.3 FUSE 层修复清单（`internal/mount/fuse_enabled.go`）
1. `matLocks` 改为引用计数表，最后一个使用方释放后删除。
2. `Open(O_RDONLY)` 打开已物化暂存文件时复用 `*os.File` 到 `openHandle`，消除每秒千次 `os.Open`/`Close`。
3. 实现 `Destroy()`：卸载/退出时遍历关闭所有残留 `openHandle.file` 并释放 `StagingStore` 读/写引用计数。
4. `Truncate(..., 0, fh)` 统一获取 `matLock`，且 `Getattr(fh)` / `Read(fh)` 从最新暂存元数据动态读取大小，修复多句柄陈旧大小与 `O_EXCL`/`O_APPEND`、无句柄 `Truncate` 状态机错误。
5. `fillStat` 生成稳定非零 `Ino`（基于 `FNV-1a(entryID/path)`），Windows 挂载参数补齐 `-o uid=-1,gid=-1`。
6. `ensureMaterialized` 使用独立直读流避免污染 L1/L2 播放缓存，失败时清理半截状态。

---

## 7. 长稳边界与错误处理

- **有界资源总表**：
  - `CachedClient.dirs` ≤ 2,000 目录（LRU 淘汰）
  - `CachedClient.urls` ≤ 4,096 条目（写入时定期清过期 + 容量淘汰）
  - `ChunkCache.lastEnd` ≤ 256 文件 × 4 轨迹
  - `DiskCache` 异步落盘队列 ≤ 64 项、2 固定 worker
  - `CachedClient.refreshDirAsync` ≤ 4 并发 worker
  - `upload.Queue` 历史记录 ≤ 200 终态条目（活跃任务永不误删），`Close()` 等待 worker 优雅收敛
  - `http.Server` 补齐 `ReadHeaderTimeout: 10s`、`IdleTimeout: 120s`
- **异常恢复契约**：
  - 断网/弱网/超时：读路径 3 次退避重试并透传清晰错误（不缓存残缺数据）；上传路径 3 次退避重试，重启后自动恢复所有 `StagedDirty`；115 限频触发时自动暂停后台预读保障前台播放；Cookie 失效时停止无效重试并在管理页展示重新登录横幅。
  - 进程崩溃/强杀重启：下次启动自动清理孤儿暂存文件、清理上次遗留的回环 SMB/WebDAV 盘符映射，并恢复未上传脏文件。

---

## 8. 测试与实机压测验收计划

### 8.1 自动化测试（必须全部通过 + `-race` 关键包检测）
- `internal/pan115`：O(1) `LookupEntry`、LRU 淘汰、`dirGen`/`cookieGen` 防脏回写、`urlFlights` 单飞、精准失效、`Space` 缓存、加密取链与 Cookie 合并、大整型 `UseNumber`。
- `internal/vfs`：`Range 200` 拒绝、截断分片拒绝缓存、瞬态错误重试、`chunkSize` 变更隔离、`DiskCache` 并发 `Put` 无竞态、多流顺序预读、版本化 `StagingStore` 并发读写与防抖落盘。
- `internal/upload`：250+ 文件排队零丢单、同 `stagedID` 串行覆写、瞬态失败自动重试、覆写重命名恢复、`PinHeadTailAsync` 无淘汰竞态。
- `internal/smbserver`：SMB 3.1.1 / 2.1 协商 + NTLMv2 认证 + AES-CMAC/HMAC-SHA256 签名校验、Compound 请求、目录枚举、大偏移 `READ`/`WRITE`、重命名/删除/截断、弱网断流错误码映射。
- `internal/webdav` & `internal/mount` & `internal/admin`：全套回归测试 + 覆盖重命名/删目录一致性测试。

### 8.2 实机体验对比压测（本机真实 `115` 账号 + 真实 `X:\` 盘符 vs 本地 `D:\` SSD）
1. **目录导航**：根目录、深层目录（冷/热）、140+ 项大目录（冷/热）、连续 20 次切换往返延迟（P50 / P95）。
2. **文件打开与大视频播放拖动**：直接通过 **`X:\`** 盘符使用 `ffprobe` 与随机字节偏移读取实测：
   - `.txt` 小文件
   - 13.89 MB MP4
   - 1.1 GB 4K HEVC MKV（首帧 + 拖动至 50% / 95%）
   - 5.51 GB 4K HEVC MKV（首帧 + 拖动至 50% / 95%）
   - 8.05 GB MP4（首帧 + 拖动至 50% / 95% + 连续顺序吞吐 MB/s）
3. **文件操作一致性**：在 `X:\` 真实执行新建目录 -> 写入/复制 -> 同名覆盖 -> 重命名 -> 跨目录移动 -> 删除，校验状态即时准确且无幽灵文件/过期缓存。
4. **高并发与批量压测**：并发 8 路读取 + 批量创建 220 个测试文件（在临时测试目录验证排队零丢单并清理），对比压测前后 RSS 内存、句柄数、Goroutine 数。
5. **弱网/异常恢复验证**：模拟上游超时/403/500/断流，验证自动重试恢复且零数据损坏。

---

## 规格自检记录（反向压力自问）

1. **SMB3 方案在什么情况下会失败？**
   - 场景 A：Windows 10 或 Windows 11 ≤23H2 无 `net use /TCPPORT` 支持 -> 自动检测 Build < 26100 并平滑降级到 `webdav-win`（同时保留 WinFsp 作为 Tier 1，正常机器安装 WinFsp 即可全系统通吃）。
   - 场景 B：企业域控 GPO 开启 `BlockNTLM` 导致本地 NTLM 被拒 -> `net use` 失败后自动降级并记录明确日志原因。
   - 场景 C：Windows Explorer 某些扩展（如缩略图/媒体属性提取）发出的冷门 `QUERY_INFO` / `IOCTL` InfoClass -> 对未知非关键 InfoClass 返回标准 `STATUS_NOT_SUPPORTED` / `STATUS_INVALID_INFO_CLASS` 并在实机用 Explorer + `ffprobe` + Win32 API 全面实测验证。
2. **数据量/并发涨 10 倍时有何隐患？**
   - 万级目录并发 `Getattr`：已通过 `byName` O(1) 查表 + `RLock` + 无整切片拷贝彻底消除 O(N²)；
   - 百级文件并发拷贝写入：已修复 `trimHistoryLocked` 误删与版本化暂存隔离，并施加 `StagingMaxGB` 背压；
   - 多路 4K 视频并发拖动：通过 `urlFlights` 单飞 + 多轨迹顺序预读 + 有界 L2 落盘队列保证内存与协程不失控。
3. **是否存在未决 TBD？**
   - 无 TBD，所有数据结构、接口签名、错误码与实测对比矩阵均已定稿，可直接拆分进入 `write-plan`。

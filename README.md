<p align="center">
  <img src="packaging/assets/icon.png" width="128" alt="YM-DRIVE" />
</p>

<h1 align="center">YM-DRIVE</h1>

<p align="center">轻量、独立、高性能的 <strong>115 网盘跨平台挂载客户端</strong>（对标迷你版 CloudDrive），支持 <strong>macOS / Windows / Linux / Docker NAS</strong>，内置系统托盘与自动更新。</p>

## 核心特性（v0.5.2）

- **递归删文件夹防遗漏与缓存一致性修复**：
  - **原地更新父目录缓存**：`CachedClient.Delete` 成功删除后改为原地移除父目录缓存条目（遵循 `hotSnap`/`item.mutated` CoW 快照隔离）并递增 `dirGens`，避免删文件后立刻清空父目录缓存触发远端重拉时命中 115 最终一致性延迟导致 `Rmdir` 误判非空，同时显著减少多余 `/files` 列目录请求。
  - **统一删空目录判空语义**：VFS 新增 `IsDirEmptyForRemove` 并在 FUSE `Rmdir` 与 SMB3 `FileDisposition` 中统一复用，允许仅剩历史残留 OS 探针文件（`.DS_Store` / `._*` / `Thumbs.db` / `desktop.ini`）的空目录随 115 删除一并移除，消除递归删除后残留空文件夹问题。
- **全链路热点逼近硬件极限与上传队列竞态修复**：
  - **L1/L2 缓存与首帧极速化**：`DiskCache` 引入内存双索引、32 槽只读 FD 池与零拷贝 `GetInto`（冷未命中 `39.4 ns / 0 allocs`，4 核并发 `GetInto` 64 KB `29.9 GB/s`）；`ChunkCache` 改为 `RWMutex` + 分片统计/顺序检测 + 前台优先 CDN 准入 + 渐进式流式唤醒（模拟 100 Mbps 首帧 `355.6 ms → 9.42 ms`；热点读单核 `20.3 GB/s` / 4 核 `71.2 GB/s`）。
  - **SMB3、pan115、暂存盘与 WebDAV 零分配/低开销重构**：SMB3 缓存会话级 `smbSigner` 并池化可复用 CBC `BlockMode`（`1 MB` 验签 `694 MB/s / 0 allocs`，回环读分配削减 84×–425×）、分级帧池与单缓冲原地回填目录枚举（`911 µs / 0 allocs`）；`pan115` 无锁目录快照（`LookupEntry` `41 ns`，零拷贝视图 `ListNode` `59.8 ns`）与有界 4 KiB slab 零反射 JSON 解析（10k 目录 `10.3 ms / 241 allocs`）；`StagingStore` 新增 `CreateOrReplaceOpen` 消除重复 open/close，WebDAV `PROPFIND` 改为固定 64 KiB 流式写出 + 零分配 HTTP 时间格式化（10k 流式 `2.97 ms / 264 B / 8 allocs`）。
  - **并发安全修复**：修复 `internal/upload/queue.go` `enqueueInternal` 返回指针快照的数据竞态，全量 `CGO_ENABLED=1 go test -race -count=1 ./...` 通过。
- **本地磁盘级性能、极高稳定性与一键挂载/卸载闭环**：
  - **一键挂载与一键卸载闭环**：Web 管理页总览/挂载页与系统托盘均提供对称「一键挂载 / 一键卸载」与防重入锁；卸载失败时保留活跃状态避免僵尸盘符，`UnmountAll` 多挂载点并行卸载；Windows 盘符探测改用 `GetLogicalDrives()` 内核位图，FUSE `Init()` 就绪事件消除固定等待延迟。
  - **读速与大文件上传再提速**：`ChunkCache` 跨分片触发预读并在播放器跳转 seek 时主动取消旧偏移预读优先服务前台拖动；`DiskCache.Get` 单次锁外哈希；`CachedClient` 大目录克隆移出全局写锁（10k 目录并发查表 ~200 ns/op）；API 独立长连接池且列目录单页提至 1000；OSS 分片上传改为 2 槽双缓冲循环复用并补齐初始化 STS 过期重试。
  - **极高稳定性与数据零静默损坏**：`manifest.json` 落盘补齐 `fsync` 与锁外序列化，损坏时自动备份并保留未上传 `.dat`；修复已脏文件重开未写关闭漏传；修正关机顺序并在 GUI/托盘模式监听终止信号；SMB3 关闭等待连接释放句柄并自动清理失败 NTLM 会话与目录缓存；FUSE/SMB3 并发 CoW 写句柄自动重绑且 FUSE 卸载即时中止在途物化。
- **小系统盘零爆盘优化与热调并发上传**：
  - **上传完成后立即释放本地暂存**：默认开启 `staging_purge_after_upload`，文件上传入云后立即释放暂存 `.dat`（有活跃读/快照引用时安全延迟至最后引用归零后删除），避免批量搬迁把小系统盘塞满；支持在管理面板实时热切换。
  - **大媒体专属 `.pin` 缓存**：仅对 `>= 8 MiB` 的音视频/光盘镜像文件沉淀首尾 4 MB `.pin` 缓存，彻底杜绝万级小图片、JSON、文档撑爆 L2 `chunks/` 磁盘空间。
  - **上传并发实时热生效**：管理面板调整「并发上传路数」（`1..8`）保存后立即生效，扩容即刻补足后台 worker，缩容在在途任务完成后优雅退出，无需重启。
- **大批量文件与高速 OSS 上传引擎**：
  - **macOS 系统垃圾文件零落盘吸收**：FUSE 与 WebDAV 对 macOS Finder 伴生的 `._*` AppleDouble、`.DS_Store`、`.Trashes` 等 OS 虚拟元数据文件返回安全虚拟句柄（避免拷贝报 `-36`），零落盘且绝不进入上传队列；重启启动时自动清理历史遗留的垃圾暂存条目，并将异常失败的真实文件按目录有序恢复重传。
  - **消除万级文件 O(N²) 瓶颈与 OSS 提速**：消除目录 `ListDir`、`manifest.json` 同步刷盘、队列入队与管理页渲染的 O(N²) 瓶颈；上传默认并发 4，单趟 SHA1 计算、HTTPS 直连复用 `oss.Bucket`/HTTP 连接池、关闭多余 MD5 临时盘拷贝、兼容 115 瞬态解密越界自动重试，并取消 macOS FUSE `Flush` 强制 `fsync`。

- **多设备不顶号登录与会话共享**：按系统自动分配隔离的 115 登录终端通道（Windows 默认支付宝小程序、macOS 默认微信小程序、Linux/NAS 默认电视端），支持在管理面板随时切换 9 种终端通道；已登录设备支持一键「复制凭证」并在其他设备「导入 Cookie」共享同一会话，彻底避免换设备扫码互顶掉线。
- **Windows 三层自动挂载（含免驱动本地 SMB 3.1.1 直连）**：管理面板与系统托盘一键挂载；优先检测并使用 WinFsp，若安全软件/DLP 拦截内核驱动，在 Windows 11 24H2+ 自动启用内置纯 Go **本地回环 SMB 3.1.1 服务端**（`net use /TCPPORT`，支持 10GB+ 大文件无上限直接打开与任意进度秒拖、AES-128-CMAC 签名认证、盘符直接显示 `YM-DRIVE (X:)`），旧版 Windows 自动回退免驱动 WebDAV 映射。
- **本地盘符 / 目录挂载**：基于 `cgofuse` 支持 macOS（macFUSE / FUSE-T）、Windows（WinFsp，免 CGO）、Linux（libfuse），支持**多挂载点并发**与独立**只读防误删锁**。
- **零驱动 WebDAV**：内置支持 HTTP Range、Basic Auth 与全量可读写（`MKCOL` / `MOVE` / `DELETE` / `PUT`）的 WebDAV 服务。
- **三级极致性能缓存与弱网抗抖动**：
  - **L1 内存 LRU**（默认 256 MB，4 MB 分片 + 多流顺序预读 + 严格 `206 Content-Range` 与定长完整性校验 + 115 CDN 并发保护自动退避）
  - **L2 磁盘 LRU**（默认 10 GB，媒体文件首尾 4 MB `.pin` 常驻保护，冷重启秒开）
  - **O(1) 目录索引与 SWR 缓存**（`singleflight` 并发合并 + 变更精准失效 + `dirGen` 防旧数据回写）
  - **三级优先级流控与风控退避**（前台播放 > 用户浏览 > 后台扫库/预读；限频时自动指数退避并暂停预读）
- **可读写剪辑盘与完整上传链路**：支持大文件原地随机读写与局部修改（版本化 `StagingStore` 写回快照、防抖持久化与重启崩溃恢复），同文件串行防竞态与瞬态限频自动重试；完整打通 **115 v4.0 秒传 + 阿里云 OSS 分片直传**（支持断点续传与同名无损替换）。
- **媒体库生态联动**：
  - 定时增量检测远端变更，支持向 **影盒（yingbox）/ Emby / Jellyfin / 自定义 Webhook** 推送单目录扫库通知。
  - 一键生成本地 **`.strm` 镜像目录**（指向本机 `/stream/` 直链代理，支持自动清理孤儿 `.strm`）。
- **桌面客户端与自动更新**：
  - 全新极简管理面板（侧栏导航、概览、一键挂载与驱动安装进度提示）、macOS 纯状态栏 `.app` / `.dmg`、Windows 免 UAC NSIS 安装包与开机自启。
  - 基于 GitHub Releases + **国内镜像自动回退** + `sha256sum.txt` 强校验的一键热更新重启。
  - 自动脱敏诊断日志查看与一键导出。

## Docker / NAS 部署

```bash
docker compose up -d
```

打开 `http://<NAS_IP>:11580/` 扫码登录并配置挂载目录、WebDAV、Webhook 或 STRM 同步。

## 命令行参数

```text
-config     配置文件路径（默认位于系统用户配置目录，权限 0600）
-listen     HTTP 监听地址（默认 127.0.0.1:11580）
-mount      启动时自动挂载的本地路径
-root-cid   挂载的 115 根文件夹 CID（默认 0）
-headless   无界面后台模式（NAS / Linux 服务器自动启用）
-no-open    未登录时不自动打开管理页
-version    显示版本号
```

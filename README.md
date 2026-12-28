# 115-mount

轻量、独立、高性能的 **115 网盘本地只读挂载工具**（类似轻量版 CloudDrive），不依赖 Electron 或任何媒体库应用。

同时提供：
- **本地文件系统挂载**：基于 `cgofuse` 支持 **macOS（macFUSE / FUSE-T）**、**Windows（WinFsp）**、**Linux（libfuse）**
- **零驱动 WebDAV 服务**：支持 Finder `⌘K`、Windows、Infuse、PotPlayer、Kodi、rclone 直连
- **内嵌 Web 管理页**：扫码登录、Cookie 导入、一键挂载/卸载、空间与缓存命中率监控

## 性能设计（贴近本地盘体验）

- **目录缓存**：`singleflight` 并发合并 + **SWR（Stale-While-Revalidate）**，过期宽限期内 0ms 返回旧值并后台无感刷新
- **分片 LRU 缓存**：默认 **4 MB 分片 + 256 MB 内存预算 + 4 路并发预读（16 MB 预读窗口）**
- **智能顺序/随机检测**：顺序读触发并发预读，随机 Seek（如拖动视频进度条）只抢目标分片、不浪费带宽
- **内核级缓存参数**：
  - macOS：`attr_timeout=60` / `entry_timeout=60` / `negative_timeout=15` / `noappledouble` / `noapplexattr`
  - Windows（WinFsp）：`FileInfoTimeout=60000` / `DirInfoTimeout=60000` / `ThreadCount=16`
  - Linux：`kernel_cache` / `max_readahead=16777216`
- **直链过期自愈**：缓存 `downloadUrl` 并在 403/410 时自动重取并重试 Range 请求

## 快速开始

```bash
go build -o 115-mount ./cmd/115-mount
./115-mount
```

启动后打开管理面板 `http://127.0.0.1:11580/`：
1. 使用 115 App 扫码登录（或导入 Cookie）
2. 在「本地盘符 / 目录挂载」中输入路径点击挂载：
   - **macOS**：`/Volumes/115`（需安装 macFUSE 或 FUSE-T）
   - **Windows**：`X:`（需安装 WinFsp）
   - **Linux**：`/mnt/115`（需安装 fuse / fuse3）
3. 或直接复制 WebDAV 地址给 Finder / Infuse / PotPlayer / rclone（无需安装任何驱动）

## 命令行参数

```text
-config     配置文件路径（默认位于系统用户配置目录，权限 0600）
-listen     HTTP 监听地址（默认 127.0.0.1:11580）
-mount      启动时自动挂载的本地路径
-root-cid   挂载的 115 根文件夹 CID（默认 0）
-version    显示版本号
```

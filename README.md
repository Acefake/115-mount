# YM-DRIVE

轻量、独立、高性能的 **115 网盘跨平台挂载客户端**（对标迷你版 CloudDrive），支持 **macOS / Windows / Linux / Docker NAS**，内置系统托盘与自动更新。

## 核心特性（v0.3.2）

- **一键挂载到本地盘符（含 Windows 免驱动回退）**：支持管理面板与系统托盘一键挂载；自动检测并安装驱动（Windows WinFsp / macOS FUSE-T），若 Windows 安全软件/防泄密拦截内核驱动，自动无缝切换至系统内置免驱动 WebDAV 盘符映射（卷标直接显示为 `YM-DRIVE (X:)`），零第三方驱动即可高速读写。
- **本地盘符 / 目录挂载**：基于 `cgofuse` 支持 macOS（macFUSE / FUSE-T）、Windows（WinFsp，免 CGO）、Linux（libfuse），支持**多挂载点并发**与独立**只读防误删锁**。
- **零驱动 WebDAV**：内置支持 HTTP Range、Basic Auth 与全量可读写（`MKCOL` / `MOVE` / `DELETE` / `PUT`）的 WebDAV 服务。
- **三级极致性能缓存**：
  - **L1 内存 LRU**（默认 256 MB，4 MB 分片 + 4 路顺序并发预读）
  - **L2 磁盘 LRU**（默认 10 GB，媒体文件首尾 4 MB `.pin` 常驻保护，冷重启秒开）
  - **目录 SWR 缓存**（`singleflight` 并发合并 + 过期宽限期 0ms 返回后台静默刷新）
  - **三级优先级流控与风控退避**（前台播放 > 用户浏览 > 后台扫库/预读；限频时自动指数退避并暂停预读）
- **可读写剪辑盘与完整上传链路**：支持大文件原地随机读写与局部修改（共享本地 `StagingStore` 写回缓存、LRU 回收与重启崩溃恢复），后台防抖调度并发上传；完整打通 **115 v4.0 秒传 + 阿里云 OSS 分片直传**（支持断点续传与回调落库）。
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

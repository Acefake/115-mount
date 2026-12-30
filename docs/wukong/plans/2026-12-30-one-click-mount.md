# 一键挂载到本地实现计划

**目标**：实现点击一个按钮（管理页总览 / 挂载点空态 / 托盘菜单）即可自动完成「缺 WinFsp 自动安装 → 自动挑选空闲盘符 → 以可读写模式挂载 → 自动打开资源管理器」，同时修复历史空挂载点脏配置与 `cgofuse` `sync.Once` 锁死隐患。

**规格依据**：[2026-12-30-one-click-mount-design.md](../specs/2026-12-30-one-click-mount-design.md)

**全局约束**：
- Go 1.24+，不引入新第三方依赖。
- 仅在 `internal/mount` 中调用系统命令（`winget`/`msiexec`/`explorer`），不拼接未转义 shell 字符串。
- 严禁在 `DetectDriver().Installed == false` 时调用 `cgofuse` 的 `host.Mount()`。
- 测试覆盖核心状态机、脏配置清理、接口边界；交付前跑 `go test -count=1 ./...`、`go vet ./...` 与独立只读代码评审。

---

## 任务 1：`internal/config` 清理空挂载点脏数据

- **修改**：`internal/config/config.go`
- **新增测试**：`internal/config/config_test.go`
- **内容**：
  1. 在 `normalize(cfg *Config)` 中清理 `strings.TrimSpace(m.MountPoint) == ""` 的 `Mounts` 项，同时补全有效项缺失的 `ID`、`Name`、`RootCID`。
  2. 单测验证含空 `MountConfig{}` 的配置经 `Load` 后自动剔除脏项，合法项保持不变。
- **验证**：`go test -v ./internal/config/...`

## 任务 2：`internal/mount` 前置驱动守卫、选盘符、打开目录与 `DriverInstaller`

- **修改**：`internal/mount/fuse_enabled.go`
- **新增**：
  - `internal/mount/quick.go`（`ErrDriverMissing`、`DriverInstallStatus`、`DriverInstaller`、`OpenLocalPath`、`IsMountPointOccupied`）
  - `internal/mount/suggest_windows.go`、`internal/mount/suggest_unix.go`（`SuggestMountPoint`、`platformOccupiedDrives`）
  - `internal/mount/driver_install_windows.go`、`internal/mount/driver_install_other.go`（`installDriverCommand`：Windows 优先 `winget`，回退从官方 Release/镜像下载 `.msi` 调 `msiexec /i <msi> /passive`）
  - `internal/mount/quick_test.go`
- **内容**：
  1. `fuse_enabled.go` 的 `MountSpec` 开头校验 `if !DetectDriver().Installed { return ErrDriverMissing }`，杜绝污染 `cgofuse` 的 `fuseOnce`。
  2. `SuggestMountPoint(used []string)` 在 Windows 优先返回 `X:` → `Z:` → `Y:` → `W:`… 中首个未被系统盘符和 `used` 占用的盘符；Unix 返回 `/Volumes/115` 或 `$HOME/115` 递增目录。
  3. `DriverInstaller` 提供线程安全的 `Status()`、`Start(ctx, mountPoint, mirrors, onReady)`（防重入、安装完轮询 `detectFn` 最多 15s、触发 `onReady()`、记录 `done`/`error`）。
  4. 单测覆盖 `SuggestMountPoint` 避让逻辑、`DriverInstaller` 成功/失败/重试/防重入、`MountSpec` 缺驱动前置拦截。
- **验证**：`go test -v ./internal/mount/...`

## 任务 3：`internal/admin`、`internal/tray` 与 `cmd/115-mount` 接线

- **修改**：
  - `internal/admin/server.go`
  - `internal/admin/server_test.go`
  - `internal/tray/tray.go`
  - `cmd/115-mount/main.go`
- **内容**：
  1. `admin.Server` 持有 `*mount.DriverInstaller`（支持外部注入便于测试）。
  2. `GET /api/status` 增加 `driver_install` 字段。
  3. `POST /api/mount/quick`：
     - 校验登录态；若已挂载直接打开目录返回 `200`。
     - 选取现有首个有效挂载点（若其盘符在系统已被其他盘占用则自动换用 `SuggestMountPoint`），或创建默认可读写+自挂载项并落盘。
     - 驱动就绪时直接 `MountSpec` 并按 `open_folder` 调用 `OpenLocalPath`，返回 `200`。
     - Windows 缺驱动时调用 `DriverInstaller.Start`（装完后自动 `MountSpec` + `OpenLocalPath`），返回 `202`。
     - 其他平台缺驱动返回 `400` 带安装命令。
  4. `POST /api/mounts/{id}/open`：校验该项已挂载后调用 `OpenLocalPath`。
  5. `tray.App` 点击「挂载到本地」改为自动挑选/创建默认挂载点并挂载（若缺驱动打开管理页并提示），不再在 `cfg.MountPoint == ""` 时空转。
  6. `server_test.go` 新增测试覆盖 `/api/mount/quick`（未登录、已挂载、驱动就绪/缺驱动触发 202）和 `/api/mounts/{id}/open`。
- **验证**：`go test -v ./internal/admin/...`

## 任务 4：`internal/admin/static/index.html` 一键挂载与打开目录 UI

- **修改**：`internal/admin/static/index.html`
- **内容**：
  1. 总览页头增加主操作按钮：已登录未挂载显示 **「一键挂载到本地」**；安装驱动中禁用显示 **「正在安装驱动…」**；已挂载显示 **「打开 X: 盘」**。
  2. 顶部通知区按需展示 `driver_install` 进度条/错误提示（安装完自动消失并 Toast）。
  3. 挂载点页空状态主按钮改为 **「一键挂载到本地」**（次按钮「自定义新建」）；已挂载条目行尾增加「打开」按钮。
- **验证**：编译运行并核对前后端交互与状态切换。

## 任务 5：全量验证、独立只读评审与本机部署

- **验证命令**：`go test -count=1 ./...`、`go vet ./...`
- **评审**：按 `ask-review` 派独立只读 subagent 评审本次 diff，修复所有高/中风险问题后复测。
- **本机部署**：将编译好的最新版替换到 `C:\Users\admin\AppData\Local\115-mount\115-mount.exe` 并启动，验证 `http://127.0.0.1:11580/` 正常提供服务。

# 一键挂载到本地（含自动装驱动、选盘符与打开目录）设计规格

## 下游消费索引

| 章节 | 主要消费方 | 用途 |
| --- | --- | --- |
| 一、目标与核心流程 | `write-plan` / `ask-review` | 核对端到端体验与状态流转 |
| 二、核心类型与后端接口 | `write-plan` / `run-plan` | 实现 `internal/mount`、`internal/config`、`internal/admin`、`internal/tray` |
| 三、关键边界与风险防护 | `run-plan` / `ask-review` | 规避 `cgofuse` `sync.Once` 锁死、脏配置与并发重入 |
| 四、前端交互（`my-ui`） | `run-plan` | 改动 `internal/admin/static/index.html` |
| 五、测试与验收标准 | `write-plan` / `ask-review` | 单元测试、API 测试与真机验证 |

---

## 一、目标与核心流程

让用户在已登录 115 账号后，点击一个 **「一键挂载到本地」** 按钮（或托盘菜单「挂载到本地」），无需手动查找/安装 WinFsp、无需手填盘符、无需手工关闭只读锁，即可完成挂载并直接在资源管理器中打开本地盘。

端到端状态流：

1. **前置校验**：未登录时返回明确提示，引导先扫码/导入 Cookie。
2. **已挂载幂等**：若已有挂载点处于已挂载状态，直接打开其本地目录并返回成功，不重复挂载。
3. **自动选型与落盘配置**：
   - 若配置中已有有效挂载点（`MountPoint != ""`），优先复用第一项；
   - 若无有效挂载点，自动挑选空闲路径（Windows 优先 `X:` → `Z:` → `Y:` → `W:`…；macOS `/Volumes/115`；Linux `$HOME/115`），默认以**可读写 + 自动挂载**模式创建 `default` 挂载项并持久化。
4. **驱动检测与自动安装**：
   - 驱动已就绪：立即挂载 → 成功后打开本地目录。
   - Windows 缺少 WinFsp：返回 `202 Accepted`（`state: "installing_driver"`），后台触发 WinFsp 安装（优先 `winget install --id WinFsp.WinFsp -e --accept-package-agreements --accept-source-agreements --silent`，若无 `winget` 则按镜像列表下载 `.msi` 并调 `msiexec /i <msi> /passive`），弹出系统 UAC 供用户确认；安装完成且检测到 `winfsp-x64.dll` 后，**在同一进程内自动续接挂载并打开目录**，无需重启或二次点击。
   - macOS / Linux 缺少驱动：返回 `400` 与明确安装命令，不静默提权。

---

## 二、核心类型与后端接口

### 1. 挂载与驱动层（`internal/mount/`）

- `ErrDriverMissing`：驱动未就绪哨兵错误；`Manager.MountSpec()` 在调用 `cgofuse` 的 `host.Mount()` 前必须先校验 `DetectDriver().Installed`，未就绪直接返回 `ErrDriverMissing`。
- `SuggestMountPoint(used []string) (string, error)`（分平台实现 `suggest_windows.go` / `suggest_unix.go`）：
  - Windows 检查系统已占用盘符（`A:`–`Z:`）与 `used`，按 `[X, Z, Y, W, V, U, T, S, M, N, ...]` 返回首个空闲盘符（如 `X:`）。
  - Unix 检查目录是否已存在非空或已在 `used` 中，按 `/Volumes/115`（macOS）或 `$HOME/115`（Linux）递推生成。
- `OpenLocalPath(mountPoint string) error`：跨平台打开本地目录（Windows `explorer.exe X:\`，macOS `open`，Linux `xdg-open`）。
- `DriverInstaller`（`internal/mount/driver_install.go`）：
  ```go
  type DriverInstallStatus struct {
      State      string `json:"state"` // idle | installing | mounting | done | error
      MountPoint string `json:"mount_point,omitempty"`
      Message    string `json:"message,omitempty"`
      Error      string `json:"error,omitempty"`
  }
  ```
  - 持互斥锁防止并发重复拉起安装器；支持依赖注入安装函数（`installFn`）与驱动检测函数（`detectFn`）便于单测。
  - 提供 `Start(ctx, onReady func() error)`：后台执行安装、轮询等待 `winfsp-x64.dll` 就绪（最多 15s）、调用 `onReady()` 完成自动挂载与打开目录，全程更新 `DriverInstallStatus`。

### 2. 配置清理（`internal/config/config.go`）

- 在 `normalize(cfg *Config)` 中过滤掉 `strings.TrimSpace(m.MountPoint) == ""` 的无效 `Mounts` 条目（修复历史配置可能残留空对象导致前端出现幽灵条目或阻塞自动选盘的问题）。

### 3. 管理接口（`internal/admin/server.go`）

- `POST /api/mount/quick`：
  - 请求体（可选）：`{"read_only": false, "open_folder": true}`（缺省 `read_only=false, open_folder=true`）。
  - 响应：
    - 已挂载或立即挂载成功：`200 OK` `{ "state": "mounted", "mount": MountConfig, "status": mount.Status }`
    - 正在安装 WinFsp：`202 Accepted` `{ "state": "installing_driver", "mount": MountConfig, "driver_install": DriverInstallStatus }`
    - 未登录 / 驱动缺失（非 Windows）/ 挂载失败：`400` / `500` `{ "error": "..." }`
- `POST /api/mounts/{id}/open`：校验该挂载点当前已挂载后调用 `OpenLocalPath`，未挂载返回 `400`。
- `GET /api/status`：新增 `driver_install` 字段，供前端实时展示驱动安装与自动挂载状态。

### 4. 系统托盘（`internal/tray/tray.go`）

- 托盘「挂载到本地」菜单接入同一一键挂载逻辑：当 `cfg.Mounts` / `cfg.MountPoint` 为空时不再直接退回打开网页，而是自动选空闲盘符并以可读写模式挂载；若缺少驱动则打开管理页并触发提示。

---

## 三、关键边界与风险防护

1. **`cgofuse` `sync.Once` 永久失效防护（最关键）**：
   - `cgofuse` 在 Windows 下用包级 `fuseOnce.Do(fspload)` 延迟加载 `winfsp-x64.dll`。若未安装 WinFsp 时调用过 `host.Mount()`，`fuseDll` 会被永久缓存为 `nil`，导致后续装完 WinFsp 也必须重启进程。
   - **对策**：`Manager.MountSpec()` 进入 `cgofuse` 前先查 `DetectDriver().Installed`，确保未安装驱动时绝不触碰 `fuseOnce`；装完 WinFsp 后同一进程内首次调用 `host.Mount()` 即可直接挂载。
2. **UAC 取消或安装超时**：
   - 用户拒绝 UAC 或网络中断时，`winget`/`msiexec` 非零退出，`DriverInstaller` 转为 `error` 状态并把明确原因回传前端（含手动命令 `winget install WinFsp.WinFsp`），允许再次点击重试。
3. **重复点击防重入**：
   - `DriverInstaller` 处于 `installing` / `mounting` 时，再次请求 `POST /api/mount/quick` 直接返回 `202` 与当前进度，不重复拉起多个安装进程。
4. **盘符冲突**：
   - 若复用的旧配置盘符已被其他磁盘占用（如插入了 U 盘占了 `X:`），检测到占用后自动重新挑选下一个空闲盘符并提示，避免挂载直接报模糊错误。
5. **非 Windows / 不可写系统路径**：
   - macOS `/Volumes` 无写权限或 Linux 缺 `/dev/fuse` 时明确报错并给出命令。

---

## 四、前端交互（`internal/admin/static/index.html`，遵循 `my-ui`）

- **总览页头**：
  - 已登录且未挂载时，主按钮显示 **「一键挂载到本地」**（禁用态显示「正在挂载…」或「正在安装驱动…」）。
  - 已挂载时，主按钮切换为 **「打开 X: 盘」**（调用 `POST /api/mounts/{id}/open`），旁保留刷新与清空缓存。
- **按需进度提示条**：
  - 当 `driver_install.state` 为 `installing` / `mounting` / `error` 时，在页面顶部通知区原位显示状态（如「正在安装 WinFsp 驱动，请在系统弹出的权限框中点击允许，完成后将自动挂载 X:」），完成挂载后自动收起并弹 Toast。
- **挂载点页**：
  - 空状态主操作改为 **「一键挂载到本地」**，旁边保留次按钮「自定义新建」。
  - 列表项处于已挂载时，在行尾增加「打开」操作按钮。

---

## 五、测试与验收标准

1. **单元测试**：
   - `internal/mount/quick_test.go`：测试 `SuggestMountPoint` 跳过已占用盘符、`MountSpec` 缺失驱动时前置拦截、`DriverInstaller` 状态流转/防重入/安装成功后触发 `onReady` 回调/失败后可重试。
   - `internal/config/config_test.go`：测试 `normalize` 自动剔除 `MountPoint == ""` 的脏挂载项。
   - `internal/admin/server_test.go`：测试 `POST /api/mount/quick`（未登录 400、缺驱动触发安装返回 202、已挂载返回 200）及 `POST /api/mounts/{id}/open`。
2. **全量校验**：`go test -count=1 ./...` 与 `go vet ./...` 全部通过。
3. **本机实测**：编译替换 `C:\Users\admin\AppData\Local\115-mount\115-mount.exe` 并启动，验证点击「一键挂载到本地」后安装 WinFsp → 自动挂上 `X:` → 打开资源管理器。

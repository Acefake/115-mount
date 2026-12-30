package mount

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// ErrDriverMissing 表示当前系统尚未安装本地挂载驱动（WinFsp / macFUSE / FUSE）。
var ErrDriverMissing = errors.New("未检测到本地挂载驱动")

// DriverInstallStatus 描述后台自动安装驱动并续接挂载的实时进度。
type DriverInstallStatus struct {
	State      string `json:"state"` // idle | installing | mounting | done | error
	MountPoint string `json:"mount_point,omitempty"`
	Message    string `json:"message,omitempty"`
	Error      string `json:"error,omitempty"`
}

// DriverInstaller 串行管理驱动自动安装与安装完成后的自动挂载回调。
type DriverInstaller struct {
	mu           sync.Mutex
	status       DriverInstallStatus
	detectFn     func() DriverInfo
	installFn    func(ctx context.Context, mirrors []string) error
	pollInterval time.Duration
	waitTimeout  time.Duration
}

// NewDriverInstaller 创建默认驱动安装协调器。
func NewDriverInstaller() *DriverInstaller {
	return NewDriverInstallerWithFuncs(DetectDriver, installPlatformDriver)
}

// NewDriverInstallerWithFuncs 允许注入自定义驱动检测与安装实现（用于测试）。
func NewDriverInstallerWithFuncs(detectFn func() DriverInfo, installFn func(ctx context.Context, mirrors []string) error) *DriverInstaller {
	return &DriverInstaller{
		status:       DriverInstallStatus{State: "idle"},
		detectFn:     detectFn,
		installFn:    installFn,
		pollInterval: 500 * time.Millisecond,
		waitTimeout:  20 * time.Second,
	}
}

// Status 返回当前安装状态快照。
func (d *DriverInstaller) Status() DriverInstallStatus {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.status.State == "" {
		return DriverInstallStatus{State: "idle"}
	}
	return d.status
}

// IsRunning 返回是否正在安装驱动或续接挂载。
func (d *DriverInstaller) IsRunning() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.status.State == "installing" || d.status.State == "mounting"
}

// CanAutoInstall 返回当前平台是否支持自动触发驱动安装。
func CanAutoInstall() bool {
	return runtime.GOOS == "windows" || runtime.GOOS == "darwin"
}

func defaultDriverName(drv DriverInfo) string {
	if drv.Name != "" {
		return drv.Name
	}
	if runtime.GOOS == "darwin" {
		return "FUSE-T"
	}
	return "WinFsp"
}

// Start 在后台启动驱动安装，完成后等待驱动文件落盘并自动调用 onReady。
// 若已有安装在进行中，直接返回当前状态与 started=false（幂等防重入）。
func (d *DriverInstaller) Start(mountPoint string, mirrors []string, onReady func() (string, error)) (DriverInstallStatus, bool) {
	d.mu.Lock()
	if d.status.State == "installing" || d.status.State == "mounting" {
		st := d.status
		d.mu.Unlock()
		return st, false
	}
	drvName := defaultDriverName(d.detectFn())
	d.status = DriverInstallStatus{
		State:      "installing",
		MountPoint: mountPoint,
		Message:    "正在安装 " + drvName + " 驱动，请在系统弹出的权限窗口中确认授权，完成后将自动挂载 " + mountPoint,
	}
	st := d.status
	mirrorsCopy := append([]string(nil), mirrors...)
	d.mu.Unlock()

	go d.run(mountPoint, drvName, mirrorsCopy, onReady)
	return st, true
}

func (d *DriverInstaller) run(mountPoint, drvName string, mirrors []string, onReady func() (string, error)) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	if !d.detectFn().Installed {
		if err := d.installFn(ctx, mirrors); err != nil && !d.detectFn().Installed {
			d.setStatus(DriverInstallStatus{
				State:      "error",
				MountPoint: mountPoint,
				Error:      err.Error(),
			})
			return
		}
		// 某些安装器子进程退出后库文件仍需短暂落盘，轮询确认驱动就绪。
		deadline := time.Now().Add(d.waitTimeout)
		for !d.detectFn().Installed && time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
				break
			case <-time.After(d.pollInterval):
			}
			if ctx.Err() != nil {
				break
			}
		}
		if drv := d.detectFn(); !drv.Installed {
			hint := "未检测到已安装的 " + drvName + "，请确认在系统权限弹窗中已允许安装"
			if drv.InstallCmd != "" {
				hint += "，或手动运行 " + drv.InstallCmd
			}
			d.setStatus(DriverInstallStatus{
				State:      "error",
				MountPoint: mountPoint,
				Error:      hint,
			})
			return
		}
	}

	d.setStatus(DriverInstallStatus{
		State:      "mounting",
		MountPoint: mountPoint,
		Message:    "驱动已就绪，正在挂载到 " + mountPoint + "…",
	})

	finalMP := mountPoint
	if onReady != nil {
		mp, err := onReady()
		if err != nil {
			d.setStatus(DriverInstallStatus{
				State:      "error",
				MountPoint: mountPoint,
				Error:      "驱动已安装，但自动挂载失败: " + err.Error(),
			})
			return
		}
		if mp != "" {
			finalMP = mp
		}
	}

	d.setStatus(DriverInstallStatus{
		State:      "done",
		MountPoint: finalMP,
		Message:    "已自动挂载到 " + finalMP,
	})
}

func (d *DriverInstaller) setStatus(st DriverInstallStatus) {
	d.mu.Lock()
	d.status = st
	d.mu.Unlock()
}

// OpenLocalPath 使用系统文件管理器打开已挂载的本地盘符或目录。
func OpenLocalPath(mountPoint string) error {
	mp := strings.TrimSpace(mountPoint)
	if mp == "" {
		return errors.New("挂载路径为空")
	}
	switch runtime.GOOS {
	case "windows":
		if len(mp) == 2 && mp[1] == ':' {
			mp += `\`
		}
		return exec.Command("explorer.exe", mp).Start()
	case "darwin":
		return exec.Command("open", mp).Start()
	default:
		return exec.Command("xdg-open", mp).Start()
	}
}

// NormalizeMountPoint 规范化不同平台的挂载路径格式（Windows 盘符统一为 "X:"，Unix 展开前导 "~/"）。
func NormalizeMountPoint(mp string) string {
	mp = strings.TrimSpace(mp)
	if runtime.GOOS == "windows" {
		mp = strings.TrimRight(mp, `\/`)
		if len(mp) == 1 && ((mp[0] >= 'a' && mp[0] <= 'z') || (mp[0] >= 'A' && mp[0] <= 'Z')) {
			mp = strings.ToUpper(mp) + ":"
		} else if len(mp) == 2 && mp[1] == ':' {
			mp = strings.ToUpper(mp)
		}
		return mp
	}
	if mp == "~" || strings.HasPrefix(mp, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if mp == "~" {
				return home
			}
			return filepath.Join(home, mp[2:])
		}
	}
	return mp
}

func pickFromCandidates(candidates []string, occupied map[string]bool) (string, error) {
	for _, c := range candidates {
		key := strings.ToUpper(strings.TrimSpace(c))
		if !occupied[key] {
			return c, nil
		}
	}
	return "", fmt.Errorf("没有可用的空闲挂载路径")
}

// downloadInstallerWithMirrors 依次尝试直连与 HTTPS 镜像下载驱动安装包，
// 并以原子临时文件 + 最小体积 + 文件头魔数校验确保安装包完整可信。
func downloadInstallerWithMirrors(ctx context.Context, rawURL string, mirrors []string, dest string, validate func(string) bool, kind string) error {
	if len(mirrors) == 0 {
		mirrors = []string{""}
	}
	client := &http.Client{Timeout: 2 * time.Minute}
	var lastErr error
	for _, prefix := range mirrors {
		target := rawURL
		if p := strings.TrimSpace(prefix); p != "" {
			// 安全约束：拒绝明文 HTTP 镜像，避免提权安装包遭中间人劫持。
			if !strings.HasPrefix(strings.ToLower(p), "https://") {
				lastErr = fmt.Errorf("已跳过非 HTTPS 镜像前缀: %s", p)
				continue
			}
			if !strings.HasSuffix(p, "/") {
				p += "/"
			}
			target = p + rawURL
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			lastErr = err
			continue
		}
		req.Header.Set("User-Agent", "115-mount")
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			lastErr = fmt.Errorf("HTTP %d (%s)", resp.StatusCode, target)
			continue
		}
		tmpFile, err := os.CreateTemp(filepath.Dir(dest), "115-mount-drv-*.tmp")
		if err != nil {
			resp.Body.Close()
			return err
		}
		tmpName := tmpFile.Name()
		n, copyErr := io.Copy(tmpFile, resp.Body)
		closeErr := tmpFile.Close()
		resp.Body.Close()
		if copyErr != nil || closeErr != nil || n <= 100*1024 || (validate != nil && !validate(tmpName)) {
			_ = os.Remove(tmpName)
			if copyErr != nil {
				lastErr = copyErr
			} else if closeErr != nil {
				lastErr = closeErr
			} else if n <= 100*1024 {
				lastErr = fmt.Errorf("下载内容过小 (%d bytes)", n)
			} else {
				lastErr = fmt.Errorf("下载内容不是有效的 %s 安装包 (%s)", kind, target)
			}
			continue
		}
		if err := os.Rename(tmpName, dest); err != nil {
			_ = os.Remove(tmpName)
			return err
		}
		return nil
	}
	if lastErr == nil {
		lastErr = errors.New("下载失败")
	}
	return lastErr
}

func hasFileMagic(path string, magic []byte) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	buf := make([]byte, len(magic))
	if _, err := io.ReadFull(f, buf); err != nil {
		return false
	}
	for i := range magic {
		if buf[i] != magic[i] {
			return false
		}
	}
	return true
}

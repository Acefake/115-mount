package mount

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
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
	return runtime.GOOS == "windows"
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
	d.status = DriverInstallStatus{
		State:      "installing",
		MountPoint: mountPoint,
		Message:    "正在安装 WinFsp 驱动，请在系统弹出的权限窗口中点击允许，完成后将自动挂载 " + mountPoint,
	}
	st := d.status
	mirrorsCopy := append([]string(nil), mirrors...)
	d.mu.Unlock()

	go d.run(mountPoint, mirrorsCopy, onReady)
	return st, true
}

func (d *DriverInstaller) run(mountPoint string, mirrors []string, onReady func() (string, error)) {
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
		// 某些安装器子进程退出后 DLL 仍需短暂落盘，轮询确认驱动就绪。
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
		if !d.detectFn().Installed {
			d.setStatus(DriverInstallStatus{
				State:      "error",
				MountPoint: mountPoint,
				Error:      "未检测到已安装的 WinFsp，请确认在权限弹窗中点击了允许，或手动运行 winget install WinFsp.WinFsp",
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

// NormalizeMountPoint 规范化不同平台的挂载路径格式（Windows 盘符统一为 "X:"）。
func NormalizeMountPoint(mp string) string {
	mp = strings.TrimSpace(mp)
	if runtime.GOOS == "windows" {
		mp = strings.TrimRight(mp, `\/`)
		if len(mp) == 1 && ((mp[0] >= 'a' && mp[0] <= 'z') || (mp[0] >= 'A' && mp[0] <= 'Z')) {
			mp = strings.ToUpper(mp) + ":"
		} else if len(mp) == 2 && mp[1] == ':' {
			mp = strings.ToUpper(mp)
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

package mount

import (
	"runtime"
	"sync"

	"github.com/Acefake/115-mount/internal/vfs"
)

// Status 描述本地 FUSE/WinFsp/macFUSE 挂载状态。
type Status struct {
	Supported  bool   `json:"supported"`
	Platform   string `json:"platform"`
	Mounted    bool   `json:"mounted"`
	MountPoint string `json:"mount_point"`
	LastError  string `json:"last_error,omitempty"`
	DriverHint string `json:"driver_hint,omitempty"`
}

// DriverHint 返回当前平台所需的挂载驱动提示。
func DriverHint() string {
	switch runtime.GOOS {
	case "darwin":
		return "需要安装 macFUSE 或 FUSE-T；若未安装也可直接用 WebDAV（Finder ⌘K）"
	case "windows":
		return "需要安装 WinFsp；若未安装也可直接用 WebDAV"
	default:
		return "需要安装 fuse / fuse3（libfuse）；若未安装也可直接用 WebDAV"
	}
}

// Manager 负责管理本地文件系统挂载生命周期。
type Manager struct {
	fs         *vfs.FS
	mu         sync.Mutex
	mounted    bool
	mountPoint string
	lastErr    string
	active     activeMount
}

type activeMount interface {
	Unmount() error
}

// NewManager 创建挂载管理器。
func NewManager(fs *vfs.FS) *Manager {
	return &Manager{fs: fs}
}

// Status 返回当前挂载状态。
func (m *Manager) Status() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	return Status{
		Supported:  fuseSupported(),
		Platform:   runtime.GOOS,
		Mounted:    m.mounted,
		MountPoint: m.mountPoint,
		LastError:  m.lastErr,
		DriverHint: DriverHint(),
	}
}

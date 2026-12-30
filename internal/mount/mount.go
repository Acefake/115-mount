package mount

import (
	"runtime"
	"sort"
	"sync"

	"github.com/Acefake/115-mount/internal/upload"
	"github.com/Acefake/115-mount/internal/vfs"
)

// Spec 描述一个待挂载的本地盘符/目录规格。
type Spec struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	RootCID    string `json:"root_cid"`
	MountPoint string `json:"mount_point"`
	ReadOnly   bool   `json:"read_only"`
}

// EntryStatus 描述单个挂载点的运行状态。
type EntryStatus struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	RootCID    string `json:"root_cid"`
	MountPoint string `json:"mount_point"`
	ReadOnly   bool   `json:"read_only"`
	Mounted    bool   `json:"mounted"`
	Backend    string `json:"backend,omitempty"` // fuse | smb-win | webdav-win
	LastError  string `json:"last_error,omitempty"`
}

// Status 描述全局挂载状态（兼容旧前端字段并扩展多挂载点与驱动检测）。
type Status struct {
	Supported  bool          `json:"supported"`
	Platform   string        `json:"platform"`
	Mounted    bool          `json:"mounted"`
	MountPoint string        `json:"mount_point"`
	LastError  string        `json:"last_error,omitempty"`
	DriverHint string        `json:"driver_hint,omitempty"`
	Driver     DriverInfo    `json:"driver"`
	Mounts     []EntryStatus `json:"mounts"`
}

// DriverHint 返回当前平台所需的挂载驱动提示。
func DriverHint() string {
	return DetectDriver().Hint
}

type activeMount interface {
	Unmount() error
}

type mountRecord struct {
	spec     Spec
	mounting bool
	mounted  bool
	backend  string
	lastErr  string
	active   activeMount
}

// Manager 支持并发管理多个本地文件系统挂载点。
type Manager struct {
	fs      *vfs.FS
	uploads *upload.Queue
	mu      sync.Mutex
	records map[string]*mountRecord
	lastErr string
}

// NewManager 创建多挂载点管理器。
func NewManager(fs *vfs.FS, uploads *upload.Queue) *Manager {
	return &Manager{
		fs:      fs,
		uploads: uploads,
		records: make(map[string]*mountRecord),
	}
}

// Status 返回全局状态及所有已挂载点列表。
func (m *Manager) Status() Status {
	drv := DetectDriver()
	m.mu.Lock()
	defer m.mu.Unlock()

	var list []EntryStatus
	var firstPoint string
	anyMounted := false
	for _, r := range m.records {
		list = append(list, EntryStatus{
			ID:         r.spec.ID,
			Name:       r.spec.Name,
			RootCID:    r.spec.RootCID,
			MountPoint: r.spec.MountPoint,
			ReadOnly:   r.spec.ReadOnly,
			Mounted:    r.mounted,
			Backend:    r.backend,
			LastError:  r.lastErr,
		})
		if r.mounted {
			anyMounted = true
			if firstPoint == "" {
				firstPoint = r.spec.MountPoint
			}
		}
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })

	return Status{
		Supported:  fuseSupported(),
		Platform:   runtime.GOOS,
		Mounted:    anyMounted,
		MountPoint: firstPoint,
		LastError:  m.lastErr,
		DriverHint: drv.Hint,
		Driver:     drv,
		Mounts:     list,
	}
}

// Mount 挂载默认挂载点（向后兼容旧 API）。
func (m *Manager) Mount(mountPoint string) error {
	return m.MountSpec(Spec{
		ID:         "default",
		Name:       "YM-DRIVE",
		RootCID:    m.fs.RootCID(),
		MountPoint: mountPoint,
		ReadOnly:   m.fs.ReadOnly(),
	})
}

// Unmount 卸载所有活跃挂载点（向后兼容旧 API）。
func (m *Manager) Unmount() error {
	return m.UnmountAll()
}

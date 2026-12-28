//go:build !cgo && !windows

package mount

import "errors"

func fuseSupported() bool {
	return false
}

// MountSpec 在纯 Go 非 Windows 构建下不可用。
func (m *Manager) MountSpec(_ Spec) error {
	msg := "当前二进制为纯 Go 构建（不含 CGO/FUSE）；请使用带 FUSE 的发行版或直接连接 WebDAV"
	m.mu.Lock()
	m.lastErr = msg
	m.mu.Unlock()
	return errors.New(msg)
}

// UnmountID 在无 FUSE 支持时为空操作。
func (m *Manager) UnmountID(_ string) error {
	return nil
}

// UnmountAll 在无 FUSE 支持时为空操作。
func (m *Manager) UnmountAll() error {
	return nil
}

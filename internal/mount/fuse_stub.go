//go:build !cgo && !windows

package mount

import "errors"

func fuseSupported() bool {
	return false
}

// Mount 在纯 Go（CGO_ENABLED=0）构建下不可用，提示使用 WebDAV 或启用 CGO 构建。
func (m *Manager) Mount(_ string) error {
	msg := "当前二进制为纯 Go 构建（不含 CGO/FUSE）；请使用带 FUSE 的发行版或直接连接 WebDAV"
	m.mu.Lock()
	m.lastErr = msg
	m.mu.Unlock()
	return errors.New(msg)
}

// Unmount 在无 FUSE 支持时为空操作。
func (m *Manager) Unmount() error {
	return nil
}

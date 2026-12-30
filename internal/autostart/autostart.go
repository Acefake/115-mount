package autostart

import (
	"os"
	"path/filepath"
)

const appName = "115-mount"

// IsEnabled 检查当前系统是否已启用开机自启。
func IsEnabled() bool {
	return isEnabledPlatform()
}

// Set 启用或禁用开机自启。
func Set(enable bool) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	return setPlatform(exe, enable)
}

//go:build !windows

package mount

import (
	"os"
	"syscall"
)

// mountPointDev 返回路径所在文件系统的设备号，用于判断 FUSE 挂载是否已覆盖原本地目录。
func mountPointDev(path string) (uint64, bool) {
	fi, err := os.Stat(path)
	if err != nil {
		return 0, false
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return uint64(st.Dev), true
}

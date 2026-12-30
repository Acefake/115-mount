//go:build !windows

package mount

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// IsMountPointOccupied 判断目标路径是否不可用（非空目录、普通文件，或 macOS 下无权创建的 /Volumes 路径）。
func IsMountPointOccupied(mp string) bool {
	mp = NormalizeMountPoint(mp)
	if mp == "" {
		return false
	}
	clean := filepath.Clean(mp)
	info, err := os.Stat(clean)
	if err != nil {
		if os.IsNotExist(err) && runtime.GOOS == "darwin" {
			// 现代 macOS 的 /Volumes 仅 root 可写，普通用户无法在其中 mkdir。
			if clean == "/Volumes" || strings.HasPrefix(clean, "/Volumes/") {
				return os.Geteuid() != 0
			}
		}
		return false
	}
	if !info.IsDir() {
		return true
	}
	entries, err := os.ReadDir(clean)
	return err == nil && len(entries) > 0
}

// SuggestMountPoint 返回首个未被占用的默认挂载目录（macOS/Linux 优先使用用户主目录下 ~/YM-DRIVE，免 sudo）。
func SuggestMountPoint(used []string) (string, error) {
	occupied := make(map[string]bool, len(used))
	for _, u := range used {
		if s := NormalizeMountPoint(u); s != "" {
			occupied[filepath.Clean(s)] = true
		}
	}
	base := "/mnt/YM-DRIVE"
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		base = filepath.Join(home, "YM-DRIVE")
	} else if runtime.GOOS == "darwin" {
		base = "/Volumes/YM-DRIVE"
	}
	candidates := make([]string, 0, 10)
	candidates = append(candidates, base)
	for i := 2; i <= 10; i++ {
		candidates = append(candidates, fmt.Sprintf("%s-%d", base, i))
	}
	for _, c := range candidates {
		if IsMountPointOccupied(c) {
			occupied[filepath.Clean(c)] = true
		}
	}
	for _, c := range candidates {
		if !occupied[filepath.Clean(c)] {
			return c, nil
		}
	}
	return "", fmt.Errorf("没有可用的空闲挂载路径")
}

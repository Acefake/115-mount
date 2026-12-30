//go:build !windows

package mount

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// IsMountPointOccupied 判断目标路径是否为非空目录或已存在的普通文件。
func IsMountPointOccupied(mp string) bool {
	mp = strings.TrimSpace(mp)
	if mp == "" {
		return false
	}
	info, err := os.Stat(mp)
	if err != nil {
		return false
	}
	if !info.IsDir() {
		return true
	}
	entries, err := os.ReadDir(mp)
	return err == nil && len(entries) > 0
}

// SuggestMountPoint 返回首个未被占用的默认挂载目录。
func SuggestMountPoint(used []string) (string, error) {
	occupied := make(map[string]bool, len(used))
	for _, u := range used {
		if s := strings.TrimSpace(u); s != "" {
			occupied[s] = true
		}
	}
	base := "/Volumes/115"
	if runtime.GOOS != "darwin" {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			base = filepath.Join(home, "115")
		} else {
			base = "/mnt/115"
		}
	}
	candidates := make([]string, 0, 10)
	candidates = append(candidates, base)
	for i := 2; i <= 10; i++ {
		candidates = append(candidates, fmt.Sprintf("%s-%d", base, i))
	}
	for _, c := range candidates {
		if IsMountPointOccupied(c) {
			occupied[c] = true
		}
	}
	for _, c := range candidates {
		if !occupied[c] {
			return c, nil
		}
	}
	return "", fmt.Errorf("没有可用的空闲挂载路径")
}

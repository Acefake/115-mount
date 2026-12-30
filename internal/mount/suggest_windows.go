//go:build windows

package mount

import (
	"os"
	"strings"
)

var windowsPreferredDrives = []string{
	"X:", "Z:", "Y:", "W:", "V:", "U:", "T:", "S:", "R:", "Q:",
	"P:", "O:", "N:", "M:", "L:", "K:", "J:", "I:", "H:", "F:", "E:",
}

// IsMountPointOccupied 判断 Windows 盘符或本地路径是否已被系统占用。
func IsMountPointOccupied(mp string) bool {
	norm := NormalizeMountPoint(mp)
	if norm == "" {
		return false
	}
	checkPath := norm
	if len(checkPath) == 2 && checkPath[1] == ':' {
		checkPath += `\`
	}
	_, err := os.Stat(checkPath)
	return err == nil
}

// SuggestMountPoint 返回首个未被系统和已有配置占用的 Windows 盘符（优先 X:）。
func SuggestMountPoint(used []string) (string, error) {
	occupied := make(map[string]bool, len(used)+8)
	for _, u := range used {
		if norm := NormalizeMountPoint(u); norm != "" {
			occupied[strings.ToUpper(norm)] = true
		}
	}
	for _, d := range windowsPreferredDrives {
		if IsMountPointOccupied(d) {
			occupied[strings.ToUpper(d)] = true
		}
	}
	return pickFromCandidates(windowsPreferredDrives, occupied)
}

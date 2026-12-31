//go:build windows

package mount

import (
	"os"
	"strings"

	"golang.org/x/sys/windows"
)

var windowsPreferredDrives = []string{
	"X:", "Z:", "Y:", "W:", "V:", "U:", "T:", "S:", "R:", "Q:",
	"P:", "O:", "N:", "M:", "L:", "K:", "J:", "I:", "H:", "F:", "E:",
}

func logicalDrivesMask() uint32 {
	mask, err := windows.GetLogicalDrives()
	if err != nil {
		return 0
	}
	return mask
}

// IsMountPointOccupied 判断 Windows 盘符或本地路径是否已被系统占用。
// 对盘符优先使用 GetLogicalDrives() 内核位图，避免离线网络盘导致 os.Stat 阻塞或误判空闲。
func IsMountPointOccupied(mp string) bool {
	norm := NormalizeMountPoint(mp)
	if norm == "" {
		return false
	}
	if len(norm) == 2 && norm[1] == ':' {
		letter := strings.ToUpper(norm)[0]
		if letter >= 'A' && letter <= 'Z' {
			if mask := logicalDrivesMask(); mask != 0 {
				return mask&(1<<uint(letter-'A')) != 0
			}
		}
		_, err := os.Stat(norm + `\`)
		return err == nil
	}
	_, err := os.Stat(norm)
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
	mask := logicalDrivesMask()
	for _, d := range windowsPreferredDrives {
		upper := strings.ToUpper(d)
		if mask != 0 {
			if mask&(1<<uint(upper[0]-'A')) != 0 {
				occupied[upper] = true
			}
		} else if IsMountPointOccupied(d) {
			occupied[upper] = true
		}
	}
	return pickFromCandidates(windowsPreferredDrives, occupied)
}

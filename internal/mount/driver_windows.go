//go:build windows

package mount

import (
	"path/filepath"
	"runtime"
	"syscall"
	"unsafe"
)

func winFspDLLName() string {
	switch runtime.GOARCH {
	case "arm64":
		return "winfsp-a64.dll"
	case "amd64":
		return "winfsp-x64.dll"
	case "386":
		return "winfsp-x86.dll"
	default:
		return "winfsp-x64.dll"
	}
}

// detectWinFspInstalled 与 cgofuse 的 fspload() 保持一致：
// 读取 HKLM\Software\WinFsp (WOW64_32KEY) 的 InstallDir 并校验对应架构的 DLL 已落盘。
func detectWinFspInstalled() bool {
	dllName := winFspDLLName()

	if dir := queryWinFspInstallDir(); dir != "" {
		if exists(filepath.Join(dir, "bin", dllName)) {
			return true
		}
	}
	// 兜底检查 DLL 是否直接位于系统搜索路径或默认目录。
	if dll, err := syscall.LoadDLL(dllName); err == nil {
		_ = dll.Release()
		return true
	}
	return false
}

func queryWinFspInstallDir() string {
	kname, err := syscall.UTF16PtrFromString(`Software\WinFsp`)
	if err != nil {
		return ""
	}
	var regkey syscall.Handle
	if err := syscall.RegOpenKeyEx(syscall.HKEY_LOCAL_MACHINE, kname, 0, syscall.KEY_READ|syscall.KEY_WOW64_32KEY, &regkey); err != nil {
		return ""
	}
	defer syscall.RegCloseKey(regkey)

	vname, err := syscall.UTF16PtrFromString("InstallDir")
	if err != nil {
		return ""
	}
	var pathbuf [syscall.MAX_PATH]uint16
	var regtype uint32
	size := uint32(len(pathbuf) * 2)
	if err := syscall.RegQueryValueEx(regkey, vname, nil, &regtype, (*byte)(unsafe.Pointer(&pathbuf[0])), &size); err != nil || regtype != syscall.REG_SZ {
		return ""
	}
	if size > 0 && pathbuf[size/2-1] == 0 {
		size -= 2
	}
	return syscall.UTF16ToString(pathbuf[:size/2])
}

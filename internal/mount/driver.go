package mount

import (
	"os"
	"runtime"
)

// DriverInfo 描述当前系统本地挂载驱动的检测结果与安装引导。
type DriverInfo struct {
	Platform   string `json:"platform"`
	Installed  bool   `json:"installed"`
	Name       string `json:"name"`
	Hint       string `json:"hint"`
	InstallURL string `json:"install_url,omitempty"`
	InstallCmd string `json:"install_cmd,omitempty"`
}

// DetectDriver 自动检测 macOS (macFUSE/FUSE-T)、Windows (WinFsp)、Linux (/dev/fuse) 驱动是否就绪。
func DetectDriver() DriverInfo {
	switch runtime.GOOS {
	case "darwin":
		// 检测顺序与 cgofuse 的 dlopen 顺序保持一致：优先实际 dylib，避免残留 macfuse.fs 目录误判。
		if exists("/usr/local/lib/libfuse.2.dylib") || exists("/usr/local/lib/libosxfuse.2.dylib") {
			return DriverInfo{Platform: "darwin", Installed: true, Name: "macFUSE", Hint: "macFUSE 已就绪"}
		}
		if exists("/usr/local/lib/libfuse-t.dylib") {
			return DriverInfo{Platform: "darwin", Installed: true, Name: "FUSE-T", Hint: "FUSE-T 已就绪"}
		}
		if exists("/Library/Filesystems/macfuse.fs") {
			return DriverInfo{Platform: "darwin", Installed: true, Name: "macFUSE", Hint: "macFUSE 已就绪"}
		}
		return DriverInfo{
			Platform:   "darwin",
			Installed:  false,
			Name:       "FUSE-T",
			Hint:       "未检测到 FUSE-T 或 macFUSE；可点击一键挂载自动安装免重启的 FUSE-T，或直接使用零驱动 WebDAV（Finder ⌘K）",
			InstallURL: "https://github.com/macos-fuse-t/fuse-t/releases",
			InstallCmd: "brew install macos-fuse-t/homebrew-cask/fuse-t",
		}
	case "windows":
		if detectWinFspInstalled() {
			return DriverInfo{Platform: "windows", Installed: true, Name: "WinFsp", Hint: "WinFsp 已就绪"}
		}
		return DriverInfo{
			Platform:   "windows",
			Installed:  false,
			Name:       "WinFsp",
			Hint:       "未检测到 WinFsp；请安装 WinFsp 后挂载盘符（如 X:），或直接使用零驱动 WebDAV",
			InstallURL: "https://winfsp.dev/rel/",
			InstallCmd: "winget install WinFsp.WinFsp",
		}
	default:
		if exists("/dev/fuse") {
			return DriverInfo{Platform: "linux", Installed: true, Name: "FUSE (/dev/fuse)", Hint: "FUSE 内核模块已就绪"}
		}
		return DriverInfo{
			Platform:   runtime.GOOS,
			Installed:  false,
			Name:       "fuse / fuse3",
			Hint:       "未检测到 /dev/fuse；请安装 fuse3 或在 Docker 中挂载 --device /dev/fuse",
			InstallCmd: "sudo apt-get install -y fuse3",
		}
	}
}

func exists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

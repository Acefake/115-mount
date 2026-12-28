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
		if exists("/Library/Filesystems/macfuse.fs") {
			return DriverInfo{Platform: "darwin", Installed: true, Name: "macFUSE", Hint: "macFUSE 已就绪"}
		}
		if exists("/usr/local/lib/libfuse-t.dylib") || exists("/opt/homebrew/lib/libfuse-t.dylib") {
			return DriverInfo{Platform: "darwin", Installed: true, Name: "FUSE-T", Hint: "FUSE-T 已就绪"}
		}
		return DriverInfo{
			Platform:   "darwin",
			Installed:  false,
			Name:       "macFUSE / FUSE-T",
			Hint:       "未检测到 macFUSE 或 FUSE-T；请安装后启用本地目录挂载，或直接使用零驱动 WebDAV（Finder ⌘K）",
			InstallURL: "https://osxfuse.github.io/",
			InstallCmd: "brew install --cask macfuse",
		}
	case "windows":
		if exists(`C:\Program Files (x86)\WinFsp\bin\winfsp-x64.dll`) || exists(`C:\Program Files\WinFsp\bin\winfsp-x64.dll`) {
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

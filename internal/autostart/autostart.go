package autostart

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

const (
	appName      = "115-mount"
	macPlistName = "com.acefake.115mount.plist"
	winRegKey    = `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`
)

// IsEnabled 检查当前系统是否已启用开机自启。
func IsEnabled() bool {
	switch runtime.GOOS {
	case "darwin":
		p, err := macPlistPath()
		if err != nil {
			return false
		}
		_, err = os.Stat(p)
		return err == nil
	case "windows":
		out, err := exec.Command("reg", "query", winRegKey, "/v", appName).CombinedOutput()
		return err == nil && strings.Contains(string(out), appName)
	default:
		p, err := linuxDesktopPath()
		if err != nil {
			return false
		}
		_, err = os.Stat(p)
		return err == nil
	}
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
	switch runtime.GOOS {
	case "darwin":
		return setMac(exe, enable)
	case "windows":
		return setWindows(exe, enable)
	default:
		return setLinux(exe, enable)
	}
}

func macPlistPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, "Library", "LaunchAgents", macPlistName), nil
}

func setMac(exe string, enable bool) error {
	p, err := macPlistPath()
	if err != nil {
		return err
	}
	if !enable {
		err := os.Remove(p)
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	plist := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>com.acefake.115mount</string>
  <key>ProgramArguments</key>
  <array>
    <string>%s</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <false/>
</dict>
</plist>
`, exe)
	return os.WriteFile(p, []byte(plist), 0o644)
}

func setWindows(exe string, enable bool) error {
	if !enable {
		_ = exec.Command("reg", "delete", winRegKey, "/v", appName, "/f").Run()
		return nil
	}
	return exec.Command("reg", "add", winRegKey, "/v", appName, "/t", "REG_SZ", "/d", `"`+exe+`"`, "/f").Run()
}

func linuxDesktopPath() (string, error) {
	cfg, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(cfg, "autostart", appName+".desktop"), nil
}

func setLinux(exe string, enable bool) error {
	p, err := linuxDesktopPath()
	if err != nil {
		return err
	}
	if !enable {
		err := os.Remove(p)
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	desktop := fmt.Sprintf(`[Desktop Entry]
Type=Application
Name=115-mount
Exec=%s
X-GNOME-Autostart-enabled=true
`, exe)
	return os.WriteFile(p, []byte(desktop), 0o644)
}

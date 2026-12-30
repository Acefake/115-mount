//go:build !windows

package autostart

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

const (
	macPlistName       = "com.acefake.ymdrive.plist"
	legacyMacPlistName = "com.acefake.115mount.plist"
)

func isEnabledPlatform() bool {
	switch runtime.GOOS {
	case "darwin":
		p, err := macPlistPath()
		if err != nil {
			return false
		}
		_, err = os.Stat(p)
		return err == nil
	default:
		p, err := linuxDesktopPath()
		if err != nil {
			return false
		}
		_, err = os.Stat(p)
		return err == nil
	}
}

func setPlatform(exe string, enable bool) error {
	switch runtime.GOOS {
	case "darwin":
		return setMac(exe, enable)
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
		if home, hErr := os.UserHomeDir(); hErr == nil {
			_ = os.Remove(filepath.Join(home, "Library", "LaunchAgents", legacyMacPlistName))
		}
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
  <string>com.acefake.ymdrive</string>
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
Name=YM-DRIVE
Exec=%s
X-GNOME-Autostart-enabled=true
`, exe)
	return os.WriteFile(p, []byte(desktop), 0o644)
}

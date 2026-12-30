//go:build windows

package autostart

import (
	"errors"
	"strings"

	"golang.org/x/sys/windows/registry"
)

const winRegSubKey = `Software\Microsoft\Windows\CurrentVersion\Run`

func isEnabledPlatform() bool {
	return isEnabledInRegistry(winRegSubKey, appName)
}

func setPlatform(exe string, enable bool) error {
	return setInRegistry(winRegSubKey, appName, exe, enable)
}

func isEnabledInRegistry(subKey, valueName string) bool {
	k, err := registry.OpenKey(registry.CURRENT_USER, subKey, registry.QUERY_VALUE)
	if err != nil {
		return false
	}
	defer k.Close()

	val, _, err := k.GetStringValue(valueName)
	return err == nil && strings.TrimSpace(val) != ""
}

func setInRegistry(subKey, valueName, exe string, enable bool) error {
	if !enable {
		k, err := registry.OpenKey(registry.CURRENT_USER, subKey, registry.SET_VALUE)
		if err != nil {
			if errors.Is(err, registry.ErrNotExist) {
				return nil
			}
			return err
		}
		defer k.Close()
		if err := k.DeleteValue(valueName); err != nil && !errors.Is(err, registry.ErrNotExist) {
			return err
		}
		return nil
	}

	k, _, err := registry.CreateKey(registry.CURRENT_USER, subKey, registry.SET_VALUE)
	if err != nil {
		return err
	}
	defer k.Close()
	return k.SetStringValue(valueName, `"`+exe+`"`)
}

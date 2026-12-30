//go:build !windows

package mount

import "errors"

func tryMountSMBFallback(_ *Manager, _ Spec) (activeMount, error) {
	return nil, errors.New("当前系统不支持 Windows 本地 SMB3 回退挂载")
}

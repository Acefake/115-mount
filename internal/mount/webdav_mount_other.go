//go:build !windows

package mount

import "errors"

func tryMountWebDAVFallback(_ *Manager, _ Spec) (activeMount, error) {
	return nil, errors.New("当前系统不支持免驱动 WebDAV 回退挂载")
}

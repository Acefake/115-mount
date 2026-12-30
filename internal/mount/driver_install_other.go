//go:build !windows && !darwin

package mount

import (
	"context"
	"fmt"
)

func installPlatformDriver(_ context.Context, _ []string) error {
	drv := DetectDriver()
	if drv.InstallCmd != "" {
		return fmt.Errorf("当前系统需手动安装 %s，请运行：%s", drv.Name, drv.InstallCmd)
	}
	return fmt.Errorf("当前系统需手动安装 %s", drv.Name)
}

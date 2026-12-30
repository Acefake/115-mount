//go:build windows

package mount

import (
	"context"
	"testing"
)

func TestNewWingetInstallCmdHidesConsoleWindow(t *testing.T) {
	cmd := newWingetInstallCmd(context.Background(), "winget.exe")
	if cmd.SysProcAttr == nil {
		t.Fatalf("expected SysProcAttr to be set")
	}
	if !cmd.SysProcAttr.HideWindow {
		t.Fatalf("expected HideWindow=true")
	}
	if cmd.SysProcAttr.CreationFlags&createNoWindow == 0 {
		t.Fatalf("expected CREATE_NO_WINDOW flag, got 0x%x", cmd.SysProcAttr.CreationFlags)
	}
}

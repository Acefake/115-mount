//go:build windows

package mount

import (
	"context"
	"net/http"
	"net/http/httptest"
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

func TestNewHiddenNetUseCmdHidesConsoleWindow(t *testing.T) {
	cmd := newHiddenNetUseCmdContext(context.Background(), "use", "X:", "/delete", "/y")
	if cmd.SysProcAttr == nil || !cmd.SysProcAttr.HideWindow || cmd.SysProcAttr.CreationFlags&createNoWindow == 0 {
		t.Fatalf("expected hidden net.exe SysProcAttr, got %+v", cmd.SysProcAttr)
	}
}

func TestWrapLoopbackPrefixHandler(t *testing.T) {
	h := wrapLoopbackPrefixHandler("/m/secret", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// 非回环 IP 必须拒绝 403
	req := httptest.NewRequest(http.MethodGet, "/m/secret/a.txt", nil)
	req.RemoteAddr = "192.168.1.50:12345"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-loopback, got %d", rec.Code)
	}

	// 回环但前缀错误必须 404
	req = httptest.NewRequest(http.MethodGet, "/m/wrong/a.txt", nil)
	req.RemoteAddr = "127.0.0.1:12345"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for wrong prefix, got %d", rec.Code)
	}

	// 回环且前缀匹配应 200
	req = httptest.NewRequest(http.MethodGet, "/m/secret/a.txt", nil)
	req.RemoteAddr = "127.0.0.1:12345"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid loopback + prefix, got %d", rec.Code)
	}
}

func TestIsStaleLoopbackMappingOutput(t *testing.T) {
	if !isStaleLoopbackMappingOutput(`Remote name       \\127.0.0.1@51235\DavWWWRoot\m\abcdef`, "YM-DRIVE") {
		t.Fatalf("expected 127.0.0.1 WebDAV mapping to match")
	}
	if !isStaleLoopbackMappingOutput(`Remote name       \\localhost@51235\DavWWWRoot\m\abcdef`, "YM-DRIVE") {
		t.Fatalf("expected legacy localhost mapping to match")
	}
	if !isStaleLoopbackMappingOutput(`Remote name       \\127.0.0.1\YM-DRIVE`, "YM-DRIVE") {
		t.Fatalf("expected 127.0.0.1 YM-DRIVE SMB mapping to match")
	}
	if !isStaleLoopbackMappingOutput(`Remote name       \\127.0.0.1\MediaShare`, "MediaShare") {
		t.Fatalf("expected custom volName loopback SMB mapping to match")
	}
	if isStaleLoopbackMappingOutput(`Remote name       \\127.0.0.1\Users`, "YM-DRIVE") {
		t.Fatalf("unrelated loopback SMB share must not match")
	}
	if isStaleLoopbackMappingOutput(`Remote name       \\fileserver\share`, "YM-DRIVE") {
		t.Fatalf("unrelated SMB share must not match")
	}
}

func TestSanitizeDriveLabelAndMountPoints2Keys(t *testing.T) {
	if got := sanitizeDriveLabel("YM-DRIVE"); got != "YM-DRIVE" {
		t.Fatalf("unexpected label: %q", got)
	}
	if got := sanitizeDriveLabel("  "); got != "YM-DRIVE" {
		t.Fatalf("expected fallback YM-DRIVE, got %q", got)
	}
	if got := sanitizeDriveLabel(`my/drive:1#test`); got != "my-drive-1-test" {
		t.Fatalf("unexpected sanitized label: %q", got)
	}
	k1, k2 := mountPoints2KeyNames(60085, "tok123", "YM-DRIVE")
	if k1 != "##127.0.0.1@60085#DavWWWRoot#m#tok123#YM-DRIVE" || k2 != "##127.0.0.1@60085#m#tok123#YM-DRIVE" {
		t.Fatalf("unexpected MountPoints2 keys: %q / %q", k1, k2)
	}
}

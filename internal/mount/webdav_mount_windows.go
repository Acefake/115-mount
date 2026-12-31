//go:build windows

package mount

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/windows/registry"

	"github.com/Acefake/115-mount/internal/webdav"
)

type webdavActiveMount struct {
	drive        string
	srv          *http.Server
	ln           net.Listener
	mountPointID string
	mountPointAlt string
}

func (w *webdavActiveMount) Unmount() error {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := newHiddenNetUseCmdContext(ctx, "use", w.drive, "/delete", "/y")
	out, err := cmd.CombinedOutput()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()
	if sErr := w.srv.Shutdown(shutCtx); sErr != nil {
		_ = w.srv.Close()
	}
	_ = w.ln.Close()
	cleanupDriveLabelKeys(w.mountPointID, w.mountPointAlt)
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg != "" {
			return fmt.Errorf("断开盘符 %s 失败（本地服务已停止，如盘符仍残留请关闭占用窗口后重试）: %w (%s)", w.drive, err, msg)
		}
		return fmt.Errorf("断开盘符 %s 失败: %w", w.drive, err)
	}
	return nil
}

func newHiddenNetUseCmdContext(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "net", args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		HideWindow:    true,
		CreationFlags: createNoWindow,
	}
	return cmd
}

func wrapLoopbackPrefixHandler(prefix string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		if r.URL.Path != prefix && !strings.HasPrefix(r.URL.Path, prefix+"/") {
			http.NotFound(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// tryMountWebDAVFallback 在 Windows 上当 WinFsp 内核驱动被安全软件/防泄密拦截无法启动时，
// 自动在本机回环随机端口拉起带随机路径令牌的独立 WebDAV 实例，并通过 Windows 内置 WebClient 映射为盘符。
func tryMountWebDAVFallback(m *Manager, spec Spec) (activeMount, error) {
	drive := NormalizeMountPoint(spec.MountPoint)
	if len(drive) != 2 || drive[1] != ':' {
		return nil, fmt.Errorf("Windows 免驱动回退仅支持盘符挂载（如 X:），当前为 %q", spec.MountPoint)
	}

	var rawTok [16]byte
	if _, err := rand.Read(rawTok[:]); err != nil {
		return nil, err
	}
	tok := hex.EncodeToString(rawTok[:])
	volName := sanitizeDriveLabel(spec.Name)
	// 将卷标作为末段路径（/m/<token>/<volName>），既保留 128-bit 随机令牌，又让资源管理器默认名称清晰。
	prefix := "/m/" + tok + "/" + volName

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("监听本机回环端口失败: %w", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port

	view := m.fs.CloneForMount(spec.RootCID, spec.ReadOnly)
	dav := webdav.New(view, m.uploads, prefix, "", "", spec.ReadOnly)
	srv := &http.Server{
		Handler:           wrapLoopbackPrefixHandler(prefix, dav),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[mount] 本地免驱动 WebDAV 服务退出 (%s): %v", drive, err)
		}
	}()

	// 若上次进程异常退出残留了本程序的回环映射（\\127.0.0.1@...\m\... 或同名回环 SMB 共享），先自动清理，避免报“本地设备名已在使用”。
	cleanupStaleLoopbackMapping(drive, volName)

	// 直接使用 127.0.0.1:<port> 触发 Windows 内置 Microsoft-WebDAV-MiniRedir：
	// 规避 localhost 优先尝试 IPv6 ::1 导致每次建连 2s 超时卡顿，且本地匿名访问不触发 BasicAuth 提权。
	targetURL := fmt.Sprintf("http://127.0.0.1:%d/m/%s/%s", port, tok, url.PathEscape(volName))
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	cmd := newHiddenNetUseCmdContext(ctx, "use", drive, targetURL, "/persistent:no")
	out, err := cmd.CombinedOutput()
	if err != nil {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), time.Second)
		_ = srv.Shutdown(shutCtx)
		shutCancel()
		_ = ln.Close()
		return nil, fmt.Errorf("Windows 内置 WebDAV 映射 %s 失败: %w (%s)", drive, err, strings.TrimSpace(string(out)))
	}

	mpKey, mpAltKey := setWindowsDriveLabel(port, tok, volName)

	return &webdavActiveMount{
		drive:         drive,
		srv:           srv,
		ln:            ln,
		mountPointID:  mpKey,
		mountPointAlt: mpAltKey,
	}, nil
}

const mountPoints2SubKey = `Software\Microsoft\Windows\CurrentVersion\Explorer\MountPoints2`

func sanitizeDriveLabel(name string) string {
	name = strings.TrimSpace(name)
	name = strings.Map(func(r rune) rune {
		switch r {
		case '/', '\\', ':', '*', '?', '"', '<', '>', '|', '#':
			return '-'
		default:
			if r < 0x20 {
				return -1
			}
			return r
		}
	}, name)
	name = strings.Trim(name, " .-")
	if name == "" {
		return "YM-DRIVE"
	}
	return name
}

func mountPoints2KeyNames(port int, tok, volName string) (string, string) {
	return fmt.Sprintf("##127.0.0.1@%d#DavWWWRoot#m#%s#%s", port, tok, volName),
		fmt.Sprintf("##127.0.0.1@%d#m#%s#%s", port, tok, volName)
}

// setWindowsDriveLabel 在 HKCU MountPoints2 下写入 _LabelFromReg，
// 让 Windows 文件资源管理器直接显示简洁卷标（如 "YM-DRIVE (X:)"）而非 UNC 路径。
func setWindowsDriveLabel(port int, tok, label string) (string, string) {
	k1, k2 := mountPoints2KeyNames(port, tok, label)
	for _, sub := range []string{k1, k2} {
		if k, _, err := registry.CreateKey(registry.CURRENT_USER, mountPoints2SubKey+`\`+sub, registry.SET_VALUE); err == nil {
			_ = k.SetStringValue("_LabelFromReg", label)
			_ = k.Close()
		}
	}
	return k1, k2
}

func cleanupDriveLabelKeys(keys ...string) {
	for _, sub := range keys {
		if sub == "" {
			continue
		}
		_ = registry.DeleteKey(registry.CURRENT_USER, mountPoints2SubKey+`\`+sub)
	}
}

func isStaleLoopbackMappingOutput(out, volName string) bool {
	lower := strings.ToLower(out)
	if (strings.Contains(lower, `\\127.0.0.1@`) || strings.Contains(lower, `\\localhost@`)) && strings.Contains(lower, `\m\`) {
		return true
	}
	if volName != "" && strings.Contains(lower, `\\127.0.0.1\`+strings.ToLower(volName)) {
		return true
	}
	return strings.Contains(lower, `\\127.0.0.1\ym-drive`)
}

func cleanupStaleLoopbackMapping(drive, volName string) {
	qCtx, qCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer qCancel()
	out, err := newHiddenNetUseCmdContext(qCtx, "use", drive).CombinedOutput()
	if err != nil {
		return
	}
	if isStaleLoopbackMappingOutput(string(out), volName) {
		dCtx, dCancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer dCancel()
		_ = newHiddenNetUseCmdContext(dCtx, "use", drive, "/delete", "/y").Run()
	}
}

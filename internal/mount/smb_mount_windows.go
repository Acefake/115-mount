//go:build windows

package mount

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"

	"github.com/Acefake/115-mount/internal/smbserver"
)

const win11SMBAltPortMinBuild uint32 = 26100 // Windows 11 24H2+ 原生支持 net use /TCPPORT

type smbActiveMount struct {
	drive       string
	srv         *smbserver.Server
	mountKey    string
	mountKeyAlt string
}

func (s *smbActiveMount) Unmount() error {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := newHiddenNetUseCmdContext(ctx, "use", s.drive, "/delete", "/y")
	out, err := cmd.CombinedOutput()
	_ = s.srv.Close()
	cleanupDriveLabelKeys(s.mountKey, s.mountKeyAlt)
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg != "" {
			return fmt.Errorf("断开盘符 %s 失败（本地 SMB3 服务已停止，如盘符仍残留请关闭占用窗口后重试）: %w (%s)", s.drive, err, msg)
		}
		return fmt.Errorf("断开盘符 %s 失败: %w", s.drive, err)
	}
	return nil
}

func supportsSMBAltPort() bool {
	v := windows.RtlGetVersion()
	return v != nil && v.BuildNumber >= win11SMBAltPortMinBuild
}

// tryMountSMBFallback 在 Windows 11 24H2+ 上启动内置纯 Go 本地回环 SMB 3.1.1 服务端，
// 并通过系统原生 `net use <drive> \\127.0.0.1\<share> <pass> /USER:<user> /TCPPORT:<port>` 映射为盘符。
// 支持无限大文件（>100GB）、64 位任意偏移瞬时拖动播放、零本地全量拷贝且零第三方驱动。
func tryMountSMBFallback(m *Manager, spec Spec) (activeMount, error) {
	if !supportsSMBAltPort() {
		return nil, fmt.Errorf("当前 Windows 版本不支持非 445 端口 SMB 挂载（需 Windows 11 24H2 Build >= %d）", win11SMBAltPortMinBuild)
	}
	drive := NormalizeMountPoint(spec.MountPoint)
	if len(drive) != 2 || drive[1] != ':' {
		return nil, fmt.Errorf("Windows 本地 SMB3 挂载仅支持盘符（如 X:），当前为 %q", spec.MountPoint)
	}

	// 每次挂载生成一次性随机回环凭据（仅监听 127.0.0.1），最小化本机多会话暴露面。
	var rawCred [20]byte
	if _, err := rand.Read(rawCred[:]); err != nil {
		return nil, err
	}
	user := "ym-" + hex.EncodeToString(rawCred[:4])
	pass := hex.EncodeToString(rawCred[4:])
	volName := sanitizeDriveLabel(spec.Name)

	view := m.fs.CloneForMount(spec.RootCID, spec.ReadOnly)
	srv, port, err := smbserver.ListenAndServeLoopback(view, m.uploads, smbserver.Config{
		ShareName: volName,
		Username:  user,
		Password:  pass,
		ReadOnly:  spec.ReadOnly,
	})
	if err != nil {
		return nil, err
	}

	// 清理上次异常退出可能残留的本机回环映射（仅匹配本程序共享名或回环 WebDAV 令牌路径）。
	cleanupStaleLoopbackMapping(drive, volName)

	uncPath := fmt.Sprintf(`\\127.0.0.1\%s`, volName)
	var out []byte
	var mountErr error
	// 刚断开同一本机回环共享后，Windows mrxsmb20 内核会话清理偶尔存在数十至数百毫秒延迟，
	// 首次 net use 可能报 System error 67 / 1219；对本机端口短暂退避重试即可稳定挂载。
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * 350 * time.Millisecond)
			cleanupStaleLoopbackMapping(drive, volName)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		cmd := newHiddenNetUseCmdContext(
			ctx,
			"use",
			drive,
			uncPath,
			pass,
			"/USER:"+user,
			fmt.Sprintf("/TCPPORT:%d", port),
			"/PERSISTENT:NO",
		)
		out, mountErr = cmd.CombinedOutput()
		cancel()
		if mountErr == nil {
			break
		}
	}
	if mountErr != nil {
		_ = srv.Close()
		return nil, fmt.Errorf("Windows SMB3 映射 %s 失败: %w (%s)", drive, mountErr, strings.TrimSpace(string(out)))
	}

	k1, k2 := setWindowsSMBDriveLabel(volName)
	return &smbActiveMount{
		drive:       drive,
		srv:         srv,
		mountKey:    k1,
		mountKeyAlt: k2,
	}, nil
}

func smbMountPoints2KeyNames(volName string) (string, string) {
	return fmt.Sprintf("##127.0.0.1#%s", volName), fmt.Sprintf("##localhost#%s", volName)
}

func setWindowsSMBDriveLabel(label string) (string, string) {
	k1, k2 := smbMountPoints2KeyNames(label)
	for _, sub := range []string{k1, k2} {
		if k, _, err := registry.CreateKey(registry.CURRENT_USER, mountPoints2SubKey+`\`+sub, registry.SET_VALUE); err == nil {
			_ = k.SetStringValue("_LabelFromReg", label)
			_ = k.Close()
		}
	}
	return k1, k2
}

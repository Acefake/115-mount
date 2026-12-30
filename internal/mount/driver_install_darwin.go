//go:build darwin

package mount

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// installPlatformDriver 在 macOS 上自动下载免内核扩展、免重启的 FUSE-T 官方 .pkg
// 并通过系统原生管理员授权对话框（osascript）静默安装。
func installPlatformDriver(ctx context.Context, mirrors []string) error {
	downloadURL, assetName, err := fetchLatestFuseTPKG(ctx)
	if err != nil {
		return fmt.Errorf("获取 FUSE-T 官方安装包地址失败: %w", err)
	}

	safeName := sanitizeAssetName(assetName)
	pkgPath := filepath.Join(os.TempDir(), fmt.Sprintf("115-mount-%d-%s", time.Now().UnixNano(), safeName))
	defer os.Remove(pkgPath)

	if err := downloadInstallerWithMirrors(ctx, downloadURL, mirrors, pkgPath, isValidPKGFile, "PKG"); err != nil {
		return fmt.Errorf("下载 FUSE-T 安装包失败: %w", err)
	}

	cmd := newDarwinPkgInstallCmd(ctx, pkgPath)
	out, err := cmd.CombinedOutput()
	if err != nil && !DetectDriver().Installed {
		return fmt.Errorf("FUSE-T 安装未完成（若取消了密码授权请重试）: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// newDarwinPkgInstallCmd 通过 osascript argv 传递路径并使用 AppleScript quoted form 避免任何拼接注入。
func newDarwinPkgInstallCmd(ctx context.Context, pkgPath string) *exec.Cmd {
	return exec.CommandContext(ctx, "osascript",
		"-e", "on run argv",
		"-e", `do shell script "/usr/sbin/installer -pkg " & quoted form of (item 1 of argv) & " -target /" with administrator privileges`,
		"-e", "end run",
		"--", pkgPath,
	)
}

func fetchLatestFuseTPKG(ctx context.Context) (string, string, error) {
	client := &http.Client{Timeout: 20 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.github.com/repos/macos-fuse-t/fuse-t/releases/latest", nil)
	if err != nil {
		return "", "", err
	}
	req.Header.Set("User-Agent", "115-mount")
	resp, err := client.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var rel struct {
		Assets []struct {
			Name string `json:"name"`
			URL  string `json:"browser_download_url"`
		} `json:"assets"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rel); err != nil {
		return "", "", err
	}
	for _, a := range rel.Assets {
		base := filepath.Base(a.Name)
		if base != "" && base != "." && base != ".." && !strings.ContainsAny(base, `/\`) &&
			strings.HasSuffix(strings.ToLower(base), ".pkg") &&
			strings.HasPrefix(a.URL, "https://github.com/macos-fuse-t/fuse-t/releases/download/") {
			return a.URL, base, nil
		}
	}
	return "", "", errors.New("未在 FUSE-T 最新发行版中找到 .pkg 安装包")
}

// isValidPKGFile 校验 macOS .pkg (XAR 归档) 头部魔数 "xar!"。
func isValidPKGFile(path string) bool {
	return hasFileMagic(path, []byte{'x', 'a', 'r', '!'})
}

func sanitizeAssetName(name string) string {
	var b strings.Builder
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			b.WriteRune(r)
		}
	}
	out := b.String()
	if out == "" || !strings.HasSuffix(strings.ToLower(out), ".pkg") {
		return "fuse-t.pkg"
	}
	return out
}

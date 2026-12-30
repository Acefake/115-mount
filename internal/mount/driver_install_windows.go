//go:build windows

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
	"syscall"
	"time"
)

const createNoWindow uint32 = 0x08000000

func newWingetInstallCmd(ctx context.Context, wingetPath string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, wingetPath,
		"install",
		"--id", "WinFsp.WinFsp",
		"--exact",
		"--source", "winget",
		"--accept-package-agreements",
		"--accept-source-agreements",
		"--disable-interactivity",
	)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		HideWindow:    true,
		CreationFlags: createNoWindow,
	}
	return cmd
}

// installPlatformDriver 在 Windows 上优先使用 winget 安装 WinFsp，
// 若 winget 不可用或失败则回退下载官方 Release MSI 并调用 msiexec 安装。
func installPlatformDriver(ctx context.Context, mirrors []string) error {
	var wingetErr error
	if wingetPath, err := exec.LookPath("winget"); err == nil {
		cmd := newWingetInstallCmd(ctx, wingetPath)
		out, err := cmd.CombinedOutput()
		if err == nil || DetectDriver().Installed {
			return nil
		}
		wingetErr = fmt.Errorf("winget 安装失败: %w (%s)", err, strings.TrimSpace(string(out)))
	}

	if err := installWinFspFromMSI(ctx, mirrors); err != nil {
		if wingetErr != nil {
			return fmt.Errorf("%v；MSI 回退也失败: %w", wingetErr, err)
		}
		return err
	}
	return nil
}

func installWinFspFromMSI(ctx context.Context, mirrors []string) error {
	downloadURL, assetName, err := fetchLatestWinFspMSI(ctx)
	if err != nil {
		return fmt.Errorf("获取 WinFsp 官方安装包地址失败: %w", err)
	}

	msiPath := filepath.Join(os.TempDir(), fmt.Sprintf("115-mount-%d-%s", time.Now().UnixNano(), assetName))
	defer os.Remove(msiPath)

	if err := downloadInstallerWithMirrors(ctx, downloadURL, mirrors, msiPath, isValidMSIFile, "MSI"); err != nil {
		return fmt.Errorf("下载 WinFsp 安装包失败: %w", err)
	}

	cmd := exec.CommandContext(ctx, "msiexec", "/i", msiPath, "/passive", "/norestart")
	out, err := cmd.CombinedOutput()
	if err != nil && !DetectDriver().Installed {
		return fmt.Errorf("msiexec 安装失败（若取消了权限提示请重试）: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func fetchLatestWinFspMSI(ctx context.Context) (string, string, error) {
	client := &http.Client{Timeout: 20 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.github.com/repos/winfsp/winfsp/releases/latest", nil)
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
			strings.HasSuffix(strings.ToLower(base), ".msi") &&
			strings.HasPrefix(a.URL, "https://github.com/winfsp/winfsp/releases/download/") {
			return a.URL, base, nil
		}
	}
	return "", "", errors.New("未在 WinFsp 最新发行版中找到 .msi 安装包")
}

// isValidMSIFile 校验 Windows Installer OLE 复合文档魔数头，拦截 HTML 错误页或损坏响应。
func isValidMSIFile(path string) bool {
	return hasFileMagic(path, []byte{0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1})
}

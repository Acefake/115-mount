//go:build windows

package mount

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// installPlatformDriver 在 Windows 上优先使用 winget 安装 WinFsp，
// 若 winget 不可用或失败则回退下载官方 Release MSI 并调用 msiexec 安装。
func installPlatformDriver(ctx context.Context, mirrors []string) error {
	var wingetErr error
	if wingetPath, err := exec.LookPath("winget"); err == nil {
		cmd := exec.CommandContext(ctx, wingetPath,
			"install",
			"--id", "WinFsp.WinFsp",
			"--exact",
			"--source", "winget",
			"--accept-package-agreements",
			"--accept-source-agreements",
			"--disable-interactivity",
		)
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

	if err := downloadWithMirrors(ctx, downloadURL, mirrors, msiPath); err != nil {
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

func downloadWithMirrors(ctx context.Context, rawURL string, mirrors []string, dest string) error {
	if len(mirrors) == 0 {
		mirrors = []string{""}
	}
	client := &http.Client{Timeout: 90 * time.Second}
	var lastErr error
	for _, prefix := range mirrors {
		target := rawURL
		if p := strings.TrimSpace(prefix); p != "" {
			// 安全约束：拒绝明文 HTTP 镜像，避免提权安装包遭中间人劫持。
			if !strings.HasPrefix(strings.ToLower(p), "https://") {
				lastErr = fmt.Errorf("已跳过非 HTTPS 镜像前缀: %s", p)
				continue
			}
			if !strings.HasSuffix(p, "/") {
				p += "/"
			}
			target = p + rawURL
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			lastErr = err
			continue
		}
		req.Header.Set("User-Agent", "115-mount")
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			lastErr = fmt.Errorf("HTTP %d (%s)", resp.StatusCode, target)
			continue
		}
		tmpFile, err := os.CreateTemp(filepath.Dir(dest), "winfsp-*.tmp")
		if err != nil {
			resp.Body.Close()
			return err
		}
		tmpName := tmpFile.Name()
		n, copyErr := io.Copy(tmpFile, resp.Body)
		closeErr := tmpFile.Close()
		resp.Body.Close()
		if copyErr != nil || closeErr != nil || n <= 100*1024 || !isValidMSIFile(tmpName) {
			_ = os.Remove(tmpName)
			if copyErr != nil {
				lastErr = copyErr
			} else if closeErr != nil {
				lastErr = closeErr
			} else if n <= 100*1024 {
				lastErr = fmt.Errorf("下载内容过小 (%d bytes)", n)
			} else {
				lastErr = fmt.Errorf("下载内容不是有效的 MSI 安装包 (%s)", target)
			}
			continue
		}
		if err := os.Rename(tmpName, dest); err != nil {
			_ = os.Remove(tmpName)
			return err
		}
		return nil
	}
	if lastErr == nil {
		lastErr = errors.New("下载失败")
	}
	return lastErr
}

// isValidMSIFile 校验 Windows Installer OLE 复合文档魔数头，拦截 HTML 错误页或损坏响应。
func isValidMSIFile(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	var header [8]byte
	if _, err := io.ReadFull(f, header[:]); err != nil {
		return false
	}
	oleMagic := [8]byte{0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1}
	return header == oleMagic
}

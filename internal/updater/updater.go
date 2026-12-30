package updater

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const DefaultRepo = "Acefake/115-mount"

// State 描述当前更新状态（用于管理页和托盘展示）。
type State string

const (
	StateIdle        State = "idle"
	StateChecking    State = "checking"
	StateAvailable   State = "available"
	StateUpToDate    State = "up_to_date"
	StateDownloading State = "downloading"
	StateInstalling  State = "installing"
	StateRestarting  State = "restarting"
	StateError       State = "error"
)

// Status 返回给前端和托盘的更新状态快照。
type Status struct {
	State          State     `json:"state"`
	CurrentVersion string    `json:"current_version"`
	LatestVersion  string    `json:"latest_version,omitempty"`
	ReleaseURL     string    `json:"release_url,omitempty"`
	ReleaseNotes   string    `json:"release_notes,omitempty"`
	AssetName      string    `json:"asset_name,omitempty"`
	AssetURL       string    `json:"asset_url,omitempty"`
	ChecksumURL    string    `json:"checksum_url,omitempty"`
	Progress       int       `json:"progress"`
	LastCheckedAt  time.Time `json:"last_checked_at,omitempty"`
	Error          string    `json:"error,omitempty"`
}

// Updater 管理基于 GitHub Releases 的自动检查、SHA-256 校验、镜像回退下载和原地替换重启。
type Updater struct {
	repo           string
	apiBase        string
	currentVersion string
	httpClient     *http.Client
	beforeRestart  func()

	mu      sync.RWMutex
	mirrors []string
	status  Status
	onEvt   func(Status)
}

// New 创建自动更新器。
func New(currentVersion, repo string, beforeRestart func()) *Updater {
	if strings.TrimSpace(repo) == "" {
		repo = DefaultRepo
	}
	u := &Updater{
		repo:           strings.TrimSpace(repo),
		apiBase:        "https://api.github.com",
		currentVersion: normalizeVersion(currentVersion),
		httpClient:     &http.Client{Timeout: 30 * time.Second},
		beforeRestart:  beforeRestart,
		mirrors:        []string{""},
		status: Status{
			State:          StateIdle,
			CurrentVersion: normalizeVersion(currentVersion),
		},
	}
	// 清理上次更新遗留的 .old 文件（Windows 场景）。
	u.cleanupOldBinary()
	return u
}

// SetMirrors 设置更新包下载镜像前缀候选列表（空串表示直连 GitHub）。
func (u *Updater) SetMirrors(mirrors []string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(mirrors) == 0 {
		u.mirrors = []string{""}
		return
	}
	u.mirrors = append([]string(nil), mirrors...)
}

func (u *Updater) mirrorCandidates(rawURL string) []string {
	u.mu.RLock()
	mirrors := append([]string(nil), u.mirrors...)
	u.mu.RUnlock()
	if len(mirrors) == 0 {
		return []string{rawURL}
	}
	out := make([]string, 0, len(mirrors))
	for _, m := range mirrors {
		m = strings.TrimSpace(m)
		if m == "" {
			out = append(out, rawURL)
		} else {
			out = append(out, strings.TrimRight(m, "/")+"/"+rawURL)
		}
	}
	return out
}

// SetAPIBase 仅用于测试覆盖 GitHub API 地址。
func (u *Updater) SetAPIBase(base string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.apiBase = strings.TrimRight(base, "/")
}

// OnChange 注册状态变化回调（供系统托盘刷新菜单）。
func (u *Updater) OnChange(fn func(Status)) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.onEvt = fn
}

// Status 返回当前更新状态。
func (u *Updater) Status() Status {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.status
}

func (u *Updater) setStatus(fn func(*Status)) Status {
	u.mu.Lock()
	fn(&u.status)
	snap := u.status
	cb := u.onEvt
	u.mu.Unlock()
	if cb != nil {
		cb(snap)
	}
	return snap
}

// AssetNameFor 返回指定平台/架构的原地热更新二进制文件名。
func AssetNameFor(goos, goarch string) string {
	ext := ""
	if goos == "windows" {
		ext = ".exe"
	}
	return fmt.Sprintf("YM-DRIVE-%s-%s%s", goos, goarch, ext)
}

func legacyAssetNameFor(goos, goarch string) string {
	ext := ""
	if goos == "windows" {
		ext = ".exe"
	}
	return fmt.Sprintf("115-mount-%s-%s%s", goos, goarch, ext)
}

// StartBackground 启动后台定期静默检查更新。
func (u *Updater) StartBackground(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 6 * time.Hour
	}
	go func() {
		// 启动 15 秒后首次静默检查，避免影响冷启动速度。
		select {
		case <-ctx.Done():
			return
		case <-time.After(15 * time.Second):
			_, _ = u.Check(ctx)
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, _ = u.Check(ctx)
			}
		}
	}()
}

type ghRelease struct {
	TagName string `json:"tag_name"`
	HTMLURL string `json:"html_url"`
	Body    string `json:"body"`
	Assets  []struct {
		Name               string `json:"name"`
		BrowserDownloadURL string `json:"browser_download_url"`
	} `json:"assets"`
}

// Check 向 GitHub Releases 查询最新版本。
func (u *Updater) Check(ctx context.Context) (Status, error) {
	u.setStatus(func(s *Status) {
		s.State = StateChecking
		s.Error = ""
	})

	u.mu.RLock()
	endpoint := fmt.Sprintf("%s/repos/%s/releases/latest", u.apiBase, u.repo)
	u.mu.RUnlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return u.fail(err)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "YM-DRIVE/"+u.currentVersion)

	resp, err := u.httpClient.Do(req)
	if err != nil {
		return u.fail(fmt.Errorf("检查更新失败: %w", err))
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		st := u.setStatus(func(s *Status) {
			s.State = StateUpToDate
			s.LatestVersion = s.CurrentVersion
			s.LastCheckedAt = time.Now()
		})
		return st, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return u.fail(fmt.Errorf("GitHub Releases 返回 HTTP %d", resp.StatusCode))
	}

	var rel ghRelease
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&rel); err != nil {
		return u.fail(fmt.Errorf("解析更新信息失败: %w", err))
	}

	latest := normalizeVersion(rel.TagName)
	targetAsset := AssetNameFor(runtime.GOOS, runtime.GOARCH)
	legacyAsset := legacyAssetNameFor(runtime.GOOS, runtime.GOARCH)
	var assetURL, legacyURL, checksumURL string
	for _, a := range rel.Assets {
		switch a.Name {
		case targetAsset:
			assetURL = a.BrowserDownloadURL
		case legacyAsset:
			legacyURL = a.BrowserDownloadURL
		case "sha256sum.txt":
			checksumURL = a.BrowserDownloadURL
		}
	}
	if assetURL == "" && legacyURL != "" {
		assetURL = legacyURL
		targetAsset = legacyAsset
	}

	if CompareVersion(latest, u.currentVersion) <= 0 {
		st := u.setStatus(func(s *Status) {
			s.State = StateUpToDate
			s.LatestVersion = latest
			s.ReleaseURL = rel.HTMLURL
			s.ReleaseNotes = strings.TrimSpace(rel.Body)
			s.LastCheckedAt = time.Now()
			s.Error = ""
		})
		return st, nil
	}

	st := u.setStatus(func(s *Status) {
		s.State = StateAvailable
		s.LatestVersion = latest
		s.ReleaseURL = rel.HTMLURL
		s.ReleaseNotes = strings.TrimSpace(rel.Body)
		s.AssetName = targetAsset
		s.AssetURL = assetURL
		s.ChecksumURL = checksumURL
		s.LastCheckedAt = time.Now()
		s.Error = ""
	})
	return st, nil
}

// Apply 下载最新版本、校验 SHA-256、原子替换当前可执行文件并触发重启。
func (u *Updater) Apply(ctx context.Context) error {
	st := u.Status()
	if st.State != StateAvailable || st.AssetURL == "" {
		var err error
		st, err = u.Check(ctx)
		if err != nil {
			return err
		}
		if st.State != StateAvailable {
			return errors.New("当前已是最新版本")
		}
		if st.AssetURL == "" {
			return fmt.Errorf("未找到当前平台（%s/%s）的更新文件，请前往 Release 页面手动下载", runtime.GOOS, runtime.GOARCH)
		}
	}

	exePath, err := os.Executable()
	if err != nil {
		_, _ = u.fail(err)
		return err
	}
	if resolved, err := filepath.EvalSymlinks(exePath); err == nil {
		exePath = resolved
	}

	u.setStatus(func(s *Status) {
		s.State = StateDownloading
		s.Progress = 0
		s.Error = ""
	})

	var expectedHash string
	if st.ChecksumURL != "" {
		expectedHash, err = u.fetchExpectedHash(ctx, st.ChecksumURL, st.AssetName)
		if err != nil {
			_, _ = u.fail(err)
			return err
		}
	}

	tmpPath := exePath + ".new"
	actualHash, err := u.downloadToFile(ctx, st.AssetURL, tmpPath)
	if err != nil {
		_ = os.Remove(tmpPath)
		_, _ = u.fail(err)
		return err
	}

	if expectedHash != "" && !strings.EqualFold(expectedHash, actualHash) {
		_ = os.Remove(tmpPath)
		err := fmt.Errorf("更新包 SHA-256 校验失败（期望 %s，实际 %s）", expectedHash, actualHash)
		_, _ = u.fail(err)
		return err
	}

	u.setStatus(func(s *Status) {
		s.State = StateInstalling
		s.Progress = 100
	})

	if err := replaceBinary(exePath, tmpPath); err != nil {
		_ = os.Remove(tmpPath)
		_, _ = u.fail(err)
		return err
	}

	u.setStatus(func(s *Status) {
		s.State = StateRestarting
	})

	// 在后台延迟 500ms 卸载挂载点、拉起新进程并退出当前进程，让 HTTP 响应先返回给前端。
	go func() {
		time.Sleep(500 * time.Millisecond)
		if u.beforeRestart != nil {
			u.beforeRestart()
		}
		cmd := exec.Command(exePath, os.Args[1:]...)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		_ = cmd.Start()
		os.Exit(0)
	}()

	return nil
}

func (u *Updater) fetchExpectedHash(ctx context.Context, checksumURL, assetName string) (string, error) {
	var lastErr error
	for _, candidate := range u.mirrorCandidates(checksumURL) {
		hash, err := u.fetchExpectedHashOnce(ctx, candidate, assetName)
		if err == nil {
			return hash, nil
		}
		lastErr = err
	}
	return "", lastErr
}

func (u *Updater) fetchExpectedHashOnce(ctx context.Context, checksumURL, assetName string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, checksumURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "YM-DRIVE/"+u.currentVersion)
	resp, err := u.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("下载校验文件失败: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("校验文件返回 HTTP %d", resp.StatusCode)
	}
	scanner := bufio.NewScanner(io.LimitReader(resp.Body, 1<<20))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 && strings.TrimPrefix(fields[1], "*") == assetName {
			return fields[0], nil
		}
	}
	return "", fmt.Errorf("sha256sum.txt 中未找到 %s 的校验值", assetName)
}

func (u *Updater) downloadToFile(ctx context.Context, downloadURL, dstPath string) (string, error) {
	var lastErr error
	for _, candidate := range u.mirrorCandidates(downloadURL) {
		hash, err := u.downloadToFileOnce(ctx, candidate, dstPath)
		if err == nil {
			return hash, nil
		}
		lastErr = err
		_ = os.Remove(dstPath)
	}
	return "", lastErr
}

func (u *Updater) downloadToFileOnce(ctx context.Context, downloadURL, dstPath string) (string, error) {
	dlClient := &http.Client{Timeout: 10 * time.Minute}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "YM-DRIVE/"+u.currentVersion)
	resp, err := dlClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("下载更新包失败: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("下载更新包返回 HTTP %d", resp.StatusCode)
	}

	f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return "", fmt.Errorf("创建临时更新文件失败（请确认应用目录可写）: %w", err)
	}
	defer f.Close()

	h := sha256.New()
	total := resp.ContentLength
	var written int64
	buf := make([]byte, 64<<10)
	lastPct := -1

	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if _, err := f.Write(buf[:n]); err != nil {
				return "", err
			}
			_, _ = h.Write(buf[:n])
			written += int64(n)
			if total > 0 {
				pct := int(written * 100 / total)
				if pct != lastPct {
					lastPct = pct
					u.setStatus(func(s *Status) { s.Progress = pct })
				}
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return "", readErr
		}
	}
	if err := f.Sync(); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func replaceBinary(exePath, newPath string) error {
	if runtime.GOOS == "windows" {
		oldPath := exePath + ".old"
		_ = os.Remove(oldPath)
		if err := os.Rename(exePath, oldPath); err != nil {
			return fmt.Errorf("重命名旧程序失败: %w", err)
		}
		if err := os.Rename(newPath, exePath); err != nil {
			_ = os.Rename(oldPath, exePath)
			return fmt.Errorf("替换新程序失败: %w", err)
		}
		return nil
	}
	if err := os.Chmod(newPath, 0o755); err != nil {
		return err
	}
	return os.Rename(newPath, exePath)
}

func (u *Updater) cleanupOldBinary() {
	exePath, err := os.Executable()
	if err != nil {
		return
	}
	_ = os.Remove(exePath + ".old")
}

func (u *Updater) fail(err error) (Status, error) {
	st := u.setStatus(func(s *Status) {
		s.State = StateError
		s.Error = err.Error()
		s.LastCheckedAt = time.Now()
	})
	return st, err
}

func normalizeVersion(v string) string {
	return strings.TrimPrefix(strings.TrimSpace(v), "v")
}

// CompareVersion 比较两个语义化版本号（a > b 返回 1，a < b 返回 -1，相等返回 0）。
func CompareVersion(a, b string) int {
	pa := parseSemver(a)
	pb := parseSemver(b)
	for i := 0; i < 3; i++ {
		if pa[i] > pb[i] {
			return 1
		}
		if pa[i] < pb[i] {
			return -1
		}
	}
	return 0
}

func parseSemver(v string) [3]int {
	v = normalizeVersion(v)
	if idx := strings.IndexAny(v, "-+"); idx >= 0 {
		v = v[:idx]
	}
	parts := strings.Split(v, ".")
	var out [3]int
	for i := 0; i < len(parts) && i < 3; i++ {
		out[i], _ = strconv.Atoi(parts[i])
	}
	return out
}

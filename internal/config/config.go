package config

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
)

// DefaultQRAppForOS 按操作系统返回默认扫码终端通道，避免 Windows / macOS / Linux 互顶。
func DefaultQRAppForOS(goos string) string {
	switch goos {
	case "windows":
		return "alipaymini"
	case "darwin":
		return "wechatmini"
	default:
		return "tv"
	}
}

// MountConfig 描述一个本地挂载点配置（支持多挂载点与独立只读锁）。
type MountConfig struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	RootCID    string `json:"root_cid"`
	MountPoint string `json:"mount_point"`
	ReadOnly   bool   `json:"read_only"`
	AutoMount  bool   `json:"auto_mount"`
}

// WebhookConfig 描述媒体库变更通知目标（支持影盒 / Emby / Jellyfin / 通用）。
type WebhookConfig struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Type      string `json:"type"` // yingbox | emby | jellyfin | generic
	URL       string `json:"url"`
	Token     string `json:"token,omitempty"`
	RootCID   string `json:"root_cid"`
	MountRoot string `json:"mount_root,omitempty"`
	Enabled   bool   `json:"enabled"`
}

// StrmConfig 描述一个 115 → 本地 STRM 镜像同步任务。
type StrmConfig struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	RootCID    string `json:"root_cid"`
	OutputDir  string `json:"output_dir"`
	BaseURL    string `json:"base_url,omitempty"`
	CleanOrph  bool   `json:"clean_orphans"`
	IntervalM  int    `json:"interval_minutes"`
	Enabled    bool   `json:"enabled"`
}

// Config 保存 115-mount 的完整配置与持久化会话。
type Config struct {
	ListenAddr    string `json:"listen_addr"`
	WebDAVPath    string `json:"webdav_path"`
	WebDAVUser    string `json:"webdav_user"`
	WebDAVPass    string `json:"webdav_pass"`
	WebDAVReadOnly bool  `json:"webdav_read_only"`
	AdminToken    string `json:"admin_token"`
	RootCID       string `json:"root_cid"`
	MountPoint    string `json:"mount_point"`
	MountAuto     bool   `json:"mount_auto"`
	ReadOnly      bool   `json:"read_only"`
	QRApp         string `json:"qr_app"`
	DirCacheTTL   int    `json:"dir_cache_ttl_sec"`
	URLCacheTTL   int    `json:"url_cache_ttl_sec"`
	ChunkSizeKB   int    `json:"chunk_size_kb"`
	CacheBudgetMB int    `json:"cache_budget_mb"`
	DiskCacheDir  string `json:"disk_cache_dir"`
	DiskCacheMB   int    `json:"disk_cache_mb"`
	ReadAhead     int    `json:"read_ahead_chunks"`
	MinReqGapMS   int    `json:"min_request_gap_ms"`

	// 写回暂存盘与高速上传配置
	StagingDir              string `json:"staging_dir"`
	StagingMaxGB            int    `json:"staging_max_gb"`
	StagingPurgeAfterUpload bool   `json:"staging_purge_after_upload"`
	UploadConcurrency       int    `json:"upload_concurrency"`
	UploadPartMB            int    `json:"upload_part_mb"`
	UploadDebounceMS        int    `json:"upload_debounce_ms"`
	UseInternalOSS          bool   `json:"use_internal_oss"`

	// 自动更新镜像前缀候选（空串表示直连 GitHub）
	UpdateMirrors []string `json:"update_mirrors,omitempty"`

	// 多挂载点、媒体库 Webhook 与 STRM 任务
	Mounts    []MountConfig   `json:"mounts,omitempty"`
	Webhooks  []WebhookConfig `json:"webhooks,omitempty"`
	StrmTasks []StrmConfig    `json:"strm_tasks,omitempty"`

	// Session 信息，文件以 0600 权限落盘。
	Cookie     string `json:"cookie,omitempty"`
	UserID     string `json:"user_id,omitempty"`
	UserName   string `json:"user_name,omitempty"`
	SessionApp string `json:"session_app,omitempty"`
}

// DefaultCacheDir 返回默认 L2 磁盘分片缓存目录。
func DefaultCacheDir() string {
	if p := os.Getenv("MOUNT115_CACHE_DIR"); p != "" {
		return p
	}
	base, err := os.UserCacheDir()
	if err != nil {
		return filepath.Join(os.TempDir(), "115-mount-cache")
	}
	return filepath.Join(base, "115-mount", "chunks")
}

// DefaultStagingDir 返回默认本地高速写回暂存盘目录（与 L2 磁盘缓存同级）。
func DefaultStagingDir() string {
	if p := os.Getenv("MOUNT115_STAGING_DIR"); p != "" {
		return p
	}
	base, err := os.UserCacheDir()
	if err != nil {
		return filepath.Join(os.TempDir(), "115-mount-staging")
	}
	return filepath.Join(base, "115-mount", "staging")
}

// Default 返回推荐的高性能默认配置。
func Default() Config {
	return Config{
		ListenAddr:        "127.0.0.1:11580",
		WebDAVPath:        "/dav",
		WebDAVUser:        "admin",
		WebDAVPass:        randomHex(12),
		WebDAVReadOnly:    true,
		AdminToken:        randomHex(16),
		RootCID:           "0",
		MountPoint:        "",
		MountAuto:         false,
		ReadOnly:          true, // 默认开启防误删只读锁，可按挂载点或全局关闭
		QRApp:             DefaultQRAppForOS(runtime.GOOS),
		DirCacheTTL:       60,
		URLCacheTTL:       3600,
		ChunkSizeKB:       4096, // 4 MB 分片
		CacheBudgetMB:     256,  // L1 内存 256 MB LRU
		DiskCacheDir:      DefaultCacheDir(),
		DiskCacheMB:       10240, // L2 磁盘 10 GB LRU（含头尾常驻）
		ReadAhead:         4,     // 顺序读 4 路并发预读（16 MB 窗口）
		MinReqGapMS:       120,
		StagingDir:              DefaultStagingDir(),
		StagingMaxGB:            50,
		StagingPurgeAfterUpload: true,
		UploadConcurrency:       4,
		UploadPartMB:      16,
		UploadDebounceMS:  2000,
		UseInternalOSS:    false,
		UpdateMirrors: []string{
			"",
			"https://gh-proxy.com/",
			"https://mirror.ghproxy.com/",
		},
	}
}

func randomHex(bytes int) string {
	b := make([]byte, bytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Store 线程安全地管理配置文件。
type Store struct {
	mu   sync.RWMutex
	path string
	cfg  Config
}

// DefaultPath 返回默认配置文件路径。
func DefaultPath() string {
	if p := os.Getenv("MOUNT115_CONFIG"); p != "" {
		return p
	}
	base, err := os.UserConfigDir()
	if err != nil {
		return "config.json"
	}
	return filepath.Join(base, "115-mount", "config.json")
}

// Load 从 path 读取配置；不存在则创建默认配置。
func Load(path string) (*Store, error) {
	if path == "" {
		path = DefaultPath()
	}
	cfg := Default()
	data, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		s := &Store{path: path, cfg: cfg}
		if err := s.saveLocked(); err != nil {
			return nil, err
		}
		return s, nil
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}
	normalize(&cfg)
	return &Store{path: path, cfg: cfg}, nil
}

func normalize(cfg *Config) {
	def := Default()
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = def.ListenAddr
	}
	if cfg.WebDAVPath == "" {
		cfg.WebDAVPath = def.WebDAVPath
	}
	if cfg.RootCID == "" {
		cfg.RootCID = "0"
	}
	if strings.TrimSpace(cfg.QRApp) == "" {
		cfg.QRApp = def.QRApp
	} else {
		cfg.QRApp = strings.TrimSpace(cfg.QRApp)
	}
	if cfg.DirCacheTTL <= 0 {
		cfg.DirCacheTTL = def.DirCacheTTL
	}
	if cfg.URLCacheTTL <= 0 {
		cfg.URLCacheTTL = def.URLCacheTTL
	}
	if cfg.ChunkSizeKB < 64 {
		cfg.ChunkSizeKB = def.ChunkSizeKB
	}
	if cfg.CacheBudgetMB < 8 {
		cfg.CacheBudgetMB = def.CacheBudgetMB
	}
	if cfg.DiskCacheDir == "" {
		cfg.DiskCacheDir = def.DiskCacheDir
	}
	if cfg.DiskCacheMB < 0 {
		cfg.DiskCacheMB = 0
	}
	if cfg.ReadAhead < 0 {
		cfg.ReadAhead = 0
	}
	if cfg.MinReqGapMS < 0 {
		cfg.MinReqGapMS = 0
	}
	if cfg.StagingDir == "" {
		cfg.StagingDir = def.StagingDir
	}
	if cfg.StagingMaxGB < 1 {
		cfg.StagingMaxGB = def.StagingMaxGB
	}
	if cfg.UploadConcurrency < 1 {
		cfg.UploadConcurrency = def.UploadConcurrency
	}
	if cfg.UploadConcurrency > 8 {
		cfg.UploadConcurrency = 8
	}
	if cfg.UploadPartMB < 1 {
		cfg.UploadPartMB = def.UploadPartMB
	}
	if cfg.UploadPartMB > 128 {
		cfg.UploadPartMB = 128
	}
	if cfg.UploadDebounceMS < 0 {
		cfg.UploadDebounceMS = def.UploadDebounceMS
	}
	if cfg.WebDAVPass == "" {
		cfg.WebDAVPass = def.WebDAVPass
	}
	if cfg.AdminToken == "" {
		cfg.AdminToken = def.AdminToken
	}
	if len(cfg.UpdateMirrors) == 0 {
		cfg.UpdateMirrors = def.UpdateMirrors
	}
	cfg.MountPoint = strings.TrimSpace(cfg.MountPoint)
	// 清理历史配置中残留的空挂载项，避免前端出现幽灵条目或阻塞一键选盘。
	if len(cfg.Mounts) > 0 {
		cleaned := make([]MountConfig, 0, len(cfg.Mounts))
		seenID := make(map[string]bool, len(cfg.Mounts))
		for _, m := range cfg.Mounts {
			if strings.TrimSpace(m.MountPoint) != "" && strings.TrimSpace(m.ID) != "" {
				seenID[strings.TrimSpace(m.ID)] = true
			}
		}
		usedID := make(map[string]bool, len(cfg.Mounts))
		nextIdx := 1
		for _, m := range cfg.Mounts {
			m.MountPoint = strings.TrimSpace(m.MountPoint)
			if m.MountPoint == "" {
				continue
			}
			m.ID = strings.TrimSpace(m.ID)
			if m.ID == "" || usedID[m.ID] {
				if !usedID["default"] && !seenID["default"] {
					m.ID = "default"
				} else {
					for {
						cand := "m-" + strconv.Itoa(nextIdx)
						nextIdx++
						if !usedID[cand] && !seenID[cand] {
							m.ID = cand
							break
						}
					}
				}
			}
			usedID[m.ID] = true
			if strings.TrimSpace(m.Name) == "" || strings.TrimSpace(m.Name) == "115 网盘" {
				m.Name = "YM-DRIVE"
			}
			if strings.TrimSpace(m.RootCID) == "" {
				m.RootCID = "0"
			}
			cleaned = append(cleaned, m)
		}
		cfg.Mounts = cleaned
	}
	// 向后兼容：若旧版只填了 MountPoint 而未建 Mounts 列表，自动同步一条默认挂载项。
	if len(cfg.Mounts) == 0 && cfg.MountPoint != "" {
		cfg.Mounts = []MountConfig{{
			ID:         "default",
			Name:       "YM-DRIVE",
			RootCID:    cfg.RootCID,
			MountPoint: cfg.MountPoint,
			ReadOnly:   cfg.ReadOnly,
			AutoMount:  cfg.MountAuto,
		}}
	}
}

func (s *Store) Path() string {
	return s.path
}

func (s *Store) Get() Config {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cp := s.cfg
	cp.Mounts = append([]MountConfig(nil), s.cfg.Mounts...)
	cp.Webhooks = append([]WebhookConfig(nil), s.cfg.Webhooks...)
	cp.StrmTasks = append([]StrmConfig(nil), s.cfg.StrmTasks...)
	cp.UpdateMirrors = append([]string(nil), s.cfg.UpdateMirrors...)
	return cp
}

func (s *Store) Update(fn func(*Config)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn(&s.cfg)
	normalize(&s.cfg)
	return s.saveLocked()
}

func (s *Store) saveLocked() error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(s.cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

package config

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// Config 保存 115-mount 的运行配置与持久化会话。
type Config struct {
	ListenAddr    string `json:"listen_addr"`
	WebDAVPath    string `json:"webdav_path"`
	WebDAVUser    string `json:"webdav_user"`
	WebDAVPass    string `json:"webdav_pass"`
	AdminToken    string `json:"admin_token"`
	RootCID       string `json:"root_cid"`
	MountPoint    string `json:"mount_point"`
	MountAuto     bool   `json:"mount_auto"`
	QRApp         string `json:"qr_app"`
	DirCacheTTL   int    `json:"dir_cache_ttl_sec"`
	URLCacheTTL   int    `json:"url_cache_ttl_sec"`
	ChunkSizeKB   int    `json:"chunk_size_kb"`
	CacheBudgetMB int    `json:"cache_budget_mb"`
	ReadAhead     int    `json:"read_ahead_chunks"`
	MinReqGapMS   int    `json:"min_request_gap_ms"`

	// Session 信息，文件以 0600 权限落盘。
	Cookie   string `json:"cookie,omitempty"`
	UserID   string `json:"user_id,omitempty"`
	UserName string `json:"user_name,omitempty"`
}

// Default返回推荐的默认配置。
func Default() Config {
	return Config{
		ListenAddr:    "127.0.0.1:11580",
		WebDAVPath:    "/dav",
		WebDAVUser:    "admin",
		WebDAVPass:    randomHex(12),
		AdminToken:    randomHex(16),
		RootCID:       "0",
		MountPoint:    "",
		MountAuto:     false,
		QRApp:         "qandroid",
		DirCacheTTL:   60,
		URLCacheTTL:   3600,
		ChunkSizeKB:   4096, // 4 MB 分片，减少 Range 往返
		CacheBudgetMB: 256,  // 256 MB 内存 LRU 块缓存
		ReadAhead:     4,    // 顺序读时并发预读 4 片（16 MB 窗口）
		MinReqGapMS:   120,  // 最小请求间隔，兼顾吞吐与防风控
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
	if cfg.QRApp == "" {
		cfg.QRApp = def.QRApp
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
	if cfg.ReadAhead < 0 {
		cfg.ReadAhead = 0
	}
	if cfg.MinReqGapMS < 0 {
		cfg.MinReqGapMS = 0
	}
	if cfg.WebDAVPass == "" {
		cfg.WebDAVPass = def.WebDAVPass
	}
	if cfg.AdminToken == "" {
		cfg.AdminToken = def.AdminToken
	}
}

func (s *Store) Path() string {
	return s.path
}

func (s *Store) Get() Config {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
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

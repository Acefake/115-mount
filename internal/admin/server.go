package admin

import (
	"embed"
	"encoding/json"
	"io/fs"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Acefake/115-mount/internal/autostart"
	"github.com/Acefake/115-mount/internal/config"
	"github.com/Acefake/115-mount/internal/mount"
	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/updater"
	"github.com/Acefake/115-mount/internal/vfs"
	"github.com/Acefake/115-mount/internal/webdav"
)

//go:embed static/index.html
var staticFS embed.FS

// Server 提供内嵌 Web 管理页和 REST API。
type Server struct {
	version string
	store   *config.Store
	vfs     *vfs.FS
	dav     *webdav.Server
	mounter *mount.Manager
	updater *updater.Updater
	qr      *pan115.QRClient

	mu     sync.Mutex
	ticket *pan115.QRTicket
}

// New 创建管理面板服务。
func New(version string, store *config.Store, v *vfs.FS, dav *webdav.Server, m *mount.Manager, upd *updater.Updater) *Server {
	return &Server{
		version: version,
		store:   store,
		vfs:     v,
		dav:     dav,
		mounter: m,
		updater: upd,
		qr:      pan115.NewQRClient(),
	}
}

// Handler 返回挂载了 Web UI 和 /api/* 的 HTTP Handler。
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	sub, _ := fs.Sub(staticFS, "static")
	fileServer := http.FileServer(http.FS(sub))

	mux.HandleFunc("GET /api/status", s.handleStatus)
	mux.HandleFunc("POST /api/login/qr/start", s.handleQRStart)
	mux.HandleFunc("GET /api/login/qr/poll", s.handleQRPoll)
	mux.HandleFunc("POST /api/login/cookie", s.handleCookieImport)
	mux.HandleFunc("POST /api/logout", s.handleLogout)
	mux.HandleFunc("POST /api/mount", s.handleMount)
	mux.HandleFunc("POST /api/unmount", s.handleUnmount)
	mux.HandleFunc("POST /api/cache/clear", s.handleClearCache)
	mux.HandleFunc("POST /api/settings", s.handleSettings)
	mux.HandleFunc("POST /api/autostart", s.handleAutoStart)
	mux.HandleFunc("GET /api/update/status", s.handleUpdateStatus)
	mux.HandleFunc("POST /api/update/check", s.handleUpdateCheck)
	mux.HandleFunc("POST /api/update/apply", s.handleUpdateApply)
	mux.Handle("/", fileServer)
	return mux
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	cfg := s.store.Get()
	dirCount, urlCount := s.vfs.API().Stats()
	dirHits, dirMisses := s.vfs.API().DirHitStats()
	chunkStats := s.vfs.Chunks().Stats()
	var space *pan115.SpaceInfo
	if cfg.Cookie != "" {
		if sp, err := s.vfs.API().Raw().Space(r.Context()); err == nil {
			space = &sp
		}
	}
	var updStatus any
	if s.updater != nil {
		updStatus = s.updater.Status()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"version":     s.version,
		"logged_in":   cfg.Cookie != "",
		"user_id":     cfg.UserID,
		"user_name":   cfg.UserName,
		"space":       space,
		"listen_addr": cfg.ListenAddr,
		"webdav_url":  "http://" + cfg.ListenAddr + cfg.WebDAVPath,
		"webdav_user": cfg.WebDAVUser,
		"webdav_pass": cfg.WebDAVPass,
		"root_cid":    cfg.RootCID,
		"mount_point": cfg.MountPoint,
		"mount_auto":  cfg.MountAuto,
		"autostart":   autostart.IsEnabled(),
		"mount":       s.mounter.Status(),
		"update":      updStatus,
		"config": map[string]any{
			"dir_cache_ttl_sec": cfg.DirCacheTTL,
			"url_cache_ttl_sec": cfg.URLCacheTTL,
			"chunk_size_kb":     cfg.ChunkSizeKB,
			"cache_budget_mb":   cfg.CacheBudgetMB,
			"read_ahead_chunks": cfg.ReadAhead,
			"qr_app":            cfg.QRApp,
		},
		"cache": map[string]any{
			"dirs":       dirCount,
			"urls":       urlCount,
			"dir_hits":   dirHits,
			"dir_misses": dirMisses,
			"chunks":     chunkStats,
		},
	})
}

func (s *Server) handleAutoStart(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	if err := autostart.Set(body.Enabled); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": autostart.IsEnabled()})
}

func (s *Server) handleUpdateStatus(w http.ResponseWriter, _ *http.Request) {
	if s.updater == nil {
		writeJSON(w, http.StatusOK, map[string]any{"state": "idle"})
		return
	}
	writeJSON(w, http.StatusOK, s.updater.Status())
}

func (s *Server) handleUpdateCheck(w http.ResponseWriter, r *http.Request) {
	if s.updater == nil {
		writeErr(w, http.StatusBadRequest, "自动更新未启用")
		return
	}
	st, err := s.updater.Check(r.Context())
	if err != nil {
		writeJSON(w, http.StatusOK, st)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleUpdateApply(w http.ResponseWriter, r *http.Request) {
	if s.updater == nil {
		writeErr(w, http.StatusBadRequest, "自动更新未启用")
		return
	}
	if err := s.updater.Apply(r.Context()); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.updater.Status())
}

func (s *Server) handleQRStart(w http.ResponseWriter, r *http.Request) {
	cfg := s.store.Get()
	ticket, err := s.qr.Start(r.Context(), cfg.QRApp)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	s.mu.Lock()
	s.ticket = &ticket
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, ticket)
}

func (s *Server) handleQRPoll(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	ticket := s.ticket
	s.mu.Unlock()
	if ticket == nil {
		writeErr(w, http.StatusBadRequest, "请先生成二维码")
		return
	}
	status, err := s.qr.Poll(r.Context(), *ticket)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	if status == pan115.QRConfirmed {
		sess, err := s.qr.Finish(r.Context(), *ticket)
		if err != nil {
			writeErr(w, http.StatusBadGateway, err.Error())
			return
		}
		if err := s.applySession(sess); err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		s.mu.Lock()
		s.ticket = nil
		s.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{
			"status":    status,
			"user_id":   sess.UserID,
			"user_name": sess.UserName,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": status})
}

func (s *Server) handleCookieImport(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Cookie string `json:"cookie"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	cookie := strings.TrimSpace(body.Cookie)
	if cookie == "" {
		writeErr(w, http.StatusBadRequest, "Cookie 不能为空")
		return
	}
	raw := pan115.NewClient(cookie, 0)
	if _, err := raw.ListDir(r.Context(), "0"); err != nil {
		writeErr(w, http.StatusUnauthorized, "Cookie 验证失败: "+err.Error())
		return
	}
	if err := s.applySession(pan115.Session{Cookie: cookie, UserName: "Cookie 会话"}); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleLogout(w http.ResponseWriter, _ *http.Request) {
	_ = s.mounter.Unmount()
	_ = s.store.Update(func(cfg *config.Config) {
		cfg.Cookie = ""
		cfg.UserID = ""
		cfg.UserName = ""
	})
	s.vfs.API().Raw().SetCookie("")
	s.vfs.API().Clear()
	s.vfs.Chunks().Clear()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleMount(w http.ResponseWriter, r *http.Request) {
	var body struct {
		MountPoint string `json:"mount_point"`
		RootCID    string `json:"root_cid"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	mp := strings.TrimSpace(body.MountPoint)
	if mp == "" {
		mp = s.store.Get().MountPoint
	}
	if body.RootCID != "" {
		s.vfs.SetRootCID(body.RootCID)
	}
	if err := s.mounter.Mount(mp); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	_ = s.store.Update(func(cfg *config.Config) {
		cfg.MountPoint = mp
		if body.RootCID != "" {
			cfg.RootCID = body.RootCID
		}
	})
	writeJSON(w, http.StatusOK, s.mounter.Status())
}

func (s *Server) handleUnmount(w http.ResponseWriter, _ *http.Request) {
	if err := s.mounter.Unmount(); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.mounter.Status())
}

func (s *Server) handleClearCache(w http.ResponseWriter, _ *http.Request) {
	s.vfs.API().Clear()
	s.vfs.Chunks().Clear()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSettings(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RootCID       *string `json:"root_cid"`
		MountPoint    *string `json:"mount_point"`
		MountAuto     *bool   `json:"mount_auto"`
		DirCacheTTL   *int    `json:"dir_cache_ttl_sec"`
		ChunkSizeKB   *int    `json:"chunk_size_kb"`
		CacheBudgetMB *int    `json:"cache_budget_mb"`
		ReadAhead     *int    `json:"read_ahead_chunks"`
		WebDAVUser    *string `json:"webdav_user"`
		WebDAVPass    *string `json:"webdav_pass"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	if err := s.store.Update(func(cfg *config.Config) {
		if body.RootCID != nil {
			cfg.RootCID = strings.TrimSpace(*body.RootCID)
		}
		if body.MountPoint != nil {
			cfg.MountPoint = strings.TrimSpace(*body.MountPoint)
		}
		if body.MountAuto != nil {
			cfg.MountAuto = *body.MountAuto
		}
		if body.DirCacheTTL != nil && *body.DirCacheTTL > 0 {
			cfg.DirCacheTTL = *body.DirCacheTTL
		}
		if body.ChunkSizeKB != nil && *body.ChunkSizeKB >= 64 {
			cfg.ChunkSizeKB = *body.ChunkSizeKB
		}
		if body.CacheBudgetMB != nil && *body.CacheBudgetMB >= 8 {
			cfg.CacheBudgetMB = *body.CacheBudgetMB
		}
		if body.ReadAhead != nil && *body.ReadAhead >= 0 {
			cfg.ReadAhead = *body.ReadAhead
		}
		if body.WebDAVUser != nil {
			cfg.WebDAVUser = strings.TrimSpace(*body.WebDAVUser)
		}
		if body.WebDAVPass != nil {
			cfg.WebDAVPass = *body.WebDAVPass
		}
	}); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	cfg := s.store.Get()
	s.vfs.SetRootCID(cfg.RootCID)
	s.vfs.API().SetTTLs(time.Duration(cfg.DirCacheTTL)*time.Second, time.Duration(cfg.URLCacheTTL)*time.Second)
	s.vfs.Chunks().Configure(int64(cfg.ChunkSizeKB)<<10, int64(cfg.CacheBudgetMB)<<20, cfg.ReadAhead)
	s.dav.SetAuth(cfg.WebDAVUser, cfg.WebDAVPass)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) applySession(sess pan115.Session) error {
	if err := s.store.Update(func(cfg *config.Config) {
		cfg.Cookie = sess.Cookie
		cfg.UserID = sess.UserID
		cfg.UserName = sess.UserName
	}); err != nil {
		return err
	}
	s.vfs.API().Raw().SetCookie(sess.Cookie)
	s.vfs.API().Clear()
	s.vfs.Chunks().Clear()
	return nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"error": msg})
}

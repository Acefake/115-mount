package admin

import (
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Acefake/115-mount/internal/autostart"
	"github.com/Acefake/115-mount/internal/config"
	"github.com/Acefake/115-mount/internal/diag"
	"github.com/Acefake/115-mount/internal/mount"
	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/syncer"
	"github.com/Acefake/115-mount/internal/updater"
	"github.com/Acefake/115-mount/internal/upload"
	"github.com/Acefake/115-mount/internal/vfs"
	"github.com/Acefake/115-mount/internal/webdav"
)

//go:embed static/index.html
var staticFS embed.FS

// Deps 聚合管理页所需的运行时依赖。
type Deps struct {
	Version  string
	Store    *config.Store
	Pan      *pan115.CachedClient
	VFS      *vfs.FS
	DAV      *webdav.Server
	Mounter  *mount.Manager
	Uploads  *upload.Queue
	Notifier *syncer.Notifier
	Strm     *syncer.StrmGenerator
	Updater  *updater.Updater
	Logs     *diag.RingLog
}

// Server 提供内嵌 Web 管理页、REST API 与 /stream/ 直链流代理。
type Server struct {
	d  Deps
	qr *pan115.QRClient

	mu     sync.Mutex
	ticket *pan115.QRTicket
}

// New 创建管理面板服务。
func New(d Deps) *Server {
	return &Server{
		d:  d,
		qr: pan115.NewQRClient(),
	}
}

// Handler 返回挂载了 Web UI、/api/* 和 /stream/* 的 HTTP Handler。
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	sub, _ := fs.Sub(staticFS, "static")
	fileServer := http.FileServer(http.FS(sub))

	mux.HandleFunc("GET /api/status", s.handleStatus)
	mux.HandleFunc("GET /api/dirs", s.handleListDirs)
	mux.HandleFunc("POST /api/login/qr/start", s.handleQRStart)
	mux.HandleFunc("GET /api/login/qr/poll", s.handleQRPoll)
	mux.HandleFunc("POST /api/login/cookie", s.handleCookieImport)
	mux.HandleFunc("POST /api/logout", s.handleLogout)

	// 单挂载兼容 + 多挂载点管理
	mux.HandleFunc("POST /api/mount", s.handleMount)
	mux.HandleFunc("POST /api/unmount", s.handleUnmount)
	mux.HandleFunc("POST /api/mounts", s.handleSaveMount)
	mux.HandleFunc("DELETE /api/mounts/{id}", s.handleDeleteMount)
	mux.HandleFunc("POST /api/mounts/{id}/mount", s.handleMountByID)
	mux.HandleFunc("POST /api/mounts/{id}/unmount", s.handleUnmountByID)

	// 上传队列
	mux.HandleFunc("GET /api/uploads", s.handleUploads)
	mux.HandleFunc("POST /api/uploads/{id}/retry", s.handleUploadRetry)

	// 媒体库 Webhook 与 STRM 镜像
	mux.HandleFunc("POST /api/webhooks", s.handleSaveWebhook)
	mux.HandleFunc("DELETE /api/webhooks/{id}", s.handleDeleteWebhook)
	mux.HandleFunc("POST /api/webhooks/{id}/test", s.handleTestWebhook)
	mux.HandleFunc("POST /api/strm", s.handleSaveStrm)
	mux.HandleFunc("DELETE /api/strm/{id}", s.handleDeleteStrm)
	mux.HandleFunc("POST /api/strm/{id}/sync", s.handleSyncStrm)

	// 缓存、设置、自启、更新、诊断日志
	mux.HandleFunc("POST /api/cache/clear", s.handleClearCache)
	mux.HandleFunc("POST /api/settings", s.handleSettings)
	mux.HandleFunc("POST /api/autostart", s.handleAutoStart)
	mux.HandleFunc("GET /api/update/status", s.handleUpdateStatus)
	mux.HandleFunc("POST /api/update/check", s.handleUpdateCheck)
	mux.HandleFunc("POST /api/update/apply", s.handleUpdateApply)
	mux.HandleFunc("GET /api/logs", s.handleLogs)
	mux.HandleFunc("GET /api/logs/export", s.handleLogsExport)

	// STRM 播放直链代理（自动附带 115 UA/Referer 与 Range 透传）
	mux.HandleFunc("GET /stream/{pickCode}/{name}", s.handleStreamProxy)
	mux.HandleFunc("HEAD /stream/{pickCode}/{name}", s.handleStreamProxy)

	mux.Handle("/", fileServer)
	return mux
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	cfg := s.d.Store.Get()
	dirCount, urlCount := s.d.Pan.Stats()
	dirHits, dirMisses := s.d.Pan.DirHitStats()
	chunkStats := s.d.VFS.Chunks().Stats()
	var space *pan115.SpaceInfo
	if cfg.Cookie != "" {
		if sp, err := s.d.Pan.Raw().Space(r.Context()); err == nil {
			space = &sp
		}
	}
	var updStatus any
	if s.d.Updater != nil {
		updStatus = s.d.Updater.Status()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"version":          s.d.Version,
		"logged_in":        cfg.Cookie != "",
		"user_id":          cfg.UserID,
		"user_name":        cfg.UserName,
		"space":            space,
		"throttle":         s.d.Pan.Raw().ThrottleStatus(),
		"listen_addr":      cfg.ListenAddr,
		"webdav_url":       "http://" + cfg.ListenAddr + cfg.WebDAVPath,
		"webdav_user":      cfg.WebDAVUser,
		"webdav_pass":      cfg.WebDAVPass,
		"webdav_read_only": cfg.WebDAVReadOnly,
		"root_cid":         cfg.RootCID,
		"mount_point":      cfg.MountPoint,
		"mount_auto":       cfg.MountAuto,
		"read_only":        cfg.ReadOnly,
		"autostart":        autostart.IsEnabled(),
		"mount":            s.d.Mounter.Status(),
		"mounts_config":    cfg.Mounts,
		"webhooks":         cfg.Webhooks,
		"webhook_results":  s.d.Notifier.Results(),
		"strm_tasks":       cfg.StrmTasks,
		"strm_reports":     s.d.Strm.Reports(),
		"uploads":          s.d.Uploads.List(),
		"update":           updStatus,
		"config": map[string]any{
			"dir_cache_ttl_sec": cfg.DirCacheTTL,
			"url_cache_ttl_sec": cfg.URLCacheTTL,
			"chunk_size_kb":     cfg.ChunkSizeKB,
			"cache_budget_mb":   cfg.CacheBudgetMB,
			"disk_cache_dir":    cfg.DiskCacheDir,
			"disk_cache_mb":     cfg.DiskCacheMB,
			"read_ahead_chunks": cfg.ReadAhead,
			"qr_app":            cfg.QRApp,
			"update_mirrors":    cfg.UpdateMirrors,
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

func (s *Server) handleListDirs(w http.ResponseWriter, r *http.Request) {
	cid := strings.TrimSpace(r.URL.Query().Get("cid"))
	if cid == "" {
		cid = "0"
	}
	entries, err := s.d.Pan.ListDir(r.Context(), cid)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	var dirs []pan115.Entry
	for _, e := range entries {
		if e.IsDir {
			dirs = append(dirs, e)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"cid": cid, "dirs": dirs})
}

func (s *Server) handleSaveMount(w http.ResponseWriter, r *http.Request) {
	var body config.MountConfig
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	body.MountPoint = strings.TrimSpace(body.MountPoint)
	if body.MountPoint == "" {
		writeErr(w, http.StatusBadRequest, "挂载路径不能为空")
		return
	}
	if body.ID == "" {
		body.ID = fmt.Sprintf("m-%d", time.Now().UnixMilli())
	}
	if body.Name == "" {
		body.Name = "115"
	}
	if body.RootCID == "" {
		body.RootCID = "0"
	}
	if err := s.d.Store.Update(func(cfg *config.Config) {
		updated := false
		for i := range cfg.Mounts {
			if cfg.Mounts[i].ID == body.ID {
				cfg.Mounts[i] = body
				updated = true
				break
			}
		}
		if !updated {
			cfg.Mounts = append(cfg.Mounts, body)
		}
	}); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, body)
}

func (s *Server) handleDeleteMount(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	_ = s.d.Mounter.UnmountID(id)
	_ = s.d.Store.Update(func(cfg *config.Config) {
		var next []config.MountConfig
		for _, m := range cfg.Mounts {
			if m.ID != id {
				next = append(next, m)
			}
		}
		cfg.Mounts = next
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleMountByID(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	cfg := s.d.Store.Get()
	for _, m := range cfg.Mounts {
		if m.ID == id {
			if err := s.d.Mounter.MountSpec(mount.Spec{
				ID:         m.ID,
				Name:       m.Name,
				RootCID:    m.RootCID,
				MountPoint: m.MountPoint,
				ReadOnly:   m.ReadOnly,
			}); err != nil {
				writeErr(w, http.StatusBadRequest, err.Error())
				return
			}
			writeJSON(w, http.StatusOK, s.d.Mounter.Status())
			return
		}
	}
	writeErr(w, http.StatusNotFound, "未找到该挂载点配置")
}

func (s *Server) handleUnmountByID(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.d.Mounter.UnmountID(id); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.d.Mounter.Status())
}

func (s *Server) handleUploads(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"tasks": s.d.Uploads.List()})
}

func (s *Server) handleUploadRetry(w http.ResponseWriter, r *http.Request) {
	if err := s.d.Uploads.Retry(r.PathValue("id")); err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSaveWebhook(w http.ResponseWriter, r *http.Request) {
	var body config.WebhookConfig
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	body.URL = strings.TrimSpace(body.URL)
	if body.URL == "" {
		writeErr(w, http.StatusBadRequest, "Webhook 地址不能为空")
		return
	}
	if body.ID == "" {
		body.ID = fmt.Sprintf("wh-%d", time.Now().UnixMilli())
	}
	if body.Name == "" {
		body.Name = body.Type
	}
	if body.RootCID == "" {
		body.RootCID = "0"
	}
	_ = s.d.Store.Update(func(cfg *config.Config) {
		updated := false
		for i := range cfg.Webhooks {
			if cfg.Webhooks[i].ID == body.ID {
				cfg.Webhooks[i] = body
				updated = true
				break
			}
		}
		if !updated {
			cfg.Webhooks = append(cfg.Webhooks, body)
		}
	})
	writeJSON(w, http.StatusOK, body)
}

func (s *Server) handleDeleteWebhook(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	_ = s.d.Store.Update(func(cfg *config.Config) {
		var next []config.WebhookConfig
		for _, wh := range cfg.Webhooks {
			if wh.ID != id {
				next = append(next, wh)
			}
		}
		cfg.Webhooks = next
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleTestWebhook(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	for _, wh := range s.d.Store.Get().Webhooks {
		if wh.ID == id {
			res, err := s.d.Notifier.CheckAndNotify(r.Context(), wh, true)
			if err != nil {
				writeErr(w, http.StatusBadGateway, err.Error())
				return
			}
			writeJSON(w, http.StatusOK, res)
			return
		}
	}
	writeErr(w, http.StatusNotFound, "未找到该 Webhook")
}

func (s *Server) handleSaveStrm(w http.ResponseWriter, r *http.Request) {
	var body config.StrmConfig
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	body.OutputDir = strings.TrimSpace(body.OutputDir)
	if body.OutputDir == "" {
		writeErr(w, http.StatusBadRequest, "STRM 输出目录不能为空")
		return
	}
	if body.ID == "" {
		body.ID = fmt.Sprintf("strm-%d", time.Now().UnixMilli())
	}
	if body.Name == "" {
		body.Name = "STRM 同步"
	}
	if body.RootCID == "" {
		body.RootCID = "0"
	}
	_ = s.d.Store.Update(func(cfg *config.Config) {
		updated := false
		for i := range cfg.StrmTasks {
			if cfg.StrmTasks[i].ID == body.ID {
				cfg.StrmTasks[i] = body
				updated = true
				break
			}
		}
		if !updated {
			cfg.StrmTasks = append(cfg.StrmTasks, body)
		}
	})
	writeJSON(w, http.StatusOK, body)
}

func (s *Server) handleDeleteStrm(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	_ = s.d.Store.Update(func(cfg *config.Config) {
		var next []config.StrmConfig
		for _, t := range cfg.StrmTasks {
			if t.ID != id {
				next = append(next, t)
			}
		}
		cfg.StrmTasks = next
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSyncStrm(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	for _, t := range s.d.Store.Get().StrmTasks {
		if t.ID == id {
			rep, err := s.d.Strm.Sync(r.Context(), t)
			if err != nil {
				writeErr(w, http.StatusBadGateway, err.Error())
				return
			}
			writeJSON(w, http.StatusOK, rep)
			return
		}
	}
	writeErr(w, http.StatusNotFound, "未找到该 STRM 任务")
}

func (s *Server) handleLogs(w http.ResponseWriter, _ *http.Request) {
	if s.d.Logs == nil {
		writeJSON(w, http.StatusOK, map[string]any{"entries": []string{}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": s.d.Logs.Entries()})
}

func (s *Server) handleLogsExport(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="115-mount-diagnostics.log"`)
	if s.d.Logs != nil {
		_, _ = io.WriteString(w, s.d.Logs.ExportText())
	}
}

func (s *Server) handleStreamProxy(w http.ResponseWriter, r *http.Request) {
	pickCode := r.PathValue("pickCode")
	if pickCode == "" {
		http.Error(w, "缺少 pickCode", http.StatusBadRequest)
		return
	}
	dlURL, err := s.d.Pan.DownloadURL(r.Context(), pickCode, false)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, dlURL, nil)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	req.Header.Set("User-Agent", pan115.DefaultUA)
	req.Header.Set("Referer", pan115.DefaultRef)
	if rng := r.Header.Get("Range"); rng != "" {
		req.Header.Set("Range", rng)
	}
	resp, err := s.d.Pan.Raw().StreamClient().Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusGone {
		s.d.Pan.InvalidateURL(pickCode)
	}
	for _, h := range []string{"Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "ETag", "Last-Modified"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	if r.Method != http.MethodHead {
		_, _ = io.Copy(w, resp.Body)
	}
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
	if s.d.Updater == nil {
		writeJSON(w, http.StatusOK, map[string]any{"state": "idle"})
		return
	}
	writeJSON(w, http.StatusOK, s.d.Updater.Status())
}

func (s *Server) handleUpdateCheck(w http.ResponseWriter, r *http.Request) {
	if s.d.Updater == nil {
		writeErr(w, http.StatusBadRequest, "自动更新未启用")
		return
	}
	st, _ := s.d.Updater.Check(r.Context())
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleUpdateApply(w http.ResponseWriter, r *http.Request) {
	if s.d.Updater == nil {
		writeErr(w, http.StatusBadRequest, "自动更新未启用")
		return
	}
	if err := s.d.Updater.Apply(r.Context()); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.d.Updater.Status())
}

func (s *Server) handleQRStart(w http.ResponseWriter, r *http.Request) {
	cfg := s.d.Store.Get()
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
	_ = s.d.Mounter.UnmountAll()
	_ = s.d.Store.Update(func(cfg *config.Config) {
		cfg.Cookie = ""
		cfg.UserID = ""
		cfg.UserName = ""
	})
	s.d.Pan.Raw().SetCookie("")
	s.d.Pan.ClearCache()
	s.d.VFS.Chunks().Clear()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleMount(w http.ResponseWriter, r *http.Request) {
	var body struct {
		MountPoint string `json:"mount_point"`
		RootCID    string `json:"root_cid"`
		ReadOnly   *bool  `json:"read_only"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	cfg := s.d.Store.Get()
	mp := strings.TrimSpace(body.MountPoint)
	if mp == "" {
		mp = cfg.MountPoint
	}
	cid := strings.TrimSpace(body.RootCID)
	if cid == "" {
		cid = cfg.RootCID
	}
	ro := cfg.ReadOnly
	if body.ReadOnly != nil {
		ro = *body.ReadOnly
	}
	if err := s.d.Mounter.MountSpec(mount.Spec{
		ID:         "default",
		Name:       "115 网盘",
		RootCID:    cid,
		MountPoint: mp,
		ReadOnly:   ro,
	}); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	_ = s.d.Store.Update(func(c *config.Config) {
		c.MountPoint = mp
		c.RootCID = cid
		c.ReadOnly = ro
	})
	writeJSON(w, http.StatusOK, s.d.Mounter.Status())
}

func (s *Server) handleUnmount(w http.ResponseWriter, _ *http.Request) {
	if err := s.d.Mounter.UnmountAll(); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.d.Mounter.Status())
}

func (s *Server) handleClearCache(w http.ResponseWriter, _ *http.Request) {
	s.d.Pan.ClearCache()
	s.d.VFS.Chunks().Clear()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleSettings(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RootCID        *string  `json:"root_cid"`
		MountPoint     *string  `json:"mount_point"`
		MountAuto      *bool    `json:"mount_auto"`
		ReadOnly       *bool    `json:"read_only"`
		WebDAVReadOnly *bool    `json:"webdav_read_only"`
		DirCacheTTL    *int     `json:"dir_cache_ttl_sec"`
		ChunkSizeKB    *int     `json:"chunk_size_kb"`
		CacheBudgetMB  *int     `json:"cache_budget_mb"`
		DiskCacheDir   *string  `json:"disk_cache_dir"`
		DiskCacheMB    *int     `json:"disk_cache_mb"`
		ReadAhead      *int     `json:"read_ahead_chunks"`
		WebDAVUser     *string  `json:"webdav_user"`
		WebDAVPass     *string  `json:"webdav_pass"`
		UpdateMirrors  []string `json:"update_mirrors"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "请求格式错误")
		return
	}
	if err := s.d.Store.Update(func(cfg *config.Config) {
		if body.RootCID != nil {
			cfg.RootCID = strings.TrimSpace(*body.RootCID)
		}
		if body.MountPoint != nil {
			cfg.MountPoint = strings.TrimSpace(*body.MountPoint)
		}
		if body.MountAuto != nil {
			cfg.MountAuto = *body.MountAuto
		}
		if body.ReadOnly != nil {
			cfg.ReadOnly = *body.ReadOnly
		}
		if body.WebDAVReadOnly != nil {
			cfg.WebDAVReadOnly = *body.WebDAVReadOnly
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
		if body.DiskCacheDir != nil {
			cfg.DiskCacheDir = strings.TrimSpace(*body.DiskCacheDir)
		}
		if body.DiskCacheMB != nil && *body.DiskCacheMB >= 0 {
			cfg.DiskCacheMB = *body.DiskCacheMB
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
		if len(body.UpdateMirrors) > 0 {
			cfg.UpdateMirrors = body.UpdateMirrors
		}
	}); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	cfg := s.d.Store.Get()
	s.d.VFS.SetRootCID(cfg.RootCID)
	s.d.VFS.SetReadOnly(cfg.ReadOnly)
	s.d.Pan.SetTTLs(time.Duration(cfg.DirCacheTTL)*time.Second, time.Duration(cfg.URLCacheTTL)*time.Second)
	s.d.VFS.Chunks().Configure(int64(cfg.ChunkSizeKB)<<10, int64(cfg.CacheBudgetMB)<<20, cfg.ReadAhead)
	if disk := s.d.VFS.Chunks().Disk(); disk != nil {
		disk.Configure(cfg.DiskCacheDir, int64(cfg.DiskCacheMB)<<20)
	}
	s.d.DAV.SetAuth(cfg.WebDAVUser, cfg.WebDAVPass)
	s.d.DAV.SetReadOnly(cfg.WebDAVReadOnly)
	if s.d.Updater != nil {
		s.d.Updater.SetMirrors(cfg.UpdateMirrors)
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) applySession(sess pan115.Session) error {
	if err := s.d.Store.Update(func(cfg *config.Config) {
		cfg.Cookie = sess.Cookie
		cfg.UserID = sess.UserID
		cfg.UserName = sess.UserName
	}); err != nil {
		return err
	}
	s.d.Pan.Raw().SetCookie(sess.Cookie)
	s.d.Pan.ClearCache()
	s.d.VFS.Chunks().Clear()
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

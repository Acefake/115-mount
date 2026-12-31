package admin

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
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

//go:embed static/*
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
	Uploader *pan115.DriverUploader
	Notifier *syncer.Notifier
	Strm     *syncer.StrmGenerator
	Updater  *updater.Updater
	Logs     *diag.RingLog
}

// Server 提供内嵌 Web 管理页、REST API 与 /stream/ 直链流代理。
type Server struct {
	d         Deps
	qr        *pan115.QRClient
	installer *mount.DriverInstaller

	// 可替换钩子，便于单元测试注入驱动状态、扫码启动与打开目录行为。
	detectDriverFn   func() mount.DriverInfo
	canAutoInstallFn func() bool
	openPathFn       func(string) error
	qrStartFn        func(context.Context, string) (pan115.QRTicket, error)

	mu     sync.Mutex
	modeMu sync.Mutex
	ticket *pan115.QRTicket

	spaceMu        sync.Mutex
	spaceCache     *pan115.SpaceInfo
	spaceCookie    string
	spaceGen       uint64
	spaceFetchedAt time.Time
	spaceFetching  bool
}

// New 创建管理面板服务。
func New(d Deps) *Server {
	qr := pan115.NewQRClient()
	return &Server{
		d:                d,
		qr:               qr,
		installer:        mount.NewDriverInstaller(),
		detectDriverFn:   mount.DetectDriver,
		canAutoInstallFn: mount.CanAutoInstall,
		openPathFn:       mount.OpenLocalPath,
		qrStartFn:        qr.Start,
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
	mux.HandleFunc("POST /api/login/cookie/export", s.handleCookieExport)
	mux.HandleFunc("POST /api/logout", s.handleLogout)

	// 单挂载兼容 + 多挂载点管理 + 一键挂载
	mux.HandleFunc("POST /api/mount", s.handleMount)
	mux.HandleFunc("POST /api/mount/quick", s.handleQuickMount)
	mux.HandleFunc("POST /api/unmount", s.handleUnmount)
	mux.HandleFunc("POST /api/mounts", s.handleSaveMount)
	mux.HandleFunc("DELETE /api/mounts/{id}", s.handleDeleteMount)
	mux.HandleFunc("POST /api/mounts/{id}/mount", s.handleMountByID)
	mux.HandleFunc("POST /api/mounts/{id}/unmount", s.handleUnmountByID)
	mux.HandleFunc("POST /api/mounts/{id}/mode", s.handleMountModeByID)
	mux.HandleFunc("POST /api/mounts/{id}/open", s.handleOpenMountByID)

	// 上传队列
	mux.HandleFunc("GET /api/uploads", s.handleUploads)
	mux.HandleFunc("POST /api/uploads/{id}/retry", s.handleUploadRetry)
	mux.HandleFunc("POST /api/uploads/{id}/cancel", s.handleUploadCancel)
	mux.HandleFunc("POST /api/uploads/clear", s.handleUploadClear)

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
	var stagingStats any
	if st := s.d.VFS.Staging(); st != nil {
		stagingStats = st.Stats()
	}
	var space *pan115.SpaceInfo
	if cfg.Cookie != "" {
		space = s.getCachedSpace(cfg.Cookie)
	} else {
		s.clearSpaceCache()
	}
	var updStatus any
	if s.d.Updater != nil {
		updStatus = s.d.Updater.Status()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"version":          s.d.Version,
		"logged_in":        cfg.Cookie != "",
		"auth_expired":     cfg.Cookie != "" && s.d.Pan.Raw().AuthExpired(),
		"user_id":          cfg.UserID,
		"user_name":        cfg.UserName,
		"session_app":      cfg.SessionApp,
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
		"driver_install":   s.installer.Status(),
		"mounts_config":    cfg.Mounts,
		"webhooks":         cfg.Webhooks,
		"webhook_results":  s.d.Notifier.Results(),
		"strm_tasks":       cfg.StrmTasks,
		"strm_reports":     s.d.Strm.Reports(),
		"uploads":          s.d.Uploads.ListLimit(120),
		"upload_stats":     s.d.Uploads.Stats(),
		"upload_speed_bps": s.d.Uploads.TotalSpeedBPS(),
		"staging":          stagingStats,
		"update":           updStatus,
		"qr_apps":          pan115.QRAppOptions(),
		"default_qr_app":   pan115.DefaultQRAppForOS(runtime.GOOS),
		"config": map[string]any{
			"dir_cache_ttl_sec":  cfg.DirCacheTTL,
			"url_cache_ttl_sec":  cfg.URLCacheTTL,
			"chunk_size_kb":      cfg.ChunkSizeKB,
			"cache_budget_mb":    cfg.CacheBudgetMB,
			"disk_cache_dir":     cfg.DiskCacheDir,
			"disk_cache_mb":      cfg.DiskCacheMB,
			"read_ahead_chunks":  cfg.ReadAhead,
			"staging_dir":                cfg.StagingDir,
			"staging_max_gb":             cfg.StagingMaxGB,
			"staging_purge_after_upload": cfg.StagingPurgeAfterUpload,
			"upload_concurrency":         cfg.UploadConcurrency,
			"upload_part_mb":     cfg.UploadPartMB,
			"upload_debounce_ms": cfg.UploadDebounceMS,
			"use_internal_oss":   cfg.UseInternalOSS,
			"qr_app":             cfg.QRApp,
			"update_mirrors":     cfg.UpdateMirrors,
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

func (s *Server) getCachedSpace(cookie string) *pan115.SpaceInfo {
	const ttl = 60 * time.Second
	s.spaceMu.Lock()
	if s.spaceCookie != cookie {
		s.spaceGen++
		s.spaceCache = nil
		s.spaceCookie = cookie
		s.spaceFetchedAt = time.Time{}
		s.spaceFetching = false
	}
	var cached *pan115.SpaceInfo
	if s.spaceCache != nil {
		cp := *s.spaceCache
		cached = &cp
	}
	needRefresh := !s.spaceFetching && (s.spaceCache == nil || time.Since(s.spaceFetchedAt) >= ttl)
	var gen uint64
	if needRefresh {
		s.spaceFetching = true
		gen = s.spaceGen
	}
	s.spaceMu.Unlock()

	if needRefresh {
		go func(myGen uint64) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			sp, err := s.d.Pan.Space(ctx)
			s.spaceMu.Lock()
			defer s.spaceMu.Unlock()
			if s.spaceGen != myGen {
				return
			}
			s.spaceFetching = false
			if err == nil {
				cp := sp
				s.spaceCache = &cp
				s.spaceFetchedAt = time.Now()
			} else {
				// 失败后 15s 再试，避免网络抖动时高频重试。
				s.spaceFetchedAt = time.Now().Add(-ttl + 15*time.Second)
			}
		}(gen)
	}
	return cached
}

func (s *Server) clearSpaceCache() {
	s.spaceMu.Lock()
	s.spaceGen++
	s.spaceCache = nil
	s.spaceCookie = ""
	s.spaceFetchedAt = time.Time{}
	s.spaceFetching = false
	s.spaceMu.Unlock()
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
	body.MountPoint = mount.NormalizeMountPoint(body.MountPoint)
	if body.MountPoint == "" {
		writeErr(w, http.StatusBadRequest, "挂载路径不能为空")
		return
	}
	if body.ID == "" {
		body.ID = fmt.Sprintf("m-%d", time.Now().UnixMilli())
	}
	if body.Name == "" {
		body.Name = "YM-DRIVE"
	}
	if body.RootCID == "" {
		body.RootCID = "0"
	}
	s.modeMu.Lock()
	defer s.modeMu.Unlock()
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
	s.modeMu.Lock()
	defer s.modeMu.Unlock()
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
	s.modeMu.Lock()
	defer s.modeMu.Unlock()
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
	s.modeMu.Lock()
	defer s.modeMu.Unlock()
	if err := s.d.Mounter.UnmountID(id); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.d.Mounter.Status())
}

func (s *Server) handleOpenMountByID(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	for _, live := range s.d.Mounter.Status().Mounts {
		if live.ID == id && live.Mounted {
			if err := s.openPathFn(live.MountPoint); err != nil {
				writeErr(w, http.StatusInternalServerError, "打开目录失败: "+err.Error())
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "mount_point": live.MountPoint})
			return
		}
	}
	writeErr(w, http.StatusBadRequest, "该挂载点尚未挂载")
}

// QuickMountResult 描述一次一键挂载动作的执行结果，供 HTTP 与系统托盘共用。
type QuickMountResult struct {
	State         string                    `json:"state"` // mounted | installing_driver
	Mount         config.MountConfig        `json:"mount"`
	MountPoint    string                    `json:"mount_point"`
	Status        *mount.Status             `json:"status,omitempty"`
	DriverInstall *mount.DriverInstallStatus `json:"driver_install,omitempty"`
}

// QuickMount 执行「缺驱动自动装 → 自动选空闲盘符 → 默认可读写挂载 → 打开目录」完整一键流程。
func (s *Server) QuickMount(readOnly bool, openFolder bool) (QuickMountResult, int, error) {
	s.modeMu.Lock()
	defer s.modeMu.Unlock()

	cfg := s.d.Store.Get()
	if cfg.Cookie == "" {
		return QuickMountResult{}, http.StatusBadRequest, fmt.Errorf("请先登录 115 账号后再挂载")
	}

	// 已挂载时幂等处理：直接打开目录返回成功。
	liveStatus := s.d.Mounter.Status()
	for _, live := range liveStatus.Mounts {
		if live.Mounted {
			if openFolder {
				_ = s.openPathFn(live.MountPoint)
			}
			return QuickMountResult{
				State: "mounted",
				Mount: config.MountConfig{
					ID:         live.ID,
					Name:       live.Name,
					RootCID:    live.RootCID,
					MountPoint: live.MountPoint,
					ReadOnly:   live.ReadOnly,
				},
				MountPoint: live.MountPoint,
				Status:     &liveStatus,
			}, http.StatusOK, nil
		}
	}

	// 正在安装驱动时防重入，直接返回当前进度。
	if s.installer.IsRunning() {
		st := s.installer.Status()
		var target config.MountConfig
		if len(cfg.Mounts) > 0 {
			target = cfg.Mounts[0]
		}
		return QuickMountResult{
			State:         "installing_driver",
			Mount:         target,
			MountPoint:    st.MountPoint,
			DriverInstall: &st,
		}, http.StatusAccepted, nil
	}

	target, err := s.ensureQuickMountConfig(readOnly)
	if err != nil {
		return QuickMountResult{}, http.StatusInternalServerError, err
	}

	drv := s.detectDriverFn()
	if !drv.Installed {
		if !s.canAutoInstallFn() {
			msg := drv.Hint
			if drv.InstallCmd != "" {
				msg += "（命令：" + drv.InstallCmd + "）"
			}
			return QuickMountResult{}, http.StatusBadRequest, fmt.Errorf("%s", msg)
		}
		targetID := target.ID
		st, _ := s.installer.Start(target.MountPoint, cfg.UpdateMirrors, func() (string, error) {
			return s.mountAfterDriverReady(targetID, openFolder)
		})
		return QuickMountResult{
			State:         "installing_driver",
			Mount:         target,
			MountPoint:    target.MountPoint,
			DriverInstall: &st,
		}, http.StatusAccepted, nil
	}

	if err := s.d.Mounter.MountSpec(mount.Spec{
		ID:         target.ID,
		Name:       target.Name,
		RootCID:    target.RootCID,
		MountPoint: target.MountPoint,
		ReadOnly:   target.ReadOnly,
	}); err != nil {
		return QuickMountResult{}, http.StatusBadRequest, err
	}

	if openFolder {
		mp := target.MountPoint
		go func() {
			time.Sleep(250 * time.Millisecond)
			_ = s.openPathFn(mp)
		}()
	}

	st := s.d.Mounter.Status()
	return QuickMountResult{
		State:      "mounted",
		Mount:      target,
		MountPoint: target.MountPoint,
		Status:     &st,
	}, http.StatusOK, nil
}

func (s *Server) ensureQuickMountConfig(readOnly bool) (config.MountConfig, error) {
	cfg := s.d.Store.Get()
	used := make([]string, 0, len(cfg.Mounts))
	for _, m := range cfg.Mounts {
		used = append(used, m.MountPoint)
	}

	var target config.MountConfig
	needSave := false
	if len(cfg.Mounts) > 0 {
		target = cfg.Mounts[0]
		normMP := mount.NormalizeMountPoint(target.MountPoint)
		if normMP != target.MountPoint {
			target.MountPoint = normMP
			needSave = true
		}
		if target.ReadOnly != readOnly {
			target.ReadOnly = readOnly
			needSave = true
		}
		if mount.IsMountPointOccupied(target.MountPoint) {
			mp, err := mount.SuggestMountPoint(used)
			if err != nil {
				return config.MountConfig{}, err
			}
			target.MountPoint = mp
			needSave = true
		}
	} else {
		mp, err := mount.SuggestMountPoint(used)
		if err != nil {
			return config.MountConfig{}, err
		}
		target = config.MountConfig{
			ID:         "default",
			Name:       "YM-DRIVE",
			RootCID:    cfg.RootCID,
			MountPoint: mp,
			ReadOnly:   readOnly,
			AutoMount:  true,
		}
		needSave = true
	}

	if needSave {
		if err := s.d.Store.Update(func(c *config.Config) {
			updated := false
			for i := range c.Mounts {
				if c.Mounts[i].ID == target.ID {
					c.Mounts[i] = target
					updated = true
					break
				}
			}
			if !updated {
				c.Mounts = append(c.Mounts, target)
			}
			if target.ID == "default" {
				c.MountPoint = target.MountPoint
				c.ReadOnly = target.ReadOnly
				c.MountAuto = target.AutoMount
			}
		}); err != nil {
			return config.MountConfig{}, err
		}
		if target.ID == "default" {
			s.d.VFS.SetReadOnly(target.ReadOnly)
		}
	}
	return target, nil
}

func (s *Server) mountAfterDriverReady(targetID string, openFolder bool) (string, error) {
	s.modeMu.Lock()
	defer s.modeMu.Unlock()

	cfg := s.d.Store.Get()
	if cfg.Cookie == "" {
		return "", fmt.Errorf("账号已退出登录，取消自动挂载")
	}
	for _, live := range s.d.Mounter.Status().Mounts {
		if live.Mounted {
			if openFolder {
				mp := live.MountPoint
				go func() {
					time.Sleep(250 * time.Millisecond)
					_ = s.openPathFn(mp)
				}()
			}
			return live.MountPoint, nil
		}
	}
	var target *config.MountConfig
	used := make([]string, 0, len(cfg.Mounts))
	for i := range cfg.Mounts {
		used = append(used, cfg.Mounts[i].MountPoint)
		if cfg.Mounts[i].ID == targetID {
			cp := cfg.Mounts[i]
			target = &cp
		}
	}
	if target == nil && len(cfg.Mounts) > 0 {
		cp := cfg.Mounts[0]
		target = &cp
	}
	if target == nil {
		return "", fmt.Errorf("未找到待挂载配置")
	}
	if mount.IsMountPointOccupied(target.MountPoint) {
		mp, err := mount.SuggestMountPoint(used)
		if err != nil {
			return "", err
		}
		target.MountPoint = mp
		_ = s.d.Store.Update(func(c *config.Config) {
			for i := range c.Mounts {
				if c.Mounts[i].ID == target.ID {
					c.Mounts[i].MountPoint = mp
					break
				}
			}
			if target.ID == "default" {
				c.MountPoint = mp
			}
		})
	}
	if err := s.d.Mounter.MountSpec(mount.Spec{
		ID:         target.ID,
		Name:       target.Name,
		RootCID:    target.RootCID,
		MountPoint: target.MountPoint,
		ReadOnly:   target.ReadOnly,
	}); err != nil {
		return "", err
	}
	if openFolder {
		mp := target.MountPoint
		go func() {
			time.Sleep(300 * time.Millisecond)
			_ = s.openPathFn(mp)
		}()
	}
	return target.MountPoint, nil
}

func (s *Server) handleQuickMount(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ReadOnly   *bool `json:"read_only"`
		OpenFolder *bool `json:"open_folder"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	readOnly := false
	if body.ReadOnly != nil {
		readOnly = *body.ReadOnly
	}
	openFolder := true
	if body.OpenFolder != nil {
		openFolder = *body.OpenFolder
	}
	res, code, err := s.QuickMount(readOnly, openFolder)
	if err != nil {
		writeErr(w, code, err.Error())
		return
	}
	writeJSON(w, code, res)
}

func (s *Server) handleMountModeByID(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var body struct {
		ReadOnly *bool `json:"read_only"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.ReadOnly == nil {
		writeErr(w, http.StatusBadRequest, "请提供 read_only 布尔值")
		return
	}
	targetRO := *body.ReadOnly

	s.modeMu.Lock()
	defer s.modeMu.Unlock()

	cfg := s.d.Store.Get()
	var target *config.MountConfig
	for i := range cfg.Mounts {
		if cfg.Mounts[i].ID == id {
			cp := cfg.Mounts[i]
			target = &cp
			break
		}
	}
	if target == nil {
		writeErr(w, http.StatusNotFound, "未找到该挂载点配置")
		return
	}
	oldRO := target.ReadOnly
	if oldRO == targetRO {
		writeJSON(w, http.StatusOK, s.d.Mounter.Status())
		return
	}

	// 若当前已挂载，先安全卸载再按新模式重挂；任一步失败则回滚配置。
	isMounted := false
	for _, live := range s.d.Mounter.Status().Mounts {
		if live.ID == id && live.Mounted {
			isMounted = true
			break
		}
	}
	if isMounted {
		if err := s.d.Mounter.UnmountID(id); err != nil {
			writeErr(w, http.StatusConflict, "卸载挂载点失败（可能正被剪辑软件或资源管理器占用），已保持原模式: "+err.Error())
			return
		}
		if err := s.d.Mounter.MountSpec(mount.Spec{
			ID:         target.ID,
			Name:       target.Name,
			RootCID:    target.RootCID,
			MountPoint: target.MountPoint,
			ReadOnly:   targetRO,
		}); err != nil {
			// 尝试恢复原模式挂载，并如实汇报恢复结果。
			if restoreErr := s.d.Mounter.MountSpec(mount.Spec{
				ID:         target.ID,
				Name:       target.Name,
				RootCID:    target.RootCID,
				MountPoint: target.MountPoint,
				ReadOnly:   oldRO,
			}); restoreErr != nil {
				writeErr(w, http.StatusBadGateway, fmt.Sprintf("以新模式重挂失败: %v；且恢复原模式挂载也失败: %v", err, restoreErr))
				return
			}
			writeErr(w, http.StatusBadGateway, "以新模式重挂失败，已恢复原模式挂载: "+err.Error())
			return
		}
	}

	if err := s.d.Store.Update(func(c *config.Config) {
		for i := range c.Mounts {
			if c.Mounts[i].ID == id {
				c.Mounts[i].ReadOnly = targetRO
				break
			}
		}
		if id == "default" {
			c.ReadOnly = targetRO
		}
	}); err != nil {
		if isMounted {
			_ = s.d.Mounter.UnmountID(id)
			_ = s.d.Mounter.MountSpec(mount.Spec{
				ID:         target.ID,
				Name:       target.Name,
				RootCID:    target.RootCID,
				MountPoint: target.MountPoint,
				ReadOnly:   oldRO,
			})
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if id == "default" {
		s.d.VFS.SetReadOnly(targetRO)
	}
	writeJSON(w, http.StatusOK, s.d.Mounter.Status())
}

func (s *Server) handleUploads(w http.ResponseWriter, r *http.Request) {
	limit := 200
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			if v <= 0 {
				limit = 0
			} else if v > 1000 {
				limit = 1000
			} else {
				limit = v
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tasks":            s.d.Uploads.ListLimit(limit),
		"stats":            s.d.Uploads.Stats(),
		"upload_speed_bps": s.d.Uploads.TotalSpeedBPS(),
	})
}

func (s *Server) handleUploadRetry(w http.ResponseWriter, r *http.Request) {
	if err := s.d.Uploads.Retry(r.PathValue("id")); err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleUploadCancel(w http.ResponseWriter, r *http.Request) {
	if err := s.d.Uploads.Cancel(r.PathValue("id")); err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleUploadClear(w http.ResponseWriter, _ *http.Request) {
	removed := s.d.Uploads.ClearDone()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "removed": removed})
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
	w.Header().Set("Content-Disposition", `attachment; filename="YM-DRIVE-diagnostics.log"`)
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
	streamClient := s.d.Pan.Raw().StreamClient()
	var resp *http.Response
	for attempt := 0; attempt < 2; attempt++ {
		target, err := s.d.Pan.DownloadURL(r.Context(), pickCode, attempt > 0)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, target.URL, nil)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		for k, vals := range target.Headers {
			for _, v := range vals {
				req.Header.Add(k, v)
			}
		}
		if req.Header.Get("User-Agent") == "" {
			req.Header.Set("User-Agent", pan115.DefaultUA)
		}
		if target.Headers == nil && req.Header.Get("Referer") == "" {
			req.Header.Set("Referer", pan115.DefaultRef)
		}
		if rng := r.Header.Get("Range"); rng != "" {
			req.Header.Set("Range", rng)
		}
		resp, err = streamClient.Do(req)
		if err != nil {
			http.Error(w, "上游直链读取失败", http.StatusBadGateway)
			return
		}
		if attempt == 0 && (resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusGone) {
			_ = resp.Body.Close()
			s.d.Pan.InvalidateURL(pickCode)
			continue
		}
		break
	}
	if resp == nil {
		http.Error(w, "上游直链读取失败", http.StatusBadGateway)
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
	var body struct {
		App string `json:"app"`
	}
	if r.Body != nil {
		if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&body); err != nil && err != io.EOF {
			writeErr(w, http.StatusBadRequest, "请求格式错误")
			return
		}
	}
	cfg := s.d.Store.Get()
	explicitApp := strings.TrimSpace(body.App)
	app := explicitApp
	if app == "" {
		app = strings.TrimSpace(cfg.QRApp)
		if !pan115.IsValidQRApp(app) {
			app = pan115.DefaultQRAppForOS(runtime.GOOS)
		}
	} else if !pan115.IsValidQRApp(app) {
		writeErr(w, http.StatusBadRequest, "不支持的登录终端通道: "+app)
		return
	}
	ticket, err := s.qrStartFn(r.Context(), app)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	if app != cfg.QRApp {
		if err := s.d.Store.Update(func(c *config.Config) {
			c.QRApp = app
		}); err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	s.mu.Lock()
	s.ticket = &ticket
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, ticket)
}

func (s *Server) handleQRPoll(w http.ResponseWriter, r *http.Request) {
	wantUID := strings.TrimSpace(r.URL.Query().Get("uid"))
	s.mu.Lock()
	var ticket pan115.QRTicket
	hasTicket := s.ticket != nil
	if hasTicket {
		ticket = *s.ticket
	}
	s.mu.Unlock()
	if !hasTicket {
		writeErr(w, http.StatusBadRequest, "请先生成二维码")
		return
	}
	if wantUID != "" && ticket.UID != wantUID {
		writeJSON(w, http.StatusOK, map[string]any{"status": pan115.QRExpired})
		return
	}
	status, err := s.qr.Poll(r.Context(), ticket)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	if status == pan115.QRConfirmed {
		// 若轮询期间已切换到新二维码，则忽略旧票据的确认结果，防止覆盖新会话通道。
		s.mu.Lock()
		stillCurrent := s.ticket != nil && s.ticket.UID == ticket.UID
		s.mu.Unlock()
		if !stillCurrent {
			writeJSON(w, http.StatusOK, map[string]any{"status": pan115.QRExpired})
			return
		}
		sess, err := s.qr.Finish(r.Context(), ticket)
		if err != nil {
			writeErr(w, http.StatusBadGateway, err.Error())
			return
		}
		if err := s.applySession(sess, ticket.App); err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		s.mu.Lock()
		if s.ticket != nil && s.ticket.UID == ticket.UID {
			s.ticket = nil
		}
		s.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{
			"status":      status,
			"user_id":     sess.UserID,
			"user_name":   sess.UserName,
			"session_app": ticket.App,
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
	if err := s.applySession(pan115.Session{Cookie: cookie, UserName: "Cookie 会话"}, ""); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleCookieExport(w http.ResponseWriter, r *http.Request) {
	if !isSameOriginRequest(r) {
		writeErr(w, http.StatusForbidden, "拒绝跨站导出登录凭证")
		return
	}
	cfg := s.d.Store.Get()
	if strings.TrimSpace(cfg.Cookie) == "" {
		writeErr(w, http.StatusBadRequest, "当前未登录 115 账号")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
	writeJSON(w, http.StatusOK, map[string]any{
		"cookie":      cfg.Cookie,
		"session_app": cfg.SessionApp,
	})
}

func isSameOriginRequest(r *http.Request) bool {
	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || !strings.EqualFold(u.Host, r.Host) {
			return false
		}
	}
	if ref := strings.TrimSpace(r.Header.Get("Referer")); ref != "" {
		u, err := url.Parse(ref)
		if err != nil || !strings.EqualFold(u.Host, r.Host) {
			return false
		}
	}
	return true
}

func (s *Server) handleLogout(w http.ResponseWriter, _ *http.Request) {
	_ = s.d.Mounter.UnmountAll()
	_ = s.d.Store.Update(func(cfg *config.Config) {
		cfg.Cookie = ""
		cfg.UserID = ""
		cfg.UserName = ""
		cfg.SessionApp = ""
	})
	s.mu.Lock()
	s.ticket = nil
	s.mu.Unlock()
	s.d.Pan.Raw().SetCookie("")
	s.d.Pan.ClearCache()
	s.d.VFS.Chunks().Clear()
	s.clearSpaceCache()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleMount(w http.ResponseWriter, r *http.Request) {
	s.modeMu.Lock()
	defer s.modeMu.Unlock()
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
		Name:       "YM-DRIVE",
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
	s.modeMu.Lock()
	defer s.modeMu.Unlock()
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
		RootCID           *string  `json:"root_cid"`
		MountPoint        *string  `json:"mount_point"`
		MountAuto         *bool    `json:"mount_auto"`
		ReadOnly          *bool    `json:"read_only"`
		WebDAVReadOnly    *bool    `json:"webdav_read_only"`
		DirCacheTTL       *int     `json:"dir_cache_ttl_sec"`
		ChunkSizeKB       *int     `json:"chunk_size_kb"`
		CacheBudgetMB     *int     `json:"cache_budget_mb"`
		DiskCacheDir      *string  `json:"disk_cache_dir"`
		DiskCacheMB       *int     `json:"disk_cache_mb"`
		ReadAhead         *int     `json:"read_ahead_chunks"`
		StagingDir              *string  `json:"staging_dir"`
		StagingMaxGB            *int     `json:"staging_max_gb"`
		StagingPurgeAfterUpload *bool    `json:"staging_purge_after_upload"`
		UploadConcurrency       *int     `json:"upload_concurrency"`
		UploadPartMB      *int     `json:"upload_part_mb"`
		UploadDebounceMS  *int     `json:"upload_debounce_ms"`
		UseInternalOSS    *bool    `json:"use_internal_oss"`
		WebDAVUser        *string  `json:"webdav_user"`
		WebDAVPass        *string  `json:"webdav_pass"`
		UpdateMirrors     []string `json:"update_mirrors"`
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
		if body.StagingDir != nil {
			cfg.StagingDir = strings.TrimSpace(*body.StagingDir)
		}
		if body.StagingMaxGB != nil && *body.StagingMaxGB >= 1 {
			cfg.StagingMaxGB = *body.StagingMaxGB
		}
		if body.StagingPurgeAfterUpload != nil {
			cfg.StagingPurgeAfterUpload = *body.StagingPurgeAfterUpload
		}
		if body.UploadConcurrency != nil && *body.UploadConcurrency >= 1 {
			c := *body.UploadConcurrency
			if c > 8 {
				c = 8
			}
			cfg.UploadConcurrency = c
		}
		if body.UploadPartMB != nil && *body.UploadPartMB >= 1 {
			cfg.UploadPartMB = *body.UploadPartMB
		}
		if body.UploadDebounceMS != nil && *body.UploadDebounceMS >= 0 {
			cfg.UploadDebounceMS = *body.UploadDebounceMS
		}
		if body.UseInternalOSS != nil {
			cfg.UseInternalOSS = *body.UseInternalOSS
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
	if st := s.d.VFS.Staging(); st != nil {
		st.Configure(cfg.StagingDir, int64(cfg.StagingMaxGB)<<30)
		st.SetPurgeAfterUpload(cfg.StagingPurgeAfterUpload)
	}
	if s.d.Uploader != nil {
		s.d.Uploader.Configure(cfg.UploadPartMB, cfg.UseInternalOSS)
	}
	if s.d.Uploads != nil {
		s.d.Uploads.Configure(cfg.UploadConcurrency, time.Duration(cfg.UploadDebounceMS)*time.Millisecond)
	}
	s.d.DAV.SetAuth(cfg.WebDAVUser, cfg.WebDAVPass)
	s.d.DAV.SetReadOnly(cfg.WebDAVReadOnly)
	if s.d.Updater != nil {
		s.d.Updater.SetMirrors(cfg.UpdateMirrors)
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) applySession(sess pan115.Session, sessionApp string) error {
	if err := s.d.Store.Update(func(cfg *config.Config) {
		cfg.Cookie = sess.Cookie
		cfg.UserID = sess.UserID
		cfg.UserName = sess.UserName
		cfg.SessionApp = strings.TrimSpace(sessionApp)
	}); err != nil {
		return err
	}
	s.d.Pan.Raw().SetCookie(sess.Cookie)
	s.d.Pan.ClearCache()
	s.d.VFS.Chunks().Clear()
	s.clearSpaceCache()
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

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Acefake/115-mount/internal/admin"
	"github.com/Acefake/115-mount/internal/config"
	"github.com/Acefake/115-mount/internal/diag"
	"github.com/Acefake/115-mount/internal/mount"
	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/syncer"
	"github.com/Acefake/115-mount/internal/tray"
	"github.com/Acefake/115-mount/internal/updater"
	"github.com/Acefake/115-mount/internal/upload"
	"github.com/Acefake/115-mount/internal/vfs"
	"github.com/Acefake/115-mount/internal/webdav"
)

// version 可通过 -ldflags "-X main.version=x.y.z" 在发版时注入。
var version = "0.5.0"

func main() {
	ringLog := diag.NewRingLog(500)
	// ringLog 放在首位，避免 Windows -H=windowsgui 下 os.Stderr 句柄无效导致 MultiWriter 短路吞日志。
	log.SetOutput(io.MultiWriter(ringLog, os.Stderr))

	var (
		cfgPath    = flag.String("config", "", "配置文件路径（默认位于系统用户配置目录）")
		listenAddr = flag.String("listen", "", "HTTP 监听地址（如 127.0.0.1:11580）")
		mountPoint = flag.String("mount", "", "启动时自动挂载的本地路径（macOS 如 ~/YM-DRIVE，Windows 如 X:）")
		rootCID    = flag.String("root-cid", "", "挂载的 115 根文件夹 CID（默认 0 即根目录）")
		headless   = flag.Bool("headless", runtime.GOOS == "linux" && os.Getenv("DISPLAY") == "", "无界面后台模式（不启动系统托盘）")
		noOpen     = flag.Bool("no-open", false, "未登录时不自动打开管理页")
		showVer    = flag.Bool("version", false, "显示版本号")
	)
	flag.Parse()

	if *showVer {
		fmt.Printf("YM-DRIVE v%s\n", version)
		return
	}

	store, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("加载配置失败: %v", err)
	}
	if *listenAddr != "" || *mountPoint != "" || *rootCID != "" {
		_ = store.Update(func(c *config.Config) {
			if *listenAddr != "" {
				c.ListenAddr = *listenAddr
			}
			if *mountPoint != "" {
				c.MountPoint = *mountPoint
			}
			if *rootCID != "" {
				c.RootCID = *rootCID
			}
		})
	}
	cfg := store.Get()

	rawClient := pan115.NewClient(cfg.Cookie, time.Duration(cfg.MinReqGapMS)*time.Millisecond)
	cachedClient := pan115.NewCachedClient(
		rawClient,
		time.Duration(cfg.DirCacheTTL)*time.Second,
		time.Duration(cfg.URLCacheTTL)*time.Second,
	)
	diskCache := vfs.NewDiskCache(cfg.DiskCacheDir, int64(cfg.DiskCacheMB)<<20)
	chunkCache := vfs.NewChunkCache(
		cachedClient,
		rawClient.StreamClient(),
		diskCache,
		int64(cfg.ChunkSizeKB)<<10,
		int64(cfg.CacheBudgetMB)<<20,
		cfg.ReadAhead,
	)
	chunkCache.SetThrottleCheck(rawClient.IsThrottled)

	fs := vfs.New(cachedClient, cfg.RootCID, chunkCache, cfg.ReadOnly)
	staging := vfs.NewStagingStore(cfg.StagingDir, int64(cfg.StagingMaxGB)<<30)
	if purged := staging.SetPurgeAfterUpload(cfg.StagingPurgeAfterUpload); purged > 0 {
		log.Printf("[staging] 已开启上传后自动释放，启动清理 %d 个历史已上传本地暂存副本", purged)
	}
	fs.SetStaging(staging)

	uploader := pan115.NewDriverUploader(cachedClient, pan115.DriverUploaderConfig{
		PartSizeMB:     cfg.UploadPartMB,
		UseInternalOSS: cfg.UseInternalOSS,
	})
	uploads := upload.NewQueueWithBackend(cachedClient, uploader, staging, upload.Config{
		Concurrency: cfg.UploadConcurrency,
		Debounce:    time.Duration(cfg.UploadDebounceMS) * time.Millisecond,
		OnUploaded:  fs.PinHeadTailAsync,
	})
	if recovered := uploads.RecoverDirty(); recovered > 0 {
		log.Printf("[upload] 启动恢复 %d 个未完成暂存文件进入后台上传队列", recovered)
	}
	dav := webdav.New(fs, uploads, cfg.WebDAVPath, cfg.WebDAVUser, cfg.WebDAVPass, cfg.WebDAVReadOnly)
	mounter := mount.NewManager(fs, uploads)
	notifier := syncer.NewNotifier(cachedClient)
	strmGen := syncer.NewStrmGenerator(cachedClient, func() string {
		return "http://" + store.Get().ListenAddr
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var srv *http.Server
	var cleanupOnce sync.Once
	cleanup := func() {
		cleanupOnce.Do(func() {
			// 先停止对外 HTTP 入口，避免关闭暂存/队列后仍有 WebDAV/Admin 请求写入。
			if srv != nil {
				shutCtx, shutCancel := context.WithTimeout(context.Background(), 3*time.Second)
				err := srv.Shutdown(shutCtx)
				shutCancel()
				if err != nil {
					_ = srv.Close()
				}
			}
			cancel()
			_ = mounter.UnmountAll()
			uploads.Close()
			staging.Close()
			chunkCache.Close()
			cachedClient.Close()
		})
	}

	upd := updater.New(version, updater.DefaultRepo, cleanup)
	upd.SetMirrors(cfg.UpdateMirrors)
	upd.StartBackground(ctx, 6*time.Hour)
	notifier.StartBackground(ctx, func() []config.WebhookConfig { return store.Get().Webhooks }, 5*time.Minute)

	adm := admin.New(admin.Deps{
		Version:  version,
		Store:    store,
		Pan:      cachedClient,
		VFS:      fs,
		DAV:      dav,
		Mounter:  mounter,
		Uploads:  uploads,
		Uploader: uploader,
		Notifier: notifier,
		Strm:     strmGen,
		Updater:  upd,
		Logs:     ringLog,
	})

	rootMux := http.NewServeMux()
	davPrefix := strings.TrimRight(dav.Prefix(), "/")
	rootMux.Handle(davPrefix+"/", dav)
	rootMux.Handle(davPrefix, dav)
	rootMux.Handle("/", adm.Handler())

	srv = &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           rootMux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	// 启动时自动挂载已勾选 AutoMount 的挂载点（或命令行指定的 -mount）。
	if cfg.Cookie != "" {
		mountedAny := false
		for _, m := range cfg.Mounts {
			if m.AutoMount && m.MountPoint != "" {
				if err := mounter.MountSpec(mount.Spec{
					ID:         m.ID,
					Name:       m.Name,
					RootCID:    m.RootCID,
					MountPoint: m.MountPoint,
					ReadOnly:   m.ReadOnly,
				}); err != nil {
					log.Printf("[mount] 自动挂载 %s (%s) 失败: %v", m.Name, m.MountPoint, err)
				} else {
					log.Printf("[mount] 已挂载 %s → %s", m.Name, m.MountPoint)
					mountedAny = true
				}
			}
		}
		if !mountedAny && *mountPoint != "" {
			if err := mounter.Mount(*mountPoint); err != nil {
				log.Printf("[mount] 自动挂载失败: %v", err)
			} else {
				log.Printf("[mount] 已挂载到本地: %s", *mountPoint)
			}
		}
	}

	adminURL := "http://" + cfg.ListenAddr + "/"
	log.Printf("YM-DRIVE v%s 启动成功", version)
	log.Printf("配置文件: %s", store.Path())
	log.Printf("管理面板: %s", adminURL)
	log.Printf("WebDAV  : http://%s%s (user=%s pass=%s)", cfg.ListenAddr, davPrefix, cfg.WebDAVUser, cfg.WebDAVPass)

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("HTTP 服务异常退出: %v", err)
			cleanup()
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	if *headless {
		<-sigCh
		log.Println("正在优雅退出并卸载挂载点…")
		cleanup()
		return
	}

	// GUI/托盘模式下同样监听终止信号，防止被 SIGTERM / Ctrl+C 结束时遗留挂载盘符或丢失暂存清单。
	go func() {
		<-sigCh
		log.Println("收到系统退出信号，正在优雅卸载并退出…")
		cleanup()
		os.Exit(0)
	}()

	app := &tray.App{
		Version:  version,
		AdminURL: adminURL,
		Store:    store,
		Mounter:  mounter,
		Updater:  upd,
		AutoOpen: !*noOpen && cfg.Cookie == "",
		OnQuickMount: func() (string, error) {
			res, _, err := adm.QuickMount(false, true)
			return res.State, err
		},
		OnCleanup: cleanup,
	}
	app.Run()
}

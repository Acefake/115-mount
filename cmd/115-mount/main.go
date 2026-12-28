package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/Acefake/115-mount/internal/admin"
	"github.com/Acefake/115-mount/internal/config"
	"github.com/Acefake/115-mount/internal/mount"
	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/tray"
	"github.com/Acefake/115-mount/internal/updater"
	"github.com/Acefake/115-mount/internal/vfs"
	"github.com/Acefake/115-mount/internal/webdav"
)

// version 可通过 -ldflags "-X main.version=x.y.z" 在发版时注入。
var version = "0.1.0"

func main() {
	var (
		cfgPath    = flag.String("config", "", "配置文件路径（默认位于系统用户配置目录）")
		listenAddr = flag.String("listen", "", "HTTP 监听地址（如 127.0.0.1:11580）")
		mountPoint = flag.String("mount", "", "启动时自动挂载的本地路径（macOS 如 /Volumes/115，Windows 如 X:）")
		rootCID    = flag.String("root-cid", "", "挂载的 115 根文件夹 CID（默认 0 即根目录）")
		headless   = flag.Bool("headless", runtime.GOOS == "linux" && os.Getenv("DISPLAY") == "", "无界面后台模式（不启动系统托盘）")
		noOpen     = flag.Bool("no-open", false, "未登录时不自动打开管理页")
		showVer    = flag.Bool("version", false, "显示版本号")
	)
	flag.Parse()

	if *showVer {
		fmt.Printf("115-mount v%s\n", version)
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
	chunkCache := vfs.NewChunkCache(
		cachedClient,
		int64(cfg.ChunkSizeKB)<<10,
		int64(cfg.CacheBudgetMB)<<20,
		cfg.ReadAhead,
	)
	fs := vfs.New(cachedClient, cfg.RootCID, chunkCache)
	dav := webdav.New(fs, cfg.WebDAVPath, cfg.WebDAVUser, cfg.WebDAVPass)
	mounter := mount.NewManager(fs)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var srv *http.Server
	cleanup := func() {
		cancel()
		_ = mounter.Unmount()
		if srv != nil {
			shutCtx, shutCancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer shutCancel()
			_ = srv.Shutdown(shutCtx)
		}
	}

	upd := updater.New(version, updater.DefaultRepo, cleanup)
	upd.StartBackground(ctx, 6*time.Hour)

	adm := admin.New(version, store, fs, dav, mounter, upd)

	rootMux := http.NewServeMux()
	davPrefix := strings.TrimRight(dav.Prefix(), "/")
	rootMux.Handle(davPrefix+"/", dav)
	rootMux.Handle(davPrefix, dav)
	rootMux.Handle("/", adm.Handler())

	srv = &http.Server{
		Addr:    cfg.ListenAddr,
		Handler: rootMux,
	}

	if cfg.Cookie != "" && (cfg.MountAuto || *mountPoint != "") && cfg.MountPoint != "" {
		if err := mounter.Mount(cfg.MountPoint); err != nil {
			log.Printf("[mount] 自动挂载失败: %v", err)
		} else {
			log.Printf("[mount] 已挂载到本地: %s", cfg.MountPoint)
		}
	}

	adminURL := "http://" + cfg.ListenAddr + "/"
	log.Printf("115-mount v%s 启动成功", version)
	log.Printf("配置文件: %s", store.Path())
	log.Printf("管理面板: %s", adminURL)
	log.Printf("WebDAV  : http://%s%s (user=%s pass=%s)", cfg.ListenAddr, davPrefix, cfg.WebDAVUser, cfg.WebDAVPass)

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP 服务异常退出: %v", err)
		}
	}()

	if *headless {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("正在优雅退出并卸载挂载点…")
		cleanup()
		return
	}

	app := &tray.App{
		Version:   version,
		AdminURL:  adminURL,
		Store:     store,
		Mounter:   mounter,
		Updater:   upd,
		AutoOpen:  !*noOpen && cfg.Cookie == "",
		OnCleanup: cleanup,
	}
	app.Run()
}

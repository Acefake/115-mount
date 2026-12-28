package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Acefake/115-mount/internal/admin"
	"github.com/Acefake/115-mount/internal/config"
	"github.com/Acefake/115-mount/internal/mount"
	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/vfs"
	"github.com/Acefake/115-mount/internal/webdav"
)

var version = "0.1.0"

func main() {
	var (
		cfgPath    = flag.String("config", "", "配置文件路径（默认位于系统用户配置目录）")
		listenAddr = flag.String("listen", "", "HTTP 监听地址（如 127.0.0.1:11580）")
		mountPoint = flag.String("mount", "", "启动时自动挂载的本地路径（macOS 如 /Volumes/115，Windows 如 X:）")
		rootCID    = flag.String("root-cid", "", "挂载的 115 根文件夹 CID（默认 0 即根目录）")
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
	adm := admin.New(store, fs, dav, mounter)

	rootMux := http.NewServeMux()
	davPrefix := strings.TrimRight(dav.Prefix(), "/")
	rootMux.Handle(davPrefix+"/", dav)
	rootMux.Handle(davPrefix, dav)
	rootMux.Handle("/", adm.Handler())

	srv := &http.Server{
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

	log.Printf("115-mount v%s 启动成功", version)
	log.Printf("配置文件: %s", store.Path())
	log.Printf("管理面板: http://%s/", cfg.ListenAddr)
	log.Printf("WebDAV  : http://%s%s (user=%s pass=%s)", cfg.ListenAddr, davPrefix, cfg.WebDAVUser, cfg.WebDAVPass)

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP 服务异常退出: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("正在优雅退出并卸载挂载点…")
	_ = mounter.Unmount()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}

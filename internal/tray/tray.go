package tray

import (
	"context"
	_ "embed"
	"fmt"
	"log"
	"os/exec"
	"runtime"
	"sync/atomic"
	"time"

	"fyne.io/systray"

	"github.com/Acefake/115-mount/internal/autostart"
	"github.com/Acefake/115-mount/internal/config"
	"github.com/Acefake/115-mount/internal/mount"
	"github.com/Acefake/115-mount/internal/updater"
)

//go:embed icon.png
var iconPNG []byte

//go:embed icon.ico
var iconICO []byte

// App 持有系统托盘需要交互的核心组件。
type App struct {
	Version      string
	AdminURL     string
	Store        *config.Store
	Mounter      *mount.Manager
	Updater      *updater.Updater
	AutoOpen     bool
	OnQuickMount func() (string, error)
	OnCleanup    func()
}

// Run 启动系统托盘主循环（macOS 需在主线程调用）。
func (a *App) Run() {
	systray.Run(a.onReady, a.onExit)
}

func (a *App) onReady() {
	if runtime.GOOS == "windows" {
		systray.SetIcon(iconICO)
	} else {
		systray.SetIcon(iconPNG)
	}
	systray.SetTooltip(fmt.Sprintf("YM-DRIVE v%s", a.Version))

	mOpen := systray.AddMenuItem("打开管理面板", "在浏览器中打开 YM-DRIVE 管理页")
	systray.AddSeparator()

	mMount := systray.AddMenuItem("挂载到本地", "将 YM-DRIVE 挂载到本地路径")
	mUnmount := systray.AddMenuItem("卸载挂载", "卸载当前 YM-DRIVE 本地挂载点")
	systray.AddSeparator()

	mAutoStart := systray.AddMenuItemCheckbox("开机自启", "系统登录后自动启动 YM-DRIVE", autostart.IsEnabled())
	mUpdate := systray.AddMenuItem(fmt.Sprintf("检查更新 (v%s)", a.Version), "检查 GitHub Releases 新版本")
	systray.AddSeparator()

	mQuit := systray.AddMenuItem("退出 YM-DRIVE", "卸载挂载点并退出程序")

	refreshMountItems := func() {
		st := a.Mounter.Status()
		if st.Mounted {
			mMount.SetTitle("已挂载: " + st.MountPoint)
			mMount.Disable()
			mUnmount.Enable()
		} else {
			mMount.SetTitle("挂载到本地")
			if a.Store.Get().Cookie != "" && st.Supported {
				mMount.Enable()
			} else {
				mMount.Disable()
			}
			mUnmount.Disable()
		}
	}
	refreshMountItems()

	a.Updater.OnChange(func(st updater.Status) {
		switch st.State {
		case updater.StateAvailable:
			mUpdate.SetTitle(fmt.Sprintf("发现新版本 v%s（点击更新）", st.LatestVersion))
			mUpdate.Enable()
		case updater.StateDownloading:
			mUpdate.SetTitle(fmt.Sprintf("正在下载更新 (%d%%)…", st.Progress))
			mUpdate.Disable()
		case updater.StateInstalling, updater.StateRestarting:
			mUpdate.SetTitle("正在安装并重启…")
			mUpdate.Disable()
		case updater.StateUpToDate:
			mUpdate.SetTitle(fmt.Sprintf("已是最新 (v%s)", a.Version))
			mUpdate.Enable()
		case updater.StateChecking:
			mUpdate.SetTitle("正在检查更新…")
			mUpdate.Disable()
		default:
			mUpdate.SetTitle(fmt.Sprintf("检查更新 (v%s)", a.Version))
			mUpdate.Enable()
		}
	})

	if a.AutoOpen {
		go func() {
			time.Sleep(400 * time.Millisecond)
			_ = OpenBrowser(a.AdminURL)
		}()
	}

	var mounting atomic.Bool
	var unmounting atomic.Bool
	go func() {
		ticker := time.NewTicker(4 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if !mounting.Load() && !unmounting.Load() {
					refreshMountItems()
				}
			case <-mOpen.ClickedCh:
				_ = OpenBrowser(a.AdminURL)
			case <-mMount.ClickedCh:
				if a.OnQuickMount != nil {
					if !mounting.CompareAndSwap(false, true) {
						continue
					}
					mMount.Disable()
					mMount.SetTitle("正在挂载…")
					go func() {
						defer mounting.Store(false)
						state, err := a.OnQuickMount()
						if err != nil {
							log.Printf("[tray] 一键挂载失败: %v", err)
							_ = OpenBrowser(a.AdminURL)
						} else if state == "installing_driver" {
							_ = OpenBrowser(a.AdminURL)
						}
						refreshMountItems()
					}()
					continue
				}
				cfg := a.Store.Get()
				if cfg.MountPoint == "" {
					_ = OpenBrowser(a.AdminURL)
					continue
				}
				if err := a.Mounter.Mount(cfg.MountPoint); err != nil {
					log.Printf("[tray] 挂载失败: %v", err)
					_ = OpenBrowser(a.AdminURL)
				}
				refreshMountItems()
			case <-mUnmount.ClickedCh:
				if !unmounting.CompareAndSwap(false, true) {
					continue
				}
				mUnmount.Disable()
				mUnmount.SetTitle("正在卸载…")
				go func() {
					defer unmounting.Store(false)
					if err := a.Mounter.UnmountAll(); err != nil {
						log.Printf("[tray] 一键卸载失败: %v", err)
						_ = OpenBrowser(a.AdminURL)
					}
					refreshMountItems()
				}()
			case <-mAutoStart.ClickedCh:
				next := !mAutoStart.Checked()
				if err := autostart.Set(next); err != nil {
					log.Printf("[tray] 设置开机自启失败: %v", err)
				} else if next {
					mAutoStart.Check()
				} else {
					mAutoStart.Uncheck()
				}
			case <-mUpdate.ClickedCh:
				st := a.Updater.Status()
				if st.State == updater.StateAvailable {
					go func() {
						if err := a.Updater.Apply(context.Background()); err != nil {
							log.Printf("[updater] 自动更新失败: %v", err)
							_ = OpenBrowser(a.AdminURL)
						}
					}()
				} else {
					go func() {
						_, _ = a.Updater.Check(context.Background())
					}()
				}
			case <-mQuit.ClickedCh:
				systray.Quit()
				return
			}
		}
	}()
}

func (a *App) onExit() {
	if a.OnCleanup != nil {
		a.OnCleanup()
	}
}

// OpenBrowser 使用系统默认浏览器打开指定 URL。
func OpenBrowser(targetURL string) error {
	switch runtime.GOOS {
	case "darwin":
		return exec.Command("open", targetURL).Start()
	case "windows":
		return exec.Command("rundll32", "url.dll,FileProtocolHandler", targetURL).Start()
	default:
		return exec.Command("xdg-open", targetURL).Start()
	}
}

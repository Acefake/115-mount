package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoad_CleansEmptyMountEntries(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	raw := `{
		"listen_addr": "127.0.0.1:11580",
		"mounts": [
			{"id": "", "name": "", "mount_point": ""},
			{"id": "", "name": "", "mount_point": "  "},
			{"id": "", "name": "", "root_cid": "", "mount_point": "X:", "read_only": false}
		]
	}`
	if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	store, err := Load(p)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	mounts := store.Get().Mounts
	if len(mounts) != 1 {
		t.Fatalf("expected 1 valid mount after normalize, got %d: %+v", len(mounts), mounts)
	}
	if mounts[0].MountPoint != "X:" || mounts[0].ID != "default" || mounts[0].RootCID != "0" || mounts[0].Name == "" {
		t.Fatalf("unexpected normalized mount: %+v", mounts[0])
	}
}

func TestDefaultQRAppForOS_IsolatesPlatforms(t *testing.T) {
	win := DefaultQRAppForOS("windows")
	mac := DefaultQRAppForOS("darwin")
	lin := DefaultQRAppForOS("linux")
	if win == "" || mac == "" || lin == "" {
		t.Fatalf("expected non-empty default qr apps, got win=%q mac=%q lin=%q", win, mac, lin)
	}
	if win == mac || win == lin || mac == lin {
		t.Fatalf("expected distinct default qr apps across OSes, got win=%q mac=%q lin=%q", win, mac, lin)
	}
}

func TestLoad_QRAppNormalization(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(`{"qr_app":"  wechatmini  "}`), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	store, err := Load(p)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if got := store.Get().QRApp; got != "wechatmini" {
		t.Fatalf("expected trimmed explicit qr_app wechatmini, got %q", got)
	}

	pEmpty := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(pEmpty, []byte(`{"qr_app":"   "}`), 0o600); err != nil {
		t.Fatalf("write empty config: %v", err)
	}
	storeEmpty, err := Load(pEmpty)
	if err != nil {
		t.Fatalf("Load empty failed: %v", err)
	}
	if got := storeEmpty.Get().QRApp; got == "" {
		t.Fatalf("expected fallback default qr_app when blank")
	}
}

func TestLoad_StagingPurgeDefaultAndConcurrencyClamp(t *testing.T) {
	// 1. 旧版 config.json 缺少 staging_purge_after_upload 字段时，默认启用 true；并发超界自动夹紧
	pLegacy := filepath.Join(t.TempDir(), "legacy.json")
	if err := os.WriteFile(pLegacy, []byte(`{"listen_addr":"127.0.0.1:11580","upload_concurrency":99}`), 0o600); err != nil {
		t.Fatalf("write legacy config: %v", err)
	}
	stLegacy, err := Load(pLegacy)
	if err != nil {
		t.Fatalf("Load legacy failed: %v", err)
	}
	cfg := stLegacy.Get()
	if !cfg.StagingPurgeAfterUpload {
		t.Fatalf("expected legacy config to default StagingPurgeAfterUpload=true")
	}
	if cfg.UploadConcurrency != 8 {
		t.Fatalf("expected UploadConcurrency=99 clamped to 8, got %d", cfg.UploadConcurrency)
	}

	// 2. 显式写入 staging_purge_after_upload=false 与 upload_concurrency=0 时，保留 false 并回落默认并发
	pExplicit := filepath.Join(t.TempDir(), "explicit.json")
	if err := os.WriteFile(pExplicit, []byte(`{"staging_purge_after_upload":false,"upload_concurrency":0}`), 0o600); err != nil {
		t.Fatalf("write explicit config: %v", err)
	}
	stExplicit, err := Load(pExplicit)
	if err != nil {
		t.Fatalf("Load explicit failed: %v", err)
	}
	cfg2 := stExplicit.Get()
	if cfg2.StagingPurgeAfterUpload {
		t.Fatalf("expected explicit staging_purge_after_upload=false to be preserved")
	}
	if cfg2.UploadConcurrency != Default().UploadConcurrency {
		t.Fatalf("expected upload_concurrency=0 normalized to default %d, got %d", Default().UploadConcurrency, cfg2.UploadConcurrency)
	}
}

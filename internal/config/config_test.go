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

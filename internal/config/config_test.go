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

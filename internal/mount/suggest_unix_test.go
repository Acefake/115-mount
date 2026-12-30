//go:build !windows

package mount

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSuggestMountPoint_UnixUsesYMDrive(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	got, err := SuggestMountPoint(nil)
	if err != nil {
		t.Fatalf("SuggestMountPoint failed: %v", err)
	}
	want := filepath.Join(home, "YM-DRIVE")
	if got != want {
		t.Fatalf("expected %s, got %s", want, got)
	}

	// 若主目录已有非空 ~/YM-DRIVE，则顺延到 ~/YM-DRIVE-2
	if err := os.MkdirAll(want, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(want, "keep"), []byte("1"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	got2, err := SuggestMountPoint(nil)
	if err != nil {
		t.Fatalf("SuggestMountPoint fallback failed: %v", err)
	}
	want2 := filepath.Join(home, "YM-DRIVE-2")
	if got2 != want2 {
		t.Fatalf("expected %s, got %s", want2, got2)
	}
}

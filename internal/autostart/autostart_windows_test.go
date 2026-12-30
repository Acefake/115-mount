//go:build windows

package autostart

import (
	"fmt"
	"testing"
	"time"

	"golang.org/x/sys/windows/registry"
)

func TestRegistryRoundTrip(t *testing.T) {
	subKey := fmt.Sprintf(`Software\115-mount-test-%d`, time.Now().UnixNano())
	defer func() { _ = registry.DeleteKey(registry.CURRENT_USER, subKey) }()

	const valName = "115-mount-unit"
	if isEnabledInRegistry(subKey, valName) {
		t.Fatalf("expected disabled before creation")
	}
	if err := setInRegistry(subKey, valName, `C:\Program Files\115-mount\115-mount.exe`, true); err != nil {
		t.Fatalf("enable failed: %v", err)
	}
	if !isEnabledInRegistry(subKey, valName) {
		t.Fatalf("expected enabled after set(true)")
	}
	if err := setInRegistry(subKey, valName, "", false); err != nil {
		t.Fatalf("disable failed: %v", err)
	}
	if isEnabledInRegistry(subKey, valName) {
		t.Fatalf("expected disabled after set(false)")
	}
	// 再次关闭应幂等成功
	if err := setInRegistry(subKey, valName, "", false); err != nil {
		t.Fatalf("second disable should be idempotent, got: %v", err)
	}
}

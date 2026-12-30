//go:build darwin

package mount

import (
	"context"
	"testing"
)

func TestDarwinPkgInstallCmdAndSanitize(t *testing.T) {
	if got := sanitizeAssetName("fuse-t-1.2.9\n;rm.pkg"); got != "fuse-t-1.2.9rm.pkg" {
		t.Fatalf("unexpected sanitizeAssetName: %q", got)
	}
	cmd := newDarwinPkgInstallCmd(context.Background(), "/tmp/a'b\"c.pkg")
	if len(cmd.Args) < 2 || cmd.Args[len(cmd.Args)-1] != "/tmp/a'b\"c.pkg" {
		t.Fatalf("expected pkgPath passed via argv, got args=%v", cmd.Args)
	}
}

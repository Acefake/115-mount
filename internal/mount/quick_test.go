package mount

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestPickFromCandidates_SkipsOccupied(t *testing.T) {
	got, err := pickFromCandidates([]string{"X:", "Z:", "Y:"}, map[string]bool{
		"X:": true,
		"Z:": true,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if got != "Y:" {
		t.Fatalf("expected Y:, got %s", got)
	}
}

func TestDriverInstaller_SuccessAndReentrancy(t *testing.T) {
	var installed atomic.Bool
	blockInstall := make(chan struct{})
	installCalls := atomic.Int32{}

	di := &DriverInstaller{
		status:       DriverInstallStatus{State: "idle"},
		pollInterval: 10 * time.Millisecond,
		waitTimeout:  time.Second,
		detectFn: func() DriverInfo {
			return DriverInfo{Platform: "windows", Installed: installed.Load(), Name: "WinFsp"}
		},
		installFn: func(_ context.Context, _ []string) error {
			installCalls.Add(1)
			<-blockInstall
			installed.Store(true)
			return nil
		},
	}

	readyCalled := make(chan struct{}, 1)
	st1, started1 := di.Start("X:", nil, func() (string, error) {
		readyCalled <- struct{}{}
		return "X:", nil
	})
	if !started1 || st1.State != "installing" {
		t.Fatalf("expected first start installing, got started=%v st=%+v", started1, st1)
	}

	// 重复点击必须防重入
	st2, started2 := di.Start("Y:", nil, nil)
	if started2 || st2.State != "installing" || st2.MountPoint != "X:" {
		t.Fatalf("expected idempotent re-entry, got started=%v st=%+v", started2, st2)
	}

	close(blockInstall)
	select {
	case <-readyCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for onReady")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := di.Status()
		if st.State == "done" {
			if installCalls.Load() != 1 {
				t.Fatalf("expected exactly 1 install call, got %d", installCalls.Load())
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected done state, got %+v", di.Status())
}

func TestDriverInstaller_FailureCanRetry(t *testing.T) {
	attempts := atomic.Int32{}
	installed := atomic.Bool{}

	di := &DriverInstaller{
		status:       DriverInstallStatus{State: "idle"},
		pollInterval: 10 * time.Millisecond,
		waitTimeout:  200 * time.Millisecond,
		detectFn: func() DriverInfo {
			return DriverInfo{Platform: "windows", Installed: installed.Load(), Name: "WinFsp"}
		},
		installFn: func(_ context.Context, _ []string) error {
			if attempts.Add(1) == 1 {
				return errors.New("UAC canceled")
			}
			installed.Store(true)
			return nil
		},
	}

	_, started := di.Start("X:", nil, func() (string, error) { return "X:", nil })
	if !started {
		t.Fatal("expected first start to run")
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && di.Status().State != "error" {
		time.Sleep(10 * time.Millisecond)
	}
	if di.Status().State != "error" {
		t.Fatalf("expected error state after UAC cancel, got %+v", di.Status())
	}

	// 失败后应允许重新发起安装
	_, started = di.Start("X:", nil, func() (string, error) { return "X:", nil })
	if !started {
		t.Fatal("expected retry after error to start")
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && di.Status().State != "done" {
		time.Sleep(10 * time.Millisecond)
	}
	if di.Status().State != "done" {
		t.Fatalf("expected done after retry, got %+v", di.Status())
	}
}

func TestBuildFuseMountOpts_DarwinFuseT(t *testing.T) {
	hasOpt := func(opts []string, want string) bool {
		for i := 0; i+1 < len(opts); i++ {
			if opts[i] == "-o" && opts[i+1] == want {
				return true
			}
		}
		return false
	}

	ftOpts := buildFuseMountOpts("darwin", "FUSE-T", Spec{Name: "YM-DRIVE", ReadOnly: false})
	for _, want := range []string{"volname=YM-DRIVE", "nobrowse", "nonamedattr", "attr_timeout=1", "entry_timeout=1", "negative_timeout=1"} {
		if !hasOpt(ftOpts, want) {
			t.Fatalf("FUSE-T opts missing %q: %v", want, ftOpts)
		}
	}
	if hasOpt(ftOpts, "local") || hasOpt(ftOpts, "ro") {
		t.Fatalf("FUSE-T writable opts should not include local/ro: %v", ftOpts)
	}

	mfOpts := buildFuseMountOpts("darwin", "macFUSE", Spec{Name: "YM-DRIVE", ReadOnly: true})
	for _, want := range []string{"volname=YM-DRIVE", "ro", "local", "noappledouble", "noapplexattr", "attr_timeout=60"} {
		if !hasOpt(mfOpts, want) {
			t.Fatalf("macFUSE opts missing %q: %v", want, mfOpts)
		}
	}
	if hasOpt(mfOpts, "nobrowse") {
		t.Fatalf("macFUSE opts should not include nobrowse: %v", mfOpts)
	}
}

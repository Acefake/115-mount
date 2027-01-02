package vfs

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDiskCache_LegacyScanRecoveryAndGetInto(t *testing.T) {
	dir := t.TempDir()
	primary, _ := keyPathForDir(dir, "legacy_pc", 64<<10, 0, true)
	if err := os.MkdirAll(filepath.Dir(primary), 0o755); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("L"), 4096)
	if err := os.WriteFile(primary, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	// 放置一个残留 .tmp 确认启动自动清理
	tmpPath := filepath.Join(filepath.Dir(primary), "chunk-stale.tmp")
	_ = os.WriteFile(tmpPath, []byte("junk"), 0o600)

	dc := NewDiskCache(dir, 1<<20)
	defer dc.Close()

	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Fatalf("expected stale .tmp removed on startup")
	}

	dst := make([]byte, 8192)
	n, ok := dc.GetInto("legacy_pc", 64<<10, 0, true, dst)
	if !ok || n != len(payload) || !bytes.Equal(dst[:n], payload) {
		t.Fatalf("GetInto legacy hit failed: ok=%v n=%d", ok, n)
	}
	// 再次读取应走 byKey 快路径
	got, ok := dc.Get("legacy_pc", 64<<10, 0, false)
	if !ok || !bytes.Equal(got, payload) {
		t.Fatalf("Get legacy hit failed: ok=%v", ok)
	}
	// 目标缓冲过小必须返回 miss，不越界
	if _, ok := dc.GetInto("legacy_pc", 64<<10, 0, true, make([]byte, 16)); ok {
		t.Fatalf("expected GetInto to fail when dst is too small")
	}
	// 绑定后未命中返回 false 且 unboundCount 归零
	if _, ok := dc.Get("missing", 64<<10, 0, false); ok {
		t.Fatalf("expected miss")
	}
	dc.mu.RLock()
	unbound := dc.unboundCount
	dc.mu.RUnlock()
	if unbound != 0 {
		t.Fatalf("expected unboundCount=0 after binding legacy entry, got %d", unbound)
	}
}

func TestDiskCache_ConcurrentFDPoolEvictAndClear(t *testing.T) {
	dir := t.TempDir()
	// 上限小于 48 * 4KB，确保高频触发淘汰、FD 池溢出与延迟删盘
	dc := NewDiskCache(dir, 96<<10)
	defer dc.Close()

	const keys = 48
	payloads := make([][]byte, keys)
	for i := 0; i < keys; i++ {
		payloads[i] = bytes.Repeat([]byte{byte('a' + (i % 26))}, 4096)
		dc.Put("pc-"+strconv.Itoa(i), 64<<10, int64(i), payloads[i], i%8 == 0)
	}

	var wg sync.WaitGroup
	var doneCalls atomic.Int64
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 4096)
			for i := 0; i < 120; i++ {
				k := (id*17 + i) % keys
				pc := "pc-" + strconv.Itoa(k)
				switch i % 6 {
				case 0, 1:
					if n, ok := dc.GetInto(pc, 64<<10, int64(k), k%8 == 0, buf); ok {
						if n != len(payloads[k]) || !bytes.Equal(buf[:n], payloads[k]) {
							t.Errorf("corrupted GetInto for %s", pc)
						}
					}
				case 2:
					if got, ok := dc.Get(pc, 64<<10, int64(k), k%8 == 0); ok {
						if !bytes.Equal(got, payloads[k]) {
							t.Errorf("corrupted Get for %s", pc)
						}
					}
				case 3:
					dc.PutAsyncWithDone(pc, 64<<10, int64(k), payloads[k], k%8 == 0, func() {
						doneCalls.Add(1)
					})
				case 4:
					dc.Put(pc, 64<<10, int64(k), payloads[k], k%8 == 0)
				case 5:
					if id == 0 && i%30 == 5 {
						dc.Clear()
					}
				}
			}
		}(g)
	}
	wg.Wait()
	dc.Close()

	// 验证关闭后 pool 为空且 PutAsyncWithDone 仍然回调 onDone
	dc.PutAsyncWithDone("after-close", 64<<10, 0, payloads[0], false, func() {
		doneCalls.Add(1)
	})
	if doneCalls.Load() == 0 {
		t.Fatalf("expected onDone called")
	}
	// 确认至少等待所有 put 协程退出后 FD 池已清空
	time.Sleep(10 * time.Millisecond)
	dc.fdMu.Lock()
	openLen := len(dc.openFDs)
	dc.fdMu.Unlock()
	if openLen != 0 {
		t.Fatalf("expected 0 openFDs after Close, got %d", openLen)
	}
}

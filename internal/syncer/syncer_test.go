package syncer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/config"
	"github.com/Acefake/115-mount/internal/pan115"
)

func TestStrmGeneratorAndOrphanCleanup(t *testing.T) {
	mock115 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state": true,
			"count": 2,
			"data": []map[string]any{
				{"fid": "1", "n": "Movie.2026.mkv", "s": 1000, "pc": "pc_movie", "te": 1700000000},
				{"fid": "2", "n": "readme.txt", "s": 10, "pc": "pc_txt", "te": 1700000000},
			},
		})
	}))
	defer mock115.Close()

	raw := pan115.NewClient("UID=1", 0)
	raw.SetBaseURL(mock115.URL)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)

	outDir := t.TempDir()
	orphan := filepath.Join(outDir, "deleted.strm")
	_ = os.WriteFile(orphan, []byte("http://old\n"), 0o644)

	gen := NewStrmGenerator(cc, func() string { return "http://127.0.0.1:11580" })
	rep, err := gen.Sync(context.Background(), config.StrmConfig{
		ID:        "s1",
		Name:      "test",
		RootCID:   "0",
		OutputDir: outDir,
		CleanOrph: true,
	})
	if err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if rep.Created != 1 || rep.Removed != 1 {
		t.Fatalf("unexpected report: %+v", rep)
	}
	data, err := os.ReadFile(filepath.Join(outDir, "Movie.2026.strm"))
	if err != nil {
		t.Fatalf("missing generated strm: %v", err)
	}
	if !strings.Contains(string(data), "http://127.0.0.1:11580/stream/pc_movie/") {
		t.Fatalf("unexpected strm content: %q", string(data))
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("expected orphan strm to be deleted")
	}
}

func TestWebhookNotifier_YingboxPayload(t *testing.T) {
	var received atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/library/notify" && r.Header.Get("Authorization") == "Bearer tok123" {
			received.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Error(w, "bad", http.StatusBadRequest)
	}))
	defer receiver.Close()

	raw := pan115.NewClient("UID=1", 0)
	cc := pan115.NewCachedClient(raw, time.Minute, time.Hour)
	n := NewNotifier(cc)

	res, err := n.CheckAndNotify(context.Background(), config.WebhookConfig{
		ID:        "wh1",
		Name:      "影盒",
		Type:      "yingbox",
		URL:       receiver.URL,
		Token:     "tok123",
		MountRoot: "/mnt/115",
	}, true)
	if err != nil || !res.OK || received.Load() != 1 {
		t.Fatalf("webhook notify failed: err=%v res=%+v received=%d", err, res, received.Load())
	}
}

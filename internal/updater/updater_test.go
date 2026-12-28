package updater

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
)

func TestCompareVersion(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"0.1.0", "0.1.0", 0},
		{"v0.2.0", "0.1.9", 1},
		{"1.0.0", "0.9.9", 1},
		{"0.1.0", "0.1.1", -1},
		{"v1.2.3-beta", "1.2.3", 0},
	}
	for _, tc := range cases {
		if got := CompareVersion(tc.a, tc.b); got != tc.want {
			t.Errorf("CompareVersion(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestUpdaterCheckAndChecksum(t *testing.T) {
	binPayload := []byte("fake-new-binary-content")
	sum := sha256.Sum256(binPayload)
	sumHex := hex.EncodeToString(sum[:])
	assetName := AssetNameFor(runtime.GOOS, runtime.GOARCH)

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/Acefake/115-mount/releases/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v0.2.0",
				"html_url": "https://github.com/Acefake/115-mount/releases/tag/v0.2.0",
				"body":     "新版本测试说明",
				"assets": []map[string]any{
					{"name": assetName, "browser_download_url": srvURL + "/dl/" + assetName},
					{"name": "sha256sum.txt", "browser_download_url": srvURL + "/dl/sha256sum.txt"},
				},
			})
		case "/dl/sha256sum.txt":
			_, _ = fmt.Fprintf(w, "%s  %s\n", sumHex, assetName)
		case "/dl/" + assetName:
			_, _ = w.Write(binPayload)
		default:
			http.NotFound(w, r)
		}
	}))
	srvURL = srv.URL
	defer srv.Close()

	u := New("0.1.0", DefaultRepo, nil)
	u.SetAPIBase(srv.URL)

	st, err := u.Check(context.Background())
	if err != nil {
		t.Fatalf("Check failed: %v", err)
	}
	if st.State != StateAvailable || st.LatestVersion != "0.2.0" {
		t.Fatalf("unexpected status: %+v", st)
	}
	gotHash, err := u.fetchExpectedHash(context.Background(), st.ChecksumURL, st.AssetName)
	if err != nil {
		t.Fatalf("fetchExpectedHash failed: %v", err)
	}
	if gotHash != sumHex {
		t.Fatalf("hash mismatch: got %s want %s", gotHash, sumHex)
	}
}

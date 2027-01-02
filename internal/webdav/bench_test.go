package webdav

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
	"github.com/Acefake/115-mount/internal/vfs"
)

type benchDAVProvider struct {
	entries []provider.Entry
}

func (p *benchDAVProvider) ListDir(context.Context, string) ([]provider.Entry, error) {
	return p.entries, nil
}
func (p *benchDAVProvider) LookupEntry(context.Context, string, string) (provider.Entry, bool, error) {
	return provider.Entry{}, false, nil
}
func (p *benchDAVProvider) DownloadURL(context.Context, string, bool) (provider.DownloadTarget, error) {
	return provider.DownloadTarget{}, io.EOF
}
func (p *benchDAVProvider) InvalidateURL(string)                                  {}
func (p *benchDAVProvider) InvalidateDir(string)                                  {}
func (p *benchDAVProvider) Space(context.Context) (provider.SpaceInfo, error)     { return provider.SpaceInfo{}, nil }
func (p *benchDAVProvider) Mkdir(context.Context, string, string) (string, error) { return "", nil }
func (p *benchDAVProvider) Rename(context.Context, string, string, string) error  { return nil }
func (p *benchDAVProvider) Move(context.Context, string, string, string) error    { return nil }
func (p *benchDAVProvider) Delete(context.Context, string, string) error          { return nil }
func (p *benchDAVProvider) ClearCache()                                           {}
func (p *benchDAVProvider) Stats() (int, int)                                     { return 1, 0 }
func (p *benchDAVProvider) DirHitStats() (uint64, uint64)                         { return 0, 0 }

func BenchmarkWebDAV_Propfind_10k(b *testing.B) {
	const dirSize = 10000
	entries := make([]provider.Entry, dirSize)
	for i := 0; i < dirSize; i++ {
		entries[i] = provider.Entry{
			ID:      fmt.Sprintf("%d", 100000+i),
			Name:    fmt.Sprintf("movie_%05d.mkv", i),
			Size:    4 << 30,
			ModTime: time.Unix(1700000000, 0),
		}
	}
	fs := vfs.New(&benchDAVProvider{entries: entries}, "0", nil, true)
	dav := New(fs, nil, "/dav", "admin", "secret", true)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest("PROPFIND", "/dav/", nil)
		req.SetBasicAuth("admin", "secret")
		req.Header.Set("Depth", "1")
		rec := httptest.NewRecorder()
		dav.ServeHTTP(rec, req)
		if rec.Code != http.StatusMultiStatus {
			b.Fatalf("expected 207, got %d", rec.Code)
		}
	}
}

type discardResponseWriter struct {
	hdr  http.Header
	code int
}

func (d *discardResponseWriter) Header() http.Header         { return d.hdr }
func (d *discardResponseWriter) WriteHeader(code int)        { d.code = code }
func (d *discardResponseWriter) Write(p []byte) (int, error) { return io.Discard.Write(p) }

func BenchmarkWebDAV_Propfind_10k_Streaming(b *testing.B) {
	const dirSize = 10000
	entries := make([]provider.Entry, dirSize)
	for i := 0; i < dirSize; i++ {
		entries[i] = provider.Entry{
			ID:      fmt.Sprintf("%d", 100000+i),
			Name:    fmt.Sprintf("movie_%05d.mkv", i),
			Size:    4 << 30,
			ModTime: time.Unix(1700000000, 0),
		}
	}
	fs := vfs.New(&benchDAVProvider{entries: entries}, "0", nil, true)
	dav := New(fs, nil, "/dav", "admin", "secret", true)
	req := httptest.NewRequest("PROPFIND", "/dav/", nil)
	req.SetBasicAuth("admin", "secret")
	req.Header.Set("Depth", "1")
	w := &discardResponseWriter{hdr: make(http.Header, 4)}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		delete(w.hdr, "Content-Type")
		w.code = 0
		dav.ServeHTTP(w, req)
		if w.code != http.StatusMultiStatus {
			b.Fatalf("expected 207, got %d", w.code)
		}
	}
}

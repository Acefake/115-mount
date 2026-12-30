package pan115

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
)

func TestQRAppValidationAndDefaults(t *testing.T) {
	opts := QRAppOptions()
	if len(opts) < 3 {
		t.Fatalf("expected curated QR app options, got %d", len(opts))
	}
	for _, goos := range []string{"windows", "darwin", "linux"} {
		def := DefaultQRAppForOS(goos)
		if !IsValidQRApp(def) {
			t.Fatalf("default QR app %q for %s is not in valid list", def, goos)
		}
	}
	if DefaultQRAppForOS("windows") == DefaultQRAppForOS("darwin") ||
		DefaultQRAppForOS("windows") == DefaultQRAppForOS("linux") ||
		DefaultQRAppForOS("darwin") == DefaultQRAppForOS("linux") {
		t.Fatalf("expected distinct default channels per OS")
	}
	if IsValidQRApp("") || IsValidQRApp("invalid_channel") || IsValidQRApp("../web") {
		t.Fatalf("expected invalid QR apps to be rejected")
	}
}

func TestQRClient_StartAndFinishChannelRouting(t *testing.T) {
	var finishPath string
	var finishAppForm string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/1.0/web/1.0/token/":
			_, _ = w.Write([]byte(`{"state":1,"data":{"uid":"u123","time":1700000000,"sign":"sig1"}}`))
		case "/app/1.0/wechatmini/1.0/login/qrcode/":
			_ = r.ParseForm()
			finishPath = r.URL.Path
			finishAppForm = r.FormValue("app")
			_, _ = w.Write([]byte(`{"state":1,"data":{"user_id":"99","user_name":"alice","cookie":{"UID":"u","CID":"c","SEID":"s"}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := &QRClient{
		httpClient:        srv.Client(),
		qrAPIOrigin:       srv.URL,
		passportAPIOrigin: srv.URL,
	}

	if _, err := client.Start(context.Background(), "not-a-valid-app"); err == nil {
		t.Fatalf("expected Start to reject invalid app")
	}

	ticket, err := client.Start(context.Background(), "wechatmini")
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if ticket.App != "wechatmini" || ticket.UID != "u123" || !strings.Contains(ticket.ImageURL, "uid=u123") {
		t.Fatalf("unexpected ticket: %+v", ticket)
	}

	sess, err := client.Finish(context.Background(), ticket)
	if err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	if finishPath != "/app/1.0/wechatmini/1.0/login/qrcode/" || finishAppForm != "wechatmini" {
		t.Fatalf("unexpected finish routing: path=%q app=%q", finishPath, finishAppForm)
	}
	if sess.UserID != "99" || sess.UserName != "alice" || sess.Cookie != "CID=c; SEID=s; UID=u" {
		t.Fatalf("unexpected session: %+v", sess)
	}

	if _, err := client.Finish(context.Background(), QRTicket{UID: "u123", App: "invalid_app"}); err == nil {
		t.Fatalf("expected Finish to reject invalid ticket app")
	}

	// 空 ticket.App 应自动回退到当前系统默认通道。
	defApp := DefaultQRAppForOS(runtime.GOOS)
	var fallbackPath string
	srvFallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackPath = r.URL.Path
		_, _ = w.Write([]byte(`{"state":1,"data":{"user_id":"1","user_name":"bob","cookie":{"UID":"x"}}}`))
	}))
	defer srvFallback.Close()
	clientFallback := &QRClient{httpClient: srvFallback.Client(), qrAPIOrigin: srvFallback.URL, passportAPIOrigin: srvFallback.URL}
	if _, err := clientFallback.Finish(context.Background(), QRTicket{UID: "u999", App: ""}); err != nil {
		t.Fatalf("Finish fallback failed: %v", err)
	}
	if fallbackPath != "/app/1.0/"+defApp+"/1.0/login/qrcode/" {
		t.Fatalf("expected fallback path for %s, got %q", defApp, fallbackPath)
	}
}

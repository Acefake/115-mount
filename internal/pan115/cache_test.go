package pan115

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCachedClient_SingleflightAndSWR(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		time.Sleep(40 * time.Millisecond)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state": true,
			"count": 1,
			"data": []map[string]any{
				{
					"fid": "100",
					"n":   "movie.mkv",
					"s":   1024,
					"pc":  "pick123",
					"te":  int64(1700000000) + int64(n),
				},
			},
		})
	}))
	defer srv.Close()

	raw := NewClient("UID=1; CID=2", 0)
	raw.SetBaseURL(srv.URL)
	cc := NewCachedClient(raw, 80*time.Millisecond, time.Hour)

	// 10 个并发请求应合并成 1 次回源。
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			entries, err := cc.ListDir(context.Background(), "0")
			if err != nil {
				t.Errorf("ListDir failed: %v", err)
			}
			if len(entries) != 1 || entries[0].Name != "movie.mkv" {
				t.Errorf("unexpected entries: %+v", entries)
			}
		}()
	}
	wg.Wait()

	if got := hits.Load(); got != 1 {
		t.Fatalf("expected 1 upstream call due to singleflight, got %d", got)
	}

	// 等待 freshTTL 过期，但仍在 staleTTL 内：应立即返回旧缓存并后台异步刷新。
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	if _, err := cc.ListDir(context.Background(), "0"); err != nil {
		t.Fatalf("SWR ListDir failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 20*time.Millisecond {
		t.Fatalf("expected SWR to return immediately, took %v", elapsed)
	}

	time.Sleep(100 * time.Millisecond)
	if got := hits.Load(); got != 2 {
		t.Fatalf("expected async SWR refresh to trigger 2nd call, got %d", got)
	}
}

func TestClient_ListDirFallsBackOnWAF405AndDetectsAuthExpired(t *testing.T) {
	var primaryHits atomic.Int32
	var fallbackHits atomic.Int32

	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits.Add(1)
		http.Error(w, "aliyun waf blocked", http.StatusMethodNotAllowed)
	}))
	defer primary.Close()

	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := fallbackHits.Add(1)
		if r.URL.Path != "/natsort/files.php" {
			http.NotFound(w, r)
			return
		}
		if n == 3 {
			// 模拟 aps.115.com 会话过期（无 errno 字段，仅 error: "请先登录"）
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": false,
				"error": "请先登录",
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state": true,
			"count": 1,
			"data": []map[string]any{
				{"fid": "10", "n": "fallback.mkv", "s": 2048, "pc": "pc10", "te": 1700000000},
			},
		})
	}))
	defer fallback.Close()

	c := NewClient("UID=1; CID=2", 0)
	c.SetBaseURL(primary.URL)
	c.SetListFallbackURL(fallback.URL)

	// 首次请求命中主站 405 后自动回退到 /natsort/files.php
	entries, err := c.ListDir(context.Background(), "0")
	if err != nil {
		t.Fatalf("expected fallback ListDir to succeed, got %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "fallback.mkv" {
		t.Fatalf("unexpected fallback entries: %+v", entries)
	}
	if primaryHits.Load() != 1 || fallbackHits.Load() != 1 {
		t.Fatalf("expected primary=1 fallback=1, got primary=%d fallback=%d", primaryHits.Load(), fallbackHits.Load())
	}

	// 第二次请求应直接走备用节点，不再撞主站 405
	if _, err := c.ListDir(context.Background(), "0"); err != nil {
		t.Fatalf("second ListDir failed: %v", err)
	}
	if primaryHits.Load() != 1 || fallbackHits.Load() != 2 {
		t.Fatalf("expected sticky fallback primary=1 fallback=2, got primary=%d fallback=%d", primaryHits.Load(), fallbackHits.Load())
	}

	// 第三次模拟 "请先登录" 应识别为 ErrAuthRequired 并置 AuthExpired=true
	_, err = c.ListDir(context.Background(), "0")
	if err != ErrAuthRequired {
		t.Fatalf("expected ErrAuthRequired, got %v", err)
	}
	if !c.AuthExpired() {
		t.Fatalf("expected AuthExpired=true after 请先登录")
	}

	// 重新设置 Cookie 应清除过期标记
	c.SetCookie("UID=1; CID=3")
	if c.AuthExpired() {
		t.Fatalf("expected AuthExpired=false after SetCookie")
	}
}

func TestClient_DownloadURLHeadersAndProAPIErrors(t *testing.T) {
	// 1. mergeDownloadCookie 应按键名覆盖旧值、过滤尾部分号并处理 MaxAge < 0 删除
	merged := mergeDownloadCookie("UID=1; acw_tc=old; CID=2; dead=1; ", []*http.Cookie{
		{Name: "acw_tc", Value: "tok123", Path: "/", Domain: ".115.com"},
		{Name: "dead", Value: "", MaxAge: -1},
		{Name: "dl_sign", Value: "sig456"},
	})
	if merged != "UID=1; acw_tc=tok123; CID=2; dl_sign=sig456" {
		t.Fatalf("unexpected merged cookie: %q", merged)
	}

	// 2. SetCookie 变更登录态代际后，CachedClient 不得复用旧账号的直链与 Cookie
	var webapiCalls atomic.Int32
	webSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := webapiCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state":    true,
			"file_url": "http://127.0.0.1/file-" + string(rune('0'+n)),
		})
	}))
	defer webSrv.Close()

	c2 := NewClient("UID=acc1; CID=1", 0)
	c2.SetBaseURL(webSrv.URL)
	cc := NewCachedClient(c2, time.Minute, time.Hour)
	t1, err := cc.DownloadURL(context.Background(), "pcA", false)
	if err != nil {
		t.Fatalf("first DownloadURL failed: %v", err)
	}
	if !strings.Contains(t1.Headers.Get("Cookie"), "UID=acc1") {
		t.Fatalf("expected acc1 cookie, got %q", t1.Headers.Get("Cookie"))
	}
	c2.SetCookie("UID=acc2; CID=2")
	t2, err := cc.DownloadURL(context.Background(), "pcA", false)
	if err != nil {
		t.Fatalf("second DownloadURL after SetCookie failed: %v", err)
	}
	if !strings.Contains(t2.Headers.Get("Cookie"), "UID=acc2") || webapiCalls.Load() != 2 {
		t.Fatalf("expected cache miss with acc2 cookie after SetCookie, got cookie=%q calls=%d", t2.Headers.Get("Cookie"), webapiCalls.Load())
	}

	// 3. proapi 通道必须携带 DownloadUA 并识别登录过期
	var gotUA, gotCookie, gotData string
	proSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		gotCookie = r.Header.Get("Cookie")
		_ = r.ParseForm()
		gotData = r.FormValue("data")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state": false,
			"errno": 990001,
			"msg":   "登录超时，请重新登录。",
		})
	}))
	defer proSrv.Close()

	c := NewClient("UID=1; CID=2; SEID=3", 0)
	c.SetProBaseURL(proSrv.URL)
	_, err = c.DownloadURL(context.Background(), "pc123")
	if err != ErrAuthRequired {
		t.Fatalf("expected ErrAuthRequired from proapi, got %v", err)
	}
	if gotUA != DownloadUA {
		t.Fatalf("expected User-Agent=%q, got %q", DownloadUA, gotUA)
	}
	if !strings.Contains(gotCookie, "UID=1") {
		t.Fatalf("expected Cookie to be sent to proapi, got %q", gotCookie)
	}
	if gotData == "" {
		t.Fatalf("expected encrypted data form field")
	}
	if !c.AuthExpired() {
		t.Fatalf("expected AuthExpired=true after proapi 990001")
	}
}

func TestCachedClient_LookupEntryAndPreciseInvalidation(t *testing.T) {
	var listCalls sync.Map // cid -> *atomic.Int32
	getCounter := func(cid string) *atomic.Int32 {
		v, _ := listCalls.LoadOrStore(cid, &atomic.Int32{})
		return v.(*atomic.Int32)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files":
			cid := r.URL.Query().Get("cid")
			getCounter(cid).Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 1,
				"data": []map[string]any{
					{"fid": "f-" + cid, "n": "item-" + cid + ".txt", "s": 100, "pc": "pc-" + cid, "te": 1700000000},
				},
			})
		case "/files/batch_rename", "/files/move":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	raw := NewClient("UID=1; CID=2", 0)
	raw.SetBaseURL(srv.URL)
	cc := NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()

	// 预热三个目录：dirA("1"), dirB("2"), dirC("3")
	for _, cid := range []string{"1", "2", "3"} {
		e, ok, err := cc.LookupEntry(context.Background(), cid, "item-"+cid+".txt")
		if err != nil || !ok || e.ID != "f-"+cid {
			t.Fatalf("LookupEntry(%s) failed: entry=%+v ok=%v err=%v", cid, e, ok, err)
		}
	}

	// Rename dirA 内的文件：仅 dirA 失效，dirB 与 dirC 保持缓存命中。
	if err := cc.Rename(context.Background(), "1", "f-1", "renamed.txt"); err != nil {
		t.Fatalf("Rename failed: %v", err)
	}
	_, _, _ = cc.LookupEntry(context.Background(), "1", "item-1.txt")
	_, _, _ = cc.LookupEntry(context.Background(), "2", "item-2.txt")
	_, _, _ = cc.LookupEntry(context.Background(), "3", "item-3.txt")
	if getCounter("1").Load() != 2 || getCounter("2").Load() != 1 || getCounter("3").Load() != 1 {
		t.Fatalf("expected only dir 1 invalidated on Rename, got counts 1=%d 2=%d 3=%d",
			getCounter("1").Load(), getCounter("2").Load(), getCounter("3").Load())
	}

	// Move dirA -> dirB：仅 dirA 与 dirB 失效，dirC 仍保持缓存命中。
	if err := cc.Move(context.Background(), "1", "f-1", "2"); err != nil {
		t.Fatalf("Move failed: %v", err)
	}
	_, _, _ = cc.LookupEntry(context.Background(), "1", "item-1.txt")
	_, _, _ = cc.LookupEntry(context.Background(), "2", "item-2.txt")
	_, _, _ = cc.LookupEntry(context.Background(), "3", "item-3.txt")
	if getCounter("1").Load() != 3 || getCounter("2").Load() != 2 || getCounter("3").Load() != 1 {
		t.Fatalf("expected only dirs 1&2 invalidated on Move, got counts 1=%d 2=%d 3=%d",
			getCounter("1").Load(), getCounter("2").Load(), getCounter("3").Load())
	}
}

func TestCachedClient_DirGenRejectsStaleWriteback(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 1 {
			close(firstStarted)
			<-releaseFirst
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 1,
				"data": []map[string]any{
					{"fid": "1", "n": "stale.txt", "s": 1, "pc": "pc1", "te": 1700000000},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state": true,
			"count": 1,
			"data": []map[string]any{
				{"fid": "2", "n": "fresh.txt", "s": 2, "pc": "pc2", "te": 1700000001},
			},
		})
	}))
	defer srv.Close()

	raw := NewClient("UID=1; CID=2", 0)
	raw.SetBaseURL(srv.URL)
	cc := NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = cc.ListDir(context.Background(), "10")
	}()

	<-firstStarted
	// 在首个 ListDir 回源途中失效目录 10，旧快照不得写入缓存。
	cc.InvalidateDir("10")
	close(releaseFirst)
	<-done

	e, ok, err := cc.LookupEntry(context.Background(), "10", "fresh.txt")
	if err != nil || !ok || e.ID != "2" {
		t.Fatalf("expected fresh snapshot after mid-flight invalidation, got entry=%+v ok=%v err=%v", e, ok, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 upstream calls, got %d", calls.Load())
	}
}

func TestCachedClient_URLSingleflightAndSpaceCache(t *testing.T) {
	var urlCalls atomic.Int32
	var spaceCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files/download":
			urlCalls.Add(1)
			time.Sleep(35 * time.Millisecond)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":    true,
				"file_url": "http://127.0.0.1/dl/ok",
			})
		case "/files/index_info":
			spaceCalls.Add(1)
			time.Sleep(25 * time.Millisecond)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"data": map[string]any{
					"space_info": map[string]any{
						"all_total":  map[string]any{"size": 1000},
						"all_remain": map[string]any{"size": 600},
						"all_use":    map[string]any{"size": 400},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	raw := NewClient("UID=1; CID=2", 0)
	raw.SetBaseURL(srv.URL)
	cc := NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, err := cc.DownloadURL(context.Background(), "pc-sf", false); err != nil {
				t.Errorf("DownloadURL failed: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			sp, err := cc.Space(context.Background())
			if err != nil || sp.Total != 1000 {
				t.Errorf("Space failed: sp=%+v err=%v", sp, err)
			}
		}()
	}
	wg.Wait()

	if urlCalls.Load() != 1 {
		t.Fatalf("expected 1 DownloadURL upstream call via singleflight, got %d", urlCalls.Load())
	}
	if spaceCalls.Load() != 1 {
		t.Fatalf("expected 1 Space upstream call via singleflight+TTL, got %d", spaceCalls.Load())
	}
}

func TestCachedClient_UpsertDirEntryAndListDirRecent(t *testing.T) {
	var listCalls atomic.Int32
	var recentLimit string
	var recentOffset string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		listCalls.Add(1)
		q := r.URL.Query()
		if q.Get("limit") == "50" {
			recentLimit = q.Get("limit")
			recentOffset = q.Get("offset")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 8000,
				"data": []map[string]any{
					{"fid": "999", "n": "newest.jpg", "s": 4096, "pc": "pc999", "te": 1700000999},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state": true,
			"count": 1,
			"data": []map[string]any{
				{"fid": "1", "n": "initial.txt", "s": 100, "pc": "pc1", "te": 1700000001},
			},
		})
	}))
	defer srv.Close()

	raw := NewClient("UID=1; CID=2", 0)
	raw.SetBaseURL(srv.URL)
	cc := NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()

	// 1. 首次 ListDir 缓存目录 0
	entries, err := cc.ListDir(context.Background(), "0")
	if err != nil || len(entries) != 1 {
		t.Fatalf("initial ListDir failed: len=%d err=%v", len(entries), err)
	}
	if listCalls.Load() != 1 {
		t.Fatalf("expected 1 ListDir call, got %d", listCalls.Load())
	}

	// 2. 连续 Upsert 新文件与覆写旧文件，均不得触发额外 ListDir 回源
	cc.UpsertDirEntry("0", Entry{ID: "2", Name: "added.jpg", Size: 2048, PickCode: "pc2", ModTime: time.Unix(1700000002, 0)})
	cc.UpsertDirEntry("0", Entry{ID: "1", Name: "initial.txt", Size: 512, PickCode: "pc1-new", ModTime: time.Unix(1700000003, 0)})

	e, ok, err := cc.LookupEntry(context.Background(), "0", "added.jpg")
	if err != nil || !ok || e.ID != "2" || e.Size != 2048 {
		t.Fatalf("LookupEntry added.jpg failed: ok=%v e=%+v err=%v", ok, e, err)
	}
	e2, ok2, err := cc.LookupEntry(context.Background(), "0", "initial.txt")
	if err != nil || !ok2 || e2.Size != 512 || e2.PickCode != "pc1-new" {
		t.Fatalf("LookupEntry updated initial.txt failed: ok=%v e=%+v err=%v", ok2, e2, err)
	}
	all, err := cc.ListDir(context.Background(), "0")
	if err != nil || len(all) != 2 {
		t.Fatalf("expected 2 entries in cached dir, got len=%d err=%v", len(all), err)
	}
	if listCalls.Load() != 1 {
		t.Fatalf("expected zero extra ListDir calls after UpsertDirEntry, got %d", listCalls.Load())
	}

	// 3. ListDirRecent 仅请求第 1 页（即使 count=8000 也不翻页）
	recent, err := raw.ListDirRecent(context.Background(), "0", 50)
	if err != nil || len(recent) != 1 || recent[0].Name != "newest.jpg" {
		t.Fatalf("ListDirRecent failed: recent=%+v err=%v", recent, err)
	}
	if recentLimit != "50" || recentOffset != "0" {
		t.Fatalf("expected single-page offset=0 limit=50, got offset=%s limit=%s", recentOffset, recentLimit)
	}
	if listCalls.Load() != 2 {
		t.Fatalf("expected exactly 1 HTTP request for ListDirRecent, total calls=%d", listCalls.Load())
	}
}

func TestCachedClient_PlaceholderIDResolutionAndInflightGenGuard(t *testing.T) {
	var deletedFID string
	var renamedKey string
	var movedFID string
	var listCalls atomic.Int32
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files":
			n := listCalls.Add(1)
			if r.URL.Query().Get("limit") == "50" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"state": true,
					"count": 1,
					"data": []map[string]any{
						{"fid": "7777", "n": "rapid.bin", "s": 100, "pc": "pick777", "te": 1700000777},
					},
				})
				return
			}
			if n == 1 {
				close(firstStarted)
				<-releaseFirst
				_ = json.NewEncoder(w).Encode(map[string]any{
					"state": true,
					"count": 1,
					"data": []map[string]any{
						{"fid": "1", "n": "stale.txt", "s": 10, "pc": "pc1", "te": 1700000001},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 1,
				"data": []map[string]any{
					{"fid": "7777", "n": "rapid.bin", "s": 100, "pc": "pick777", "te": 1700000777},
				},
			})
		case "/rb/delete":
			_ = r.ParseForm()
			deletedFID = r.FormValue("fid[0]")
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true})
		case "/files/batch_rename":
			_ = r.ParseForm()
			for k := range r.PostForm {
				if strings.HasPrefix(k, "files_new_name[") {
					renamedKey = k
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true})
		case "/files/move":
			_ = r.ParseForm()
			movedFID = r.FormValue("fid[0]")
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	raw := NewClient("UID=1; CID=2", 0)
	raw.SetBaseURL(srv.URL)
	cc := NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()

	// 1. 验证未缓存目录在途 ListDir 时调用 UpsertDirEntry 会递增代际，阻断旧快照写入缓存。
	done := make(chan struct{})
	go func() {
		_, _ = cc.ListDir(context.Background(), "20")
		close(done)
	}()
	<-firstStarted
	cc.UpsertDirEntry("20", Entry{ID: "pc:pick777", Name: "rapid.bin", Size: 100, PickCode: "pick777"})
	close(releaseFirst)
	<-done

	e, ok, err := cc.LookupEntry(context.Background(), "20", "rapid.bin")
	if err != nil || !ok || e.ID != "7777" {
		t.Fatalf("expected fresh listing after mid-flight UpsertDirEntry, got ok=%v e=%+v err=%v", ok, e, err)
	}

	// 2. 验证 Delete / Rename / Move 遇到 "pc:pick777" 占位 ID 时透明解析为真实 fid="7777"
	if err := cc.Rename(context.Background(), "20", "pc:pick777", "renamed.bin"); err != nil {
		t.Fatalf("Rename with placeholder ID failed: %v", err)
	}
	if renamedKey != "files_new_name[7777]" {
		t.Fatalf("expected Rename to resolve real fid 7777, got %q", renamedKey)
	}
	if err := cc.Move(context.Background(), "20", "pc:pick777", "30"); err != nil {
		t.Fatalf("Move with placeholder ID failed: %v", err)
	}
	if movedFID != "7777" {
		t.Fatalf("expected Move to resolve real fid 7777, got %q", movedFID)
	}
	if err := cc.Delete(context.Background(), "20", "pc:pick777"); err != nil {
		t.Fatalf("Delete with placeholder ID failed: %v", err)
	}
	if deletedFID != "7777" {
		t.Fatalf("expected Delete to resolve real fid 7777, got %q", deletedFID)
	}
}

// TestCachedClient_DeleteRemovesEntryInPlaceAndSurvivesEventualConsistency 复现“删文件后立即 Rmdir 漏删文件夹”：
// 115 回收站接口存在最终一致性延迟，Delete 若粗暴清空父目录缓存，紧随其后的 ListDir 会读到旧列表误判非空；
// 原地摘除已删条目既避免额外 /files 请求，又能让紧随的 Rmdir 立即看到目录已空。
func TestCachedClient_DeleteRemovesEntryInPlaceAndSurvivesEventualConsistency(t *testing.T) {
	var listCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files":
			listCalls.Add(1)
			// 模拟 115 索引尚未刷新，再次查询仍返回刚删除的文件
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"count": 1,
				"data": []map[string]any{
					{"fid": "f-1", "n": "only.txt", "s": 12, "pc": "pc1", "te": 1700000000},
				},
			})
		case "/rb/delete":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	raw := NewClient("UID=1; CID=2", 0)
	raw.SetBaseURL(srv.URL)
	cc := NewCachedClient(raw, time.Minute, time.Hour)
	defer cc.Close()

	entries, err := cc.ListDir(context.Background(), "dir100")
	if err != nil || len(entries) != 1 {
		t.Fatalf("initial ListDir failed: len=%d err=%v", len(entries), err)
	}

	if err := cc.Delete(context.Background(), "dir100", "f-1"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	after, err := cc.ListDir(context.Background(), "dir100")
	if err != nil {
		t.Fatalf("ListDir after Delete failed: %v", err)
	}
	if len(after) != 0 {
		t.Fatalf("expected dir100 to be empty immediately after Delete, got %+v (listCalls=%d)", after, listCalls.Load())
	}
	if listCalls.Load() != 1 {
		t.Fatalf("expected Delete to update cached dir in-place without extra /files call, got %d calls", listCalls.Load())
	}
}

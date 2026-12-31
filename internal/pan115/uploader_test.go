package pan115

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	hash115 "github.com/SheltonZhu/115driver/pkg/crypto"
	"github.com/SheltonZhu/115driver/pkg/driver"
	"github.com/aliyun/aliyun-oss-go-sdk/oss"
)

type mockBucket struct {
	putFn      func(objectKey string, r io.Reader, options ...oss.Option) error
	initFn     func(objectKey string, options ...oss.Option) (oss.InitiateMultipartUploadResult, error)
	uploadFn   func(imur oss.InitiateMultipartUploadResult, r io.Reader, partSize int64, partNumber int, options ...oss.Option) (oss.UploadPart, error)
	completeFn func(imur oss.InitiateMultipartUploadResult, parts []oss.UploadPart, options ...oss.Option) (oss.CompleteMultipartUploadResult, error)
	abortFn    func(imur oss.InitiateMultipartUploadResult, options ...oss.Option) error
}

func (m *mockBucket) PutObject(objectKey string, r io.Reader, options ...oss.Option) error {
	return m.putFn(objectKey, r, options...)
}
func (m *mockBucket) InitiateMultipartUpload(objectKey string, options ...oss.Option) (oss.InitiateMultipartUploadResult, error) {
	return m.initFn(objectKey, options...)
}
func (m *mockBucket) UploadPart(imur oss.InitiateMultipartUploadResult, r io.Reader, partSize int64, partNumber int, options ...oss.Option) (oss.UploadPart, error) {
	return m.uploadFn(imur, r, partSize, partNumber, options...)
}
func (m *mockBucket) CompleteMultipartUpload(imur oss.InitiateMultipartUploadResult, parts []oss.UploadPart, options ...oss.Option) (oss.CompleteMultipartUploadResult, error) {
	return m.completeFn(imur, parts, options...)
}
func (m *mockBucket) AbortMultipartUpload(imur oss.InitiateMultipartUploadResult, options ...oss.Option) error {
	return m.abortFn(imur, options...)
}

func TestComputeMultipartChunks(t *testing.T) {
	chunks := ComputeMultipartChunks(50<<20, 16<<20)
	if len(chunks) != 4 {
		t.Fatalf("expected 4 chunks for 50MB/16MB, got %d", len(chunks))
	}
	if chunks[0].Offset != 0 || chunks[0].Size != 16<<20 || chunks[3].Size != 2<<20 {
		t.Fatalf("unexpected chunk boundaries: %+v", chunks)
	}

	// 超大文件（200GB / 16MB = 12800 片）必须自动放大分片以保证 <= 10000 片
	huge := ComputeMultipartChunks(200<<30, 16<<20)
	if len(huge) > 10000 {
		t.Fatalf("expected <= 10000 chunks for 200GB, got %d", len(huge))
	}
	if huge[0].Size <= 16<<20 {
		t.Fatalf("expected part size scaled up for 200GB, got %d", huge[0].Size)
	}

	// 极小文件保证最小分片 >= 100KB（这里仅单块）
	tiny := ComputeMultipartChunks(10, 1024)
	if len(tiny) != 1 || tiny[0].Size != 10 {
		t.Fatalf("unexpected tiny chunks: %+v", tiny)
	}
}

func TestUploadMultipartOSS_TokenRefreshAndAbortOnCancel(t *testing.T) {
	tmp := filepath.Join(t.TempDir(), "big.bin")
	payload := bytes.Repeat([]byte("A"), 300*1024)
	if err := os.WriteFile(tmp, payload, 0o600); err != nil {
		t.Fatalf("write tmp failed: %v", err)
	}
	f, err := os.Open(tmp)
	if err != nil {
		t.Fatalf("open tmp failed: %v", err)
	}
	defer f.Close()

	raw := NewClient("UID=1;CID=2;SEID=3", 0)
	cc := NewCachedClient(raw, 0, 0)
	u := NewDriverUploader(cc, DriverUploaderConfig{PartSizeMB: 1})

	var tokenCalls atomic.Int32
	var bucketBuilds atomic.Int32
	var aborted atomic.Bool
	var partCalls atomic.Int32

	u.cachedToken = &driver.UploadOSSTokenResp{AccessKeyID: "old", AccessKeySecret: "old", SecurityToken: "tok1"}
	u.tokenFetchedAt = time.Now()
	u.getTokenFn = func(*driver.Pan115Client) (*driver.UploadOSSTokenResp, error) {
		n := tokenCalls.Add(1)
		if n == 1 {
			return nil, errors.New("mock token refresh failed")
		}
		return &driver.UploadOSSTokenResp{AccessKeyID: "new", AccessKeySecret: "new", SecurityToken: "tok2"}, nil
	}

	// 测试 1：Token 过期 -> 刷新失败 -> 仍重试刷新 -> 第二次刷新成功并重建 OSS 客户端完成上传
	u.newBucketFn = func(_ string, tok *driver.UploadOSSTokenResp, _ string) (ossBucket, error) {
		bucketBuilds.Add(1)
		return &mockBucket{
			initFn: func(string, ...oss.Option) (oss.InitiateMultipartUploadResult, error) {
				return oss.InitiateMultipartUploadResult{UploadID: "uid1"}, nil
			},
			uploadFn: func(_ oss.InitiateMultipartUploadResult, _ io.Reader, _ int64, partNum int, _ ...oss.Option) (oss.UploadPart, error) {
				n := partCalls.Add(1)
				if n == 1 && tok.SecurityToken == "tok1" {
					return oss.UploadPart{}, errors.New("SecurityTokenExpired")
				}
				return oss.UploadPart{PartNumber: partNum, ETag: "etag"}, nil
			},
			completeFn: func(oss.InitiateMultipartUploadResult, []oss.UploadPart, ...oss.Option) (oss.CompleteMultipartUploadResult, error) {
				return oss.CompleteMultipartUploadResult{}, nil
			},
			abortFn: func(oss.InitiateMultipartUploadResult, ...oss.Option) error {
				aborted.Store(true)
				return nil
			},
		}, nil
	}

	_, err = u.uploadMultipartOSS(context.Background(), driver.New(), "example.com", &driver.UploadOSSParams{Bucket: "b", Object: "o"}, f, int64(len(payload)), 100*1024, func(string, int64, int64) {})
	if err != nil {
		t.Fatalf("expected upload to succeed after STS token refresh, got: %v", err)
	}
	if bucketBuilds.Load() < 2 {
		t.Fatalf("expected OSS client rebuilt after token refresh, builds=%d", bucketBuilds.Load())
	}
	if aborted.Load() {
		t.Fatalf("did not expect AbortMultipartUpload on recovered upload")
	}

	// 测试 2：Token 持续刷新失败时必须 AbortMultipartUpload 并返回错误
	aborted.Store(false)
	u.cachedToken = &driver.UploadOSSTokenResp{AccessKeyID: "old", AccessKeySecret: "old", SecurityToken: "tok1"}
	u.tokenFetchedAt = time.Now()
	u.getTokenFn = func(*driver.Pan115Client) (*driver.UploadOSSTokenResp, error) {
		return nil, errors.New("refresh denied")
	}
	partCalls.Store(0)
	_, err = u.uploadMultipartOSS(context.Background(), driver.New(), "example.com", &driver.UploadOSSParams{Bucket: "b", Object: "o"}, f, int64(len(payload)), 100*1024, func(string, int64, int64) {})
	if err == nil {
		t.Fatalf("expected error when token refresh fails repeatedly")
	}
	if !aborted.Load() {
		t.Fatalf("expected AbortMultipartUpload to be called on failure")
	}
}

func TestParseCredentialLoose(t *testing.T) {
	cr, err := parseCredentialLoose("foo=bar; UID=123; CID=abc; SEID=def; extra=x=y;")
	if err != nil {
		t.Fatalf("parseCredentialLoose failed: %v", err)
	}
	if cr.UID != "123" || cr.CID != "abc" || cr.SEID != "def" {
		t.Fatalf("unexpected credential: %+v", cr)
	}
	if _, err := parseCredentialLoose("UID=123"); err == nil {
		t.Fatalf("expected error for incomplete cookie")
	}
}

func TestCompute115DigestMatchesCrypto(t *testing.T) {
	sizes := []int{0, 17, 128*1024 - 1, 128 * 1024, 128*1024 + 1, 300 * 1024}
	for _, sz := range sizes {
		data := make([]byte, sz)
		for i := range data {
			data[i] = byte((i*31 + 7) & 0xff)
		}
		var want hash115.DigestResult
		if err := hash115.Digest(bytes.NewReader(data), &want); err != nil {
			t.Fatalf("reference Digest(%d) failed: %v", sz, err)
		}
		got, err := compute115Digest(context.Background(), bytes.NewReader(data))
		if err != nil {
			t.Fatalf("compute115Digest(%d) failed: %v", sz, err)
		}
		if got.Size != want.Size || got.PreID != want.PreID || got.QuickID != want.QuickID {
			t.Fatalf("size=%d mismatch: got=%+v want=%+v", sz, got, want)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := compute115Digest(ctx, bytes.NewReader(make([]byte, 1024))); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestDriverUploader_EndpointAndBucketPoolReuse(t *testing.T) {
	if got := formatOSSEndpoint("", false); got != "https://oss-cn-shenzhen.aliyuncs.com" {
		t.Fatalf("unexpected default endpoint: %q", got)
	}
	if got := formatOSSEndpoint("oss-cn-shenzhen.aliyuncs.com", true); got != "https://oss-cn-shenzhen-internal.aliyuncs.com" {
		t.Fatalf("unexpected internal endpoint: %q", got)
	}
	if got := formatOSSEndpoint("https://oss-cn-shenzhen.aliyuncs.com", true); got != "https://oss-cn-shenzhen-internal.aliyuncs.com" {
		t.Fatalf("unexpected https internal endpoint: %q", got)
	}

	raw := NewClient("UID=1;CID=2;SEID=3", 0)
	cc := NewCachedClient(raw, 0, 0)
	defer cc.Close()
	u := NewDriverUploader(cc, DriverUploaderConfig{PartSizeMB: 16})

	var endpointCalls atomic.Int32
	u.getEndpointFn = func(*driver.Pan115Client) (string, error) {
		endpointCalls.Add(1)
		return "https://oss-cn-shenzhen.aliyuncs.com", nil
	}
	ep1 := u.resolveOSSEndpoint(driver.New(), false)
	ep2 := u.resolveOSSEndpoint(driver.New(), true)
	if ep1 != "https://oss-cn-shenzhen.aliyuncs.com" || ep2 != "https://oss-cn-shenzhen-internal.aliyuncs.com" {
		t.Fatalf("unexpected resolved endpoints: %q / %q", ep1, ep2)
	}
	if endpointCalls.Load() != 1 {
		t.Fatalf("expected endpoint lookup cached to 1 call, got %d", endpointCalls.Load())
	}

	var bucketBuilds atomic.Int32
	u.newBucketFn = func(string, *driver.UploadOSSTokenResp, string) (ossBucket, error) {
		bucketBuilds.Add(1)
		return &mockBucket{}, nil
	}
	tok1 := &driver.UploadOSSTokenResp{AccessKeyID: "ak1", AccessKeySecret: "sk1", SecurityToken: "st1"}
	tok2 := &driver.UploadOSSTokenResp{AccessKeyID: "ak1", AccessKeySecret: "sk1", SecurityToken: "st2"}
	if _, err := u.getBucket(ep1, tok1, "b1"); err != nil {
		t.Fatal(err)
	}
	if _, err := u.getBucket(ep1, tok1, "b1"); err != nil {
		t.Fatal(err)
	}
	if bucketBuilds.Load() != 1 {
		t.Fatalf("expected bucket reused for same endpoint/token, builds=%d", bucketBuilds.Load())
	}
	if _, err := u.getBucket(ep1, tok2, "b1"); err != nil {
		t.Fatal(err)
	}
	if bucketBuilds.Load() != 2 {
		t.Fatalf("expected bucket rebuilt on token change, builds=%d", bucketBuilds.Load())
	}
}

func TestUploadSingleOSS_RealSDKContentLengthNoChunked(t *testing.T) {
	var lastContentLength atomic.Int64
	var lastChunked atomic.Bool
	var lastHadMD5 atomic.Bool
	var lastBodyLen atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastContentLength.Store(r.ContentLength)
		lastChunked.Store(len(r.TransferEncoding) > 0)
		lastHadMD5.Store(r.Header.Get("Content-MD5") != "")
		b, _ := io.ReadAll(r.Body)
		lastBodyLen.Store(int64(len(b)))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"state":true,"data":{"file_id":"555","pick_code":"pc555"}}`))
	}))
	defer srv.Close()

	raw := NewClient("UID=1;CID=2;SEID=3", 0)
	cc := NewCachedClient(raw, 0, 0)
	defer cc.Close()
	u := NewDriverUploader(cc, DriverUploaderConfig{PartSizeMB: 16})
	u.cachedToken = &driver.UploadOSSTokenResp{AccessKeyID: "ak", AccessKeySecret: "sk", SecurityToken: "st"}
	u.tokenFetchedAt = time.Now()

	params := &driver.UploadOSSParams{Bucket: "test-bucket", Object: "test-obj"}

	// 1. 非空单文件（模拟 <=16MB 小文件）：必须发送精确 Content-Length、无 chunked、无 Content-MD5
	nonEmptyPath := filepath.Join(t.TempDir(), "small.bin")
	payload := bytes.Repeat([]byte("X"), 65536)
	if err := os.WriteFile(nonEmptyPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	f1, err := os.Open(nonEmptyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f1.Close()

	body, err := u.uploadSingleOSS(context.Background(), driver.New(), srv.URL, params, f1, int64(len(payload)), func(string, int64, int64) {})
	if err != nil {
		t.Fatalf("uploadSingleOSS non-empty failed: %v", err)
	}
	if lastContentLength.Load() != int64(len(payload)) || lastBodyLen.Load() != int64(len(payload)) {
		t.Fatalf("expected ContentLength=%d BodyLen=%d, got CL=%d BL=%d", len(payload), len(payload), lastContentLength.Load(), lastBodyLen.Load())
	}
	if lastChunked.Load() {
		t.Fatalf("PutObject must NOT use Transfer-Encoding: chunked")
	}
	if lastHadMD5.Load() {
		t.Fatalf("expected EnableMD5(false) to omit Content-MD5 header")
	}
	if !bytes.Contains(body, []byte(`"file_id":"555"`)) {
		t.Fatalf("unexpected callback body: %q", string(body))
	}

	// 2. 0 字节文件：必须发送 Content-Length: 0 且无 chunked
	emptyPath := filepath.Join(t.TempDir(), "empty.bin")
	if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	f2, err := os.Open(emptyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()

	if _, err := u.uploadSingleOSS(context.Background(), driver.New(), srv.URL, params, f2, 0, func(string, int64, int64) {}); err != nil {
		t.Fatalf("uploadSingleOSS empty file failed: %v", err)
	}
	if lastContentLength.Load() != 0 || lastBodyLen.Load() != 0 || lastChunked.Load() {
		t.Fatalf("expected CL=0 BL=0 non-chunked for empty file, got CL=%d BL=%d chunked=%v",
			lastContentLength.Load(), lastBodyLen.Load(), lastChunked.Load())
	}
}

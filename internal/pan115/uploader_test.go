package pan115

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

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

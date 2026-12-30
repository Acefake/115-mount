package smbserver

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
	"github.com/Acefake/115-mount/internal/vfs"
)

func TestAESCMAC_RFC4493Vectors(t *testing.T) {
	key, _ := hex.DecodeString("2b7e151628aed2a6abf7158809cf4f3c")
	vectors := []struct {
		msgHex string
		macHex string
	}{
		{"", "bb1d6929e95937287fa37d129b756746"},
		{"6bc1bee22e409f96e93d7e117393172a", "070a16b46b4d4144f79bdd9dd04a287c"},
		{
			"6bc1bee22e409f96e93d7e117393172aae2d8a571e03ac9c9eb76fac45af8e5130c81c46a35ce411",
			"dfa66747de9ae63030ca32611497c827",
		},
	}
	for i, tc := range vectors {
		msg, _ := hex.DecodeString(tc.msgHex)
		got := hex.EncodeToString(aesCMAC(key, msg))
		if got != tc.macHex {
			t.Fatalf("vector #%d mismatch: got %s want %s", i, got, tc.macHex)
		}
	}
}

func TestMatchSMBPattern(t *testing.T) {
	cases := []struct {
		pat, name string
		want      bool
	}{
		{"*", "movie.mp4", true},
		{"*.*", "anything", true},
		{"*.mp4", "CLIP.MP4", true},
		{"*.mp4", "clip.mkv", false},
		{"a?c.txt", "abc.txt", true},
		{"a?c.txt", "abbc.txt", false},
	}
	for _, tc := range cases {
		if got := matchSMBPattern(tc.pat, tc.name); got != tc.want {
			t.Fatalf("matchSMBPattern(%q, %q) = %v, want %v", tc.pat, tc.name, got, tc.want)
		}
	}
}

type mockSMBProvider struct {
	dirs   map[string][]provider.Entry
	dlURL  string
}

func (m *mockSMBProvider) ListDir(_ context.Context, dirID string) ([]provider.Entry, error) {
	return append([]provider.Entry(nil), m.dirs[dirID]...), nil
}
func (m *mockSMBProvider) LookupEntry(_ context.Context, dirID, name string) (provider.Entry, bool, error) {
	for _, e := range m.dirs[dirID] {
		if e.Name == name {
			return e, true, nil
		}
	}
	return provider.Entry{}, false, nil
}
func (m *mockSMBProvider) DownloadURL(_ context.Context, _ string, _ bool) (provider.DownloadTarget, error) {
	return provider.DownloadTarget{URL: m.dlURL}, nil
}
func (m *mockSMBProvider) InvalidateURL(string) {}
func (m *mockSMBProvider) InvalidateDir(string) {}
func (m *mockSMBProvider) Space(context.Context) (provider.SpaceInfo, error) {
	return provider.SpaceInfo{Total: 100 << 30, Remain: 80 << 30}, nil
}
func (m *mockSMBProvider) Mkdir(context.Context, string, string) (string, error) { return "dir-new", nil }
func (m *mockSMBProvider) Rename(context.Context, string, string, string) error  { return nil }
func (m *mockSMBProvider) Move(context.Context, string, string, string) error    { return nil }
func (m *mockSMBProvider) Delete(context.Context, string, string) error          { return nil }
func (m *mockSMBProvider) ClearCache()                                           {}
func (m *mockSMBProvider) Stats() (int, int)                                     { return 1, 1 }
func (m *mockSMBProvider) DirHitStats() (uint64, uint64)                         { return 1, 0 }

func sendRecvSMB(t *testing.T, conn net.Conn, msg []byte) []byte {
	t.Helper()
	var hdr [4]byte
	n := len(msg)
	hdr[1] = byte(n >> 16)
	hdr[2] = byte(n >> 8)
	hdr[3] = byte(n)
	if _, err := conn.Write(hdr[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(msg); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		t.Fatal(err)
	}
	rlen := int(hdr[1])<<16 | int(hdr[2])<<8 | int(hdr[3])
	resp := make([]byte, rlen)
	if _, err := io.ReadFull(conn, resp); err != nil {
		t.Fatal(err)
	}
	return resp
}

func makeClientReq(cmd uint16, msgID uint64, sid uint64, tid uint32, body []byte) []byte {
	msg := make([]byte, smb2HeaderSize+len(body))
	copy(msg[0:4], smb2ProtocolID)
	binary.LittleEndian.PutUint16(msg[4:6], smb2HeaderSize)
	binary.LittleEndian.PutUint16(msg[6:8], 1)
	binary.LittleEndian.PutUint16(msg[12:14], cmd)
	binary.LittleEndian.PutUint16(msg[14:16], 10)
	binary.LittleEndian.PutUint64(msg[24:32], msgID)
	binary.LittleEndian.PutUint32(msg[36:40], tid)
	binary.LittleEndian.PutUint64(msg[40:48], sid)
	copy(msg[smb2HeaderSize:], body)
	return msg
}

func buildTestNTLMv2Type3(challenge [8]byte, user, pass string) ([]byte, []byte) {
	// NTLMv2 client blob (28 bytes min)
	blob := make([]byte, 32)
	blob[0] = 1
	blob[1] = 1
	copy(blob[16:24], []byte{1, 2, 3, 4, 5, 6, 7, 8})

	hash := ntHash(pass)
	respKeyNT := hmacMD5(hash, encodeUTF16LE(user))
	mac := hmac.New(md5.New, respKeyNT)
	_, _ = mac.Write(challenge[:])
	_, _ = mac.Write(blob)
	proof := mac.Sum(nil)
	sessionKey := hmacMD5(respKeyNT, proof)

	ntResp := append(proof, blob...)
	userUTF16 := encodeUTF16LE(user)

	const hdrLen = 64
	ntOff := uint32(hdrLen)
	userOff := ntOff + uint32(len(ntResp))
	msg := make([]byte, int(userOff)+len(userUTF16))
	copy(msg[0:8], ntlmSignature)
	binary.LittleEndian.PutUint32(msg[8:12], 3)
	// NtChallengeResponseFields at 20
	binary.LittleEndian.PutUint16(msg[20:22], uint16(len(ntResp)))
	binary.LittleEndian.PutUint16(msg[22:24], uint16(len(ntResp)))
	binary.LittleEndian.PutUint32(msg[24:28], ntOff)
	// UserNameFields at 36
	binary.LittleEndian.PutUint16(msg[36:38], uint16(len(userUTF16)))
	binary.LittleEndian.PutUint16(msg[38:40], uint16(len(userUTF16)))
	binary.LittleEndian.PutUint32(msg[40:44], userOff)
	// Flags at 60
	binary.LittleEndian.PutUint32(msg[60:64], ntlmFlagUnicode|ntlmFlagNTLM|ntlmFlagExtendedSessionSec|ntlmFlagSign)

	copy(msg[ntOff:], ntResp)
	copy(msg[userOff:], userUTF16)
	return msg, sessionKey
}

func TestSMB311_HandshakeListReadWrite(t *testing.T) {
	payload := bytes.Repeat([]byte("YM-DRIVE-SMB3-STREAM!"), 8192) // ~172 KB
	blobSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		if r.Header.Get("Range") != "" {
			_, _ = io.WriteString(io.Discard, "")
			var err error
			if _, err = parseRangeSimple(r.Header.Get("Range"), &start, &end); err == nil {
				if end >= int64(len(payload)) {
					end = int64(len(payload)) - 1
				}
				w.Header().Set("Content-Range", "bytes "+itoa64(start)+"-"+itoa64(end)+"/"+itoa64(int64(len(payload))))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[start : end+1])
				return
			}
		}
		_, _ = w.Write(payload)
	}))
	defer blobSrv.Close()

	mp := &mockSMBProvider{
		dlURL: blobSrv.URL,
		dirs: map[string][]provider.Entry{
			"0": {
				{ID: "f1", Name: "video.mp4", Size: int64(len(payload)), PickCode: "pc1", ModTime: time.Unix(1700000000, 0)},
			},
		},
	}
	chunks := vfs.NewChunkCache(mp, blobSrv.Client(), nil, 64<<10, 8<<20, 0)
	defer chunks.Close()
	fs := vfs.New(mp, "0", chunks, false)
	st := vfs.NewStagingStore(t.TempDir(), 10<<20)
	defer st.Close()
	fs.SetStaging(st)

	srv, port, err := ListenAndServeLoopback(fs, nil, Config{
		ShareName: "YM-DRIVE",
		Username:  "ymdrive",
		Password:  "secret123",
	})
	if err != nil {
		t.Fatalf("ListenAndServeLoopback failed: %v", err)
	}
	defer srv.Close()

	conn, err := net.DialTimeout("tcp", "127.0.0.1:"+itoa64(int64(port)), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. SMB 3.1.1 NEGOTIATE with SHA-512 Preauth Integrity Context
	negBody := make([]byte, 36+4+4+8+8)
	binary.LittleEndian.PutUint16(negBody[0:2], 36)
	binary.LittleEndian.PutUint16(negBody[2:4], 2) // DialectCount
	binary.LittleEndian.PutUint16(negBody[4:6], secModeSigningEnabled)
	negCtxOff := align8(smb2HeaderSize + 36 + 4)
	binary.LittleEndian.PutUint32(negBody[28:32], uint32(negCtxOff))
	binary.LittleEndian.PutUint16(negBody[32:34], 1)
	binary.LittleEndian.PutUint16(negBody[36:38], dialectSMB210)
	binary.LittleEndian.PutUint16(negBody[38:40], dialectSMB311)
	ctxPos := negCtxOff - smb2HeaderSize
	binary.LittleEndian.PutUint16(negBody[ctxPos:ctxPos+2], negCtxPreauthIntegrity)
	binary.LittleEndian.PutUint16(negBody[ctxPos+2:ctxPos+4], 8) // dataLen=8
	binary.LittleEndian.PutUint16(negBody[ctxPos+8:ctxPos+10], 1)
	binary.LittleEndian.PutUint16(negBody[ctxPos+10:ctxPos+12], 2)
	binary.LittleEndian.PutUint16(negBody[ctxPos+12:ctxPos+14], hashAlgSHA512)
	negReq := makeClientReq(cmdNegotiate, 1, 0, 0, negBody)

	var preauth [64]byte
	preauth = updatePreauthHash(preauth, negReq)
	negResp := sendRecvSMB(t, conn, negReq)
	if binary.LittleEndian.Uint32(negResp[8:12]) != statusSuccess {
		t.Fatalf("NEGOTIATE failed: 0x%x", binary.LittleEndian.Uint32(negResp[8:12]))
	}
	if binary.LittleEndian.Uint16(negResp[smb2HeaderSize+4:smb2HeaderSize+6]) != dialectSMB311 {
		t.Fatalf("expected SMB 3.1.1 dialect")
	}
	preauth = updatePreauthHash(preauth, negResp)

	// 2. SESSION_SETUP #1 (NTLM Type 1)
	type1 := make([]byte, 32)
	copy(type1[0:8], ntlmSignature)
	binary.LittleEndian.PutUint32(type1[8:12], 1)
	binary.LittleEndian.PutUint32(type1[12:16], ntlmFlagUnicode|ntlmFlagNTLM|ntlmFlagExtendedSessionSec|ntlmFlagSign)
	ss1Body := make([]byte, 24+len(type1))
	binary.LittleEndian.PutUint16(ss1Body[0:2], 25)
	binary.LittleEndian.PutUint16(ss1Body[12:14], smb2HeaderSize+24)
	binary.LittleEndian.PutUint16(ss1Body[14:16], uint16(len(type1)))
	copy(ss1Body[24:], type1)
	ss1Req := makeClientReq(cmdSessionSetup, 2, 0, 0, ss1Body)
	preauth = updatePreauthHash(preauth, ss1Req)

	ss1Resp := sendRecvSMB(t, conn, ss1Req)
	if binary.LittleEndian.Uint32(ss1Resp[8:12]) != statusMoreProcessingRequired {
		t.Fatalf("SESSION_SETUP #1 unexpected status: 0x%x", binary.LittleEndian.Uint32(ss1Resp[8:12]))
	}
	preauth = updatePreauthHash(preauth, ss1Resp)
	sid := binary.LittleEndian.Uint64(ss1Resp[40:48])
	secOff := int(binary.LittleEndian.Uint16(ss1Resp[smb2HeaderSize+4 : smb2HeaderSize+6]))
	secLen := int(binary.LittleEndian.Uint16(ss1Resp[smb2HeaderSize+6 : smb2HeaderSize+8]))
	type2 := ss1Resp[secOff : secOff+secLen]
	var challenge [8]byte
	copy(challenge[:], type2[24:32])

	// 3. SESSION_SETUP #2 (NTLM Type 3)
	type3, sessionKey := buildTestNTLMv2Type3(challenge, "YMDRIVE", "secret123")
	ss2Body := make([]byte, 24+len(type3))
	binary.LittleEndian.PutUint16(ss2Body[0:2], 25)
	binary.LittleEndian.PutUint16(ss2Body[12:14], smb2HeaderSize+24)
	binary.LittleEndian.PutUint16(ss2Body[14:16], uint16(len(type3)))
	copy(ss2Body[24:], type3)
	ss2Req := makeClientReq(cmdSessionSetup, 3, sid, 0, ss2Body)
	preauth = updatePreauthHash(preauth, ss2Req)
	signingKey := deriveSMB311SigningKey(sessionKey, preauth)

	ss2Resp := sendRecvSMB(t, conn, ss2Req)
	if binary.LittleEndian.Uint32(ss2Resp[8:12]) != statusSuccess {
		t.Fatalf("SESSION_SETUP #2 failed: 0x%x", binary.LittleEndian.Uint32(ss2Resp[8:12]))
	}
	if !verifySMB2Signature(dialectSMB311, signingKey, ss2Resp) {
		t.Fatalf("SMB 3.1.1 SESSION_SETUP response signature verification failed")
	}

	// 4. TREE_CONNECT \\127.0.0.1\YM-DRIVE
	shareUTF16 := encodeUTF16LE(`\\127.0.0.1\YM-DRIVE`)
	tcBody := make([]byte, 8+len(shareUTF16))
	binary.LittleEndian.PutUint16(tcBody[0:2], 9)
	binary.LittleEndian.PutUint16(tcBody[4:6], smb2HeaderSize+8)
	binary.LittleEndian.PutUint16(tcBody[6:8], uint16(len(shareUTF16)))
	copy(tcBody[8:], shareUTF16)
	tcReq := makeClientReq(cmdTreeConnect, 4, sid, 0, tcBody)
	signSMB2Message(dialectSMB311, signingKey, tcReq)
	tcResp := sendRecvSMB(t, conn, tcReq)
	if binary.LittleEndian.Uint32(tcResp[8:12]) != statusSuccess {
		t.Fatalf("TREE_CONNECT failed: 0x%x", binary.LittleEndian.Uint32(tcResp[8:12]))
	}
	tid := binary.LittleEndian.Uint32(tcResp[36:40])

	// 5. CREATE video.mp4 & READ random offset (70000, 1024 bytes)
	nameUTF16 := encodeUTF16LE("video.mp4")
	crBody := make([]byte, 56+len(nameUTF16))
	binary.LittleEndian.PutUint16(crBody[0:2], 57)
	binary.LittleEndian.PutUint32(crBody[24:28], 0x00120089) // GENERIC_READ
	binary.LittleEndian.PutUint32(crBody[36:40], fileOpen)
	binary.LittleEndian.PutUint16(crBody[44:46], smb2HeaderSize+56)
	binary.LittleEndian.PutUint16(crBody[46:48], uint16(len(nameUTF16)))
	copy(crBody[56:], nameUTF16)
	crReq := makeClientReq(cmdCreate, 5, sid, tid, crBody)
	signSMB2Message(dialectSMB311, signingKey, crReq)
	crResp := sendRecvSMB(t, conn, crReq)
	if binary.LittleEndian.Uint32(crResp[8:12]) != statusSuccess {
		t.Fatalf("CREATE video.mp4 failed: 0x%x", binary.LittleEndian.Uint32(crResp[8:12]))
	}
	fid := readFileID(crResp[smb2HeaderSize+64 : smb2HeaderSize+80])

	rdBody := make([]byte, 49)
	binary.LittleEndian.PutUint16(rdBody[0:2], 49)
	binary.LittleEndian.PutUint32(rdBody[4:8], 1024)
	binary.LittleEndian.PutUint64(rdBody[8:16], 70000)
	writeFileID(rdBody[16:32], fid)
	rdReq := makeClientReq(cmdRead, 6, sid, tid, rdBody)
	signSMB2Message(dialectSMB311, signingKey, rdReq)
	rdResp := sendRecvSMB(t, conn, rdReq)
	if binary.LittleEndian.Uint32(rdResp[8:12]) != statusSuccess {
		t.Fatalf("READ failed: 0x%x", binary.LittleEndian.Uint32(rdResp[8:12]))
	}
	if !verifySMB2Signature(dialectSMB311, signingKey, rdResp) {
		t.Fatalf("READ response signature verification failed")
	}
	dataOff := int(rdResp[smb2HeaderSize+2])
	dataLen := int(binary.LittleEndian.Uint32(rdResp[smb2HeaderSize+4 : smb2HeaderSize+8]))
	gotData := rdResp[dataOff : dataOff+dataLen]
	if !bytes.Equal(gotData, payload[70000:71024]) {
		t.Fatalf("SMB3 READ payload mismatch")
	}

	// 6. CREATE new.txt + WRITE + CLOSE -> 应写入 StagingStore 并转为 dirty
	newNameUTF16 := encodeUTF16LE("new.txt")
	cr2Body := make([]byte, 56+len(newNameUTF16))
	binary.LittleEndian.PutUint16(cr2Body[0:2], 57)
	binary.LittleEndian.PutUint32(cr2Body[24:28], 0x40000000) // GENERIC_WRITE
	binary.LittleEndian.PutUint32(cr2Body[36:40], fileCreate)
	binary.LittleEndian.PutUint16(cr2Body[44:46], smb2HeaderSize+56)
	binary.LittleEndian.PutUint16(cr2Body[46:48], uint16(len(newNameUTF16)))
	copy(cr2Body[56:], newNameUTF16)
	cr2Req := makeClientReq(cmdCreate, 7, sid, tid, cr2Body)
	signSMB2Message(dialectSMB311, signingKey, cr2Req)
	cr2Resp := sendRecvSMB(t, conn, cr2Req)
	if binary.LittleEndian.Uint32(cr2Resp[8:12]) != statusSuccess {
		t.Fatalf("CREATE new.txt failed: 0x%x", binary.LittleEndian.Uint32(cr2Resp[8:12]))
	}
	fid2 := readFileID(cr2Resp[smb2HeaderSize+64 : smb2HeaderSize+80])

	writePayload := []byte("hello-smb3-local-disk!")
	wrBody := make([]byte, 48+len(writePayload))
	binary.LittleEndian.PutUint16(wrBody[0:2], 49)
	binary.LittleEndian.PutUint16(wrBody[2:4], smb2HeaderSize+48)
	binary.LittleEndian.PutUint32(wrBody[4:8], uint32(len(writePayload)))
	writeFileID(wrBody[16:32], fid2)
	copy(wrBody[48:], writePayload)
	wrReq := makeClientReq(cmdWrite, 8, sid, tid, wrBody)
	signSMB2Message(dialectSMB311, signingKey, wrReq)
	wrResp := sendRecvSMB(t, conn, wrReq)
	if binary.LittleEndian.Uint32(wrResp[8:12]) != statusSuccess {
		t.Fatalf("WRITE failed: 0x%x", binary.LittleEndian.Uint32(wrResp[8:12]))
	}

	clBody := make([]byte, 24)
	binary.LittleEndian.PutUint16(clBody[0:2], 24)
	writeFileID(clBody[8:24], fid2)
	clReq := makeClientReq(cmdClose, 9, sid, tid, clBody)
	signSMB2Message(dialectSMB311, signingKey, clReq)
	clResp := sendRecvSMB(t, conn, clReq)
	if binary.LittleEndian.Uint32(clResp[8:12]) != statusSuccess {
		t.Fatalf("CLOSE failed: 0x%x", binary.LittleEndian.Uint32(clResp[8:12]))
	}

	se, ok := st.Lookup("0", "new.txt")
	if !ok || se.State != vfs.StagedDirty || se.Size != int64(len(writePayload)) {
		t.Fatalf("expected new.txt staged dirty size=%d, got ok=%v %+v", len(writePayload), ok, se)
	}

	// 7. 未签名请求在已认证强制签名会话上必须被拒绝（P0 #1 回归测试）
	unsignedCreate := makeClientReq(cmdCreate, 10, sid, tid, crBody)
	unsignedResp := sendRecvSMB(t, conn, unsignedCreate)
	if binary.LittleEndian.Uint32(unsignedResp[8:12]) != statusAccessDenied {
		t.Fatalf("expected unsigned CREATE to fail with STATUS_ACCESS_DENIED, got 0x%x", binary.LittleEndian.Uint32(unsignedResp[8:12]))
	}

	// 8. 对只读句柄发送 WRITE 必须被拒绝（P1 #8 回归测试）
	badWrBody := make([]byte, 48+4)
	binary.LittleEndian.PutUint16(badWrBody[0:2], 49)
	binary.LittleEndian.PutUint16(badWrBody[2:4], smb2HeaderSize+48)
	binary.LittleEndian.PutUint32(badWrBody[4:8], 4)
	writeFileID(badWrBody[16:32], fid)
	copy(badWrBody[48:], []byte("hack"))
	badWrReq := makeClientReq(cmdWrite, 11, sid, tid, badWrBody)
	signSMB2Message(dialectSMB311, signingKey, badWrReq)
	badWrResp := sendRecvSMB(t, conn, badWrReq)
	if binary.LittleEndian.Uint32(badWrResp[8:12]) != statusAccessDenied {
		t.Fatalf("expected WRITE on read-only handle to fail with STATUS_ACCESS_DENIED, got 0x%x", binary.LittleEndian.Uint32(badWrResp[8:12]))
	}

	// 9. Compound CLOSE + LOGOFF 两条响应都必须带有效签名（P1 #6 回归测试）
	cl1Body := make([]byte, 24)
	binary.LittleEndian.PutUint16(cl1Body[0:2], 24)
	writeFileID(cl1Body[8:24], fid)
	cl1Req := makeClientReq(cmdClose, 12, sid, tid, cl1Body)
	cl1Padded := make([]byte, align8(len(cl1Req)))
	copy(cl1Padded, cl1Req)
	binary.LittleEndian.PutUint32(cl1Padded[20:24], uint32(len(cl1Padded)))
	signSMB2Message(dialectSMB311, signingKey, cl1Padded)

	loBody := make([]byte, 4)
	binary.LittleEndian.PutUint16(loBody[0:2], 4)
	loReq := makeClientReq(cmdLogoff, 13, sid, tid, loBody)
	signSMB2Message(dialectSMB311, signingKey, loReq)

	compound := append(cl1Padded, loReq...)
	compResp := sendRecvSMB(t, conn, compound)
	nextOff := int(binary.LittleEndian.Uint32(compResp[20:24]))
	if nextOff <= smb2HeaderSize || nextOff >= len(compResp) {
		t.Fatalf("invalid compound CLOSE+LOGOFF response layout: nextOff=%d len=%d", nextOff, len(compResp))
	}
	part1 := compResp[:nextOff]
	part2 := compResp[nextOff:]
	if binary.LittleEndian.Uint32(part1[8:12]) != statusSuccess || !verifySMB2Signature(dialectSMB311, signingKey, part1) {
		t.Fatalf("compound CLOSE response missing valid signature or failed")
	}
	if binary.LittleEndian.Uint32(part2[8:12]) != statusSuccess || !verifySMB2Signature(dialectSMB311, signingKey, part2) {
		t.Fatalf("compound LOGOFF response missing valid signature or failed")
	}
}

func parseRangeSimple(hdr string, start, end *int64) (int, error) {
	if len(hdr) < 7 || hdr[:6] != "bytes=" {
		return 0, errors.New("bad")
	}
	var s, e int64
	dash := bytes.IndexByte([]byte(hdr[6:]), '-')
	if dash < 0 {
		return 0, errors.New("bad")
	}
	for _, c := range hdr[6 : 6+dash] {
		s = s*10 + int64(c-'0')
	}
	for _, c := range hdr[6+dash+1:] {
		e = e*10 + int64(c-'0')
	}
	*start, *end = s, e
	return 2, nil
}

func itoa64(v int64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

func TestSMB311_LiveWindowsNetUse(t *testing.T) {
	if runtime.GOOS != "windows" || os.Getenv("YM_LIVE_SMB_TEST") != "1" {
		t.Skip("set YM_LIVE_SMB_TEST=1 on Windows to run real kernel SMB3 mount verification")
	}
	const hugeSize int64 = 10 << 30 // 10 GiB 虚拟大文件
	blobSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		if !strings.HasPrefix(rng, "bytes=") {
			http.Error(w, "need range", http.StatusBadRequest)
			return
		}
		parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if end >= hugeSize {
			end = hugeSize - 1
		}
		n := end - start + 1
		buf := make([]byte, n)
		for i := int64(0); i < n; i++ {
			buf[i] = byte((start + i) % 251)
		}
		w.Header().Set("Content-Range", "bytes "+itoa64(start)+"-"+itoa64(end)+"/"+itoa64(hugeSize))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(buf)
	}))
	defer blobSrv.Close()

	mp := &mockSMBProvider{
		dlURL: blobSrv.URL,
		dirs: map[string][]provider.Entry{
			"0": {
				{ID: "f-huge", Name: "huge-10gb.mkv", Size: hugeSize, PickCode: "pc-huge", ModTime: time.Now()},
				{ID: "d-sub", Name: "movies", IsDir: true, ModTime: time.Now()},
			},
			"d-sub": {
				{ID: "f-small", Name: "sample.mp4", Size: 1 << 20, PickCode: "pc-small", ModTime: time.Now()},
			},
		},
	}
	chunks := vfs.NewChunkCache(mp, blobSrv.Client(), nil, 1<<20, 16<<20, 0)
	defer chunks.Close()
	fs := vfs.New(mp, "0", chunks, false)
	st := vfs.NewStagingStore(t.TempDir(), 64<<20)
	defer st.Close()
	fs.SetStaging(st)

	srv, port, err := ListenAndServeLoopback(fs, nil, Config{
		ShareName: "YM-DRIVE",
		Username:  "ymdrive",
		Password:  "probePass1234",
	})
	if err != nil {
		t.Fatalf("ListenAndServeLoopback failed: %v", err)
	}
	defer srv.Close()
	t.Logf("SMB3 listening on 127.0.0.1:%d", port)

	_ = exec.Command("net", "use", "Z:", "/delete", "/y").Run()
	out, err := exec.Command("net", "use", "Z:", `\\127.0.0.1\YM-DRIVE`, "probePass1234", "/USER:ymdrive", "/TCPPORT:"+itoa64(int64(port)), "/PERSISTENT:NO").CombinedOutput()
	t.Logf("net use output: %s", strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("net use failed: %v", err)
	}
	defer func() {
		_ = exec.Command("net", "use", "Z:", "/delete", "/y").Run()
	}()

	entries, err := os.ReadDir(`Z:\`)
	if err != nil {
		t.Fatalf("ReadDir Z:\\ failed: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 entries in Z:\\, got %d", len(entries))
	}

	// 10 GiB 文件在 9 GiB 偏移随机读取 4096 字节！
	f, err := os.Open(`Z:\huge-10gb.mkv`)
	if err != nil {
		t.Fatalf("Open 10GB file failed: %v", err)
	}
	const probeOff int64 = 9 << 30
	buf := make([]byte, 4096)
	n, err := f.ReadAt(buf, probeOff)
	_ = f.Close()
	if err != nil || n != 4096 {
		t.Fatalf("ReadAt 9GB offset failed: n=%d err=%v", n, err)
	}
	want := make([]byte, 4096)
	for i := range want {
		want[i] = byte((probeOff + int64(i)) % 251)
	}
	if !bytes.Equal(buf, want) {
		t.Fatalf("ReadAt 9GB offset payload mismatch")
	}

	// 写入、读回、重命名、删除全链路验证
	p1 := filepath.Join(`Z:\`, "hello-smb.txt")
	if err := os.WriteFile(p1, []byte("ym-drive-smb3-ok"), 0o644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	got, err := os.ReadFile(p1)
	if err != nil || string(got) != "ym-drive-smb3-ok" {
		t.Fatalf("ReadFile mismatch: got=%q err=%v", string(got), err)
	}
	p2 := filepath.Join(`Z:\`, "hello-renamed.txt")
	if err := os.Rename(p1, p2); err != nil {
		t.Fatalf("Rename failed: %v", err)
	}
	if err := os.Remove(p2); err != nil {
		t.Fatalf("Remove failed: %v", err)
	}
}

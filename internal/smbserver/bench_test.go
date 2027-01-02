package smbserver

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
	"github.com/Acefake/115-mount/internal/vfs"
)

func BenchmarkAESCMAC_64KB(b *testing.B) {
	key, _ := hex.DecodeString("2b7e151628aed2a6abf7158809cf4f3c")
	msg := make([]byte, 64<<10)
	b.SetBytes(int64(len(msg)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = aesCMAC(key, msg)
	}
}

func BenchmarkAESCMAC_1MB(b *testing.B) {
	key, _ := hex.DecodeString("2b7e151628aed2a6abf7158809cf4f3c")
	msg := make([]byte, 1<<20)
	b.SetBytes(int64(len(msg)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = aesCMAC(key, msg)
	}
}

func BenchmarkVerifySMB2Signature_1MB(b *testing.B) {
	key, _ := hex.DecodeString("2b7e151628aed2a6abf7158809cf4f3c")
	msg := make([]byte, smb2HeaderSize+(1<<20))
	signSMB2Message(dialectSMB311, key, msg)
	b.SetBytes(int64(len(msg)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !verifySMB2Signature(dialectSMB311, key, msg) {
			b.Fatal("signature verify failed")
		}
	}
}

func BenchmarkVerifySMB2Signature_1MB_CachedSigner(b *testing.B) {
	key, _ := hex.DecodeString("2b7e151628aed2a6abf7158809cf4f3c")
	signer := newSMBSigner(dialectSMB311, key)
	msg := make([]byte, smb2HeaderSize+(1<<20))
	signer.sign(msg)
	b.SetBytes(int64(len(msg)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !signer.verify(msg) {
			b.Fatal("signature verify failed")
		}
	}
}

func benchSMBLoopbackRead(b *testing.B, readSize int) {
	const fileSize = 8 << 20
	payload := bytes.Repeat([]byte("S"), fileSize)
	blobSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		if _, err := parseRangeSimple(r.Header.Get("Range"), &start, &end); err == nil {
			if end >= fileSize {
				end = fileSize - 1
			}
			w.Header().Set("Content-Range", "bytes "+itoa64(start)+"-"+itoa64(end)+"/"+itoa64(fileSize))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[start : end+1])
			return
		}
		_, _ = w.Write(payload)
	}))
	defer blobSrv.Close()

	mp := &mockSMBProvider{
		dlURL: blobSrv.URL,
		dirs: map[string][]provider.Entry{
			"0": {{ID: "f1", Name: "bench.bin", Size: fileSize, PickCode: "pc1", ModTime: time.Unix(1700000000, 0)}},
		},
	}
	chunks := vfs.NewChunkCache(mp, blobSrv.Client(), nil, 4<<20, 64<<20, 0)
	defer chunks.Close()
	fs := vfs.New(mp, "0", chunks, true)

	srv, port, err := ListenAndServeLoopback(fs, nil, Config{
		ShareName: "YM-DRIVE",
		Username:  "ymdrive",
		Password:  "secret123",
		ReadOnly:  true,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.Close()

	conn, err := net.DialTimeout("tcp", "127.0.0.1:"+itoa64(int64(port)), 3*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()

	sendRecv := func(msg []byte) []byte {
		var hdr [4]byte
		n := len(msg)
		hdr[1] = byte(n >> 16)
		hdr[2] = byte(n >> 8)
		hdr[3] = byte(n)
		if _, err := conn.Write(hdr[:]); err != nil {
			b.Fatal(err)
		}
		if _, err := conn.Write(msg); err != nil {
			b.Fatal(err)
		}
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			b.Fatal(err)
		}
		rlen := int(hdr[1])<<16 | int(hdr[2])<<8 | int(hdr[3])
		resp := make([]byte, rlen)
		if _, err := io.ReadFull(conn, resp); err != nil {
			b.Fatal(err)
		}
		return resp
	}

	// NEGOTIATE
	negBody := make([]byte, 36+4+4+8+8)
	binary.LittleEndian.PutUint16(negBody[0:2], 36)
	binary.LittleEndian.PutUint16(negBody[2:4], 2)
	binary.LittleEndian.PutUint16(negBody[4:6], secModeSigningEnabled)
	negCtxOff := align8(smb2HeaderSize + 36 + 4)
	binary.LittleEndian.PutUint32(negBody[28:32], uint32(negCtxOff))
	binary.LittleEndian.PutUint16(negBody[32:34], 1)
	binary.LittleEndian.PutUint16(negBody[36:38], dialectSMB210)
	binary.LittleEndian.PutUint16(negBody[38:40], dialectSMB311)
	ctxPos := negCtxOff - smb2HeaderSize
	binary.LittleEndian.PutUint16(negBody[ctxPos:ctxPos+2], negCtxPreauthIntegrity)
	binary.LittleEndian.PutUint16(negBody[ctxPos+2:ctxPos+4], 8)
	binary.LittleEndian.PutUint16(negBody[ctxPos+8:ctxPos+10], 1)
	binary.LittleEndian.PutUint16(negBody[ctxPos+10:ctxPos+12], 2)
	binary.LittleEndian.PutUint16(negBody[ctxPos+12:ctxPos+14], hashAlgSHA512)
	negReq := makeClientReq(cmdNegotiate, 1, 0, 0, negBody)
	var preauth [64]byte
	preauth = updatePreauthHash(preauth, negReq)
	negResp := sendRecv(negReq)
	preauth = updatePreauthHash(preauth, negResp)

	// SESSION_SETUP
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
	ss1Resp := sendRecv(ss1Req)
	preauth = updatePreauthHash(preauth, ss1Resp)
	sid := binary.LittleEndian.Uint64(ss1Resp[40:48])
	secOff := int(binary.LittleEndian.Uint16(ss1Resp[smb2HeaderSize+4 : smb2HeaderSize+6]))
	secLen := int(binary.LittleEndian.Uint16(ss1Resp[smb2HeaderSize+6 : smb2HeaderSize+8]))
	var challenge [8]byte
	copy(challenge[:], ss1Resp[secOff:secOff+secLen][24:32])

	type3, sessionKey := buildTestNTLMv2Type3(challenge, "YMDRIVE", "secret123")
	ss2Body := make([]byte, 24+len(type3))
	binary.LittleEndian.PutUint16(ss2Body[0:2], 25)
	binary.LittleEndian.PutUint16(ss2Body[12:14], smb2HeaderSize+24)
	binary.LittleEndian.PutUint16(ss2Body[14:16], uint16(len(type3)))
	copy(ss2Body[24:], type3)
	ss2Req := makeClientReq(cmdSessionSetup, 3, sid, 0, ss2Body)
	preauth = updatePreauthHash(preauth, ss2Req)
	signingKey := deriveSMB311SigningKey(sessionKey, preauth)
	_ = sendRecv(ss2Req)

	// TREE_CONNECT
	shareUTF16 := encodeUTF16LE(`\\127.0.0.1\YM-DRIVE`)
	tcBody := make([]byte, 8+len(shareUTF16))
	binary.LittleEndian.PutUint16(tcBody[0:2], 9)
	binary.LittleEndian.PutUint16(tcBody[4:6], smb2HeaderSize+8)
	binary.LittleEndian.PutUint16(tcBody[6:8], uint16(len(shareUTF16)))
	copy(tcBody[8:], shareUTF16)
	tcReq := makeClientReq(cmdTreeConnect, 4, sid, 0, tcBody)
	signSMB2Message(dialectSMB311, signingKey, tcReq)
	tcResp := sendRecv(tcReq)
	tid := binary.LittleEndian.Uint32(tcResp[36:40])

	// CREATE
	nameUTF16 := encodeUTF16LE("bench.bin")
	crBody := make([]byte, 56+len(nameUTF16))
	binary.LittleEndian.PutUint16(crBody[0:2], 57)
	binary.LittleEndian.PutUint32(crBody[24:28], 0x00120089)
	binary.LittleEndian.PutUint32(crBody[36:40], fileOpen)
	binary.LittleEndian.PutUint16(crBody[44:46], smb2HeaderSize+56)
	binary.LittleEndian.PutUint16(crBody[46:48], uint16(len(nameUTF16)))
	copy(crBody[56:], nameUTF16)
	crReq := makeClientReq(cmdCreate, 5, sid, tid, crBody)
	signSMB2Message(dialectSMB311, signingKey, crReq)
	crResp := sendRecv(crReq)
	fid := readFileID(crResp[smb2HeaderSize+64 : smb2HeaderSize+80])

	// 预热第一个 4MB 分片，让回环测试测量纯 SMB3 + ChunkCache 热路径吞吐
	rdBody := make([]byte, 49)
	binary.LittleEndian.PutUint16(rdBody[0:2], 49)
	binary.LittleEndian.PutUint32(rdBody[4:8], uint32(readSize))
	binary.LittleEndian.PutUint64(rdBody[8:16], 0)
	writeFileID(rdBody[16:32], fid)
	rdReq := makeClientReq(cmdRead, 6, sid, tid, rdBody)
	signSMB2Message(dialectSMB311, signingKey, rdReq)
	_ = sendRecv(rdReq)

	var hdr [4]byte
	respBuf := make([]byte, 128+readSize)
	b.SetBytes(int64(readSize))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		off := uint64((i * readSize) % (4 << 20))
		binary.LittleEndian.PutUint64(rdReq[smb2HeaderSize+8:smb2HeaderSize+16], off)
		binary.LittleEndian.PutUint64(rdReq[24:32], uint64(7+i))
		signSMB2Message(dialectSMB311, signingKey, rdReq)
		n := len(rdReq)
		hdr[1] = byte(n >> 16)
		hdr[2] = byte(n >> 8)
		hdr[3] = byte(n)
		if _, err := conn.Write(hdr[:]); err != nil {
			b.Fatal(err)
		}
		if _, err := conn.Write(rdReq); err != nil {
			b.Fatal(err)
		}
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			b.Fatal(err)
		}
		rlen := int(hdr[1])<<16 | int(hdr[2])<<8 | int(hdr[3])
		if _, err := io.ReadFull(conn, respBuf[:rlen]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSMB_ReadLoopback_64KB(b *testing.B) {
	benchSMBLoopbackRead(b, 64<<10)
}

func BenchmarkSMB_ReadLoopback_1MB(b *testing.B) {
	benchSMBLoopbackRead(b, 1<<20)
}

func BenchmarkSMB_QueryDirectory_10k(b *testing.B) {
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
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		total := 0
		for j := 0; j < dirSize; j++ {
			rec, ok := encodeDirEntry(fileIdBothDirectoryInfo, entries[j], true)
			if !ok {
				b.Fatal("unsupported")
			}
			total += len(rec)
		}
		if total == 0 {
			b.Fatal("empty")
		}
	}
}

func BenchmarkSMB_QueryDirectory_10k_Append(b *testing.B) {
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
	buf := make([]byte, 0, dirSize*144)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = buf[:0]
		for j := 0; j < dirSize; j++ {
			var ok bool
			buf, ok = appendDirEntry(buf, fileIdBothDirectoryInfo, entries[j], true)
			if !ok {
				b.Fatal("unsupported")
			}
		}
		if len(buf) == 0 {
			b.Fatal("empty")
		}
	}
}

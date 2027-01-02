package smbserver

import (
	"bytes"
	"encoding/hex"
	"testing"
)

func TestSMBSigner_CMACAndVerifyBoundaries(t *testing.T) {
	key, _ := hex.DecodeString("2b7e151628aed2a6abf7158809cf4f3c")
	s := newSMBSigner(dialectSMB311, key)
	lengths := []int{0, 1, 15, 16, 17, 48, 63, 64, 65, 4095, 4096, 4097, 65536, 1048576}
	for _, n := range lengths {
		msg := make([]byte, n)
		for i := range msg {
			msg[i] = byte((i*37 + 13) & 0xff)
		}
		if n >= smb2HeaderSize {
			tmp := append([]byte(nil), msg...)
			copy(tmp[48:64], zeroSig16[:])
			want := s.cmac(tmp, false)
			got := s.cmac(msg, true)
			if got != want {
				t.Fatalf("len=%d zeroSigField mismatch: want=%x got=%x", n, want, got)
			}
			copy(tmp, msg)
			s.sign(tmp)
			if !s.verify(tmp) {
				t.Fatalf("len=%d SMB3 sign/verify failed", n)
			}
			tmp[len(tmp)-1] ^= 0x01
			if s.verify(tmp) {
				t.Fatalf("len=%d SMB3 verify accepted tampered packet", n)
			}
		} else {
			tag := s.cmac(msg, false)
			if len(tag) != 16 {
				t.Fatalf("unexpected tag length")
			}
		}
	}

	// SMB 2.1 HMAC-SHA256 零拷贝校验
	s2 := newSMBSigner(dialectSMB210, key)
	msg2 := make([]byte, 256)
	for i := range msg2 {
		msg2[i] = byte(i)
	}
	s2.sign(msg2)
	if !s2.verify(msg2) {
		t.Fatalf("SMB2.1 sign/verify failed")
	}
	msg2[100] ^= 0x80
	if s2.verify(msg2) {
		t.Fatalf("SMB2.1 verify accepted tampered packet")
	}
}

func TestStableFileIndexPairEquivalence(t *testing.T) {
	if got, want := stableFileIndexPair("123456", "movie_001.mkv"), stableFileIndex("123456:movie_001.mkv"); got != want {
		t.Fatalf("stableFileIndexPair mismatch: got=%d want=%d", got, want)
	}
	if !bytes.Equal(appendUTF16LE(nil, "你好世界_4K.mkv"), encodeUTF16LE("你好世界_4K.mkv")) {
		t.Fatalf("UTF-16LE non-ASCII mismatch")
	}
	if !bytes.Equal(appendUTF16LE(nil, "movie_00123.mkv"), encodeUTF16LE("movie_00123.mkv")) {
		t.Fatalf("UTF-16LE ASCII mismatch")
	}
}

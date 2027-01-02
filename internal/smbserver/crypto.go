package smbserver

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"golang.org/x/crypto/md4"
)

const (
	ntlmFlagUnicode               uint32 = 0x00000001
	ntlmFlagRequestTarget         uint32 = 0x00000004
	ntlmFlagSign                  uint32 = 0x00000010
	ntlmFlagNTLM                  uint32 = 0x00000200
	ntlmFlagAlwaysSign            uint32 = 0x00008000
	ntlmFlagTargetTypeServer      uint32 = 0x00020000
	ntlmFlagExtendedSessionSec    uint32 = 0x00080000
	ntlmFlagTargetInfo            uint32 = 0x00800000
	ntlmFlagVersion               uint32 = 0x02000000
	ntlmFlag128                   uint32 = 0x20000000
	ntlmFlagKeyExch               uint32 = 0x40000000
	ntlmFlag56                    uint32 = 0x80000000
)

var (
	ntlmSignature = []byte("NTLMSSP\x00")
	// OID 1.3.6.1.5.5.2 (SPNEGO)
	oidSPNEGO = []byte{0x06, 0x06, 0x2b, 0x06, 0x01, 0x05, 0x05, 0x02}
	// OID 1.3.6.1.4.1.311.2.2.10 (NTLMSSP)
	oidNTLMSSP = []byte{0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x0a}
)

// appendUTF16LE 将 s 编码为 UTF-16LE 并直接追加至 dst（纯 ASCII 走零分配快路径）。
func appendUTF16LE(dst []byte, s string) []byte {
	isASCII := true
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			isASCII = false
			break
		}
	}
	if isASCII {
		start := len(dst)
		need := len(s) * 2
		if cap(dst)-start < need {
			grown := make([]byte, start, start+need)
			copy(grown, dst)
			dst = grown
		}
		dst = dst[:start+need]
		for i := 0; i < len(s); i++ {
			dst[start+i*2] = s[i]
			dst[start+i*2+1] = 0
		}
		return dst
	}
	for _, r := range s {
		if r < 0x10000 {
			dst = append(dst, byte(r), byte(r>>8))
		} else {
			r1, r2 := utf16.EncodeRune(r)
			dst = append(dst, byte(r1), byte(r1>>8), byte(r2), byte(r2>>8))
		}
	}
	return dst
}

func encodeUTF16LE(s string) []byte {
	return appendUTF16LE(make([]byte, 0, len(s)*2), s)
}

func decodeUTF16LE(b []byte) string {
	if len(b) < 2 {
		return ""
	}
	n := len(b) / 2
	u16 := make([]uint16, n)
	for i := 0; i < n; i++ {
		u16[i] = binary.LittleEndian.Uint16(b[i*2:])
	}
	// 去掉尾部 NUL（若存在）
	for len(u16) > 0 && u16[len(u16)-1] == 0 {
		u16 = u16[:len(u16)-1]
	}
	return string(utf16.Decode(u16))
}

// asn1Wrap 将 payload 包装为单个 DER TLV 元素。
func asn1Wrap(tag byte, payload []byte) []byte {
	var lenBytes []byte
	n := len(payload)
	switch {
	case n < 0x80:
		lenBytes = []byte{byte(n)}
	case n < 0x100:
		lenBytes = []byte{0x81, byte(n)}
	case n < 0x10000:
		lenBytes = []byte{0x82, byte(n >> 8), byte(n)}
	default:
		lenBytes = []byte{0x83, byte(n >> 16), byte(n >> 8), byte(n)}
	}
	out := make([]byte, 0, 1+len(lenBytes)+n)
	out = append(out, tag)
	out = append(out, lenBytes...)
	out = append(out, payload...)
	return out
}

// buildSPNEGONegotiateHint 构造 SMB2 NEGOTIATE 响应中的初始 SPNEGO NegTokenInit（声明支持 NTLMSSP）。
func buildSPNEGONegotiateHint() []byte {
	mechTypes := asn1Wrap(0xa0, asn1Wrap(0x30, oidNTLMSSP))
	negTokenInit := asn1Wrap(0xa0, asn1Wrap(0x30, mechTypes))
	inner := append(append([]byte(nil), oidSPNEGO...), negTokenInit...)
	return asn1Wrap(0x60, inner)
}

// buildSPNEGOChallenge 将 NTLM Type 2 挑战包装为 SPNEGO NegTokenResp (accept-incomplete)。
func buildSPNEGOChallenge(ntlmType2 []byte) []byte {
	negState := asn1Wrap(0xa0, []byte{0x0a, 0x01, 0x01}) // accept-incomplete (1)
	supportedMech := asn1Wrap(0xa1, oidNTLMSSP)
	respToken := asn1Wrap(0xa2, asn1Wrap(0x04, ntlmType2))
	seq := append(append(negState, supportedMech...), respToken...)
	return asn1Wrap(0xa1, asn1Wrap(0x30, seq))
}

// buildSPNEGOAcceptComplete 构造认证成功后的 SPNEGO NegTokenResp (accept-completed)。
func buildSPNEGOAcceptComplete() []byte {
	negState := asn1Wrap(0xa0, []byte{0x0a, 0x01, 0x00}) // accept-completed (0)
	return asn1Wrap(0xa1, asn1Wrap(0x30, negState))
}

// extractNTLMSSP 从原始或 SPNEGO 封装的安全缓冲区中提取 NTLMSSP 报文，并指示客户端是否使用了 SPNEGO 封装。
func extractNTLMSSP(secBuf []byte) (ntlm []byte, wrappedSPNEGO bool, ok bool) {
	if bytes.HasPrefix(secBuf, ntlmSignature) {
		return secBuf, false, true
	}
	idx := bytes.Index(secBuf, ntlmSignature)
	if idx < 0 {
		return nil, false, false
	}
	return secBuf[idx:], true, true
}

func appendAVPair(dst []byte, avID uint16, val []byte) []byte {
	var hdr [4]byte
	binary.LittleEndian.PutUint16(hdr[0:2], avID)
	binary.LittleEndian.PutUint16(hdr[2:4], uint16(len(val)))
	dst = append(dst, hdr[:]...)
	return append(dst, val...)
}

func buildNTLMChallenge(serverName string, clientReq []byte) (challenge [8]byte, msg []byte, err error) {
	if len(clientReq) < 16 || !bytes.HasPrefix(clientReq, ntlmSignature) {
		return challenge, nil, errors.New("无效的 NTLM NEGOTIATE 报文")
	}
	if binary.LittleEndian.Uint32(clientReq[8:12]) != 1 {
		return challenge, nil, errors.New("期望 NTLM Type 1 报文")
	}
	clientFlags := binary.LittleEndian.Uint32(clientReq[12:16])

	if _, err := rand.Read(challenge[:]); err != nil {
		return challenge, nil, err
	}

	flags := ntlmFlagUnicode |
		ntlmFlagRequestTarget |
		ntlmFlagNTLM |
		ntlmFlagTargetTypeServer |
		ntlmFlagAlwaysSign |
		ntlmFlagSign |
		ntlmFlagTargetInfo |
		ntlmFlagExtendedSessionSec |
		ntlmFlag128 |
		ntlmFlag56 |
		ntlmFlagVersion
	if clientFlags&ntlmFlagKeyExch != 0 {
		flags |= ntlmFlagKeyExch
	}

	targetName := encodeUTF16LE(serverName)
	var targetInfo []byte
	targetInfo = appendAVPair(targetInfo, 0x0002, targetName)                      // MsvAvNbDomainName
	targetInfo = appendAVPair(targetInfo, 0x0001, targetName)                      // MsvAvNbComputerName
	targetInfo = appendAVPair(targetInfo, 0x0004, encodeUTF16LE("ymdrive.local"))  // MsvAvDnsDomainName
	targetInfo = appendAVPair(targetInfo, 0x0003, encodeUTF16LE("ymdrive.local"))  // MsvAvDnsComputerName
	var ts [8]byte
	binary.LittleEndian.PutUint64(ts[:], timeToFiletime(time.Now()))
	targetInfo = appendAVPair(targetInfo, 0x0007, ts[:]) // MsvAvTimestamp
	targetInfo = appendAVPair(targetInfo, 0x0000, nil)   // MsvAvEOL

	const headerLen = 56
	targetNameOff := uint32(headerLen)
	targetInfoOff := targetNameOff + uint32(len(targetName))

	msg = make([]byte, headerLen+len(targetName)+len(targetInfo))
	copy(msg[0:8], ntlmSignature)
	binary.LittleEndian.PutUint32(msg[8:12], 2) // CHALLENGE_MESSAGE
	// TargetNameFields
	binary.LittleEndian.PutUint16(msg[12:14], uint16(len(targetName)))
	binary.LittleEndian.PutUint16(msg[14:16], uint16(len(targetName)))
	binary.LittleEndian.PutUint32(msg[16:20], targetNameOff)
	// NegotiateFlags
	binary.LittleEndian.PutUint32(msg[20:24], flags)
	// ServerChallenge
	copy(msg[24:32], challenge[:])
	// Reserved [32:40] = 0
	// TargetInfoFields
	binary.LittleEndian.PutUint16(msg[40:42], uint16(len(targetInfo)))
	binary.LittleEndian.PutUint16(msg[42:44], uint16(len(targetInfo)))
	binary.LittleEndian.PutUint32(msg[44:48], targetInfoOff)
	// Version (Windows 10.0.19041, NTLMSSP_REVISION_W2K3 = 15)
	msg[48] = 10
	msg[49] = 0
	binary.LittleEndian.PutUint16(msg[50:52], 19041)
	msg[55] = 15

	copy(msg[targetNameOff:], targetName)
	copy(msg[targetInfoOff:], targetInfo)
	return challenge, msg, nil
}

func readSecField(buf []byte, off int) ([]byte, error) {
	if off+8 > len(buf) {
		return nil, errors.New("NTLM 字段头越界")
	}
	fieldLen := int(binary.LittleEndian.Uint16(buf[off : off+2]))
	fieldOff := int(binary.LittleEndian.Uint32(buf[off+4 : off+8]))
	if fieldLen == 0 {
		return nil, nil
	}
	if fieldOff < 0 || fieldOff+fieldLen > len(buf) {
		return nil, errors.New("NTLM 字段数据越界")
	}
	return buf[fieldOff : fieldOff+fieldLen], nil
}

func rc4Crypt(key, src []byte) []byte {
	var s [256]byte
	for i := 0; i < 256; i++ {
		s[i] = byte(i)
	}
	var j byte
	for i := 0; i < 256; i++ {
		j += s[i] + key[i%len(key)]
		s[i], s[j] = s[j], s[i]
	}
	dst := make([]byte, len(src))
	var i byte
	j = 0
	for k := 0; k < len(src); k++ {
		i++
		j += s[i]
		s[i], s[j] = s[j], s[i]
		dst[k] = src[k] ^ s[s[i]+s[j]]
	}
	return dst
}

func ntHash(password string) []byte {
	h := md4.New()
	_, _ = h.Write(encodeUTF16LE(password))
	return h.Sum(nil)
}

func hmacMD5(key, data []byte) []byte {
	mac := hmac.New(md5.New, key)
	_, _ = mac.Write(data)
	return mac.Sum(nil)
}

// verifyNTLMAuthenticate 校验 NTLMv2 Type 3 报文并返回 16 字节 ExportedSessionKey。
func verifyNTLMAuthenticate(type3 []byte, challenge [8]byte, expectedUser, expectedPass string) ([]byte, error) {
	if len(type3) < 64 || !bytes.HasPrefix(type3, ntlmSignature) {
		return nil, errors.New("无效的 NTLM AUTHENTICATE 报文")
	}
	if binary.LittleEndian.Uint32(type3[8:12]) != 3 {
		return nil, errors.New("期望 NTLM Type 3 报文")
	}
	ntResp, err := readSecField(type3, 20)
	if err != nil {
		return nil, err
	}
	domainBytes, err := readSecField(type3, 28)
	if err != nil {
		return nil, err
	}
	userBytes, err := readSecField(type3, 36)
	if err != nil {
		return nil, err
	}
	encKey, err := readSecField(type3, 52)
	if err != nil {
		return nil, err
	}
	flags := binary.LittleEndian.Uint32(type3[60:64])

	var userName, domainName string
	if flags&ntlmFlagUnicode != 0 {
		userName = decodeUTF16LE(userBytes)
		domainName = decodeUTF16LE(domainBytes)
	} else {
		userName = string(userBytes)
		domainName = string(domainBytes)
	}

	if expectedUser != "" && !strings.EqualFold(userName, expectedUser) {
		return nil, errors.New("用户名不匹配")
	}
	// NTLMv2 NtChallengeResponse 至少 16 字节 NTProofStr + 28 字节 NTLMv2_CLIENT_CHALLENGE
	if len(ntResp) < 16+28 {
		return nil, errors.New("仅支持 NTLMv2 认证")
	}

	ntProofStr := ntResp[:16]
	clientBlob := ntResp[16:]

	hash := ntHash(expectedPass)
	// MS-NLMP §3.3.2: NTOWFv2(Passwd, User, UserDom) = HMAC_MD5(MD4(UTF16LE(Passwd)), UTF16LE(UPPER(User) + UserDom))
	// 兼容客户端可能发送本地主机名或空域名的场景。
	candidateDomains := []string{domainName}
	if domainName != "" {
		candidateDomains = append(candidateDomains, strings.ToUpper(domainName), "")
	}

	var sessionBaseKey []byte
	matched := false
	for _, dom := range candidateDomains {
		respKeyNT := hmacMD5(hash, encodeUTF16LE(strings.ToUpper(userName)+dom))
		mac := hmac.New(md5.New, respKeyNT)
		_, _ = mac.Write(challenge[:])
		_, _ = mac.Write(clientBlob)
		expectedProof := mac.Sum(nil)
		if subtle.ConstantTimeCompare(ntProofStr, expectedProof) == 1 {
			sessionBaseKey = hmacMD5(respKeyNT, ntProofStr)
			matched = true
			break
		}
	}
	if !matched {
		return nil, errors.New("NTLMv2 密码校验失败")
	}

	if flags&ntlmFlagKeyExch != 0 && len(encKey) == 16 {
		return rc4Crypt(sessionBaseKey, encKey), nil
	}
	return sessionBaseKey, nil
}

// updatePreauthHash 按 MS-SMB2 §3.1.4.2 更新 SHA-512 Preauth Integrity Hash。
func updatePreauthHash(cur [64]byte, msg []byte) [64]byte {
	h := sha512.New()
	_, _ = h.Write(cur[:])
	_, _ = h.Write(msg)
	var next [64]byte
	h.Sum(next[:0])
	return next
}

// deriveSMB311SigningKey 按 NIST SP800-108 Counter Mode (HMAC-SHA256) 派生 SMB 3.1.1 16 字节签名密钥。
func deriveSMB311SigningKey(sessionKey []byte, preauthHash [64]byte) []byte {
	// KDF(Ki, Label, Context, L=128): HMAC-SHA256(Ki, 0x00000001 || "SMBSigningKey\0" || 0x00 || preauthHash || 0x00000080)
	mac := hmac.New(sha256.New, sessionKey)
	var counter [4]byte
	binary.BigEndian.PutUint32(counter[:], 1)
	var bitLen [4]byte
	binary.BigEndian.PutUint32(bitLen[:], 128)
	_, _ = mac.Write(counter[:])
	_, _ = mac.Write([]byte("SMBSigningKey\x00"))
	_, _ = mac.Write([]byte{0x00})
	_, _ = mac.Write(preauthHash[:])
	_, _ = mac.Write(bitLen[:])
	return mac.Sum(nil)[:16]
}

// deriveSMB300SigningKey 按 NIST SP800-108 派生 SMB 3.0 / 3.0.2 签名密钥。
func deriveSMB300SigningKey(sessionKey []byte) []byte {
	mac := hmac.New(sha256.New, sessionKey)
	var counter [4]byte
	binary.BigEndian.PutUint32(counter[:], 1)
	var bitLen [4]byte
	binary.BigEndian.PutUint32(bitLen[:], 128)
	_, _ = mac.Write(counter[:])
	_, _ = mac.Write([]byte("SMB2AESCMAC\x00"))
	_, _ = mac.Write([]byte{0x00})
	_, _ = mac.Write([]byte("SmbSign\x00"))
	_, _ = mac.Write(bitLen[:])
	return mac.Sum(nil)[:16]
}

type cbcIVSetter interface {
	SetIV([]byte)
}

type cmacWorker struct {
	enc   cipher.BlockMode
	setIV cbcIVSetter
	iv    [16]byte
	last  [16]byte
	y     [16]byte
	tag   [16]byte
}

var cmacScratchPool = sync.Pool{
	New: func() any {
		return new([4096]byte)
	},
}

// smbSigner 缓存会话级 AES 扩展密钥、CMAC 子密钥 K1/K2 及可复用 CBC worker 池（多协程并发安全）。
type smbSigner struct {
	dialect  uint16
	key      []byte
	block    cipher.Block
	k1       [16]byte
	k2       [16]byte
	cmacPool sync.Pool
}

func genCMACSubkey(in [16]byte) [16]byte {
	var out [16]byte
	var carry byte
	for i := 15; i >= 0; i-- {
		out[i] = (in[i] << 1) | carry
		carry = in[i] >> 7
	}
	if in[0]&0x80 != 0 {
		out[15] ^= 0x87
	}
	return out
}

func newSMBSigner(dialect uint16, signingKey []byte) *smbSigner {
	if len(signingKey) == 0 {
		return nil
	}
	keyCopy := append([]byte(nil), signingKey...)
	s := &smbSigner{
		dialect: dialect,
		key:     keyCopy,
	}
	if dialect >= dialectSMB300 {
		if blk, err := aes.NewCipher(keyCopy); err == nil {
			var zero, L [16]byte
			blk.Encrypt(L[:], zero[:])
			s.block = blk
			s.k1 = genCMACSubkey(L)
			s.k2 = genCMACSubkey(s.k1)
			s.cmacPool = sync.Pool{
				New: func() any {
					enc := cipher.NewCBCEncrypter(blk, zeroSig16[:])
					setIV, _ := enc.(cbcIVSetter)
					return &cmacWorker{
						enc:   enc,
						setIV: setIV,
					}
				},
			}
		}
	}
	return s
}

var zeroSig16 [16]byte

func feedCMACBlocks(enc cipher.BlockMode, scratch []byte, iv *[16]byte, src []byte) {
	const bs = 16
	for len(src) > 0 {
		chunk := len(src)
		if chunk > len(scratch) {
			chunk = len(scratch)
		}
		enc.CryptBlocks(scratch[:chunk], src[:chunk])
		copy(iv[:], scratch[chunk-bs:chunk])
		src = src[chunk:]
	}
}

// cmac 复用池化 cmacWorker（CBC BlockMode）并通过全局 cmacScratchPool 分批调用硬件 AES-NI 汇编；
// zeroSigField=true 时原地将 [48:64] 视为全 0，彻底消除签名校验时的整包拷贝与热路径堆分配。
func (s *smbSigner) cmac(msg []byte, zeroSigField bool) [16]byte {
	const bs = 16
	if s.block == nil {
		return [bs]byte{}
	}
	n := (len(msg) + bs - 1) / bs
	complete := len(msg) > 0 && len(msg)%bs == 0
	if n == 0 {
		n = 1
		complete = false
	}

	w := s.cmacPool.Get().(*cmacWorker)
	w.iv = [bs]byte{}
	fullBytes := (n - 1) * bs
	if fullBytes > 0 {
		enc := w.enc
		if w.setIV != nil {
			w.setIV.SetIV(zeroSig16[:])
		} else {
			enc = cipher.NewCBCEncrypter(s.block, w.iv[:])
		}
		scratchPtr := cmacScratchPool.Get().(*[4096]byte)
		if zeroSigField && fullBytes >= 64 {
			feedCMACBlocks(enc, scratchPtr[:], &w.iv, msg[0:48])
			feedCMACBlocks(enc, scratchPtr[:], &w.iv, zeroSig16[:])
			if fullBytes > 64 {
				feedCMACBlocks(enc, scratchPtr[:], &w.iv, msg[64:fullBytes])
			}
		} else {
			feedCMACBlocks(enc, scratchPtr[:], &w.iv, msg[:fullBytes])
		}
		cmacScratchPool.Put(scratchPtr)
	}

	w.last = [bs]byte{}
	lastOff := fullBytes
	if complete {
		if !(zeroSigField && lastOff == 48) {
			copy(w.last[:], msg[lastOff:])
		}
		for i := 0; i < bs; i++ {
			w.last[i] ^= s.k1[i]
		}
	} else {
		rem := msg[lastOff:]
		copy(w.last[:], rem)
		if zeroSigField && lastOff < 64 && lastOff+len(rem) > 48 {
			for idx := 48; idx < 64 && idx-lastOff < len(rem); idx++ {
				if idx >= lastOff {
					w.last[idx-lastOff] = 0
				}
			}
		}
		w.last[len(rem)] = 0x80
		for i := 0; i < bs; i++ {
			w.last[i] ^= s.k2[i]
		}
	}
	x0 := binary.LittleEndian.Uint64(w.iv[0:8]) ^ binary.LittleEndian.Uint64(w.last[0:8])
	x1 := binary.LittleEndian.Uint64(w.iv[8:16]) ^ binary.LittleEndian.Uint64(w.last[8:16])
	binary.LittleEndian.PutUint64(w.y[0:8], x0)
	binary.LittleEndian.PutUint64(w.y[8:16], x1)
	s.block.Encrypt(w.tag[:], w.y[:])
	out := w.tag
	s.cmacPool.Put(w)
	return out
}

func (s *smbSigner) compute(msg []byte, zeroSigField bool) [16]byte {
	if s.dialect >= dialectSMB300 {
		return s.cmac(msg, zeroSigField)
	}
	mac := hmac.New(sha256.New, s.key)
	if zeroSigField && len(msg) >= smb2HeaderSize {
		_, _ = mac.Write(msg[0:48])
		_, _ = mac.Write(zeroSig16[:])
		_, _ = mac.Write(msg[64:])
	} else {
		_, _ = mac.Write(msg)
	}
	var out [16]byte
	var full [32]byte
	mac.Sum(full[:0])
	copy(out[:], full[:16])
	return out
}

func (s *smbSigner) sign(msg []byte) {
	if s == nil || len(msg) < smb2HeaderSize {
		return
	}
	flags := binary.LittleEndian.Uint32(msg[16:20])
	flags |= smb2FlagSigned
	binary.LittleEndian.PutUint32(msg[16:20], flags)
	copy(msg[48:64], zeroSig16[:])
	sig := s.compute(msg, false)
	copy(msg[48:64], sig[:])
}

func (s *smbSigner) verify(msg []byte) bool {
	if s == nil || len(msg) < smb2HeaderSize {
		return false
	}
	var orig [16]byte
	copy(orig[:], msg[48:64])
	expected := s.compute(msg, true)
	return subtle.ConstantTimeCompare(orig[:], expected[:]) == 1
}

// aesCMAC 计算 RFC 4493 AES-128-CMAC（16 字节标签），用于 SMB 3.x 报文签名。
func aesCMAC(key, msg []byte) []byte {
	s := newSMBSigner(dialectSMB311, key)
	if s == nil || s.block == nil {
		return make([]byte, 16)
	}
	tag := s.cmac(msg, false)
	return tag[:]
}

// signSMB2Message 对单条 SMB2/SMB3 报文（不含 4 字节 TCP 长度头）原地写入 Flags|SIGNED 与 16 字节签名。
func signSMB2Message(dialect uint16, signingKey []byte, msg []byte) {
	if len(msg) < smb2HeaderSize || len(signingKey) == 0 {
		return
	}
	newSMBSigner(dialect, signingKey).sign(msg)
}

func computeSMB2Signature(dialect uint16, signingKey []byte, msg []byte) []byte {
	s := newSMBSigner(dialect, signingKey)
	if s == nil {
		return make([]byte, 16)
	}
	sig := s.compute(msg, false)
	return sig[:]
}

// verifySMB2Signature 校验入站 SMB2/SMB3 报文的签名字段（零拷贝原地跳过 [48:64]）。
func verifySMB2Signature(dialect uint16, signingKey []byte, msg []byte) bool {
	if len(msg) < smb2HeaderSize || len(signingKey) == 0 {
		return false
	}
	return newSMBSigner(dialect, signingKey).verify(msg)
}

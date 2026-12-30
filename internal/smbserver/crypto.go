package smbserver

import (
	"bytes"
	"crypto/aes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"strings"
	"time"
	"unicode/utf16"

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

func encodeUTF16LE(s string) []byte {
	runes := utf16.Encode([]rune(s))
	out := make([]byte, len(runes)*2)
	for i, r := range runes {
		binary.LittleEndian.PutUint16(out[i*2:], r)
	}
	return out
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

// aesCMAC 计算 RFC 4493 AES-128-CMAC（16 字节标签），用于 SMB 3.x 报文签名。
func aesCMAC(key, msg []byte) []byte {
	block, err := aes.NewCipher(key)
	if err != nil {
		return make([]byte, 16)
	}
	const bs = 16
	var zero [bs]byte
	var L [bs]byte
	block.Encrypt(L[:], zero[:])

	genSubkey := func(in [bs]byte) [bs]byte {
		var out [bs]byte
		var carry byte
		for i := bs - 1; i >= 0; i-- {
			out[i] = (in[i] << 1) | carry
			carry = in[i] >> 7
		}
		if in[0]&0x80 != 0 {
			out[bs-1] ^= 0x87
		}
		return out
	}

	k1 := genSubkey(L)
	k2 := genSubkey(k1)

	n := (len(msg) + bs - 1) / bs
	complete := len(msg) > 0 && len(msg)%bs == 0
	if n == 0 {
		n = 1
		complete = false
	}

	var last [bs]byte
	if complete {
		copy(last[:], msg[(n-1)*bs:])
		for i := 0; i < bs; i++ {
			last[i] ^= k1[i]
		}
	} else {
		rem := msg[(n-1)*bs:]
		copy(last[:], rem)
		last[len(rem)] = 0x80
		for i := 0; i < bs; i++ {
			last[i] ^= k2[i]
		}
	}

	var x [bs]byte
	var y [bs]byte
	for i := 0; i < n-1; i++ {
		off := i * bs
		for j := 0; j < bs; j++ {
			y[j] = x[j] ^ msg[off+j]
		}
		block.Encrypt(x[:], y[:])
	}
	for j := 0; j < bs; j++ {
		y[j] = x[j] ^ last[j]
	}
	var tag [bs]byte
	block.Encrypt(tag[:], y[:])
	return tag[:]
}

// signSMB2Message 对单条 SMB2/SMB3 报文（不含 4 字节 TCP 长度头）原地写入 Flags|SIGNED 与 16 字节签名。
func signSMB2Message(dialect uint16, signingKey []byte, msg []byte) {
	if len(msg) < smb2HeaderSize || len(signingKey) == 0 {
		return
	}
	flags := binary.LittleEndian.Uint32(msg[16:20])
	flags |= smb2FlagSigned
	binary.LittleEndian.PutUint32(msg[16:20], flags)
	for i := 48; i < 64; i++ {
		msg[i] = 0
	}
	sig := computeSMB2Signature(dialect, signingKey, msg)
	copy(msg[48:64], sig)
}

func computeSMB2Signature(dialect uint16, signingKey []byte, msg []byte) []byte {
	if dialect >= dialectSMB300 {
		return aesCMAC(signingKey, msg)
	}
	mac := hmac.New(sha256.New, signingKey)
	_, _ = mac.Write(msg)
	return mac.Sum(nil)[:16]
}

// verifySMB2Signature 校验入站 SMB2/SMB3 报文的签名字段。
func verifySMB2Signature(dialect uint16, signingKey []byte, msg []byte) bool {
	if len(msg) < smb2HeaderSize || len(signingKey) == 0 {
		return false
	}
	var orig [16]byte
	copy(orig[:], msg[48:64])
	tmp := make([]byte, len(msg))
	copy(tmp, msg)
	for i := 48; i < 64; i++ {
		tmp[i] = 0
	}
	expected := computeSMB2Signature(dialect, signingKey, tmp)
	return subtle.ConstantTimeCompare(orig[:], expected) == 1
}

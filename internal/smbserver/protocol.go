package smbserver

import (
	"encoding/binary"
	"time"
)

const (
	smb2HeaderSize = 64

	// SMB2 Dialects
	dialectSMB202  uint16 = 0x0202
	dialectSMB210  uint16 = 0x0210
	dialectSMB2Any uint16 = 0x02FF
	dialectSMB300  uint16 = 0x0300
	dialectSMB302  uint16 = 0x0302
	dialectSMB311  uint16 = 0x0311

	// SMB2 Commands
	cmdNegotiate      uint16 = 0x0000
	cmdSessionSetup   uint16 = 0x0001
	cmdLogoff         uint16 = 0x0002
	cmdTreeConnect    uint16 = 0x0003
	cmdTreeDisconnect uint16 = 0x0004
	cmdCreate         uint16 = 0x0005
	cmdClose          uint16 = 0x0006
	cmdFlush          uint16 = 0x0007
	cmdRead           uint16 = 0x0008
	cmdWrite          uint16 = 0x0009
	cmdLock           uint16 = 0x000A
	cmdIoctl          uint16 = 0x000B
	cmdCancel         uint16 = 0x000C
	cmdEcho           uint16 = 0x000D
	cmdQueryDirectory uint16 = 0x000E
	cmdChangeNotify   uint16 = 0x000F
	cmdQueryInfo      uint16 = 0x0010
	cmdSetInfo        uint16 = 0x0011
	cmdOplockBreak    uint16 = 0x0012

	// SMB2 Header Flags
	smb2FlagServerToRedir uint32 = 0x00000001
	smb2FlagRelatedOps    uint32 = 0x00000004
	smb2FlagSigned        uint32 = 0x00000008

	// Negotiate SecurityMode & Capabilities
	secModeSigningEnabled  uint16 = 0x0001
	secModeSigningRequired uint16 = 0x0002
	capLargeMTU            uint32 = 0x00000004

	// Negotiate Context Types (SMB 3.1.1)
	negCtxPreauthIntegrity uint16 = 0x0001
	hashAlgSHA512          uint16 = 0x0001

	// NTSTATUS codes
	statusSuccess                uint32 = 0x00000000
	statusNoMoreFiles            uint32 = 0x80000006
	statusBufferOverflow         uint32 = 0x80000005
	statusMoreProcessingRequired uint32 = 0xC0000016
	statusNotImplemented         uint32 = 0xC0000002
	statusInvalidHandle          uint32 = 0xC0000008
	statusInvalidParameter       uint32 = 0xC000000D
	statusNoSuchFile             uint32 = 0xC000000F
	statusEndOfFile              uint32 = 0xC0000011
	statusAccessDenied           uint32 = 0xC0000022
	statusBufferTooSmall         uint32 = 0xC0000023
	statusObjectNameInvalid      uint32 = 0xC0000033
	statusObjectNameNotFound     uint32 = 0xC0000034
	statusObjectNameCollision    uint32 = 0xC0000035
	statusObjectPathNotFound     uint32 = 0xC000003A
	statusSharingViolation       uint32 = 0xC0000043
	statusLogonFailure           uint32 = 0xC000006D
	statusDiskFull               uint32 = 0xC000007F
	statusMediaWriteProtected    uint32 = 0xC00000A2
	statusFileIsADirectory       uint32 = 0xC00000BA
	statusNotSupported           uint32 = 0xC00000BB
	statusBadNetworkName         uint32 = 0xC00000CC
	statusDirectoryNotEmpty      uint32 = 0xC0000101
	statusNotADirectory          uint32 = 0xC0000103
	statusFsDriverRequired       uint32 = 0xC000019C
	statusUserSessionDeleted     uint32 = 0xC0000203
	statusNetworkNameDeleted     uint32 = 0xC00000C9

	// Create Dispositions
	fileSupersede   uint32 = 0
	fileOpen        uint32 = 1
	fileCreate      uint32 = 2
	fileOpenIf      uint32 = 3
	fileOverwrite   uint32 = 4
	fileOverwriteIf uint32 = 5

	// Create Actions
	fileActionSuperseded  uint32 = 0
	fileActionOpened      uint32 = 1
	fileActionCreated     uint32 = 2
	fileActionOverwritten uint32 = 3

	// Create Options
	optDirectoryFile    uint32 = 0x00000001
	optNonDirectoryFile uint32 = 0x00000040
	optDeleteOnClose    uint32 = 0x00001000

	// File Attributes
	fileAttrReadOnly  uint32 = 0x00000001
	fileAttrDirectory uint32 = 0x00000010
	fileAttrArchive   uint32 = 0x00000020
	fileAttrNormal    uint32 = 0x00000080

	// DesiredAccess write-intent mask
	accessWriteMask uint32 = 0x00000002 | 0x00000004 | 0x00000100 | 0x40000000 | 0x10000000

	// QueryInfo InfoTypes
	infoTypeFile       uint8 = 1
	infoTypeFilesystem uint8 = 2
	infoTypeSecurity   uint8 = 3

	// QueryDirectory Flags
	dirRestartScans      uint8 = 0x01
	dirReturnSingleEntry uint8 = 0x02
	dirIndexSpecified    uint8 = 0x04
	dirReopen            uint8 = 0x10

	// IOCTL codes
	fsctlDFSGetReferrals          uint32 = 0x00060194
	fsctlValidateNegotiateInfo    uint32 = 0x00140204
	fsctlQueryNetworkInterfaceInf uint32 = 0x001401FC

	// Protocol buffer limits
	maxTransactSize uint32 = 1 << 20 // 1 MiB
	maxReadSize     uint32 = 4 << 20 // 4 MiB
	maxWriteSize    uint32 = 4 << 20 // 4 MiB
)

var (
	smb1ProtocolID = []byte{0xFF, 'S', 'M', 'B'}
	smb2ProtocolID = []byte{0xFE, 'S', 'M', 'B'}
)

type smb2Header struct {
	CreditCharge  uint16
	Status        uint32
	Command       uint16
	CreditRequest uint16
	Flags         uint32
	NextCommand   uint32
	MessageID     uint64
	TreeID        uint32
	SessionID     uint64
}

func parseSMB2Header(b []byte) (smb2Header, bool) {
	if len(b) < smb2HeaderSize {
		return smb2Header{}, false
	}
	if b[0] != 0xFE || b[1] != 'S' || b[2] != 'M' || b[3] != 'B' {
		return smb2Header{}, false
	}
	return smb2Header{
		CreditCharge:  binary.LittleEndian.Uint16(b[6:8]),
		Status:        binary.LittleEndian.Uint32(b[8:12]),
		Command:       binary.LittleEndian.Uint16(b[12:14]),
		CreditRequest: binary.LittleEndian.Uint16(b[14:16]),
		Flags:         binary.LittleEndian.Uint32(b[16:20]),
		NextCommand:   binary.LittleEndian.Uint32(b[20:24]),
		MessageID:     binary.LittleEndian.Uint64(b[24:32]),
		TreeID:        binary.LittleEndian.Uint32(b[36:40]),
		SessionID:     binary.LittleEndian.Uint64(b[40:48]),
	}, true
}

func writeSMB2ResponseHeader(dst []byte, req smb2Header, status uint32, sessionID uint64, treeID uint32) {
	credits := req.CreditRequest
	if credits < req.CreditCharge {
		credits = req.CreditCharge
	}
	if credits < 1 {
		credits = 1
	}
	if req.Command != cmdNegotiate && credits < 32 {
		credits = 32
	}
	if credits > 512 {
		credits = 512
	}
	clear(dst[:smb2HeaderSize])
	copy(dst[0:4], smb2ProtocolID)
	binary.LittleEndian.PutUint16(dst[4:6], smb2HeaderSize)
	binary.LittleEndian.PutUint16(dst[6:8], req.CreditCharge)
	binary.LittleEndian.PutUint32(dst[8:12], status)
	binary.LittleEndian.PutUint16(dst[12:14], req.Command)
	binary.LittleEndian.PutUint16(dst[14:16], credits)
	binary.LittleEndian.PutUint32(dst[16:20], smb2FlagServerToRedir)
	binary.LittleEndian.PutUint64(dst[24:32], req.MessageID)
	binary.LittleEndian.PutUint32(dst[36:40], treeID)
	binary.LittleEndian.PutUint64(dst[40:48], sessionID)
}

func buildSMB2Response(req smb2Header, status uint32, sessionID uint64, treeID uint32, body []byte) []byte {
	msg := make([]byte, smb2HeaderSize+len(body))
	writeSMB2ResponseHeader(msg, req, status, sessionID, treeID)
	copy(msg[smb2HeaderSize:], body)
	return msg
}

func buildSMB2ErrorResponse(req smb2Header, status uint32, sessionID uint64, treeID uint32) []byte {
	// MS-SMB2 §2.2.2 ERROR Response: StructureSize=9, ErrorContextCount=0, Reserved=0, ByteCount=0, ErrorData=[1]byte{0}
	var body [9]byte
	binary.LittleEndian.PutUint16(body[0:2], 9)
	return buildSMB2Response(req, status, sessionID, treeID, body[:])
}

type fileID struct {
	Persistent uint64
	Volatile   uint64
}

func (f fileID) isCompoundPlaceholder() bool {
	return f.Persistent == ^uint64(0) && f.Volatile == ^uint64(0)
}

func readFileID(b []byte) fileID {
	return fileID{
		Persistent: binary.LittleEndian.Uint64(b[0:8]),
		Volatile:   binary.LittleEndian.Uint64(b[8:16]),
	}
}

func writeFileID(dst []byte, id fileID) {
	binary.LittleEndian.PutUint64(dst[0:8], id.Persistent)
	binary.LittleEndian.PutUint64(dst[8:16], id.Volatile)
}

const windowsEpochDiff100ns int64 = 116444736000000000

func timeToFiletime(t time.Time) uint64 {
	if t.IsZero() || t.Unix() <= 0 {
		t = time.Unix(1704067200, 0) // 2024-01-01 fallback 防止 Explorer 显示非法日期
	}
	v := t.UnixNano()/100 + windowsEpochDiff100ns
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func filetimeToTime(ft uint64) time.Time {
	if ft == 0 || ft == ^uint64(0) {
		return time.Time{}
	}
	ns100 := int64(ft) - windowsEpochDiff100ns
	if ns100 <= 0 {
		return time.Time{}
	}
	return time.Unix(ns100/10000000, (ns100%10000000)*100)
}

const (
	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
)

func stableFileIndex(id string) uint64 {
	h := fnvOffset64
	for i := 0; i < len(id); i++ {
		h ^= uint64(id[i])
		h *= fnvPrime64
	}
	if h == 0 {
		return 1
	}
	return h
}

// stableFileIndexPair 等价于 stableFileIndex(a + ":" + b)，零字符串拼接与堆分配。
func stableFileIndexPair(a, b string) uint64 {
	h := fnvOffset64
	for i := 0; i < len(a); i++ {
		h ^= uint64(a[i])
		h *= fnvPrime64
	}
	h ^= ':'
	h *= fnvPrime64
	for i := 0; i < len(b); i++ {
		h ^= uint64(b[i])
		h *= fnvPrime64
	}
	if h == 0 {
		return 1
	}
	return h
}

func allocationSize(eof int64) uint64 {
	if eof <= 0 {
		return 0
	}
	const cluster = int64(4096)
	return uint64(((eof + cluster - 1) / cluster) * cluster)
}

func align8(n int) int {
	return (n + 7) &^ 7
}

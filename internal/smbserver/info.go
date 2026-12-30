package smbserver

import (
	"encoding/binary"
	"strings"

	"github.com/Acefake/115-mount/internal/provider"
)

const (
	// FileInformationClass values (MS-FSCC)
	fileDirectoryInformation      uint8 = 1
	fileFullDirectoryInformation  uint8 = 2
	fileBothDirectoryInformation  uint8 = 3
	fileBasicInformation          uint8 = 4
	fileStandardInformation       uint8 = 5
	fileInternalInformation       uint8 = 6
	fileEaInformation             uint8 = 7
	fileAccessInformation         uint8 = 8
	fileNameInformation           uint8 = 9
	fileRenameInformation         uint8 = 10
	fileNamesInformation          uint8 = 12
	fileDispositionInformation    uint8 = 13
	filePositionInformation       uint8 = 14
	fileModeInformation           uint8 = 16
	fileAlignmentInformation      uint8 = 17
	fileAllInformation            uint8 = 18
	fileAllocationInformation     uint8 = 19
	fileEndOfFileInformation      uint8 = 20
	fileStreamInformation         uint8 = 22
	fileNetworkOpenInformation    uint8 = 34
	fileAttributeTagInformation   uint8 = 35
	fileIdBothDirectoryInfo       uint8 = 37
	fileIdFullDirectoryInfo       uint8 = 38
	fileNormalizedNameInformation uint8 = 48
	fileDispositionInfoEx         uint8 = 64

	// FsInformationClass values (MS-FSCC)
	fileFsVolumeInformation     uint8 = 1
	fileFsSizeInformation       uint8 = 3
	fileFsDeviceInformation     uint8 = 4
	fileFsAttributeInformation  uint8 = 5
	fileFsFullSizeInformation   uint8 = 7
	fileFsObjectIdInformation   uint8 = 8
	fileFsSectorSizeInformation uint8 = 11
)

func entryAttributes(e provider.Entry, readOnly bool) uint32 {
	if e.IsDir {
		return fileAttrDirectory
	}
	attr := fileAttrArchive
	if readOnly {
		attr |= fileAttrReadOnly
	}
	return attr
}

// matchSMBPattern 实现 Windows SMB 通配符匹配（不区分大小写，支持 *、?、*.* 与 DOS < > "）。
func matchSMBPattern(pattern, name string) bool {
	if pattern == "" || pattern == "*" || pattern == "*.*" {
		return true
	}
	p := []rune(strings.ToLower(pattern))
	s := []rune(strings.ToLower(name))
	return matchWildcardRunes(p, s)
}

func matchWildcardRunes(p, s []rune) bool {
	pi, si := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(p) && (p[pi] == '?' || p[pi] == '>' || p[pi] == s[si]) {
			pi++
			si++
		} else if pi < len(p) && (p[pi] == '*' || p[pi] == '<') {
			starIdx = pi
			matchIdx = si
			pi++
		} else if pi < len(p) && p[pi] == '"' && s[si] == '.' {
			pi++
			si++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(p) && (p[pi] == '*' || p[pi] == '<' || p[pi] == '"') {
		pi++
	}
	return pi == len(p)
}

// encodeDirEntry 按指定 MS-FSCC FileInformationClass 编码单条目录项（NextEntryOffset 留 0 由调用方回填）。
func encodeDirEntry(infoClass uint8, e provider.Entry, readOnly bool) ([]byte, bool) {
	nameUTF16 := encodeUTF16LE(e.Name)
	ft := timeToFiletime(e.ModTime)
	attrs := entryAttributes(e, readOnly)
	var eof, alloc uint64
	if !e.IsDir && e.Size > 0 {
		eof = uint64(e.Size)
		alloc = allocationSize(e.Size)
	}
	fileIdx := stableFileIndex(e.ID + ":" + e.Name)

	switch infoClass {
	case fileNamesInformation: // 12
		b := make([]byte, 12+len(nameUTF16))
		binary.LittleEndian.PutUint32(b[8:12], uint32(len(nameUTF16)))
		copy(b[12:], nameUTF16)
		return b, true

	case fileDirectoryInformation: // 1
		b := make([]byte, 64+len(nameUTF16))
		binary.LittleEndian.PutUint64(b[8:16], ft)
		binary.LittleEndian.PutUint64(b[16:24], ft)
		binary.LittleEndian.PutUint64(b[24:32], ft)
		binary.LittleEndian.PutUint64(b[32:40], ft)
		binary.LittleEndian.PutUint64(b[40:48], eof)
		binary.LittleEndian.PutUint64(b[48:56], alloc)
		binary.LittleEndian.PutUint32(b[56:60], attrs)
		binary.LittleEndian.PutUint32(b[60:64], uint32(len(nameUTF16)))
		copy(b[64:], nameUTF16)
		return b, true

	case fileFullDirectoryInformation: // 2
		b := make([]byte, 68+len(nameUTF16))
		binary.LittleEndian.PutUint64(b[8:16], ft)
		binary.LittleEndian.PutUint64(b[16:24], ft)
		binary.LittleEndian.PutUint64(b[24:32], ft)
		binary.LittleEndian.PutUint64(b[32:40], ft)
		binary.LittleEndian.PutUint64(b[40:48], eof)
		binary.LittleEndian.PutUint64(b[48:56], alloc)
		binary.LittleEndian.PutUint32(b[56:60], attrs)
		binary.LittleEndian.PutUint32(b[60:64], uint32(len(nameUTF16)))
		// EaSize [64:68] = 0
		copy(b[68:], nameUTF16)
		return b, true

	case fileBothDirectoryInformation: // 3
		b := make([]byte, 94+len(nameUTF16))
		binary.LittleEndian.PutUint64(b[8:16], ft)
		binary.LittleEndian.PutUint64(b[16:24], ft)
		binary.LittleEndian.PutUint64(b[24:32], ft)
		binary.LittleEndian.PutUint64(b[32:40], ft)
		binary.LittleEndian.PutUint64(b[40:48], eof)
		binary.LittleEndian.PutUint64(b[48:56], alloc)
		binary.LittleEndian.PutUint32(b[56:60], attrs)
		binary.LittleEndian.PutUint32(b[60:64], uint32(len(nameUTF16)))
		// EaSize [64:68] = 0, ShortNameLength [68]=0, Reserved [69]=0, ShortName [70:94]=0
		copy(b[94:], nameUTF16)
		return b, true

	case fileIdFullDirectoryInfo: // 38
		b := make([]byte, 80+len(nameUTF16))
		binary.LittleEndian.PutUint64(b[8:16], ft)
		binary.LittleEndian.PutUint64(b[16:24], ft)
		binary.LittleEndian.PutUint64(b[24:32], ft)
		binary.LittleEndian.PutUint64(b[32:40], ft)
		binary.LittleEndian.PutUint64(b[40:48], eof)
		binary.LittleEndian.PutUint64(b[48:56], alloc)
		binary.LittleEndian.PutUint32(b[56:60], attrs)
		binary.LittleEndian.PutUint32(b[60:64], uint32(len(nameUTF16)))
		// EaSize [64:68]=0, Reserved [68:72]=0
		binary.LittleEndian.PutUint64(b[72:80], fileIdx)
		copy(b[80:], nameUTF16)
		return b, true

	case fileIdBothDirectoryInfo: // 37
		b := make([]byte, 104+len(nameUTF16))
		binary.LittleEndian.PutUint64(b[8:16], ft)
		binary.LittleEndian.PutUint64(b[16:24], ft)
		binary.LittleEndian.PutUint64(b[24:32], ft)
		binary.LittleEndian.PutUint64(b[32:40], ft)
		binary.LittleEndian.PutUint64(b[40:48], eof)
		binary.LittleEndian.PutUint64(b[48:56], alloc)
		binary.LittleEndian.PutUint32(b[56:60], attrs)
		binary.LittleEndian.PutUint32(b[60:64], uint32(len(nameUTF16)))
		// EaSize [64:68]=0, ShortNameLength [68]=0, Reserved1 [69]=0, ShortName [70:94]=0, Reserved2 [94:96]=0
		binary.LittleEndian.PutUint64(b[96:104], fileIdx)
		copy(b[104:], nameUTF16)
		return b, true

	default:
		return nil, false
	}
}

func encodeFileBasicInfo(e provider.Entry, readOnly bool) []byte {
	b := make([]byte, 40)
	ft := timeToFiletime(e.ModTime)
	binary.LittleEndian.PutUint64(b[0:8], ft)
	binary.LittleEndian.PutUint64(b[8:16], ft)
	binary.LittleEndian.PutUint64(b[16:24], ft)
	binary.LittleEndian.PutUint64(b[24:32], ft)
	binary.LittleEndian.PutUint32(b[32:36], entryAttributes(e, readOnly))
	return b
}

func encodeFileStandardInfo(e provider.Entry, deletePending bool) []byte {
	b := make([]byte, 24)
	if !e.IsDir && e.Size > 0 {
		binary.LittleEndian.PutUint64(b[0:8], allocationSize(e.Size))
		binary.LittleEndian.PutUint64(b[8:16], uint64(e.Size))
	}
	binary.LittleEndian.PutUint32(b[16:20], 1) // NumberOfLinks
	if deletePending {
		b[20] = 1
	}
	if e.IsDir {
		b[21] = 1
	}
	return b
}

func encodeFileInfo(infoClass uint8, smbPath string, e provider.Entry, deletePending, readOnly bool) ([]byte, uint32) {
	fileIdx := stableFileIndex(e.ID + ":" + smbPath)
	switch infoClass {
	case fileBasicInformation: // 4
		return encodeFileBasicInfo(e, readOnly), statusSuccess
	case fileStandardInformation: // 5
		return encodeFileStandardInfo(e, deletePending), statusSuccess
	case fileInternalInformation: // 6
		b := make([]byte, 8)
		binary.LittleEndian.PutUint64(b[0:8], fileIdx)
		return b, statusSuccess
	case fileEaInformation: // 7
		return make([]byte, 4), statusSuccess
	case fileAccessInformation: // 8
		b := make([]byte, 4)
		if readOnly {
			binary.LittleEndian.PutUint32(b[0:4], 0x001200A9)
		} else {
			binary.LittleEndian.PutUint32(b[0:4], 0x001F01FF)
		}
		return b, statusSuccess
	case fileNameInformation, fileNormalizedNameInformation: // 9, 48
		winPath := strings.ReplaceAll(smbPath, "/", `\`)
		if winPath == "" {
			winPath = `\`
		}
		nameBytes := encodeUTF16LE(winPath)
		b := make([]byte, 4+len(nameBytes))
		binary.LittleEndian.PutUint32(b[0:4], uint32(len(nameBytes)))
		copy(b[4:], nameBytes)
		return b, statusSuccess
	case filePositionInformation: // 14
		return make([]byte, 8), statusSuccess
	case fileModeInformation: // 16
		return make([]byte, 4), statusSuccess
	case fileAlignmentInformation: // 17
		return make([]byte, 4), statusSuccess
	case fileAllInformation: // 18
		winPath := strings.ReplaceAll(smbPath, "/", `\`)
		if winPath == "" {
			winPath = `\`
		}
		nameBytes := encodeUTF16LE(winPath)
		// Basic(40) + Standard(24) + Internal(8) + Ea(4) + Access(4) + Position(8) + Mode(4) + Alignment(4) + NameLen(4) + Name
		b := make([]byte, 100+len(nameBytes))
		copy(b[0:40], encodeFileBasicInfo(e, readOnly))
		copy(b[40:64], encodeFileStandardInfo(e, deletePending))
		binary.LittleEndian.PutUint64(b[64:72], fileIdx)
		if readOnly {
			binary.LittleEndian.PutUint32(b[76:80], 0x001200A9)
		} else {
			binary.LittleEndian.PutUint32(b[76:80], 0x001F01FF)
		}
		binary.LittleEndian.PutUint32(b[96:100], uint32(len(nameBytes)))
		copy(b[100:], nameBytes)
		return b, statusSuccess
	case fileStreamInformation: // 22
		if e.IsDir {
			return nil, statusSuccess
		}
		streamName := encodeUTF16LE("::$DATA")
		b := make([]byte, 24+len(streamName))
		binary.LittleEndian.PutUint32(b[4:8], uint32(len(streamName)))
		if e.Size > 0 {
			binary.LittleEndian.PutUint64(b[8:16], uint64(e.Size))
			binary.LittleEndian.PutUint64(b[16:24], allocationSize(e.Size))
		}
		copy(b[24:], streamName)
		return b, statusSuccess
	case fileNetworkOpenInformation: // 34
		b := make([]byte, 56)
		ft := timeToFiletime(e.ModTime)
		binary.LittleEndian.PutUint64(b[0:8], ft)
		binary.LittleEndian.PutUint64(b[8:16], ft)
		binary.LittleEndian.PutUint64(b[16:24], ft)
		binary.LittleEndian.PutUint64(b[24:32], ft)
		if !e.IsDir && e.Size > 0 {
			binary.LittleEndian.PutUint64(b[32:40], allocationSize(e.Size))
			binary.LittleEndian.PutUint64(b[40:48], uint64(e.Size))
		}
		binary.LittleEndian.PutUint32(b[48:52], entryAttributes(e, readOnly))
		return b, statusSuccess
	case fileAttributeTagInformation: // 35
		b := make([]byte, 8)
		binary.LittleEndian.PutUint32(b[0:4], entryAttributes(e, readOnly))
		return b, statusSuccess
	default:
		return nil, statusNotSupported
	}
}

func encodeFilesystemInfo(infoClass uint8, shareName string, sp provider.SpaceInfo) ([]byte, uint32) {
	const (
		bytesPerSector    uint32 = 512
		sectorsPerCluster uint32 = 8 // 4 KiB
		clusterSize       int64  = 4096
	)
	totalUnits := uint64(sp.Total / clusterSize)
	availUnits := uint64(sp.Remain / clusterSize)
	if totalUnits == 0 {
		totalUnits = 1 << 30 // 4 TiB fallback
		availUnits = 1 << 29
	}

	switch infoClass {
	case fileFsVolumeInformation: // 1
		label := encodeUTF16LE(shareName)
		b := make([]byte, 18+len(label))
		binary.LittleEndian.PutUint64(b[0:8], 133500000000000000) // VolumeCreationTime
		binary.LittleEndian.PutUint32(b[8:12], 0x594D4452)        // VolumeSerialNumber ("YMDR")
		binary.LittleEndian.PutUint32(b[12:16], uint32(len(label)))
		// SupportsObjects = 0, Reserved = 0
		copy(b[18:], label)
		return b, statusSuccess

	case fileFsSizeInformation: // 3
		b := make([]byte, 24)
		binary.LittleEndian.PutUint64(b[0:8], totalUnits)
		binary.LittleEndian.PutUint64(b[8:16], availUnits)
		binary.LittleEndian.PutUint32(b[16:20], sectorsPerCluster)
		binary.LittleEndian.PutUint32(b[20:24], bytesPerSector)
		return b, statusSuccess

	case fileFsDeviceInformation: // 4
		b := make([]byte, 8)
		binary.LittleEndian.PutUint32(b[0:4], 0x00000007) // FILE_DEVICE_DISK
		binary.LittleEndian.PutUint32(b[4:8], 0x00000020) // FILE_DEVICE_IS_MOUNTED
		return b, statusSuccess

	case fileFsAttributeInformation: // 5
		fsName := encodeUTF16LE("NTFS")
		b := make([]byte, 12+len(fsName))
		// FILE_CASE_PRESERVED_NAMES (0x2) | FILE_UNICODE_ON_DISK (0x4)
		binary.LittleEndian.PutUint32(b[0:4], 0x00000006)
		binary.LittleEndian.PutUint32(b[4:8], 255)
		binary.LittleEndian.PutUint32(b[8:12], uint32(len(fsName)))
		copy(b[12:], fsName)
		return b, statusSuccess

	case fileFsFullSizeInformation: // 7
		b := make([]byte, 32)
		binary.LittleEndian.PutUint64(b[0:8], totalUnits)
		binary.LittleEndian.PutUint64(b[8:16], availUnits)
		binary.LittleEndian.PutUint64(b[16:24], availUnits)
		binary.LittleEndian.PutUint32(b[24:28], sectorsPerCluster)
		binary.LittleEndian.PutUint32(b[28:32], bytesPerSector)
		return b, statusSuccess

	case fileFsSectorSizeInformation: // 11
		b := make([]byte, 28)
		binary.LittleEndian.PutUint32(b[0:4], bytesPerSector)
		binary.LittleEndian.PutUint32(b[4:8], uint32(clusterSize))
		binary.LittleEndian.PutUint32(b[8:12], uint32(clusterSize))
		binary.LittleEndian.PutUint32(b[12:16], uint32(clusterSize))
		binary.LittleEndian.PutUint32(b[16:20], 0x00000003) // aligned flags
		return b, statusSuccess

	case fileFsObjectIdInformation: // 8
		return nil, statusNotSupported

	default:
		return nil, statusNotSupported
	}
}

// minimalSecurityDescriptor 返回允许 Everyone 完全访问的自相对 Windows 安全描述符，避免资源管理器属性页报错。
func minimalSecurityDescriptor() []byte {
	// Revision=1, Sbz1=0, Control=SE_SELF_RELATIVE|SE_DACL_PRESENT (0x8004)
	// OffsetOwner=20, OffsetGroup=32, OffsetSacl=0, OffsetDacl=44
	// Owner SID: S-1-1-0 (Everyone, 12 bytes)
	// Group SID: S-1-1-0 (Everyone, 12 bytes)
	// DACL: ACL header (8) + ACCESS_ALLOWED_ACE (20) = 28 bytes
	sd := make([]byte, 20+12+12+28)
	sd[0] = 1
	binary.LittleEndian.PutUint16(sd[2:4], 0x8004)
	binary.LittleEndian.PutUint32(sd[4:8], 20)
	binary.LittleEndian.PutUint32(sd[8:12], 32)
	binary.LittleEndian.PutUint32(sd[16:20], 44)
	everyoneSID := []byte{1, 1, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0}
	copy(sd[20:32], everyoneSID)
	copy(sd[32:44], everyoneSID)
	// ACL header at 44
	sd[44] = 2 // ACL_REVISION
	binary.LittleEndian.PutUint16(sd[46:48], 28)
	binary.LittleEndian.PutUint16(sd[48:50], 1) // AceCount
	// ACCESS_ALLOWED_ACE at 52
	sd[52] = 0 // ACCESS_ALLOWED_ACE_TYPE
	sd[53] = 0
	binary.LittleEndian.PutUint16(sd[54:56], 20)
	binary.LittleEndian.PutUint32(sd[56:60], 0x001F01FF) // FILE_ALL_ACCESS
	copy(sd[60:72], everyoneSID)
	return sd
}

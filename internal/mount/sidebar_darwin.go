//go:build darwin && cgo

package mount

/*
#cgo LDFLAGS: -framework CoreServices -framework CoreFoundation
#include <CoreServices/CoreServices.h>
#include <CoreFoundation/CoreFoundation.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"

// ymPinFinderFavorite 将挂载目录固定到 Finder 侧栏「个人收藏」。
// 返回值: 1=新增成功, 0=已存在(未重复添加), -1=失败。
static int ymPinFinderFavorite(const char *cPath, const char *cName) {
	if (!cPath || !cPath[0]) return -1;

	CFURLRef targetURL = CFURLCreateFromFileSystemRepresentation(
		kCFAllocatorDefault, (const UInt8 *)cPath, (CFIndex)strlen(cPath), true);
	if (!targetURL) return -1;

	CFStringRef displayName = NULL;
	if (cName && cName[0]) {
		displayName = CFStringCreateWithCString(kCFAllocatorDefault, cName, kCFStringEncodingUTF8);
	}

	LSSharedFileListRef list = LSSharedFileListCreate(
		kCFAllocatorDefault, kLSSharedFileListFavoriteItems, NULL);
	if (!list) {
		if (displayName) CFRelease(displayName);
		CFRelease(targetURL);
		return -1;
	}

	int status = -1;
	UInt32 seed = 0;
	CFArrayRef items = LSSharedFileListCopySnapshot(list, &seed);
	if (items) {
		CFIndex count = CFArrayGetCount(items);
		int exists = 0;
		char resolvedBuf[PATH_MAX];
		LSSharedFileListResolutionFlags flags =
			kLSSharedFileListNoUserInteraction | kLSSharedFileListDoNotMountVolumes;

		for (CFIndex i = 0; i < count; i++) {
			LSSharedFileListItemRef item = (LSSharedFileListItemRef)CFArrayGetValueAtIndex(items, i);
			CFURLRef itemURL = LSSharedFileListItemCopyResolvedURL(item, flags, NULL);
			if (itemURL) {
				if (CFURLGetFileSystemRepresentation(itemURL, true, (UInt8 *)resolvedBuf, sizeof(resolvedBuf))) {
					if (strcmp(resolvedBuf, cPath) == 0) {
						exists = 1;
					}
				}
				CFRelease(itemURL);
				if (exists) break;
			}
		}

		if (exists) {
			status = 0;
		} else {
			LSSharedFileListItemRef added = LSSharedFileListInsertItemURL(
				list, kLSSharedFileListItemLast, displayName, NULL, targetURL, NULL, NULL);
			if (added) {
				CFRelease(added);
				status = 1;
			}
		}
		CFRelease(items);
	}

	CFRelease(list);
	if (displayName) CFRelease(displayName);
	CFRelease(targetURL);
	return status;
}

// ymUnpinFinderFavorite 从 Finder 侧栏「个人收藏」移除对应路径条目。
static void ymUnpinFinderFavorite(const char *cPath) {
	if (!cPath || !cPath[0]) return;

	LSSharedFileListRef list = LSSharedFileListCreate(
		kCFAllocatorDefault, kLSSharedFileListFavoriteItems, NULL);
	if (!list) return;

	UInt32 seed = 0;
	CFArrayRef items = LSSharedFileListCopySnapshot(list, &seed);
	if (items) {
		CFIndex count = CFArrayGetCount(items);
		char resolvedBuf[PATH_MAX];
		LSSharedFileListResolutionFlags flags =
			kLSSharedFileListNoUserInteraction | kLSSharedFileListDoNotMountVolumes;

		for (CFIndex i = 0; i < count; i++) {
			LSSharedFileListItemRef item = (LSSharedFileListItemRef)CFArrayGetValueAtIndex(items, i);
			CFURLRef itemURL = LSSharedFileListItemCopyResolvedURL(item, flags, NULL);
			if (itemURL) {
				int match = 0;
				if (CFURLGetFileSystemRepresentation(itemURL, true, (UInt8 *)resolvedBuf, sizeof(resolvedBuf))) {
					match = (strcmp(resolvedBuf, cPath) == 0);
				}
				CFRelease(itemURL);
				if (match) {
					LSSharedFileListItemRemove(list, item);
				}
			}
		}
		CFRelease(items);
	}
	CFRelease(list);
}

#pragma clang diagnostic pop
*/
import "C"

import (
	"log"
	"path/filepath"
	"unsafe"
)

// pinFinderSidebarFavorite 在 macOS FUSE-T 挂载后将挂载目录直接固定到 Finder 侧栏「个人收藏」，
// 配合 -o nobrowse 消除「位置 -> fuse-t -> YM-DRIVE」多余层级；仅本次新建时返回规范化路径与 true。
func pinFinderSidebarFavorite(mountPoint, name string) (string, bool) {
	clean := filepath.Clean(mountPoint)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil && resolved != "" {
		clean = resolved
	}
	cPath := C.CString(clean)
	defer C.free(unsafe.Pointer(cPath))
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))

	rc := int(C.ymPinFinderFavorite(cPath, cName))
	if rc < 0 {
		log.Printf("[mount] 添加 Finder 侧栏个人收藏失败 (%s)", clean)
		return "", false
	}
	return clean, rc == 1
}

// unpinFinderSidebarFavorite 在卸载前清理本次自动添加的 Finder 侧栏「个人收藏」项。
func unpinFinderSidebarFavorite(pinnedPath string) {
	if pinnedPath == "" {
		return
	}
	cPath := C.CString(pinnedPath)
	defer C.free(unsafe.Pointer(cPath))
	C.ymUnpinFinderFavorite(cPath)
}

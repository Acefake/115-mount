//go:build !darwin || !cgo

package mount

func pinFinderSidebarFavorite(_, _ string) (string, bool) { return "", false }

func unpinFinderSidebarFavorite(_ string) {}

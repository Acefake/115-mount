//go:build !windows

package mount

func detectWinFspInstalled() bool {
	return false
}

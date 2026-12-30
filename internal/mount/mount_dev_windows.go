//go:build windows

package mount

func mountPointDev(_ string) (uint64, bool) {
	return 0, false
}

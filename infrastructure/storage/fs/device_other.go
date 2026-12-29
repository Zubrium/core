//go:build !linux && !darwin

package fs

import "errors"

// FilesystemDevice is unavailable on platforms without supported device IDs.
func FilesystemDevice(string) (uint64, error) {
	return 0, errors.New("filesystem device inspection is unsupported")
}

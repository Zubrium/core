//go:build linux || darwin

package fs

import (
	"errors"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// FilesystemDevice identifies the filesystem visible to this process.
// Different device numbers do not establish independent physical disks.
func FilesystemDevice(path string) (uint64, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == string(filepath.Separator) {
		return 0, errors.New("invalid filesystem directory")
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return 0, err
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return 0, err
	}
	return uint64(st.Dev), nil
}

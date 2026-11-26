package sys

import (
	"errors"
	"io/fs"
	"os"
)

// File system calls on paths (ipc). The errors are errno values.

// Mkdir is mkdir (2).
func Mkdir(path string, perm uint32) error {
	return pathErrno(os.Mkdir(path, fs.FileMode(perm)))
}

// Rmdir is rmdir (2).
func Rmdir(path string) error {
	return pathErrno(syscallRmdir(path))
}

// Unlink is unlink (2).
func Unlink(path string) error {
	return pathErrno(syscallUnlink(path))
}

// IsDir tells whether path names a directory.
func IsDir(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && fi.IsDir()
}

// pathErrno takes the errno out of the *PathError of the os package.
func pathErrno(err error) error {
	if err == nil {
		return nil
	}
	var pe *fs.PathError
	if errors.As(err, &pe) {
		err = pe.Err
	}
	return translateErrno(err)
}

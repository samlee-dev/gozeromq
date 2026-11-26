//go:build unix

package sys

import "golang.org/x/sys/unix"

func syscallRmdir(path string) error  { return unix.Rmdir(path) }
func syscallUnlink(path string) error { return unix.Unlink(path) }

// TranslateErrno returns the errno of err: on Unix it already is one.
func TranslateErrno(err error) error { return err }

func translateErrno(err error) error { return err }

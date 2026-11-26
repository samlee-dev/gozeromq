package base

import "github.com/samlee-dev/gozeromq/internal/sys"

// Fd is a file descriptor: an int on Unix, a SOCKET on Windows.
type Fd = sys.Fd

// RetiredFd is the value of an Fd that is not open.
const RetiredFd Fd = sys.RetiredFd

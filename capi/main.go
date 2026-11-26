// Command capi builds the Go implementation as a drop-in libzmq shared
// library:
//
//	go build -buildmode=c-shared -o libzmq.so ./capi
//
// It is the only place where cgo is used. Its purpose is to let the upstream
// libzmq test suite (tests/libzmq) run unmodified against the Go code in
// internal/zmq.
//
// The C ABI itself is defined in zmq.c: every function of zmq.h is a C
// function that calls the exported Go function gozmq_<name>, which calls
// zmq.Zmq<Name> (github.com/samlee-dev/gozeromq/internal/zmq) and hands the errno value back for the C function to
// store in errno. The Go files hold those exported functions:
//
//   - handles.go: the table of the objects given to C as opaque pointers
//     (contexts, sockets, pollers...) and other helpers;
//   - ctx.go, socket.go, msg.go, poll.go, utils.go: the functions of zmq.h.
package main

/*
#cgo CFLAGS: -I${SRCDIR}/../tests/libzmq/include -DZMQ_BUILD_DRAFT_API
#cgo windows CFLAGS: -DDLL_EXPORT
#include <stdlib.h>
*/
import "C"

func main() {}

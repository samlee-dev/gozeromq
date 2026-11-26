// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

// Package zmq4 is a ZeroMQ 4 library written entirely in Go, without cgo.
// Its API is the one of github.com/pebbe/zmq4, DRAFT API included, so that
// a program written for pebbe/zmq4 (or for its draft package) works after
// changing nothing but the import path:
//
//	import zmq "github.com/samlee-dev/gozeromq/zmq4"
//
// The messaging engine underneath is a Go port of libzmq 4.3.5; Version
// reports that version, and the libzmq manual pages describe the meaning
// of every socket type, option and transport.
//
// # Contexts
//
// A Context holds the I/O threads and the sockets created in it. The
// package keeps one default context, created when the package is
// initialised; the functions that have no Context receiver (NewSocket,
// Term, GetIoThreads, SetIoThreads, ...) act on it. Applications may use
// it freely. Libraries should create their own context with NewContext,
// so that terminating it does not disturb the rest of the program.
//
// # Sockets and goroutines
//
// A Socket must not be used by several goroutines at the same time; it may
// be handed from one goroutine to another. A Context may be shared by
// goroutines.
//
// # Interrupted calls
//
// SetRetryAfterEINTR and GetRetryAfterEINTR exist for compatibility with
// pebbe/zmq4 only. Calls in this package never fail with EINTR, and a
// signal does not interrupt a blocking call such as Recv or Poll. To make
// a blocked call return, use a time-out (SetRcvtimeo, SetSndtimeo), poll
// with a time-out, or terminate the socket's context from another
// goroutine: the blocked call then fails with ETERM.
//
// # Errors
//
// A failure reported by the ZeroMQ engine is returned as an Errno value.
// Conditions detected by this package are returned as the Error* variables
// and are compared with ==.
package zmq4

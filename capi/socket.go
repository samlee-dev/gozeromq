package main

/*
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

#include "shim.h"
*/
import "C"

import (
	"unsafe"

	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// socket returns the socket a void * of the C API stands for.
func socket(handle C.uintptr_t) *core.SocketBase {
	return handleGet[*core.SocketBase](handle)
}

//export gozmq_socket
func gozmq_socket(ctx C.uintptr_t, type_ C.int, cerr *C.int) C.uintptr_t {
	s, err := zmq.ZmqSocket(context(ctx), int(type_))
	setErrno(err, cerr)
	if s == nil {
		return 0
	}
	return handleNew(s)
}

//export gozmq_close
func gozmq_close(s C.uintptr_t, cerr *C.int) C.int {
	err := zmq.ZmqClose(socket(s))
	if err == nil {
		handleDelete(s)
	}
	return status(err, cerr)
}

//export gozmq_setsockopt
func gozmq_setsockopt(s C.uintptr_t, option C.int, optval unsafe.Pointer, optvallen C.size_t, cerr *C.int) C.int {
	return status(zmq.ZmqSetsockopt(socket(s), int(option), cbytes(optval, optvallen)), cerr)
}

//export gozmq_getsockopt
func gozmq_getsockopt(s C.uintptr_t, option C.int, optval unsafe.Pointer, optvallen *C.size_t, cerr *C.int) C.int {
	//  The Go function is given the length of the buffer; the length of the
	//  value is written back to the size_t of the caller.
	length := 0
	if optvallen != nil {
		length = int(*optvallen)
	}
	err := zmq.ZmqGetsockopt(socket(s), int(option), cbytes(optval, C.size_t(length)), &length)
	if optvallen != nil {
		*optvallen = C.size_t(length)
	}
	return status(err, cerr)
}

//export gozmq_socket_monitor_versioned
func gozmq_socket_monitor_versioned(s C.uintptr_t, addr *C.char, events C.uint64_t, eventVersion C.int, type_ C.int, cerr *C.int) C.int {
	return status(zmq.ZmqSocketMonitorVersioned(socket(s), gostring(addr), uint64(events), int(eventVersion), int(type_)), cerr)
}

//export gozmq_socket_monitor
func gozmq_socket_monitor(s C.uintptr_t, addr *C.char, events C.int, cerr *C.int) C.int {
	return status(zmq.ZmqSocketMonitor(socket(s), gostring(addr), int(events)), cerr)
}

//export gozmq_join
func gozmq_join(s C.uintptr_t, group *C.char, cerr *C.int) C.int {
	return status(zmq.ZmqJoin(socket(s), C.GoString(group)), cerr)
}

//export gozmq_leave
func gozmq_leave(s C.uintptr_t, group *C.char, cerr *C.int) C.int {
	return status(zmq.ZmqLeave(socket(s), C.GoString(group)), cerr)
}

//export gozmq_bind
func gozmq_bind(s C.uintptr_t, addr *C.char, cerr *C.int) C.int {
	return status(zmq.ZmqBind(socket(s), C.GoString(addr)), cerr)
}

//export gozmq_connect
func gozmq_connect(s C.uintptr_t, addr *C.char, cerr *C.int) C.int {
	return status(zmq.ZmqConnect(socket(s), C.GoString(addr)), cerr)
}

//export gozmq_connect_peer
func gozmq_connect_peer(s C.uintptr_t, addr *C.char, cerr *C.int) C.uint32_t {
	routingId, err := zmq.ZmqConnectPeer(socket(s), C.GoString(addr))
	setErrno(err, cerr)
	return C.uint32_t(routingId)
}

//export gozmq_unbind
func gozmq_unbind(s C.uintptr_t, addr *C.char, cerr *C.int) C.int {
	return status(zmq.ZmqUnbind(socket(s), C.GoString(addr)), cerr)
}

//export gozmq_disconnect
func gozmq_disconnect(s C.uintptr_t, addr *C.char, cerr *C.int) C.int {
	return status(zmq.ZmqDisconnect(socket(s), C.GoString(addr)), cerr)
}

//export gozmq_send
func gozmq_send(s C.uintptr_t, buf unsafe.Pointer, len_ C.size_t, flags C.int, cerr *C.int) C.int {
	//  The buffer is copied in the message.
	rc, err := zmq.ZmqSend(socket(s), cbytes(buf, len_), int(flags))
	return result(rc, err, cerr)
}

//export gozmq_send_const
func gozmq_send_const(s C.uintptr_t, buf unsafe.Pointer, len_ C.size_t, flags C.int, cerr *C.int) C.int {
	//  The buffer is constant: the message refers to it, without a copy.
	rc, err := zmq.ZmqSendConst(socket(s), cbytes(buf, len_), int(flags))
	return result(rc, err, cerr)
}

//export gozmq_recv
func gozmq_recv(s C.uintptr_t, buf unsafe.Pointer, len_ C.size_t, flags C.int, cerr *C.int) C.int {
	//  The message is copied in the buffer.
	rc, err := zmq.ZmqRecv(socket(s), cbytes(buf, len_), int(flags))
	return result(rc, err, cerr)
}

//export gozmq_sendiov
func gozmq_sendiov(s C.uintptr_t, a *C.struct_iovec, count C.size_t, flags C.int, cerr *C.int) C.int {
	//  Each buffer is copied in a message. A NULL or empty array is a nil
	//  slice: both are invalid for zmq_sendiov.
	var parts [][]byte
	if a != nil && count > 0 {
		iov := unsafe.Slice(a, int(count))
		parts = make([][]byte, len(iov))
		for i := range iov {
			parts[i] = cbytes(iov[i].iov_base, iov[i].iov_len)
		}
	}
	rc, err := zmq.ZmqSendiov(socket(s), parts, int(flags))
	return result(rc, err, cerr)
}

//export gozmq_recviov
func gozmq_recviov(s C.uintptr_t, a *C.struct_iovec, count *C.size_t, flags C.int, cerr *C.int) C.int {
	//  The Go function is given the length of the array and a slice of that
	//  length to store the parts in; NULL stays nil for both. The number of
	//  parts read is written back to the size_t of the caller.
	var goCount *int
	if count != nil {
		goCount = new(int)
		*goCount = int(*count)
	}
	var iov []C.struct_iovec
	var parts *[][]byte
	if a != nil {
		if goCount != nil && *goCount > 0 {
			iov = unsafe.Slice(a, *goCount)
		}
		parts = new([][]byte)
		*parts = make([][]byte, len(iov))
	}

	rc, err := zmq.ZmqRecviov(socket(s), parts, goCount, int(flags))

	//  The parts that were read are given to the application even when the
	//  call failed. Upstream allocates each iov_base with malloc and the
	//  application releases it with free: so does C.CBytes.
	for i := range iov {
		part := (*parts)[i]
		if part == nil {
			break
		}
		iov[i].iov_base = C.CBytes(part)
		iov[i].iov_len = C.size_t(len(part))
	}
	if count != nil {
		*count = C.size_t(*goCount)
	}
	return result(rc, err, cerr)
}

//export gozmq_socket_get_peer_state
func gozmq_socket_get_peer_state(s C.uintptr_t, routingId unsafe.Pointer, routingIdSize C.size_t, cerr *C.int) C.int {
	rc, err := zmq.ZmqSocketGetPeerState(socket(s), cbytes(routingId, routingIdSize))
	return result(rc, err, cerr)
}

//export gozmq_socket_monitor_pipes_stats
func gozmq_socket_monitor_pipes_stats(s C.uintptr_t, cerr *C.int) C.int {
	return status(zmq.ZmqSocketMonitorPipesStats(socket(s)), cerr)
}

//export gozmq_proxy
func gozmq_proxy(frontend C.uintptr_t, backend C.uintptr_t, capture C.uintptr_t, cerr *C.int) C.int {
	return status(zmq.ZmqProxy(socket(frontend), socket(backend), socket(capture)), cerr)
}

//export gozmq_proxy_steerable
func gozmq_proxy_steerable(frontend C.uintptr_t, backend C.uintptr_t, capture C.uintptr_t, control C.uintptr_t, cerr *C.int) C.int {
	return status(zmq.ZmqProxySteerable(socket(frontend), socket(backend), socket(capture), socket(control)), cerr)
}

//export gozmq_device
func gozmq_device(type_ C.int, frontend C.uintptr_t, backend C.uintptr_t, cerr *C.int) C.int {
	return status(zmq.ZmqDevice(int(type_), socket(frontend), socket(backend)), cerr)
}

package main

/*
#include "shim.h"
*/
import "C"

import (
	"runtime"
	"sync"
	"unsafe"

	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// A zmq_msg_t is 64 bytes of memory owned by the application, in which a
// core.Msg cannot live. The Go message is kept in a table instead, and the
// first 8 bytes of the zmq_msg_t hold its handle (nothing else is stored in
// the zmq_msg_t):
//
//   - 0 is an initialised, empty message. It has no entry in the table, so
//     that it needs no zmq_msg_close: that is what a message is after
//     zmq_msg_init, after it was sent, moved or closed.
//   - Another value is the handle of the msgEntry holding the message; it is
//     never used twice.
//   - A value that is not in the table is an invalid message: the library
//     is given a core.Msg that was not initialised.
var msgs = struct {
	sync.RWMutex
	last    uint64
	entries map[uint64]*msgEntry
}{entries: map[uint64]*msgEntry{}}

// msgEntry is the Go side of a zmq_msg_t.
type msgEntry struct {
	msg core.Msg

	//  Handle of the entry in the table, 0 as long as it is not in it.
	handle uint64

	//  True for the entry standing for an invalid message.
	invalid bool

	//  The data of the message that zmq_msg_data gave to the application.
	//  They are pinned until the message is released or replaced.
	pinner runtime.Pinner
	pinned unsafe.Pointer
}

// msgHandle returns the location of the handle of msg.
func msgHandle(msg *C.zmq_msg_t) *uint64 {
	return (*uint64)(unsafe.Pointer(msg))
}

// msgGet returns the entry of msg. For an empty message, this is a new entry
// holding an empty message, that is not in the table (see msgKeep). For an
// invalid message, this is a new entry holding an uninitialised core.Msg.
func msgGet(msg *C.zmq_msg_t) *msgEntry {
	handle := *msgHandle(msg)
	if handle == 0 {
		entry := &msgEntry{}
		zmq.ZmqMsgInit(&entry.msg)
		return entry
	}

	msgs.RLock()
	entry := msgs.entries[handle]
	msgs.RUnlock()
	if entry == nil {
		return &msgEntry{invalid: true}
	}
	return entry
}

// msgKeep puts entry, that holds the content of msg, in the table if it is
// not there yet.
func msgKeep(msg *C.zmq_msg_t, entry *msgEntry) {
	if entry.handle != 0 || entry.invalid {
		return
	}

	msgs.Lock()
	msgs.last++
	entry.handle = msgs.last
	msgs.entries[entry.handle] = entry
	msgs.Unlock()

	*msgHandle(msg) = entry.handle
}

// msgRelease removes entry from the table: msg is an empty message again.
func msgRelease(msg *C.zmq_msg_t, entry *msgEntry) {
	if entry.invalid {
		return
	}

	entry.unpin()
	if entry.handle != 0 {
		msgs.Lock()
		delete(msgs.entries, entry.handle)
		msgs.Unlock()
		entry.handle = 0
	}

	*msgHandle(msg) = 0
}

// pin keeps the message data at their address, as long as the application
// may use the pointer zmq_msg_data returned.
func (entry *msgEntry) pin(data unsafe.Pointer) {
	if entry.pinned == data {
		return
	}
	entry.unpin()
	//  Does nothing when the data are not in Go memory (zmq_msg_init_data).
	entry.pinner.Pin(data)
	entry.pinned = data
}

// unpin is called when the message of the entry is released or replaced.
func (entry *msgEntry) unpin() {
	if entry.pinned != nil {
		entry.pinner.Unpin()
		entry.pinned = nil
	}
}

//export gozmq_msg_init
func gozmq_msg_init(msg *C.zmq_msg_t) C.int {
	var empty core.Msg
	rc := zmq.ZmqMsgInit(&empty)

	//  An empty message is a zeroed zmq_msg_t.
	clear(unsafe.Slice((*byte)(unsafe.Pointer(msg)), unsafe.Sizeof(*msg)))
	return C.int(rc)
}

//export gozmq_msg_init_size
func gozmq_msg_init_size(msg *C.zmq_msg_t, size C.size_t, cerr *C.int) C.int {
	entry := &msgEntry{}
	err := zmq.ZmqMsgInitSize(&entry.msg, int(size))
	if err == nil {
		msgKeep(msg, entry)
	}
	return status(err, cerr)
}

//export gozmq_msg_init_buffer
func gozmq_msg_init_buffer(msg *C.zmq_msg_t, buf unsafe.Pointer, size C.size_t, cerr *C.int) C.int {
	entry := &msgEntry{}
	err := zmq.ZmqMsgInitBuffer(&entry.msg, cbytes(buf, size))
	if err == nil {
		msgKeep(msg, entry)
	}
	return status(err, cerr)
}

//export gozmq_msg_init_data
func gozmq_msg_init_data(msg *C.zmq_msg_t, data unsafe.Pointer, size C.size_t, ffn C.uintptr_t, hint C.uintptr_t, cerr *C.int) C.int {
	//  The message refers to the C buffer, without a copy. The buffer is
	//  released by the C function ffn, called with the pointers the
	//  application gave.
	var free core.MsgFreeFn
	if ffn != 0 {
		address := C.uintptr_t(uintptr(data))
		free = func(buffer []byte, hintArg any) {
			C.gozmq_call_free_fn(ffn, address, C.uintptr_t(hintArg.(uintptr)))
		}
	}

	entry := &msgEntry{}
	err := zmq.ZmqMsgInitData(&entry.msg, cbytes(data, size), free, uintptr(hint))
	if err == nil {
		msgKeep(msg, entry)
	}
	return status(err, cerr)
}

//export gozmq_msg_send
func gozmq_msg_send(msg *C.zmq_msg_t, s C.uintptr_t, flags C.int, cerr *C.int) C.int {
	entry := msgGet(msg)
	rc, err := zmq.ZmqMsgSend(&entry.msg, socket(s), int(flags))
	if err == nil {
		//  The message was sent: it is empty now.
		msgRelease(msg, entry)
	}
	return result(rc, err, cerr)
}

//export gozmq_sendmsg
func gozmq_sendmsg(s C.uintptr_t, msg *C.zmq_msg_t, flags C.int, cerr *C.int) C.int {
	entry := msgGet(msg)
	rc, err := zmq.ZmqSendmsg(socket(s), &entry.msg, int(flags))
	if err == nil {
		//  The message was sent: it is empty now.
		msgRelease(msg, entry)
	}
	return result(rc, err, cerr)
}

//export gozmq_msg_recv
func gozmq_msg_recv(msg *C.zmq_msg_t, s C.uintptr_t, flags C.int, cerr *C.int) C.int {
	entry := msgGet(msg)
	rc, err := zmq.ZmqMsgRecv(&entry.msg, socket(s), int(flags))
	//  The former content of the message is gone.
	entry.unpin()
	if err == nil {
		msgKeep(msg, entry)
	}
	return result(rc, err, cerr)
}

//export gozmq_recvmsg
func gozmq_recvmsg(s C.uintptr_t, msg *C.zmq_msg_t, flags C.int, cerr *C.int) C.int {
	entry := msgGet(msg)
	rc, err := zmq.ZmqRecvmsg(socket(s), &entry.msg, int(flags))
	//  The former content of the message is gone.
	entry.unpin()
	if err == nil {
		msgKeep(msg, entry)
	}
	return result(rc, err, cerr)
}

//export gozmq_msg_close
func gozmq_msg_close(msg *C.zmq_msg_t, cerr *C.int) C.int {
	entry := msgGet(msg)
	err := zmq.ZmqMsgClose(&entry.msg)
	if err == nil {
		msgRelease(msg, entry)
	}
	return status(err, cerr)
}

//export gozmq_msg_move
func gozmq_msg_move(dest *C.zmq_msg_t, src *C.zmq_msg_t, cerr *C.int) C.int {
	destEntry := msgGet(dest)
	srcEntry := destEntry
	if src != dest {
		srcEntry = msgGet(src)
	}

	err := zmq.ZmqMsgMove(&destEntry.msg, &srcEntry.msg)
	if err == nil {
		//  The source is empty now, and the destination holds what the
		//  source held: nothing when the source was an empty message.
		empty := srcEntry.handle == 0 || src == dest
		msgRelease(src, srcEntry)
		destEntry.unpin()
		if empty {
			msgRelease(dest, destEntry)
		} else {
			msgKeep(dest, destEntry)
		}
	}
	return status(err, cerr)
}

//export gozmq_msg_copy
func gozmq_msg_copy(dest *C.zmq_msg_t, src *C.zmq_msg_t, cerr *C.int) C.int {
	destEntry := msgGet(dest)
	srcEntry := destEntry
	if src != dest {
		srcEntry = msgGet(src)
	}

	err := zmq.ZmqMsgCopy(&destEntry.msg, &srcEntry.msg)
	if err == nil && src != dest {
		//  The destination holds what the source holds: nothing when the
		//  source is an empty message.
		destEntry.unpin()
		if srcEntry.handle == 0 {
			msgRelease(dest, destEntry)
		} else {
			msgKeep(dest, destEntry)
		}
	}
	return status(err, cerr)
}

// gozmq_msg_data returns the address of the message data as a number, not as
// a pointer. The data of a small message are in the core.Msg itself, next
// to pointers to Go memory: what is given to C is the (pinned) byte array
// only, which is allowed, but the check done by cgo on a returned pointer
// cannot tell and would reject it.
//
//export gozmq_msg_data
func gozmq_msg_data(msg *C.zmq_msg_t) C.uintptr_t {
	//  The data pointer of an empty message is not NULL: it points in the
	//  zmq_msg_t.
	if *msgHandle(msg) == 0 {
		return C.uintptr_t(uintptr(unsafe.Pointer(msg)))
	}

	entry := msgGet(msg)
	data := zmq.ZmqMsgData(&entry.msg)
	if len(data) == 0 {
		return C.uintptr_t(uintptr(unsafe.Pointer(msg)))
	}

	//  The pointer has to stay valid until the message is closed, sent,
	//  moved or replaced.
	address := unsafe.Pointer(unsafe.SliceData(data))
	entry.pin(address)
	return C.uintptr_t(uintptr(address))
}

//export gozmq_msg_size
func gozmq_msg_size(msg *C.zmq_msg_t) C.size_t {
	entry := msgGet(msg)
	return C.size_t(zmq.ZmqMsgSize(&entry.msg))
}

//export gozmq_msg_more
func gozmq_msg_more(msg *C.zmq_msg_t) C.int {
	entry := msgGet(msg)
	return C.int(zmq.ZmqMsgMore(&entry.msg))
}

//export gozmq_msg_get
func gozmq_msg_get(msg *C.zmq_msg_t, property C.int, cerr *C.int) C.int {
	entry := msgGet(msg)
	rc, err := zmq.ZmqMsgGet(&entry.msg, int(property))
	return result(rc, err, cerr)
}

//export gozmq_msg_set
func gozmq_msg_set(msg *C.zmq_msg_t, property C.int, optval C.int, cerr *C.int) C.int {
	entry := msgGet(msg)
	err := zmq.ZmqMsgSet(&entry.msg, int(property), int(optval))
	if err == nil {
		msgKeep(msg, entry)
	}
	return status(err, cerr)
}

//export gozmq_msg_set_routing_id
func gozmq_msg_set_routing_id(msg *C.zmq_msg_t, routingId C.uint32_t, cerr *C.int) C.int {
	entry := msgGet(msg)
	err := zmq.ZmqMsgSetRoutingId(&entry.msg, uint32(routingId))
	if err == nil {
		msgKeep(msg, entry)
	}
	return status(err, cerr)
}

//export gozmq_msg_routing_id
func gozmq_msg_routing_id(msg *C.zmq_msg_t) C.uint32_t {
	entry := msgGet(msg)
	return C.uint32_t(zmq.ZmqMsgRoutingId(&entry.msg))
}

//export gozmq_msg_set_group
func gozmq_msg_set_group(msg *C.zmq_msg_t, group *C.char, cerr *C.int) C.int {
	entry := msgGet(msg)
	err := zmq.ZmqMsgSetGroup(&entry.msg, C.GoString(group))
	if err == nil {
		msgKeep(msg, entry)
	}
	return status(err, cerr)
}

//export gozmq_msg_group
func gozmq_msg_group(msg *C.zmq_msg_t) *C.char {
	entry := msgGet(msg)
	return cstring(zmq.ZmqMsgGroup(&entry.msg))
}

//export gozmq_msg_gets
func gozmq_msg_gets(msg *C.zmq_msg_t, property *C.char, cerr *C.int) *C.char {
	entry := msgGet(msg)
	value, err := zmq.ZmqMsgGets(&entry.msg, C.GoString(property))
	setErrno(err, cerr)
	if err != nil {
		return nil
	}
	return cstring(value)
}

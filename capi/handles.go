package main

/*
#include <stdint.h>
#include <stdlib.h>
*/
import "C"

import (
	"sync"
	"unsafe"

	"github.com/samlee-dev/gozeromq/internal/base"
)

// handles is the table of the Go objects that the C API gives to the
// application as a void *: contexts, sockets, pollers, threads, atomic
// counters and stopwatches.
//
// A Go pointer cannot be kept by C code, so the application gets a handle
// instead: an opaque non-zero number that is never used twice. A handle that
// is not in the table (never given, or already released) stands for an
// invalid pointer: the Go function is given nil and reports the error for an
// invalid object (EFAULT, ENOTSOCK).
//
// Handles are not valid addresses, so on the Go side they are never held in
// a variable of pointer type: they cross the boundary as uintptr_t.
var handles = struct {
	sync.RWMutex
	last    uintptr
	objects map[uintptr]any
	reverse map[any]uintptr
}{objects: map[uintptr]any{}, reverse: map[any]uintptr{}}

// handleNew registers object, a pointer, and returns its handle.
func handleNew(object any) C.uintptr_t {
	handles.Lock()
	defer handles.Unlock()
	handles.last++
	handles.objects[handles.last] = object
	handles.reverse[object] = handles.last
	return C.uintptr_t(handles.last)
}

// handleGet returns the object of type T (a pointer type) that handle stands
// for, or nil when there is no such object.
func handleGet[T any](handle C.uintptr_t) T {
	handles.RLock()
	defer handles.RUnlock()
	object, _ := handles.objects[uintptr(handle)].(T)
	return object
}

// handleOf returns the handle of object, or 0 (NULL) when it has none.
func handleOf(object any) C.uintptr_t {
	handles.RLock()
	defer handles.RUnlock()
	return C.uintptr_t(handles.reverse[object])
}

// handleDelete releases handle.
func handleDelete(handle C.uintptr_t) {
	handles.Lock()
	defer handles.Unlock()
	if object, ok := handles.objects[uintptr(handle)]; ok {
		delete(handles.objects, uintptr(handle))
		delete(handles.reverse, object)
	}
}

// handleLoad reads the handle stored in a void * of a C struct.
func handleLoad(location *unsafe.Pointer) C.uintptr_t {
	return C.uintptr_t(*(*uintptr)(unsafe.Pointer(location)))
}

// handleStore writes handle in a void * of a C struct.
func handleStore(location *unsafe.Pointer, handle C.uintptr_t) {
	*(*uintptr)(unsafe.Pointer(location)) = uintptr(handle)
}

// setErrno gives the errno of err to the C caller: errno has to be set by
// the C code, on the thread of the caller, right before it returns. The C
// code sets errno only when the call failed (NULL or -1 returned); a nil
// err is errno 0.
func setErrno(err error, cerr *C.int) {
	*cerr = C.int(base.ErrnoOf(err))
}

// result returns the value returned by a libzmq function along with err to
// its C caller: the value is -1 when err is not nil.
func result(rc int, err error, cerr *C.int) C.int {
	setErrno(err, cerr)
	return C.int(rc)
}

// status returns 0, or -1 when err is not nil, to the C caller of a libzmq
// function that returns only err.
func status(err error, cerr *C.int) C.int {
	setErrno(err, cerr)
	if err != nil {
		return -1
	}
	return 0
}

// cbytes wraps the C buffer (data, size) in a slice, without copying it. A
// NULL buffer is a nil slice.
func cbytes(data unsafe.Pointer, size C.size_t) []byte {
	if data == nil {
		return nil
	}
	return unsafe.Slice((*byte)(data), int(size))
}

// cstrings caches the C copies of the strings returned by zmq_strerror,
// zmq_msg_gets and zmq_msg_group: the caller never frees them and they must
// stay valid.
var cstrings sync.Map // string -> *C.char

// cstring returns the C copy of s.
func cstring(s string) *C.char {
	if cs, ok := cstrings.Load(s); ok {
		return cs.(*C.char)
	}
	cs := C.CString(s)
	if actual, loaded := cstrings.LoadOrStore(s, cs); loaded {
		C.free(unsafe.Pointer(cs))
		return actual.(*C.char)
	}
	return cs
}

// gostring returns the Go copy of a C string that may be NULL: nil then.
func gostring(cs *C.char) *string {
	if cs == nil {
		return nil
	}
	s := C.GoString(cs)
	return &s
}

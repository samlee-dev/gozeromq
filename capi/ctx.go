package main

/*
#include <stddef.h>
#include <stdint.h>
*/
import "C"

import (
	"unsafe"

	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// context returns the context a void * of the C API stands for.
func context(handle C.uintptr_t) *core.Ctx {
	return handleGet[*core.Ctx](handle)
}

//export gozmq_ctx_new
func gozmq_ctx_new(cerr *C.int) C.uintptr_t {
	ctx, err := zmq.ZmqCtxNew()
	setErrno(err, cerr)
	if ctx == nil {
		return 0
	}
	return handleNew(ctx)
}

//export gozmq_ctx_term
func gozmq_ctx_term(ctx C.uintptr_t, cerr *C.int) C.int {
	err := zmq.ZmqCtxTerm(context(ctx))
	if err == nil {
		handleDelete(ctx)
	}
	return status(err, cerr)
}

//export gozmq_ctx_shutdown
func gozmq_ctx_shutdown(ctx C.uintptr_t, cerr *C.int) C.int {
	return status(zmq.ZmqCtxShutdown(context(ctx)), cerr)
}

//export gozmq_ctx_set
func gozmq_ctx_set(ctx C.uintptr_t, option C.int, optval C.int, cerr *C.int) C.int {
	return status(zmq.ZmqCtxSet(context(ctx), int(option), int(optval)), cerr)
}

//export gozmq_ctx_set_ext
func gozmq_ctx_set_ext(ctx C.uintptr_t, option C.int, optval unsafe.Pointer, optvallen C.size_t, cerr *C.int) C.int {
	return status(zmq.ZmqCtxSetExt(context(ctx), int(option), cbytes(optval, optvallen)), cerr)
}

//export gozmq_ctx_get
func gozmq_ctx_get(ctx C.uintptr_t, option C.int, cerr *C.int) C.int {
	rc, err := zmq.ZmqCtxGet(context(ctx), int(option))
	return result(rc, err, cerr)
}

//export gozmq_ctx_get_ext
func gozmq_ctx_get_ext(ctx C.uintptr_t, option C.int, optval unsafe.Pointer, optvallen *C.size_t, cerr *C.int) C.int {
	//  The Go function is given the length of the buffer; the length of the
	//  value is written back to the size_t of the caller.
	length := 0
	if optvallen != nil {
		length = int(*optvallen)
	}
	err := zmq.ZmqCtxGetExt(context(ctx), int(option), cbytes(optval, C.size_t(length)), &length)
	if optvallen != nil {
		*optvallen = C.size_t(length)
	}
	return status(err, cerr)
}

//export gozmq_init
func gozmq_init(ioThreads C.int, cerr *C.int) C.uintptr_t {
	ctx, err := zmq.ZmqInit(int(ioThreads))
	setErrno(err, cerr)
	if ctx == nil {
		return 0
	}
	return handleNew(ctx)
}

//export gozmq_term
func gozmq_term(ctx C.uintptr_t, cerr *C.int) C.int {
	err := zmq.ZmqTerm(context(ctx))
	if err == nil {
		handleDelete(ctx)
	}
	return status(err, cerr)
}

//export gozmq_ctx_destroy
func gozmq_ctx_destroy(ctx C.uintptr_t, cerr *C.int) C.int {
	err := zmq.ZmqCtxDestroy(context(ctx))
	if err == nil {
		handleDelete(ctx)
	}
	return status(err, cerr)
}

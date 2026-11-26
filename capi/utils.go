package main

/*
#include "shim.h"
*/
import "C"

import (
	"unsafe"

	"github.com/samlee-dev/gozeromq/internal/base"
	zmqtimers "github.com/samlee-dev/gozeromq/internal/timers"
	"github.com/samlee-dev/gozeromq/internal/utils"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// gozmq_not_implemented is called by every C API function that has not been
// ported yet. It returns the errno value the caller must report.
//
//export gozmq_not_implemented
func gozmq_not_implemented(name *C.char) C.int {
	return C.int(base.ENOTSUP)
}

//export gozmq_version
func gozmq_version(major, minor, patch *C.int) {
	goMajor, goMinor, goPatch := zmq.ZmqVersion()
	*major, *minor, *patch = C.int(goMajor), C.int(goMinor), C.int(goPatch)
}

//export gozmq_strerror
func gozmq_strerror(errnum C.int) *C.char {
	return cstring(zmq.ZmqStrerror(int(errnum)))
}

//export gozmq_has
func gozmq_has(capability *C.char) C.int {
	return C.int(zmq.ZmqHas(C.GoString(capability)))
}

//export gozmq_sleep
func gozmq_sleep(seconds C.int) {
	utils.ZmqSleep(int(seconds))
}

//export gozmq_stopwatch_start
func gozmq_stopwatch_start() C.uintptr_t {
	return handleNew(utils.ZmqStopwatchStart())
}

//export gozmq_stopwatch_intermediate
func gozmq_stopwatch_intermediate(watch C.uintptr_t) C.ulong {
	return C.ulong(utils.ZmqStopwatchIntermediate(handleGet[*uint64](watch)))
}

//export gozmq_stopwatch_stop
func gozmq_stopwatch_stop(watch C.uintptr_t) C.ulong {
	res := utils.ZmqStopwatchStop(handleGet[*uint64](watch))
	handleDelete(watch)
	return C.ulong(res)
}

//export gozmq_threadstart
func gozmq_threadstart(func_ C.uintptr_t, arg C.uintptr_t) C.uintptr_t {
	//  The thread runs the C function, given its opaque argument.
	thread := utils.ZmqThreadstart(func(threadArg any) {
		C.gozmq_call_thread_fn(func_, C.uintptr_t(threadArg.(uintptr)))
	}, uintptr(arg))
	return handleNew(thread)
}

//export gozmq_threadclose
func gozmq_threadclose(thread C.uintptr_t) {
	utils.ZmqThreadclose(handleGet[*base.Thread](thread))
	handleDelete(thread)
}

// timers returns the timers object a void * of the C API stands for.
func timers(handle C.uintptr_t) *zmqtimers.Timers {
	return handleGet[*zmqtimers.Timers](handle)
}

//export gozmq_timers_new
func gozmq_timers_new(cerr *C.int) C.uintptr_t {
	t, err := zmq.ZmqTimersNew()
	setErrno(err, cerr)
	if t == nil {
		return 0
	}
	return handleNew(t)
}

// gozmq_timers_destroy is given *timers_p; the C function sets it to NULL.
//
//export gozmq_timers_destroy
func gozmq_timers_destroy(handle C.uintptr_t, cerr *C.int) C.int {
	t := timers(handle)
	err := zmq.ZmqTimersDestroy(&t)
	if err == nil {
		handleDelete(handle)
	}
	return status(err, cerr)
}

// The argument of a timer is an opaque void *: it is the uintptr holding its
// value on the Go side.

//export gozmq_timers_add
func gozmq_timers_add(handle C.uintptr_t, interval C.size_t, handler C.uintptr_t, arg C.uintptr_t, cerr *C.int) C.int {
	//  The timer runs the C function, given its opaque argument. A NULL
	//  function is a nil one.
	var goHandler zmqtimers.TimersTimerFn
	if handler != 0 {
		goHandler = func(timerId int, timerArg any) {
			C.gozmq_call_timer_fn(handler, C.int(timerId), C.uintptr_t(timerArg.(uintptr)))
		}
	}
	//  A size_t that does not fit in an int wraps around, as expected of an
	//  interval (see zmqtimers.TimersTimer).
	rc, err := zmq.ZmqTimersAdd(timers(handle), int(interval), goHandler, uintptr(arg))
	return result(rc, err, cerr)
}

//export gozmq_timers_cancel
func gozmq_timers_cancel(handle C.uintptr_t, timerId C.int, cerr *C.int) C.int {
	return status(zmq.ZmqTimersCancel(timers(handle), int(timerId)), cerr)
}

//export gozmq_timers_set_interval
func gozmq_timers_set_interval(handle C.uintptr_t, timerId C.int, interval C.size_t, cerr *C.int) C.int {
	return status(zmq.ZmqTimersSetInterval(timers(handle), int(timerId), int(interval)), cerr)
}

//export gozmq_timers_reset
func gozmq_timers_reset(handle C.uintptr_t, timerId C.int, cerr *C.int) C.int {
	return status(zmq.ZmqTimersReset(timers(handle), int(timerId)), cerr)
}

// gozmq_timers_timeout returns -1 with an errno of 0 when there is no timer.
//
//export gozmq_timers_timeout
func gozmq_timers_timeout(handle C.uintptr_t, cerr *C.int) C.long {
	timeout, err := zmq.ZmqTimersTimeout(timers(handle))
	setErrno(err, cerr)
	return C.long(timeout)
}

//export gozmq_timers_execute
func gozmq_timers_execute(handle C.uintptr_t, cerr *C.int) C.int {
	return status(zmq.ZmqTimersExecute(timers(handle)), cerr)
}

// cstringCopy writes s and its terminating zero in dest, a buffer of the
// caller that is at least len(s) + 1 bytes long.
func cstringCopy(dest *C.char, s string) {
	buffer := unsafe.Slice((*byte)(unsafe.Pointer(dest)), len(s)+1)
	copy(buffer, s)
	buffer[len(s)] = 0
}

// gozmq_z85_encode writes the string and its terminating zero in dest, which
// is at least size * 5 / 4 + 1 bytes long, and returns dest, or NULL when the
// input is invalid.
//
//export gozmq_z85_encode
func gozmq_z85_encode(dest *C.char, data *C.uint8_t, size C.size_t, cerr *C.int) *C.char {
	//  The size is checked before the frame is read: a NULL frame of an
	//  invalid size is an invalid input, and cannot be wrapped in a slice.
	if data == nil && size%4 != 0 {
		*cerr = C.int(base.EINVAL)
		return nil
	}
	encoded, err := utils.ZmqZ85Encode(cbytes(unsafe.Pointer(data), size))
	if err != nil {
		setErrno(err, cerr)
		return nil
	}
	cstringCopy(dest, encoded)
	return dest
}

// gozmq_z85_decode writes the frame in dest, which is at least
// strlen (string) * 4 / 5 bytes long, and returns dest, or NULL when the
// input is invalid.
//
//export gozmq_z85_decode
func gozmq_z85_decode(dest *C.uint8_t, string_ *C.char, cerr *C.int) *C.uint8_t {
	s := C.GoString(string_)
	buffer := unsafe.Slice((*byte)(unsafe.Pointer(dest)), len(s)*4/5)
	decoded, err := utils.ZmqZ85DecodeInto(buffer, s)
	if decoded == nil {
		setErrno(err, cerr)
		return nil
	}
	return dest
}

// gozmq_curve_keypair writes the keys in the buffers of the caller: 41 bytes
// each, 40 characters and the terminating zero.
//
//export gozmq_curve_keypair
func gozmq_curve_keypair(z85PublicKey *C.char, z85SecretKey *C.char, cerr *C.int) C.int {
	//  The result of crypto_box_keypair, that sets no errno.
	publicKey, secretKey, rc := utils.ZmqCurveKeypair()
	cstringCopy(z85PublicKey, publicKey)
	cstringCopy(z85SecretKey, secretKey)
	return result(rc, nil, cerr)
}

// gozmq_curve_public writes the public key in the buffer of the caller: 41
// bytes, 40 characters and the terminating zero. Nothing is written when the
// secret key is invalid.
//
//export gozmq_curve_public
func gozmq_curve_public(z85PublicKey *C.char, z85SecretKey *C.char, cerr *C.int) C.int {
	publicKey, err := utils.ZmqCurvePublic(C.GoString(z85SecretKey))
	if err == nil {
		cstringCopy(z85PublicKey, publicKey)
	}
	return status(err, cerr)
}

//export gozmq_atomic_counter_new
func gozmq_atomic_counter_new() C.uintptr_t {
	return handleNew(utils.ZmqAtomicCounterNew())
}

//export gozmq_atomic_counter_set
func gozmq_atomic_counter_set(counter C.uintptr_t, value C.int) {
	utils.ZmqAtomicCounterSet(handleGet[*base.AtomicCounter](counter), int(value))
}

//export gozmq_atomic_counter_inc
func gozmq_atomic_counter_inc(counter C.uintptr_t) C.int {
	return C.int(utils.ZmqAtomicCounterInc(handleGet[*base.AtomicCounter](counter)))
}

//export gozmq_atomic_counter_dec
func gozmq_atomic_counter_dec(counter C.uintptr_t) C.int {
	return C.int(utils.ZmqAtomicCounterDec(handleGet[*base.AtomicCounter](counter)))
}

//export gozmq_atomic_counter_value
func gozmq_atomic_counter_value(counter C.uintptr_t) C.int {
	return C.int(utils.ZmqAtomicCounterValue(handleGet[*base.AtomicCounter](counter)))
}

// gozmq_atomic_counter_destroy is given *counter_p_; the C function sets it
// to NULL.
//
//export gozmq_atomic_counter_destroy
func gozmq_atomic_counter_destroy(handle C.uintptr_t) {
	counter := handleGet[*base.AtomicCounter](handle)
	utils.ZmqAtomicCounterDestroy(&counter)
	handleDelete(handle)
}

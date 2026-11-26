//  C helpers of the shim, called from Go. They are defined in zmq.c and are
//  not part of the ABI of the library.

#ifndef GOZMQ_SHIM_H_INCLUDED
#define GOZMQ_SHIM_H_INCLUDED

#include <stddef.h>
#include <stdint.h>

#include "zmq.h"

//  struct iovec of zmq_sendiov and zmq_recviov: <sys/uio.h>, or its
//  definition where there is none (Windows).
#ifdef _WIN32
struct iovec
{
    void *iov_base;
    size_t iov_len;
};
#else
#include <sys/uio.h>
#endif

#ifdef _WIN32
//  A DLL exports only what is marked so: nothing to hide.
#define GOZMQ_HIDDEN
#else
#define GOZMQ_HIDDEN __attribute__ ((visibility ("hidden")))
#endif

//  Calls 'ffn_ (data_, hint_)', the zmq_free_fn of a message initialised by
//  zmq_msg_init_data.
GOZMQ_HIDDEN void
gozmq_call_free_fn (uintptr_t ffn_, uintptr_t data_, uintptr_t hint_);

//  Calls 'func_ (arg_)', the zmq_thread_fn of a thread started by
//  zmq_threadstart.
GOZMQ_HIDDEN void gozmq_call_thread_fn (uintptr_t func_, uintptr_t arg_);

//  Calls 'handler_ (timer_id_, arg_)', the zmq_timer_fn of a timer added by
//  zmq_timers_add.
GOZMQ_HIDDEN void
gozmq_call_timer_fn (uintptr_t handler_, int timer_id_, uintptr_t arg_);

#endif

package main

/*
#include <stdint.h>

#include "zmq.h"
*/
import "C"

import (
	"unsafe"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/poll"
	"github.com/samlee-dev/gozeromq/internal/sys"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// poller returns the poller a void * of the C API stands for.
func poller(handle C.uintptr_t) *poll.SocketPoller {
	return handleGet[*poll.SocketPoller](handle)
}

// pollitems wraps the array (items, nitems) of zmq_poll and zmq_ppoll in a
// slice and translates it to the items given to libzmq. When the array is
// invalid, err is not nil.
func pollitems(items *C.zmq_pollitem_t, nitems C.int) (cItems []C.zmq_pollitem_t, goItems []zmq.ZmqPollitem, err error) {
	//  The items are given to libzmq as a slice, that cannot stand for the
	//  invalid arrays zmq_poll rejects.
	if nitems < 0 {
		return nil, nil, base.EINVAL
	}
	if nitems > 0 && items == nil {
		return nil, nil, base.EFAULT
	}

	if nitems > 0 {
		cItems = unsafe.Slice(items, int(nitems))
	}
	goItems = make([]zmq.ZmqPollitem, len(cItems))
	for i := range cItems {
		if handle := handleLoad(&cItems[i].socket); handle != 0 {
			goItems[i].Socket = socket(handle)
			//  A nil socket would mean that the item is a file descriptor.
			if goItems[i].Socket == nil {
				return nil, nil, base.ENOTSOCK
			}
		}
		goItems[i].Fd = base.Fd(cItems[i].fd)
		goItems[i].Events = int16(cItems[i].events)
		goItems[i].Revents = int16(cItems[i].revents)
	}
	return cItems, goItems, nil
}

//export gozmq_poll
func gozmq_poll(items *C.zmq_pollitem_t, nitems C.int, timeout C.long, cerr *C.int) C.int {
	cItems, goItems, err := pollitems(items, nitems)
	if err != nil {
		return result(-1, err, cerr)
	}

	rc, err := zmq.ZmqPoll(goItems, int(timeout))

	for i := range cItems {
		cItems[i].revents = C.short(goItems[i].Revents)
	}
	return result(rc, err, cerr)
}

//export gozmq_ppoll
func gozmq_ppoll(items *C.zmq_pollitem_t, nitems C.int, timeout C.long, sigmask unsafe.Pointer, cerr *C.int) C.int {
	cItems, goItems, err := pollitems(items, nitems)
	if err != nil {
		return result(-1, err, cerr)
	}

	//  The sigset_t of the C library and unix.Sigset_t (sys.Sigset) have the
	//  same layout on Linux (1024 bits): the mask is given as it is, NULL
	//  being nil. (zmq_ppoll fails with ENOTSUP on the other systems.)
	rc, err := zmq.ZmqPpoll(goItems, int(timeout), (*sys.Sigset)(sigmask))

	for i := range cItems {
		cItems[i].revents = C.short(goItems[i].Revents)
	}
	return result(rc, err, cerr)
}

//export gozmq_poller_new
func gozmq_poller_new(cerr *C.int) C.uintptr_t {
	p, err := zmq.ZmqPollerNew()
	setErrno(err, cerr)
	if p == nil {
		return 0
	}
	return handleNew(p)
}

// gozmq_poller_destroy is given *poller_p_, or NULL when poller_p_ is NULL;
// the C function sets *poller_p_ to NULL.
//
//export gozmq_poller_destroy
func gozmq_poller_destroy(handle C.uintptr_t, cerr *C.int) C.int {
	p := poller(handle)
	err := zmq.ZmqPollerDestroy(&p)
	if err == nil {
		handleDelete(handle)
	}
	return status(err, cerr)
}

//export gozmq_poller_size
func gozmq_poller_size(handle C.uintptr_t, cerr *C.int) C.int {
	rc, err := zmq.ZmqPollerSize(poller(handle))
	return result(rc, err, cerr)
}

// The user data of a poller item is an opaque void *: it is the uintptr
// holding its value on the Go side.

//export gozmq_poller_add
func gozmq_poller_add(handle C.uintptr_t, s C.uintptr_t, userData C.uintptr_t, events C.short, cerr *C.int) C.int {
	return status(zmq.ZmqPollerAdd(poller(handle), socket(s), uintptr(userData), int16(events)), cerr)
}

//export gozmq_poller_add_fd
func gozmq_poller_add_fd(handle C.uintptr_t, fd C.zmq_fd_t, userData C.uintptr_t, events C.short, cerr *C.int) C.int {
	return status(zmq.ZmqPollerAddFd(poller(handle), base.Fd(fd), uintptr(userData), int16(events)), cerr)
}

//export gozmq_poller_modify
func gozmq_poller_modify(handle C.uintptr_t, s C.uintptr_t, events C.short, cerr *C.int) C.int {
	return status(zmq.ZmqPollerModify(poller(handle), socket(s), int16(events)), cerr)
}

//export gozmq_poller_modify_fd
func gozmq_poller_modify_fd(handle C.uintptr_t, fd C.zmq_fd_t, events C.short, cerr *C.int) C.int {
	return status(zmq.ZmqPollerModifyFd(poller(handle), base.Fd(fd), int16(events)), cerr)
}

//export gozmq_poller_remove
func gozmq_poller_remove(handle C.uintptr_t, s C.uintptr_t, cerr *C.int) C.int {
	return status(zmq.ZmqPollerRemove(poller(handle), socket(s)), cerr)
}

//export gozmq_poller_remove_fd
func gozmq_poller_remove_fd(handle C.uintptr_t, fd C.zmq_fd_t, cerr *C.int) C.int {
	return status(zmq.ZmqPollerRemoveFd(poller(handle), base.Fd(fd)), cerr)
}

// pollerEventStore fills the zmq_poller_event_t of the application.
func pollerEventStore(event *C.zmq_poller_event_t, goEvent *zmq.ZmqPollerEvent) {
	handleStore(&event.socket, handleOf(goEvent.Socket))
	event.fd = C.zmq_fd_t(goEvent.Fd)
	userData, _ := goEvent.UserData.(uintptr)
	handleStore(&event.user_data, C.uintptr_t(userData))
	event.events = C.short(goEvent.Events)
}

//export gozmq_poller_wait
func gozmq_poller_wait(handle C.uintptr_t, event *C.zmq_poller_event_t, timeout C.long, cerr *C.int) C.int {
	var goEvent *zmq.ZmqPollerEvent
	if event != nil {
		goEvent = &zmq.ZmqPollerEvent{}
	}

	err := zmq.ZmqPollerWait(poller(handle), goEvent, int(timeout))

	//  The event is set in all cases: to the event found, or to no event.
	if event != nil {
		pollerEventStore(event, goEvent)
	}
	return status(err, cerr)
}

//export gozmq_poller_wait_all
func gozmq_poller_wait_all(handle C.uintptr_t, events *C.zmq_poller_event_t, nEvents C.int, timeout C.long, cerr *C.int) C.int {
	p := poller(handle)

	//  The events are given to libzmq as a slice, that cannot stand for an
	//  array of negative length: this is EINVAL in zmq_poller_wait_all,
	//  once the poller was checked.
	if events != nil && nEvents < 0 {
		if _, err := zmq.ZmqPollerSize(p); err != nil {
			return result(-1, err, cerr)
		}
		return result(-1, base.EINVAL, cerr)
	}

	//  A NULL array is a nil slice.
	var cEvents []C.zmq_poller_event_t
	var goEvents []zmq.ZmqPollerEvent
	if events != nil {
		cEvents = unsafe.Slice(events, int(nEvents))
		goEvents = make([]zmq.ZmqPollerEvent, len(cEvents))
	}

	rc, err := zmq.ZmqPollerWaitAll(p, goEvents, int(timeout))

	//  On success all the events are set: the ones found, then no event.
	if rc > 0 {
		for i := range cEvents {
			pollerEventStore(&cEvents[i], &goEvents[i])
		}
	}
	return result(rc, err, cerr)
}

//export gozmq_poller_fd
func gozmq_poller_fd(handle C.uintptr_t, fd *C.zmq_fd_t, cerr *C.int) C.int {
	var goFd base.Fd
	err := zmq.ZmqPollerFd(poller(handle), &goFd)
	if err == nil {
		*fd = C.zmq_fd_t(goFd)
	}
	return status(err, cerr)
}

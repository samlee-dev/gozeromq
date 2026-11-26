// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// Context is a ZeroMQ context: it holds the I/O threads and the sockets
// created in it. A Context may be used by several goroutines at once.
type Context struct {
	ctx        *core.Ctx
	opened     atomic.Bool
	retryEINTR atomic.Bool
	termMu     sync.Mutex // serialises Term
	err        error      // result of the termination (or of the creation)
}

// The default context, used by the functions without a Context receiver,
// and the error of its creation.
var defaultCtx, defaultCtxErr = newDefaultContext()

func newDefaultContext() (*Context, error) {
	c, err := newContext()
	if err != nil {
		return nil, fmt.Errorf("Init of ZeroMQ context failed: %v", err)
	}
	return c, nil
}

// newContext creates a context; on failure the context returned is
// closed and holds the error.
func newContext() (*Context, error) {
	c := &Context{}
	c.retryEINTR.Store(true)
	ctx, err := zmq.ZmqCtxNew()
	if err == nil && ctx == nil {
		err = base.EINVAL
	}
	if err != nil {
		c.err = errget(err)
		return c, c.err
	}
	c.ctx = ctx
	c.opened.Store(true)
	return c, nil
}

// NewContext creates a new context. When the program no longer refers to
// it, it is terminated by the garbage collector; call Term to terminate it
// sooner.
//
// On failure the context returned is not nil, but closed.
func NewContext() (ctx *Context, err error) {
	c, err := newContext()
	if err != nil {
		return c, err
	}
	runtime.SetFinalizer(c, (*Context).Term)
	return c, nil
}

// Term terminates the context. Blocking operations on its sockets then
// fail with ETERM, and Term waits until every socket of the context is
// closed (see the LINGER option for messages still to be sent). Sockets
// are not closed by Term.
//
// Calling Term again returns the result of the first call.
func (c *Context) Term() error {
	c.termMu.Lock()
	defer c.termMu.Unlock()
	if c.opened.CompareAndSwap(true, false) {
		var err error
		for {
			err = zmq.ZmqCtxTerm(c.ctx)
			if !interrupted(c, err) {
				break
			}
		}
		c.err = errget(err)
	}
	return c.err
}

// ctxGet reads an integer option of the context.
func (c *Context) ctxGet(option int) (int, error) {
	if !c.opened.Load() {
		return 0, ErrorContextClosed
	}
	for {
		n, err := zmq.ZmqCtxGet(c.ctx, option)
		if interrupted(c, err) {
			continue
		}
		if err != nil {
			return n, errget(err)
		}
		return n, nil
	}
}

// ctxGetBool reads an option of the context that is a boolean.
func (c *Context) ctxGetBool(option int) (bool, error) {
	n, err := c.ctxGet(option)
	if err != nil {
		return false, err
	}
	return n != 0, nil
}

// ctxSet sets an integer option of the context.
func (c *Context) ctxSet(option, value int) error {
	if !c.opened.Load() {
		return ErrorContextClosed
	}
	for {
		err := zmq.ZmqCtxSet(c.ctx, option, value)
		if interrupted(c, err) {
			continue
		}
		return errget(err)
	}
}

// ctxSetBool sets an option of the context that is a boolean.
func (c *Context) ctxSetBool(option int, value bool) error {
	if value {
		return c.ctxSet(option, 1)
	}
	return c.ctxSet(option, 0)
}

// GetIoThreads returns the number of I/O threads of the context
// (ZMQ_IO_THREADS).
func (c *Context) GetIoThreads() (int, error) {
	return c.ctxGet(base.ZMQ_IO_THREADS)
}

// GetMaxSockets returns the maximum number of sockets of the context
// (ZMQ_MAX_SOCKETS).
func (c *Context) GetMaxSockets() (int, error) {
	return c.ctxGet(base.ZMQ_MAX_SOCKETS)
}

// GetMaxMsgsz returns the largest message size allowed in the context
// (ZMQ_MAX_MSGSZ).
func (c *Context) GetMaxMsgsz() (int, error) {
	return c.ctxGet(base.ZMQ_MAX_MSGSZ)
}

// GetIpv6 tells whether the sockets created in the context use IPv6
// (ZMQ_IPV6).
func (c *Context) GetIpv6() (bool, error) {
	return c.ctxGetBool(base.ZMQ_IPV6)
}

// GetBlocky tells whether Term waits for the sockets to have sent their
// messages (ZMQ_BLOCKY).
func (c *Context) GetBlocky() (bool, error) {
	return c.ctxGetBool(base.ZMQ_BLOCKY)
}

// GetRetryAfterEINTR tells whether calls interrupted by a signal are
// retried. Kept for compatibility: calls are never interrupted here.
func (c *Context) GetRetryAfterEINTR() bool {
	return c.retryEINTR.Load()
}

// SetIoThreads sets the number of I/O threads of the context
// (ZMQ_IO_THREADS). It takes effect only before the first socket is
// created.
func (c *Context) SetIoThreads(n int) error {
	return c.ctxSet(base.ZMQ_IO_THREADS, n)
}

// SetMaxSockets sets the maximum number of sockets of the context
// (ZMQ_MAX_SOCKETS).
func (c *Context) SetMaxSockets(n int) error {
	return c.ctxSet(base.ZMQ_MAX_SOCKETS, n)
}

// SetMaxMsgsz sets the largest message size allowed in the context
// (ZMQ_MAX_MSGSZ).
func (c *Context) SetMaxMsgsz(n int) error {
	return c.ctxSet(base.ZMQ_MAX_MSGSZ, n)
}

// SetIpv6 sets whether the sockets created afterwards in the context use
// IPv6 (ZMQ_IPV6).
func (c *Context) SetIpv6(i bool) error {
	return c.ctxSetBool(base.ZMQ_IPV6, i)
}

// SetBlocky sets whether Term waits for the sockets to have sent their
// messages (ZMQ_BLOCKY); when false, the sockets behave as if their
// LINGER option were 0.
func (c *Context) SetBlocky(i bool) error {
	return c.ctxSetBool(base.ZMQ_BLOCKY, i)
}

// SetThreadPriority sets the scheduling priority of the I/O threads
// (ZMQ_THREAD_PRIORITY). The value is stored but has no effect here. On
// Windows it returns ErrorNotImplementedWindows.
func (c *Context) SetThreadPriority(n int) error {
	if !threadOptionsSupported {
		return ErrorNotImplementedWindows
	}
	return c.ctxSet(base.ZMQ_THREAD_PRIORITY, n)
}

// SetThreadSchedPolicy sets the scheduling policy of the I/O threads
// (ZMQ_THREAD_SCHED_POLICY). The value is stored but has no effect here.
// On Windows it returns ErrorNotImplementedWindows.
func (c *Context) SetThreadSchedPolicy(n int) error {
	if !threadOptionsSupported {
		return ErrorNotImplementedWindows
	}
	return c.ctxSet(base.ZMQ_THREAD_SCHED_POLICY, n)
}

// SetRetryAfterEINTR sets whether calls interrupted by a signal are
// retried (the default). Kept for compatibility: calls are never
// interrupted here.
func (c *Context) SetRetryAfterEINTR(retry bool) {
	c.retryEINTR.Store(retry)
}

// Functions acting on the default context.

// Term terminates the default context. It is not created again: NewSocket
// and the context options then return ErrorContextClosed.
func Term() error {
	if defaultCtxErr != nil {
		return defaultCtxErr
	}
	return defaultCtx.Term()
}

// GetIoThreads returns the number of I/O threads of the default context.
func GetIoThreads() (int, error) {
	if defaultCtxErr != nil {
		return 0, defaultCtxErr
	}
	return defaultCtx.GetIoThreads()
}

// GetMaxSockets returns the maximum number of sockets of the default
// context.
func GetMaxSockets() (int, error) {
	if defaultCtxErr != nil {
		return 0, defaultCtxErr
	}
	return defaultCtx.GetMaxSockets()
}

// GetMaxMsgsz returns the largest message size allowed in the default
// context.
func GetMaxMsgsz() (int, error) {
	if defaultCtxErr != nil {
		return 0, defaultCtxErr
	}
	return defaultCtx.GetMaxMsgsz()
}

// GetIpv6 tells whether the sockets created in the default context use
// IPv6.
func GetIpv6() (bool, error) {
	if defaultCtxErr != nil {
		return false, defaultCtxErr
	}
	return defaultCtx.GetIpv6()
}

// GetBlocky tells whether terminating the default context waits for the
// sockets to have sent their messages.
func GetBlocky() (bool, error) {
	if defaultCtxErr != nil {
		return false, defaultCtxErr
	}
	return defaultCtx.GetBlocky()
}

// GetRetryAfterEINTR tells whether calls interrupted by a signal are
// retried in the default context. Kept for compatibility.
func GetRetryAfterEINTR() bool {
	if defaultCtxErr != nil {
		return false
	}
	return defaultCtx.GetRetryAfterEINTR()
}

// SetIoThreads sets the number of I/O threads of the default context.
func SetIoThreads(n int) error {
	if defaultCtxErr != nil {
		return defaultCtxErr
	}
	return defaultCtx.SetIoThreads(n)
}

// SetMaxSockets sets the maximum number of sockets of the default context.
func SetMaxSockets(n int) error {
	if defaultCtxErr != nil {
		return defaultCtxErr
	}
	return defaultCtx.SetMaxSockets(n)
}

// SetMaxMsgsz sets the largest message size allowed in the default
// context.
func SetMaxMsgsz(n int) error {
	if defaultCtxErr != nil {
		return defaultCtxErr
	}
	return defaultCtx.SetMaxMsgsz(n)
}

// SetIpv6 sets whether the sockets created afterwards in the default
// context use IPv6.
func SetIpv6(i bool) error {
	if defaultCtxErr != nil {
		return defaultCtxErr
	}
	return defaultCtx.SetIpv6(i)
}

// SetBlocky sets whether terminating the default context waits for the
// sockets to have sent their messages.
func SetBlocky(i bool) error {
	if defaultCtxErr != nil {
		return defaultCtxErr
	}
	return defaultCtx.SetBlocky(i)
}

// SetThreadPriority sets the scheduling priority of the I/O threads of the
// default context. Stored, no effect; ErrorNotImplementedWindows on
// Windows.
func SetThreadPriority(n int) error {
	if !threadOptionsSupported {
		return ErrorNotImplementedWindows
	}
	if defaultCtxErr != nil {
		return defaultCtxErr
	}
	return defaultCtx.SetThreadPriority(n)
}

// SetThreadSchedPolicy sets the scheduling policy of the I/O threads of
// the default context. Stored, no effect; ErrorNotImplementedWindows on
// Windows.
func SetThreadSchedPolicy(n int) error {
	if !threadOptionsSupported {
		return ErrorNotImplementedWindows
	}
	if defaultCtxErr != nil {
		return defaultCtxErr
	}
	return defaultCtx.SetThreadSchedPolicy(n)
}

// SetRetryAfterEINTR sets whether calls interrupted by a signal are
// retried in the default context. Kept for compatibility.
func SetRetryAfterEINTR(retry bool) {
	if defaultCtxErr != nil {
		return
	}
	defaultCtx.SetRetryAfterEINTR(retry)
}

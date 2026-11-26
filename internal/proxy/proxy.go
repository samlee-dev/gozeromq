package proxy

import (
	"encoding/binary"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/poll"
)

func Proxy(frontend *core.SocketBase, backend *core.SocketBase, capture *core.SocketBase) error {
	return ProxySteerable(frontend, backend, capture, nil)
}

func proxyCapture(capture *core.SocketBase, msg *core.Msg, more int) error {
	//  Copy message to capture socket if any
	if capture != nil {
		var ctrl core.Msg
		//  Msg.Init cannot fail (it always returns 0).
		rc := ctrl.Init()
		base.ZmqAssert(rc == 0)
		if err := ctrl.Copy(msg); err != nil {
			return err
		}
		var flags int
		if more != 0 {
			flags = base.ZMQ_SNDMORE
		} else {
			flags = 0
		}
		if err := capture.Send(&ctrl, flags); err != nil {
			return err
		}
	}
	return nil
}

type statsSocket struct {
	count, bytes uint64
}
type statsEndpoint struct {
	send, recv statsSocket
}
type statsProxy struct {
	frontend, backend statsEndpoint
}

func proxyForward(from *core.SocketBase, to *core.SocketBase, capture *core.SocketBase, msg *core.Msg, recving *statsSocket, sending *statsSocket) error {
	// Forward a burst of messages
	for i := uint(0); i < base.ProxyBurstSize; i++ {
		var more int
		var moresz int

		// Forward all the parts of one message
		for {
			err := from.Recv(msg, base.ZMQ_DONTWAIT)
			if err != nil {
				if err == base.EAGAIN && i > 0 {
					return nil // End of burst
				}

				return err
			}

			nbytes := msg.Size()
			recving.count += 1
			recving.bytes += uint64(nbytes)

			var moreBuf [4]byte
			moresz = len(moreBuf)
			err = from.Getsockopt(base.ZMQ_RCVMORE, moreBuf[:], &moresz)
			if err != nil {
				return err
			}
			more = int(int32(binary.NativeEndian.Uint32(moreBuf[:])))

			//  Copy message to capture socket if any
			err = proxyCapture(capture, msg, more)
			if err != nil {
				return err
			}

			var flags int
			if more != 0 {
				flags = base.ZMQ_SNDMORE
			} else {
				flags = 0
			}
			err = to.Send(msg, flags)
			if err != nil {
				return err
			}
			sending.count += 1
			sending.bytes += uint64(nbytes)

			if more == 0 {
				break
			}
		}
	}

	return nil
}

type proxyState int

const (
	proxyActive proxyState = iota
	proxyPaused
	proxyTerminated
)

// Handle control request [5]PAUSE, [6]RESUME, [9]TERMINATE,
// [10]STATISTICS.  Only STATISTICS results in a send.
func proxyHandleControl(control *core.SocketBase, state *proxyState, stats *statsProxy) error {
	var cmsg core.Msg
	//  Msg.Init cannot fail (it always returns 0).
	rc := cmsg.Init()
	base.ZmqAssert(rc == 0)
	if err := control.Recv(&cmsg, base.ZMQ_DONTWAIT); err != nil {
		return err
	}
	command := cmsg.Data()
	msiz := cmsg.Size()

	if msiz == 10 && string(command[:10]) == "STATISTICS" {
		// The stats are a cross product:
		//
		// (Front,Back) X (Recv,Sent) X (Number,Bytes).
		//
		// that is flattened into sequence of 8 message parts according to the
		// zmq_proxy_steerable(3) documentation as:
		//
		// (frn, frb, fsn, fsb, brn, brb, bsn, bsb)
		//
		// f=front/b=back, r=recv/s=send, n=number/b=bytes.
		statVals := [8]uint64{
			stats.frontend.recv.count, stats.frontend.recv.bytes,
			stats.frontend.send.count, stats.frontend.send.bytes,
			stats.backend.recv.count, stats.backend.recv.bytes,
			stats.backend.send.count, stats.backend.send.bytes}

		for ind := 0; ind < 8; ind++ {
			cmsg.InitSize(8)
			binary.NativeEndian.PutUint64(cmsg.Data(), statVals[ind])
			var flags int
			if ind < 7 {
				flags = base.ZMQ_SNDMORE
			} else {
				flags = 0
			}
			if err := control.Send(&cmsg, flags); err != nil {
				return err
			}
		}
		return nil
	}

	//  A 5 byte command is compared over 6 bytes (including the byte that
	//  follows the data when the storage of the message has one) with
	//  "\x05PAUSE", which no 5 byte command is equal to, and the test is
	//  negated: so every 5 byte command makes the proxy active, and RESUME
	//  pauses it.
	pauseSize := min(6, cap(command))
	if msiz == 5 && string(command[:pauseSize]) != "\x05PAUSE"[:pauseSize] {
		*state = proxyActive
	} else if msiz == 6 && string(command[:6]) == "RESUME" {
		*state = proxyPaused
	} else if msiz == 9 && string(command[:9]) == "TERMINATE" {
		*state = proxyTerminated
	}

	// satisfy REP duty and reply no matter what.
	cmsg.InitSize(0)
	if err := control.Send(&cmsg, 0); err != nil {
		return err
	}
	return nil
}

func ProxySteerable(frontend *core.SocketBase, backend *core.SocketBase, capture *core.SocketBase, control *core.SocketBase) error {
	var msg core.Msg
	//  Msg.Init cannot fail (it always returns 0).
	rc := msg.Init()
	base.ZmqAssert(rc == 0)
	var err error

	//  The algorithm below assumes ratio of requests and replies processed
	//  under full load to be 1:1.

	//  Proxy can be in these three states
	state := proxyActive

	var frontendEqualToBackend bool
	frontendIn := false
	frontendOut := false
	backendIn := false
	backendOut := false
	var events [4]poll.SocketPollerEvent
	nevents := 3 // increase to 4 if we have control

	stats := statsProxy{statsEndpoint{statsSocket{0, 0}, statsSocket{0, 0}}, statsEndpoint{statsSocket{0, 0}, statsSocket{0, 0}}}

	pollerAll := poll.NewSocketPoller()            //  Poll for everything.
	pollerIn := poll.NewSocketPoller()             //  Poll only 'ZMQ_POLLIN' on all sockets. Initial blocking poll in loop.
	pollerReceiveBlocked := poll.NewSocketPoller() //  All except 'ZMQ_POLLIN' on 'frontend'.

	//  If frontend==backend 'pollerSendBlocked' and 'pollerReceiveBlocked' are the same, 'ZMQ_POLLIN' is ignored.
	//  In that case 'pollerSendBlocked' is not used. We need only 'pollerReceiveBlocked'.
	//  We also don't need 'pollerBothBlocked', 'pollerBackendOnly' nor 'pollerFrontendOnly' no need to initialize it.
	//  We save some RAM and time for initialization.
	var pollerSendBlocked *poll.SocketPoller = nil  //  All except 'ZMQ_POLLIN' on 'backend'.
	var pollerBothBlocked *poll.SocketPoller = nil  //  All except 'ZMQ_POLLIN' on both 'frontend' and 'backend'.
	var pollerFrontendOnly *poll.SocketPoller = nil //  Only 'ZMQ_POLLIN' and 'ZMQ_POLLOUT' on 'frontend'.
	var pollerBackendOnly *poll.SocketPoller = nil  //  Only 'ZMQ_POLLIN' and 'ZMQ_POLLOUT' on 'backend'.

	if frontend != backend {
		pollerSendBlocked = poll.NewSocketPoller()  //  All except 'ZMQ_POLLIN' on 'backend'.
		pollerBothBlocked = poll.NewSocketPoller()  //  All except 'ZMQ_POLLIN' on both 'frontend' and 'backend'.
		pollerFrontendOnly = poll.NewSocketPoller() //  Only 'ZMQ_POLLIN' and 'ZMQ_POLLOUT' on 'frontend'.
		pollerBackendOnly = poll.NewSocketPoller()  //  Only 'ZMQ_POLLIN' and 'ZMQ_POLLOUT' on 'backend'.
		frontendEqualToBackend = false
	} else {
		frontendEqualToBackend = true
	}

	//  proxyCleanup deletes the pollers that were created.
	proxyCleanup := func() {
		if pollerAll != nil {
			pollerAll.Delete()
		}
		if pollerIn != nil {
			pollerIn.Delete()
		}
		if pollerReceiveBlocked != nil {
			pollerReceiveBlocked.Delete()
		}
		if pollerSendBlocked != nil {
			pollerSendBlocked.Delete()
		}
		if pollerBothBlocked != nil {
			pollerBothBlocked.Delete()
		}
		if pollerFrontendOnly != nil {
			pollerFrontendOnly.Delete()
		}
		if pollerBackendOnly != nil {
			pollerBackendOnly.Delete()
		}
	}

	if pollerAll == nil || pollerIn == nil ||
		pollerReceiveBlocked == nil ||
		((pollerSendBlocked == nil || pollerBothBlocked == nil) &&
			!frontendEqualToBackend) {
		proxyCleanup()
		//  errno is the one of the failed allocation.
		return core.CloseAndReturn(&msg, base.ENOMEM)
	}

	pollerWait := pollerIn //  Poller for blocking wait, initially all 'ZMQ_POLLIN'.

	//  Register 'frontend' and 'backend' with pollers.
	err = pollerAll.Add(frontend, nil, base.ZMQ_POLLIN|base.ZMQ_POLLOUT) //  Everything.
	if err != nil {
		proxyCleanup()
		return core.CloseAndReturn(&msg, err)
	}
	err = pollerIn.Add(frontend, nil, base.ZMQ_POLLIN) //  All 'ZMQ_POLLIN's.
	if err != nil {
		proxyCleanup()
		return core.CloseAndReturn(&msg, err)
	}

	if frontendEqualToBackend {
		//  If frontend==backend 'pollerSendBlocked' and 'pollerReceiveBlocked' are the same,
		//  so we don't need 'pollerSendBlocked'. We need only 'pollerReceiveBlocked'.
		//  We also don't need 'pollerBothBlocked', no need to initialize it.
		err = pollerReceiveBlocked.Add(frontend, nil, base.ZMQ_POLLOUT)
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
	} else {
		err = pollerAll.Add(backend, nil, base.ZMQ_POLLIN|base.ZMQ_POLLOUT) //  Everything.
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
		err = pollerIn.Add(backend, nil, base.ZMQ_POLLIN) //  All 'ZMQ_POLLIN's.
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
		err = pollerBothBlocked.Add(frontend, nil, base.ZMQ_POLLOUT) //  Waiting only for 'ZMQ_POLLOUT'.
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
		err = pollerBothBlocked.Add(backend, nil, base.ZMQ_POLLOUT) //  Waiting only for 'ZMQ_POLLOUT'.
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
		err = pollerSendBlocked.Add(backend, nil, base.ZMQ_POLLOUT) //  All except 'ZMQ_POLLIN' on 'backend'.
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
		err = pollerSendBlocked.Add(frontend, nil, base.ZMQ_POLLIN|base.ZMQ_POLLOUT) //  All except 'ZMQ_POLLIN' on 'backend'.
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
		err = pollerReceiveBlocked.Add(frontend, nil, base.ZMQ_POLLOUT) //  All except 'ZMQ_POLLIN' on 'frontend'.
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
		err = pollerReceiveBlocked.Add(backend, nil, base.ZMQ_POLLIN|base.ZMQ_POLLOUT) //  All except 'ZMQ_POLLIN' on 'frontend'.
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
		err = pollerFrontendOnly.Add(frontend, nil, base.ZMQ_POLLIN|base.ZMQ_POLLOUT)
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
		err = pollerBackendOnly.Add(backend, nil, base.ZMQ_POLLIN|base.ZMQ_POLLOUT)
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
	}

	if control != nil {
		nevents++

		// wherever you go, there you are.

		err = pollerAll.Add(control, nil, base.ZMQ_POLLIN)
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}

		err = pollerIn.Add(control, nil, base.ZMQ_POLLIN)
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}

		err = pollerReceiveBlocked.Add(control, nil, base.ZMQ_POLLIN)
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}

		err = pollerSendBlocked.Add(control, nil, base.ZMQ_POLLIN)
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}

		err = pollerBothBlocked.Add(control, nil, base.ZMQ_POLLIN)
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}

		err = pollerFrontendOnly.Add(control, nil, base.ZMQ_POLLIN)
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}

		err = pollerBackendOnly.Add(control, nil, base.ZMQ_POLLIN)
		if err != nil {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}
	}

	requestProcessed, replyProcessed := false, false

	for state != proxyTerminated {
		//  Blocking wait initially only for 'ZMQ_POLLIN' - 'pollerWait' points to 'pollerIn'.
		//  If one of receiving end's queue is full ('ZMQ_POLLOUT' not available),
		//  'pollerWait' is pointed to 'pollerReceiveBlocked', 'pollerSendBlocked' or 'pollerBothBlocked'.
		rc, err = pollerWait.Wait(events[:nevents], -1)
		if rc < 0 && err == base.EAGAIN {
			rc = 0
			err = nil
		}
		if rc < 0 {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}

		//  Some of events waited for by 'pollerWait' have arrived, now poll for everything without blocking.
		rc, err = pollerAll.Wait(events[:nevents], 0)
		if rc < 0 && err == base.EAGAIN {
			rc = 0
			err = nil
		}
		if rc < 0 {
			proxyCleanup()
			return core.CloseAndReturn(&msg, err)
		}

		//  Process events.
		for i := 0; i < rc; i++ {
			if control != nil && events[i].Socket == control {
				err = proxyHandleControl(control, &state, &stats)
				if err != nil {
					proxyCleanup()
					return core.CloseAndReturn(&msg, err)
				}
				//  Setting rc to 0 ends the processing of the events.
				rc = 0
				continue
			}

			if events[i].Socket == frontend {
				frontendIn = (events[i].Events & base.ZMQ_POLLIN) != 0
				frontendOut = (events[i].Events & base.ZMQ_POLLOUT) != 0
			} else if events[i].Socket == backend {
				//  This 'if' needs to be after check for 'frontend' in order never
				//  to be reached in case frontend==backend, so we ensure backendIn=false in that case.
				backendIn = (events[i].Events & base.ZMQ_POLLIN) != 0
				backendOut = (events[i].Events & base.ZMQ_POLLOUT) != 0
			}
		}

		if state == proxyActive {
			//  Process a request, 'ZMQ_POLLIN' on 'frontend' and 'ZMQ_POLLOUT' on 'backend'.
			//  In case of frontend==backend there's no 'ZMQ_POLLOUT' event.
			if frontendIn && (backendOut || frontendEqualToBackend) {
				err = proxyForward(frontend, backend, capture, &msg,
					&stats.frontend.recv, &stats.backend.send)
				if err != nil {
					proxyCleanup()
					return core.CloseAndReturn(&msg, err)
				}
				requestProcessed = true
				frontendIn = false
				backendOut = false
			} else {
				requestProcessed = false
			}

			//  Process a reply, 'ZMQ_POLLIN' on 'backend' and 'ZMQ_POLLOUT' on 'frontend'.
			//  If 'frontend' and 'backend' are the same this is not needed because previous processing
			//  covers all of the cases. 'backendIn' is always false if frontend==backend due to
			//  design in 'for' event processing loop.
			if backendIn && frontendOut {
				err = proxyForward(backend, frontend, capture, &msg,
					&stats.backend.recv, &stats.frontend.send)
				if err != nil {
					proxyCleanup()
					return core.CloseAndReturn(&msg, err)
				}
				replyProcessed = true
				backendIn = false
				frontendOut = false
			} else {
				replyProcessed = false
			}

			if requestProcessed || replyProcessed {
				//  If request/reply is processed that means we had at least one 'ZMQ_POLLOUT' event.
				//  Enable corresponding 'ZMQ_POLLIN' for blocking wait if any was disabled.
				if pollerWait != pollerIn {
					if requestProcessed { //  'frontend' -> 'backend'
						if pollerWait == pollerBothBlocked {
							pollerWait = pollerSendBlocked
						} else if pollerWait == pollerReceiveBlocked ||
							pollerWait == pollerFrontendOnly {
							pollerWait = pollerIn
						}
					}
					if replyProcessed { //  'backend' -> 'frontend'
						if pollerWait == pollerBothBlocked {
							pollerWait = pollerReceiveBlocked
						} else if pollerWait == pollerSendBlocked ||
							pollerWait == pollerBackendOnly {
							pollerWait = pollerIn
						}
					}
				}
			} else {
				//  No requests have been processed, there were no 'ZMQ_POLLIN' with corresponding 'ZMQ_POLLOUT' events.
				//  That means that out queue(s) is/are full or one out queue is full and second one has no messages to process.
				//  Disable receiving 'ZMQ_POLLIN' for sockets for which there's no 'ZMQ_POLLOUT',
				//  or wait only on both 'backend''s or 'frontend''s 'ZMQ_POLLIN' and 'ZMQ_POLLOUT'.
				if frontendIn {
					if frontendOut {
						// If frontendIn and frontendOut are true, obviously backendIn and backendOut are both false.
						// In that case we need to wait for both 'ZMQ_POLLIN' and 'ZMQ_POLLOUT' only on 'backend'.
						// We'll never get here in case of frontend==backend because then frontendOut will always be false.
						pollerWait = pollerBackendOnly
					} else {
						if pollerWait == pollerSendBlocked {
							pollerWait = pollerBothBlocked
						} else if pollerWait == pollerIn {
							pollerWait = pollerReceiveBlocked
						}
					}
				}
				if backendIn {
					//  Will never be reached if frontend==backend, 'backendIn' will
					//  always be false due to design in 'for' event processing loop.
					if backendOut {
						// If backendIn and backendOut are true, obviously frontendIn and frontendOut are both false.
						// In that case we need to wait for both 'ZMQ_POLLIN' and 'ZMQ_POLLOUT' only on 'frontend'.
						pollerWait = pollerFrontendOnly
					} else {
						if pollerWait == pollerReceiveBlocked {
							pollerWait = pollerBothBlocked
						} else if pollerWait == pollerIn {
							pollerWait = pollerSendBlocked
						}
					}
				}
			}
		}
	}
	proxyCleanup()
	return core.CloseAndReturn(&msg, nil)
}

// TODO(port): zmq_poll based fallback (builds without ZMQ_HAVE_POLLER)

package engine

import (
	"strconv"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/codec"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/security"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// IStreamEngineBase is the set of methods of StreamEngineBase that the
// engines embedding it may override: those of IEngine and IPollEvents, its
// own hooks and Delete. They are called through vStreamEngineBase.
type IStreamEngineBase interface {
	core.IEngine
	core.IPollEvents

	//  Function to handle network disconnections.
	Error(reason core.IEngineErrorReason)

	DecodeAndPush(msg *core.Msg) error

	Handshake() bool
	PlugInternal()

	ProcessCommandMessage(msg *core.Msg) int
	ProducePingMessage(msg *core.Msg) error
	ProcessHeartbeatMessage(msg *core.Msg) int
	ProducePongMessage(msg *core.Msg) error

	Read(data []byte) (int, error)
	Write(data []byte) (int, error)

	Delete()
}

// StreamEngineBaseProperties holds the properties of a connection, from
// which the metadata of the received messages are built.
type StreamEngineBaseProperties = base.MetadataDict

const (
	// StreamEngineBaseHandshakeTimerId is the ID of the handshake timer.
	StreamEngineBaseHandshakeTimerId = 0x40

	//  Heartbeat stuff
	StreamEngineBaseHeartbeatIvlTimerId     = 0x80
	StreamEngineBaseHeartbeatTimeoutTimerId = 0x81
	StreamEngineBaseHeartbeatTtlTimerId     = 0x82
)

// StreamEngineBase is the common part of the stream engines. It implements
// IEngine. It handles any socket with SOCK_STREAM semantics,
// e.g. TCP socket or an UNIX domain socket.
type StreamEngineBase struct {
	//  Scratch variables whose address goes through interface calls (the
	//  encoder, the decoder): locals would escape, an allocation each.
	encBuf  []byte
	decSize int

	core.IoObject

	//  The embedding engine; the methods it may override are called
	//  through it.
	vStreamEngineBase IStreamEngineBase

	options core.Options

	//  inpos is the data not decoded yet, as a part of the buffer of the
	//  decoder (or of the greeting); insize is the number of bytes of it
	//  that were received.
	inpos   []byte
	insize  int
	decoder codec.IDecoder

	//  outpos is the data not written yet; outsize is the number of bytes
	//  of it that are to be written.
	outpos  []byte
	outsize int
	encoder codec.IEncoder

	//  The Mechanism embedded in the security mechanism; the methods the
	//  latter overrides are called through mechanism.VMechanism.
	mechanism *security.Mechanism

	//  Method values bound to this engine (for an overridable method,
	//  taken from vStreamEngineBase).
	nextMsg    func(msg *core.Msg) error
	processMsg func(msg *core.Msg) error

	//  Metadata to be attached to received messages. May be nil.
	metadata *base.Metadata

	//  True iff the engine couldn't consume the last decoded message.
	inputStopped bool

	//  True iff the engine doesn't have any message to encode.
	outputStopped bool

	//  Representation of the connected endpoints.
	endpointUriPair base.EndpointUriPair

	//  True is linger timer is running.
	hasHandshakeTimer bool

	//  Heartbeat stuff
	hasTtlTimer       bool
	hasTimeoutTimer   bool
	hasHeartbeatTimer bool

	peerAddress string

	//  Underlying socket.
	s base.Fd

	handle core.IoObjectHandle

	plugged bool

	//  When true, we are still trying to determine whether
	//  the peer is using versioned protocol, and if so, which
	//  version.  When false, normal message flow has started.
	handshaking bool

	txMsg core.Msg

	ioError bool

	//  The session this engine is attached to.
	session *core.SessionBase

	//  Socket
	socket *core.SocketBase

	//  Indicate if engine has an handshake stage, if it does, engine must call Session.EngineReady
	//  when handshake is completed.
	hasHandshakeStage bool

	//  The error of the last call of the engine that failed, which Error
	//  reports: Error has no error argument, so the engine records here
	//  the error of each of its calls that failed.
	err error
}

// SetVirtualStreamEngineBase records the embedding engine.
func (seb *StreamEngineBase) SetVirtualStreamEngineBase(v IStreamEngineBase) {
	seb.vStreamEngineBase = v
	seb.IoObject.SetVirtualIoObject(v)
}

func getPeerAddress(s base.Fd) string {
	var peerAddress string

	family := core.GetPeerIpAddress(s, &peerAddress)
	if family == 0 {
		peerAddress = ""
	} else if family == sys.AF_UNIX && sys.HavePeerCred {
		//  User, group and process; where the system gives no process
		//  (sys.HavePeerCredPid false), user and first group.
		uid, gid, pid, err := sys.PeerCred(s)
		if err == nil {
			buf := ":" + strconv.FormatUint(uint64(uid), 10) +
				":" + strconv.FormatUint(uint64(gid), 10) + ":"
			if sys.HavePeerCredPid {
				buf += strconv.FormatInt(int64(pid), 10)
			}
			peerAddress += buf
		}
	}

	return peerAddress
}

func (seb *StreamEngineBase) CtorStreamEngineBase(fd base.Fd, options *core.Options, endpointUriPair *base.EndpointUriPair, hasHandshakeStage bool) {
	seb.IoObject.CtorIoObject(nil)
	seb.SetVirtualStreamEngineBase(seb)
	seb.options = options.Copy()
	seb.inpos = nil
	seb.insize = 0
	seb.decoder = nil
	seb.outpos = nil
	seb.outsize = 0
	seb.encoder = nil
	seb.mechanism = nil
	seb.nextMsg = nil
	seb.processMsg = nil
	seb.metadata = nil
	seb.inputStopped = false
	seb.outputStopped = false
	seb.endpointUriPair = *endpointUriPair
	seb.hasHandshakeTimer = false
	seb.hasTtlTimer = false
	seb.hasTimeoutTimer = false
	seb.hasHeartbeatTimer = false
	seb.peerAddress = getPeerAddress(fd)
	seb.s = fd
	seb.handle = nil
	seb.plugged = false
	seb.handshaking = true
	seb.ioError = false
	seb.session = nil
	seb.socket = nil
	seb.hasHandshakeStage = hasHandshakeStage
	seb.err = nil

	rc := seb.txMsg.Init()
	base.ErrnoAssert(rc == 0, nil)

	//  Put the socket into non-blocking mode.
	base.UnblockSocket(seb.s)
}

func (seb *StreamEngineBase) Delete() {
	base.ZmqAssert(!seb.plugged)

	if seb.s != base.RetiredFd {
		err := sys.Close(seb.s)
		base.NoError(err)
		seb.s = base.RetiredFd
	}

	err := seb.txMsg.Close()
	base.NoError(err)

	//  Drop reference to metadata and destroy it if we are
	//  the only user.
	if seb.metadata != nil {
		if seb.metadata.DropRef() {
			seb.metadata = nil
		}
	}

	if seb.encoder != nil {
		seb.encoder.Delete()
		seb.encoder = nil
	}
	if seb.decoder != nil {
		seb.decoder.Delete()
		seb.decoder = nil
	}
	if seb.mechanism != nil {
		seb.mechanism.VMechanism.Delete()
		seb.mechanism = nil
	}

	seb.IoObject.Delete()
}

//  IEngine interface implementation.

func (seb *StreamEngineBase) HasHandshakeStage() bool {
	return seb.hasHandshakeStage
}

func (seb *StreamEngineBase) Plug(ioThread *core.IoThread, session *core.SessionBase) {
	base.ZmqAssert(!seb.plugged)
	seb.plugged = true

	//  Connect to session object.
	base.ZmqAssert(seb.session == nil)
	base.ZmqAssert(session != nil)
	seb.session = session
	seb.socket = seb.session.Socket()

	//  Connect to I/O threads poller object.
	seb.IoObject.Plug(ioThread)
	seb.handle = seb.AddFd(seb.s)
	seb.ioError = false

	seb.vStreamEngineBase.PlugInternal()
}

// Unplug unplugs the engine from the session.
func (seb *StreamEngineBase) Unplug() {
	base.ZmqAssert(seb.plugged)
	seb.plugged = false

	//  Cancel all timers.
	if seb.hasHandshakeTimer {
		seb.CancelTimer(StreamEngineBaseHandshakeTimerId)
		seb.hasHandshakeTimer = false
	}

	if seb.hasTtlTimer {
		seb.CancelTimer(StreamEngineBaseHeartbeatTtlTimerId)
		seb.hasTtlTimer = false
	}

	if seb.hasTimeoutTimer {
		seb.CancelTimer(StreamEngineBaseHeartbeatTimeoutTimerId)
		seb.hasTimeoutTimer = false
	}

	if seb.hasHeartbeatTimer {
		seb.CancelTimer(StreamEngineBaseHeartbeatIvlTimerId)
		seb.hasHeartbeatTimer = false
	}
	//  Cancel all fd subscriptions.
	if !seb.ioError {
		seb.RmFd(seb.handle)
	}

	//  Disconnect from I/O threads poller object.
	seb.IoObject.Unplug()

	seb.session = nil
}

func (seb *StreamEngineBase) Terminate() {
	seb.Unplug()
	seb.vStreamEngineBase.Delete()
}

//  IPollEvents interface implementation.

func (seb *StreamEngineBase) InEvent() {
	// ignore errors
	seb.InEventInternal()
}

func (seb *StreamEngineBase) InEventInternal() bool {
	base.ZmqAssert(!seb.ioError)

	//  If still handshaking, receive and process the greeting message.
	if seb.handshaking {
		if seb.vStreamEngineBase.Handshake() {
			//  Handshaking was successful.
			//  Switch into the normal message flow.
			seb.handshaking = false

			if seb.mechanism == nil && seb.hasHandshakeStage {
				seb.session.EngineReady()

				if seb.hasHandshakeTimer {
					seb.CancelTimer(StreamEngineBaseHandshakeTimerId)
					seb.hasHandshakeTimer = false
				}
			}
		} else {
			return false
		}
	}

	base.ZmqAssert(seb.decoder != nil)

	//  If there has been an I/O error, stop polling.
	if seb.inputStopped {
		seb.RmFd(seb.handle)
		seb.ioError = true
		return true // TODO or return false in this case too?
	}

	//  If there's no data to process in the buffer...
	if seb.insize == 0 {
		//  Retrieve the buffer and read as much data as possible.
		//  Note that buffer can be arbitrarily large. However, we assume
		//  the underlying TCP layer has fixed buffer size and thus the
		//  number of bytes read will be always limited.
		seb.decSize = 0
		seb.decoder.GetBuffer(&seb.inpos, &seb.decSize)
		bufsize := seb.decSize

		rc, err := seb.vStreamEngineBase.Read(seb.inpos[:bufsize])

		if err != nil {
			seb.err = err
			if err != base.EAGAIN {
				seb.vStreamEngineBase.Error(core.IEngineConnectionError)
				return false
			}
			return true
		}

		//  Adjust input size
		seb.insize = rc
		// Adjust buffer size to received bytes
		seb.decoder.ResizeBuffer(seb.insize)
	}

	var err error
	for seb.insize > 0 {
		seb.decSize = 0
		var rc int
		rc, err = seb.decoder.Decode(seb.inpos[:seb.insize], &seb.decSize)
		processed := seb.decSize
		base.ZmqAssert(processed <= seb.insize)
		seb.inpos = seb.inpos[processed:]
		seb.insize -= processed
		if rc == 0 || err != nil {
			break
		}
		err = seb.processMsg(seb.decoder.Msg())
		if err != nil {
			break
		}
	}

	//  Tear down the connection if we have failed to decode input data
	//  or the session has rejected the message.
	if err != nil {
		seb.err = err
		if err != base.EAGAIN {
			seb.vStreamEngineBase.Error(core.IEngineProtocolError)
			return false
		}
		seb.inputStopped = true
		seb.ResetPollin(seb.handle)
	}

	seb.session.Flush()
	return true
}

func (seb *StreamEngineBase) OutEvent() {
	base.ZmqAssert(!seb.ioError)

	//  If write buffer is empty, try to read new data from the encoder.
	if seb.outsize == 0 {
		//  Even when we stop polling as soon as there is no
		//  data to send, the poller may invoke OutEvent one
		//  more time due to 'speculative write' optimisation.
		if seb.encoder == nil {
			base.ZmqAssert(seb.handshaking)
			return
		}

		seb.outpos = nil
		seb.outsize = seb.encoder.Encode(&seb.outpos, 0)

		for seb.outsize < seb.options.OutBatchSize {
			err := seb.nextMsg(&seb.txMsg)
			if err != nil {
				seb.err = err
				//  WsEngine can cause an engine error and delete it, so
				//  bail out immediately to avoid use-after-free
				if err == base.ECONNRESET {
					return
				} else {
					break
				}
			}
			seb.encoder.LoadMsg(&seb.txMsg)
			//  _outpos + _outsize: the end of the batch (nil when
			//  outpos is nil), where the encoder appends.
			//  A field, not a local: its address goes through an
			//  interface call and a local would escape (an allocation
			//  per message).
			seb.encBuf = seb.outpos[seb.outsize:seb.outsize]
			n := seb.encoder.Encode(&seb.encBuf, seb.options.OutBatchSize-seb.outsize)
			bufptr := seb.encBuf
			seb.encBuf = nil
			base.ZmqAssert(n > 0)
			if seb.outpos == nil {
				seb.outpos = bufptr
			} else {
				//  The encoder wrote past the end of the slice (within
				//  its capacity): make the slice cover the whole batch.
				seb.outpos = seb.outpos[:seb.outsize+n]
			}
			seb.outsize += n
		}

		//  If there is no data to send, stop polling for output.
		if seb.outsize == 0 {
			seb.outputStopped = true
			seb.ResetPollout()
			return
		}
	}

	//  If there are any data to write in write buffer, write as much as
	//  possible to the socket. Note that amount of data to write can be
	//  arbitrarily large. However, we assume that underlying TCP layer has
	//  limited transmission buffer and thus the actual number of bytes
	//  written should be reasonably modest.
	nbytes, err := seb.vStreamEngineBase.Write(seb.outpos[:seb.outsize])

	//  IO error has occurred. We stop waiting for output events.
	//  The engine is not terminated until we detect input error;
	//  this is necessary to prevent losing incoming messages.
	if err != nil {
		seb.err = err
		seb.ResetPollout()
		return
	}

	seb.outpos = seb.outpos[nbytes:]
	seb.outsize -= nbytes

	//  If we are still handshaking and there are no data
	//  to send, stop polling for output.
	if seb.handshaking {
		if seb.outsize == 0 {
			seb.ResetPollout()
		}
	}
}

func (seb *StreamEngineBase) RestartOutput() {
	if seb.ioError {
		return
	}

	if seb.outputStopped {
		seb.SetPollout()
		seb.outputStopped = false
	}

	//  Speculative write: The assumption is that at the moment new message
	//  was sent by the user the socket is probably available for writing.
	//  Thus we try to write the data to socket avoiding polling for POLLOUT.
	//  Consequently, the latency should be better in request/reply scenarios.
	seb.vStreamEngineBase.OutEvent()
}

func (seb *StreamEngineBase) RestartInput() bool {
	base.ZmqAssert(seb.inputStopped)
	base.ZmqAssert(seb.session != nil)
	base.ZmqAssert(seb.decoder != nil)

	err := seb.processMsg(seb.decoder.Msg())
	if err != nil {
		seb.err = err
		if err == base.EAGAIN {
			seb.session.Flush()
		} else {
			seb.vStreamEngineBase.Error(core.IEngineProtocolError)
			return false
		}
		return true
	}

	for seb.insize > 0 {
		seb.decSize = 0
		var rc int
		rc, err = seb.decoder.Decode(seb.inpos[:seb.insize], &seb.decSize)
		processed := seb.decSize
		base.ZmqAssert(processed <= seb.insize)
		seb.inpos = seb.inpos[processed:]
		seb.insize -= processed
		if rc == 0 || err != nil {
			break
		}
		err = seb.processMsg(seb.decoder.Msg())
		if err != nil {
			break
		}
	}

	if err != nil {
		seb.err = err
	}

	if err == base.EAGAIN {
		seb.session.Flush()
	} else if seb.ioError {
		seb.vStreamEngineBase.Error(core.IEngineConnectionError)
		return false
	} else if err != nil {
		seb.vStreamEngineBase.Error(core.IEngineProtocolError)
		return false
	} else {
		seb.inputStopped = false
		seb.SetPollin()
		seb.session.Flush()

		//  Speculative read.
		if !seb.InEventInternal() {
			return false
		}
	}

	return true
}

func (seb *StreamEngineBase) NextHandshakeCommand(msg *core.Msg) error {
	base.ZmqAssert(seb.mechanism != nil)

	if seb.mechanism.VMechanism.Status() == security.MechanismReady {
		seb.MechanismReady()
		return seb.PullAndEncode(msg)
	}
	if seb.mechanism.VMechanism.Status() == security.MechanismError {
		return base.EPROTO
	}
	err := seb.mechanism.VMechanism.NextHandshakeCommand(msg)

	if err == nil {
		msg.SetFlags(core.MsgCommand)
	}

	return err
}

func (seb *StreamEngineBase) ProcessHandshakeCommand(msg *core.Msg) error {
	base.ZmqAssert(seb.mechanism != nil)
	err := seb.mechanism.VMechanism.ProcessHandshakeCommand(msg)
	if err == nil {
		if seb.mechanism.VMechanism.Status() == security.MechanismReady {
			seb.MechanismReady()
		} else if seb.mechanism.VMechanism.Status() == security.MechanismError {
			return base.EPROTO
		}
		if seb.outputStopped {
			seb.RestartOutput()
		}
	}

	return err
}

func (seb *StreamEngineBase) ZapMsgAvailable() {
	base.ZmqAssert(seb.mechanism != nil)

	err := seb.mechanism.VMechanism.ZapMsgAvailable()
	if err != nil {
		seb.err = err
		seb.vStreamEngineBase.Error(core.IEngineProtocolError)
		return
	}
	if seb.inputStopped {
		if !seb.RestartInput() {
			return
		}
	}
	if seb.outputStopped {
		seb.RestartOutput()
	}
}

func (seb *StreamEngineBase) Endpoint() *base.EndpointUriPair {
	return &seb.endpointUriPair
}

func (seb *StreamEngineBase) MechanismReady() {
	if seb.options.HeartbeatInterval > 0 && !seb.hasHeartbeatTimer {
		seb.AddTimer(seb.options.HeartbeatInterval, StreamEngineBaseHeartbeatIvlTimerId)
		seb.hasHeartbeatTimer = true
	}

	if seb.hasHandshakeStage {
		seb.session.EngineReady()
	}

	flushSession := false

	if seb.options.RecvRoutingId {
		var routingId core.Msg
		seb.mechanism.PeerRoutingId(&routingId)
		err := seb.session.VSessionBase.PushMsg(&routingId)
		if err == base.EAGAIN {
			// If the write is failing at this stage with
			// an EAGAIN the pipe must be being shut down,
			// so we can just bail out of the routing id set.
			return
		}
		base.NoError(err)
		flushSession = true
	}

	if seb.options.RouterNotify&base.ZMQ_NOTIFY_CONNECT != 0 {
		var connectNotification core.Msg
		connectNotification.Init()
		err := seb.session.VSessionBase.PushMsg(&connectNotification)
		if err == base.EAGAIN {
			// If the write is failing at this stage with
			// an EAGAIN the pipe must be being shut down,
			// so we can just bail out of the notification.
			return
		}
		base.NoError(err)
		flushSession = true
	}

	if flushSession {
		seb.session.Flush()
	}

	seb.nextMsg = seb.PullAndEncode
	seb.processMsg = seb.WriteCredential

	//  Compile metadata.
	properties := StreamEngineBaseProperties{}
	seb.InitProperties(properties)

	//  Add ZAP properties.
	//  (A property that is already set keeps its value.)
	zapProperties := seb.mechanism.ZapProperties()
	for name, value := range zapProperties {
		if _, found := properties[name]; !found {
			properties[name] = value
		}
	}

	//  Add ZMTP properties.
	zmtpProperties := seb.mechanism.ZmtpProperties()
	for name, value := range zmtpProperties {
		if _, found := properties[name]; !found {
			properties[name] = value
		}
	}

	base.ZmqAssert(seb.metadata == nil)
	if len(properties) != 0 {
		seb.metadata = base.NewMetadata(properties)
	}

	if seb.hasHandshakeTimer {
		seb.CancelTimer(StreamEngineBaseHandshakeTimerId)
		seb.hasHandshakeTimer = false
	}

	seb.socket.EventHandshakeSucceeded(&seb.endpointUriPair, 0)
}

func (seb *StreamEngineBase) WriteCredential(msg *core.Msg) error {
	base.ZmqAssert(seb.mechanism != nil)
	base.ZmqAssert(seb.session != nil)

	credential := seb.mechanism.UserId()
	if credential.Size() > 0 {
		var credentialMsg core.Msg
		err := credentialMsg.InitSize(credential.Size())
		base.ZmqAssert(err == nil)
		copy(credentialMsg.Data(), credential.Data())
		credentialMsg.SetFlags(core.MsgCredential)
		err = seb.session.VSessionBase.PushMsg(&credentialMsg)
		if err != nil {
			closeErr := credentialMsg.Close()
			base.NoError(closeErr)
			return err
		}
	}
	seb.processMsg = seb.vStreamEngineBase.DecodeAndPush
	return seb.vStreamEngineBase.DecodeAndPush(msg)
}

func (seb *StreamEngineBase) PullAndEncode(msg *core.Msg) error {
	base.ZmqAssert(seb.mechanism != nil)

	if err := seb.session.VSessionBase.PullMsg(msg); err != nil {
		return err
	}
	if err := seb.mechanism.VMechanism.Encode(msg); err != nil {
		return err
	}
	return nil
}

func (seb *StreamEngineBase) DecodeAndPush(msg *core.Msg) error {
	base.ZmqAssert(seb.mechanism != nil)

	if err := seb.mechanism.VMechanism.Decode(msg); err != nil {
		return err
	}

	if seb.hasTimeoutTimer {
		seb.hasTimeoutTimer = false
		seb.CancelTimer(StreamEngineBaseHeartbeatTimeoutTimerId)
	}

	if seb.hasTtlTimer {
		seb.hasTtlTimer = false
		seb.CancelTimer(StreamEngineBaseHeartbeatTtlTimerId)
	}

	if msg.Flags()&core.MsgCommand != 0 {
		seb.vStreamEngineBase.ProcessCommandMessage(msg)
	}

	if seb.metadata != nil {
		msg.SetMetadata(seb.metadata)
	}
	if err := seb.session.VSessionBase.PushMsg(msg); err != nil {
		if err == base.EAGAIN {
			seb.processMsg = seb.PushOneThenDecodeAndPush
		}
		return err
	}
	return nil
}

func (seb *StreamEngineBase) PushOneThenDecodeAndPush(msg *core.Msg) error {
	err := seb.session.VSessionBase.PushMsg(msg)
	if err == nil {
		seb.processMsg = seb.vStreamEngineBase.DecodeAndPush
	}
	return err
}

func (seb *StreamEngineBase) PullMsgFromSession(msg *core.Msg) error {
	return seb.session.VSessionBase.PullMsg(msg)
}

func (seb *StreamEngineBase) PushMsgToSession(msg *core.Msg) error {
	return seb.session.VSessionBase.PushMsg(msg)
}

// Error is the function to handle network disconnections.
func (seb *StreamEngineBase) Error(reason core.IEngineErrorReason) {
	base.ZmqAssert(seb.session != nil)

	if (seb.options.RouterNotify&base.ZMQ_NOTIFY_DISCONNECT) != 0 && !seb.handshaking {
		// For router sockets with disconnect notification, rollback
		// any incomplete message in the pipe, and push the disconnect
		// notification message.
		seb.session.Rollback()

		var disconnectNotification core.Msg
		disconnectNotification.Init()
		if err := seb.session.VSessionBase.PushMsg(&disconnectNotification); err != nil {
			seb.err = err
		}
	}

	// protocol errors have been signaled already at the point where they occurred
	if reason != core.IEngineProtocolError &&
		(seb.mechanism == nil ||
			seb.mechanism.VMechanism.Status() == security.MechanismHandshaking) {
		err := seb.err
		seb.socket.EventHandshakeFailedNoDetail(&seb.endpointUriPair, err)
		// special case: connecting to non-ZMTP process which immediately drops connection,
		// or which never responds with greeting, should be treated as a protocol error
		// (i.e. stop reconnect)
		if (reason == core.IEngineConnectionError || reason == core.IEngineTimeoutError) &&
			(seb.options.ReconnectStop&
				base.ZMQ_RECONNECT_STOP_HANDSHAKE_FAILED) != 0 {
			reason = core.IEngineProtocolError
		}
	}

	seb.socket.EventDisconnected(&seb.endpointUriPair, seb.s)
	seb.session.Flush()
	seb.session.EngineError(
		!seb.handshaking &&
			(seb.mechanism == nil ||
				seb.mechanism.VMechanism.Status() != security.MechanismHandshaking),
		reason)
	seb.Unplug()
	seb.vStreamEngineBase.Delete()
}

func (seb *StreamEngineBase) SetHandshakeTimer() {
	base.ZmqAssert(!seb.hasHandshakeTimer)

	if seb.options.HandshakeIvl > 0 {
		seb.AddTimer(seb.options.HandshakeIvl, StreamEngineBaseHandshakeTimerId)
		seb.hasHandshakeTimer = true
	}
}

func (seb *StreamEngineBase) InitProperties(properties StreamEngineBaseProperties) bool {
	if seb.peerAddress == "" {
		return false
	}
	//  (ZMQ_MAP_INSERT_OR_EMPLACE keeps the value of a key that is already
	//  there.)
	if _, found := properties[base.ZMQ_MSG_PROPERTY_PEER_ADDRESS]; !found {
		properties[base.ZMQ_MSG_PROPERTY_PEER_ADDRESS] = seb.peerAddress
	}

	//  Private property to support deprecated SRCFD
	fdString := strconv.Itoa(int(seb.s))
	if _, found := properties["__fd"]; !found {
		properties["__fd"] = fdString
	}
	return true
}

func (seb *StreamEngineBase) TimerEvent(id int) {
	if id == StreamEngineBaseHandshakeTimerId {
		seb.hasHandshakeTimer = false
		//  handshake timer expired before handshake completed, so engine fail
		seb.vStreamEngineBase.Error(core.IEngineTimeoutError)
	} else if id == StreamEngineBaseHeartbeatIvlTimerId {
		seb.nextMsg = seb.vStreamEngineBase.ProducePingMessage
		seb.vStreamEngineBase.OutEvent()
		seb.AddTimer(seb.options.HeartbeatInterval, StreamEngineBaseHeartbeatIvlTimerId)
	} else if id == StreamEngineBaseHeartbeatTtlTimerId {
		seb.hasTtlTimer = false
		seb.vStreamEngineBase.Error(core.IEngineTimeoutError)
	} else if id == StreamEngineBaseHeartbeatTimeoutTimerId {
		seb.hasTimeoutTimer = false
		seb.vStreamEngineBase.Error(core.IEngineTimeoutError)
	} else {
		// There are no other valid timer ids!
		base.ZmqAssert(false)
	}
}

func (seb *StreamEngineBase) Read(data []byte) (int, error) {
	rc, err := core.TcpRead(seb.s, data)

	if rc == 0 {
		// connection closed by peer
		return -1, base.EPIPE
	}

	return rc, err
}

func (seb *StreamEngineBase) Write(data []byte) (int, error) {
	return core.TcpWrite(seb.s, data)
}

//  Default implementations of the hooks the engines may override.

func (seb *StreamEngineBase) Handshake() bool {
	return true
}

func (seb *StreamEngineBase) PlugInternal() {
}

func (seb *StreamEngineBase) ProcessCommandMessage(msg *core.Msg) int {
	return -1
}

func (seb *StreamEngineBase) ProducePingMessage(msg *core.Msg) error {
	return base.EPROTO
}

func (seb *StreamEngineBase) ProcessHeartbeatMessage(msg *core.Msg) int {
	return -1
}

func (seb *StreamEngineBase) ProducePongMessage(msg *core.Msg) error {
	return base.EPROTO
}

// ResetPollout stops polling the engine's socket for output.
func (seb *StreamEngineBase) ResetPollout() {
	seb.IoObject.ResetPollout(seb.handle)
}

// SetPollout starts polling the engine's socket for output.
func (seb *StreamEngineBase) SetPollout() {
	seb.IoObject.SetPollout(seb.handle)
}

// SetPollin starts polling the engine's socket for input.
func (seb *StreamEngineBase) SetPollin() {
	seb.IoObject.SetPollin(seb.handle)
}

// SetPeerAddress replaces the peer address taken from the socket by the
// constructor. The wss engine runs on one end of a socketpair
// (see transport/ws/wss_engine.go) and gives the address of the TCP peer,
// for ZAP and the Peer-Address property.
func (seb *StreamEngineBase) SetPeerAddress(peerAddress string) {
	seb.peerAddress = peerAddress
}

func (seb *StreamEngineBase) Session() *core.SessionBase {
	return seb.session
}

func (seb *StreamEngineBase) Socket() *core.SocketBase {
	return seb.socket
}

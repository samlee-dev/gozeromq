package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// Pipepair creates a pipepair for bi-directional transfer of messages.
// First HWM is for messages passed from first pipe to the second pipe.
// Second HWM is for messages passed from second pipe to the first pipe.
// Delay specifies how the pipe behaves when the peer terminates. If true
// pipe receives all the pending messages before terminating, otherwise it
// terminates straight away.
// If conflate is true, only the most recently arrived message could be
// read (older messages are discarded)
func Pipepair(parents [2]*Object, pipes *[2]*Pipe, hwms [2]int, conflate [2]bool) int {
	//   Creates two pipe objects. These objects are connected by two ypipes,
	//   each to pass messages in one direction.

	var upipe1 base.YpipeBase[Msg]
	if conflate[0] {
		upipe1 = NewYpipeConflate()
	} else {
		upipe1 = base.NewYpipe[Msg](base.MessagePipeGranularity)
	}

	var upipe2 base.YpipeBase[Msg]
	if conflate[1] {
		upipe2 = NewYpipeConflate()
	} else {
		upipe2 = base.NewYpipe[Msg](base.MessagePipeGranularity)
	}

	pipes[0] = NewPipe(parents[0], upipe1, upipe2, hwms[1], hwms[0], conflate[0])
	pipes[1] = NewPipe(parents[1], upipe2, upipe1, hwms[0], hwms[1], conflate[1])

	pipes[0].SetPeer(pipes[1])
	pipes[1].SetPeer(pipes[0])

	return 0
}

// SendRoutingId writes the routing id of options to the pipe and flushes it.
func SendRoutingId(pipe *Pipe, options *Options) {
	var id Msg
	err := id.InitSize(int(options.RoutingIdSize))
	base.NoError(err)
	copy(id.Data(), options.RoutingId[:options.RoutingIdSize])
	id.SetFlags(MsgRoutingId)
	written := pipe.Write(&id)
	base.ZmqAssert(written)
	pipe.Flush()
}

// SendHelloMsg writes the hello message of options to the pipe and flushes it.
func SendHelloMsg(pipe *Pipe, options *Options) {
	var hello Msg
	err := hello.InitBuffer(options.helloMsg)
	base.NoError(err)
	written := pipe.Write(&hello)
	base.ZmqAssert(written)
	pipe.Flush()
}

// IPipeEvents is the sink of the events a Pipe raises.
type IPipeEvents interface {
	ReadActivated(pipe *Pipe)
	WriteActivated(pipe *Pipe)
	Hiccuped(pipe *Pipe)
	PipeTerminated(pipe *Pipe)
}

// pipeState holds the states of the pipe endpoint:
// PipeActive: common state before any termination begins,
// PipeDelimiterReceived: delimiter was read from pipe before
// term command was received,
// PipeWaitingForDelimiter: term command was already received
// from the peer but there are still pending messages to read,
// PipeTermAckSent: all pending messages were already read and
// all we are waiting for is ack from the peer,
// PipeTermReqSent1: 'terminate' was explicitly called by the user,
// PipeTermReqSent2: user called 'terminate' and then we've got
// term command from the peer as well.
type pipeState int

const (
	PipeActive pipeState = iota
	PipeDelimiterReceived
	PipeWaitingForDelimiter
	PipeTermAckSent
	PipeTermReqSent1
	PipeTermReqSent2
)

// Pipe is one end of a pipepair: a bi-directional message pipe between two
// objects.
//
// Note that pipe can be stored in three different arrays. The array of
// inbound pipes (1), the array of outbound pipes (2) and the generic array
// of pipes to be deallocated (3), hence the three ArrayItem fields.
type Pipe struct {
	Object
	arrayItem1 base.ArrayItem
	arrayItem2 base.ArrayItem
	arrayItem3 base.ArrayItem

	//  Underlying lock-free pipes for both directions.
	inPipe  base.YpipeBase[Msg]
	outPipe base.YpipeBase[Msg]

	//  Can the pipe be read from / written to?
	inActive  bool
	outActive bool

	//  High watermark for the outbound pipe.
	hwm int

	//  Low watermark for the inbound pipe.
	lwm int

	// boosts for high and low watermarks, used with inproc sockets so hwm are sum of send and recv hmws on each side of pipe
	inHwmBoost  int
	outHwmBoost int

	//  Number of messages read and written so far.
	msgsRead    uint64
	msgsWritten uint64

	//  Last received peer's msgsRead. The actual number in the peer
	//  can be higher at the moment.
	peersMsgsRead uint64

	//  The pipe object on the other side of the pipepair.
	peer *Pipe

	//  Sink to send events to.
	sink IPipeEvents

	state pipeState

	//  If true, we receive all the pending inbound messages before
	//  terminating. If false, we terminate immediately when the peer
	//  asks us to.
	delay bool

	//  Routing id of the writer. Used uniquely by the reader side.
	routerSocketRoutingId base.Blob

	//  Routing id of the writer. Used uniquely by the reader side.
	serverSocketRoutingId int

	conflate bool

	// The endpoints of this pipe.
	endpointPair base.EndpointUriPair

	// Disconnect msg
	disconnectMsg Msg
}

// PipeArrayItem1 is the accessor to give to an Array[Pipe] of inbound pipes.
func PipeArrayItem1(pipe *Pipe) *base.ArrayItem { return &pipe.arrayItem1 }

// PipeArrayItem2 is the accessor to give to an Array[Pipe] of outbound pipes.
func PipeArrayItem2(pipe *Pipe) *base.ArrayItem { return &pipe.arrayItem2 }

// PipeArrayItem3 is the accessor to give to an Array[Pipe] of pipes to be
// deallocated.
func PipeArrayItem3(pipe *Pipe) *base.ArrayItem { return &pipe.arrayItem3 }

// NewPipe: constructor is private. Pipe can only be created using pipepair
// function.
func NewPipe(parent *Object, inpipe base.YpipeBase[Msg], outpipe base.YpipeBase[Msg], inhwm int, outhwm int, conflate bool) *Pipe {
	p := &Pipe{}
	p.CtorPipe(parent, inpipe, outpipe, inhwm, outhwm, conflate)
	return p
}

func (p *Pipe) CtorPipe(parent *Object, inpipe base.YpipeBase[Msg], outpipe base.YpipeBase[Msg], inhwm int, outhwm int, conflate bool) {
	p.Object.CtorObjectParent(parent)
	p.arrayItem1.CtorArrayItem()
	p.arrayItem2.CtorArrayItem()
	p.arrayItem3.CtorArrayItem()
	p.SetVirtualObject(p)
	p.inPipe = inpipe
	p.outPipe = outpipe
	p.inActive = true
	p.outActive = true
	p.hwm = outhwm
	p.lwm = pipeComputeLwm(inhwm)
	p.inHwmBoost = -1
	p.outHwmBoost = -1
	p.msgsRead = 0
	p.msgsWritten = 0
	p.peersMsgsRead = 0
	p.peer = nil
	p.sink = nil
	p.state = PipeActive
	p.delay = true
	p.serverSocketRoutingId = 0
	p.conflate = conflate

	p.disconnectMsg.Init()
}

// Delete: destructor is private. Pipe objects destroy themselves.
func (p *Pipe) Delete() {
	p.disconnectMsg.Close()
	p.Object.Delete()
}

// setPeer: pipepair uses this function to let us know about the peer pipe
// object.
func (p *Pipe) SetPeer(peer *Pipe) {
	//  Peer can be set once only.
	base.ZmqAssert(p.peer == nil)
	p.peer = peer
}

// SetEventSink specifies the object to send events to.
func (p *Pipe) SetEventSink(sink IPipeEvents) {
	// Sink can be set once only.
	base.ZmqAssert(p.sink == nil)
	p.sink = sink
}

//  Pipe endpoint can store an routing ID to be used by its clients.

func (p *Pipe) SetServerSocketRoutingId(serverSocketRoutingId uint32) {
	p.serverSocketRoutingId = int(serverSocketRoutingId)
}

func (p *Pipe) ServerSocketRoutingId() uint32 {
	return uint32(p.serverSocketRoutingId)
}

//  Pipe endpoint can store an opaque ID to be used by its clients.

func (p *Pipe) SetRouterSocketRoutingId(routerSocketRoutingId *base.Blob) {
	p.routerSocketRoutingId.SetDeepCopy(routerSocketRoutingId)
}

func (p *Pipe) RoutingId() *base.Blob {
	return &p.routerSocketRoutingId
}

// CheckRead returns true if there is at least one message to read in the
// pipe.
func (p *Pipe) CheckRead() bool {
	if !p.inActive {
		return false
	}
	if p.state != PipeActive && p.state != PipeWaitingForDelimiter {
		return false
	}

	//  Check if there's an item in the pipe.
	if !p.inPipe.CheckRead() {
		p.inActive = false
		return false
	}

	//  If the next item in the pipe is message delimiter,
	//  initiate termination process.
	if p.inPipe.Probe(pipeIsDelimiter) {
		var msg Msg
		ok := p.inPipe.Read(&msg)
		base.ZmqAssert(ok)
		p.ProcessDelimiter()
		return false
	}

	return true
}

// Read reads a message to the underlying pipe.
func (p *Pipe) Read(msg *Msg) bool {
	if !p.inActive {
		return false
	}
	if p.state != PipeActive && p.state != PipeWaitingForDelimiter {
		return false
	}

	for {
		if !p.inPipe.Read(msg) {
			p.inActive = false
			return false
		}

		//  If this is a credential, ignore it and receive next message.
		if msg.IsCredential() {
			err := msg.Close()
			base.ZmqAssert(err == nil)
		} else {
			break
		}
	}

	//  If delimiter was read, start termination process of the pipe.
	if msg.IsDelimiter() {
		p.ProcessDelimiter()
		return false
	}

	if msg.Flags()&MsgMore == 0 && !msg.IsRoutingId() {
		p.msgsRead++
	}

	if p.lwm > 0 && p.msgsRead%uint64(p.lwm) == 0 {
		p.SendActivateWrite(p.peer, p.msgsRead)
	}

	return true
}

// CheckWrite checks whether messages can be written to the pipe. If the pipe
// is closed or if writing the message would cause high watermark the
// function returns false.
func (p *Pipe) CheckWrite() bool {
	if !p.outActive || p.state != PipeActive {
		return false
	}

	full := !p.CheckHwm()

	if full {
		p.outActive = false
		return false
	}

	return true
}

// Write writes a message to the underlying pipe. Returns false if the
// message does not pass CheckWrite. If false, the message object retains
// ownership of its message buffer.
func (p *Pipe) Write(msg *Msg) bool {
	if !p.CheckWrite() {
		return false
	}

	more := msg.Flags()&MsgMore != 0
	isRoutingId := msg.IsRoutingId()
	p.outPipe.Write(msg, more)
	if !more && !isRoutingId {
		p.msgsWritten++
	}

	return true
}

// Rollback removes unfinished parts of the outbound message from the pipe.
func (p *Pipe) Rollback() {
	//  Remove incomplete message from the outbound pipe.
	var msg Msg
	if p.outPipe != nil {
		for p.outPipe.Unwrite(&msg) {
			base.ZmqAssert(msg.Flags()&MsgMore != 0)
			err := msg.Close()
			base.NoError(err)
		}
	}
}

// Flush flushes the messages downstream.
func (p *Pipe) Flush() {
	//  The peer does not exist anymore at this point.
	if p.state == PipeTermAckSent {
		return
	}

	if p.outPipe != nil && !p.outPipe.Flush() {
		p.SendActivateRead(p.peer)
	}
}

//  Command handlers.

func (p *Pipe) ProcessActivateRead() {
	if !p.inActive && (p.state == PipeActive || p.state == PipeWaitingForDelimiter) {
		p.inActive = true
		p.sink.ReadActivated(p)
	}
}

func (p *Pipe) ProcessActivateWrite(msgsRead uint64) {
	//  Remember the peer's message sequence number.
	p.peersMsgsRead = msgsRead

	if !p.outActive && p.state == PipeActive {
		p.outActive = true
		p.sink.WriteActivated(p)
	}
}

func (p *Pipe) ProcessHiccup(pipe base.YpipeBase[Msg]) {
	//  Destroy old outpipe. Note that the read end of the pipe was already
	//  migrated to this thread.
	base.ZmqAssert(p.outPipe != nil)
	p.outPipe.Flush()
	var msg Msg
	for p.outPipe.Read(&msg) {
		if msg.Flags()&MsgMore == 0 {
			p.msgsWritten--
		}
		err := msg.Close()
		base.NoError(err)
	}
	pipeDeleteUpipe(p.outPipe)
	p.outPipe = nil

	//  Plug in the new outpipe.
	base.ZmqAssert(pipe != nil)
	p.outPipe = pipe
	p.outActive = true

	//  If appropriate, notify the user about the hiccup.
	if p.state == PipeActive {
		p.sink.Hiccuped(p)
	}
}

func (p *Pipe) ProcessPipeTerm() {
	base.ZmqAssert(p.state == PipeActive || p.state == PipeDelimiterReceived ||
		p.state == PipeTermReqSent1)

	//  This is the simple case of peer-induced termination. If there are no
	//  more pending messages to read, or if the pipe was configured to drop
	//  pending messages, we can move directly to the PipeTermAckSent state.
	//  Otherwise we'll hang up in PipeWaitingForDelimiter state till all
	//  pending messages are read.
	if p.state == PipeActive {
		if p.delay {
			p.state = PipeWaitingForDelimiter
		} else {
			p.state = PipeTermAckSent
			p.outPipe = nil
			p.SendPipeTermAck(p.peer)
		}
	} else if p.state == PipeDelimiterReceived {
		//  Delimiter happened to arrive before the term command. Now we have the
		//  term command as well, so we can move straight to PipeTermAckSent state.
		p.state = PipeTermAckSent
		p.outPipe = nil
		p.SendPipeTermAck(p.peer)
	} else if p.state == PipeTermReqSent1 {
		//  This is the case where both ends of the pipe are closed in parallel.
		//  We simply reply to the request by ack and continue waiting for our
		//  own ack.
		p.state = PipeTermReqSent2
		p.outPipe = nil
		p.SendPipeTermAck(p.peer)
	}
}

func (p *Pipe) ProcessPipeTermAck() {
	//  Notify the user that all the references to the pipe should be dropped.
	base.ZmqAssert(p.sink != nil)
	p.sink.PipeTerminated(p)

	//  In PipeTermAckSent and PipeTermReqSent2 states there's nothing to do.
	//  Simply deallocate the pipe. In term_req_sent1 state we have to ack
	//  the peer before deallocating this side of the pipe.
	//  All the other states are invalid.
	if p.state == PipeTermReqSent1 {
		p.outPipe = nil
		p.SendPipeTermAck(p.peer)
	} else {
		base.ZmqAssert(p.state == PipeTermAckSent || p.state == PipeTermReqSent2)
	}

	//  We'll deallocate the inbound pipe, the peer will deallocate the outbound
	//  pipe (which is an inbound pipe from its point of view).
	//  First, delete all the unread messages in the pipe. We have to do it by
	//  hand because Msg doesn't have automatic destructor. Then deallocate
	//  the ypipe itself.

	if !p.conflate {
		var msg Msg
		for p.inPipe.Read(&msg) {
			err := msg.Close()
			base.NoError(err)
		}
	}

	pipeDeleteUpipe(p.inPipe)
	p.inPipe = nil

	//  Deallocate the pipe object
	p.Delete()
}

func (p *Pipe) ProcessPipeHwm(inhwm int, outhwm int) {
	p.SetHwms(inhwm, outhwm)
}

// SetNodelay ensures that the next time the peer side terminates, it won't
// wait for the pipe to be drained.
func (p *Pipe) SetNodelay() {
	p.delay = false
}

// Terminate asks pipe to terminate. The termination will happen
// asynchronously and user will be notified about actual deallocation by
// 'terminated' event. If delay is true, the pending messages will be
// processed before actual shutdown.
func (p *Pipe) Terminate(delay bool) {
	//  Overload the value specified at pipe creation.
	p.delay = delay

	//  If terminate was already called, we can ignore the duplicate invocation.
	if p.state == PipeTermReqSent1 || p.state == PipeTermReqSent2 {
		return
	}
	//  If the pipe is in the final phase of async termination, it's going to
	//  closed anyway. No need to do anything special here.
	if p.state == PipeTermAckSent {
		return
	}
	//  The simple sync termination case. Ask the peer to terminate and wait
	//  for the ack.
	if p.state == PipeActive {
		p.SendPipeTerm(p.peer)
		p.state = PipeTermReqSent1
	} else if p.state == PipeWaitingForDelimiter && !p.delay {
		//  There are still pending messages available, but the user calls
		//  'terminate'. We can act as if all the pending messages were read.

		//  Drop any unfinished outbound messages.
		p.Rollback()
		p.outPipe = nil
		p.SendPipeTermAck(p.peer)
		p.state = PipeTermAckSent
	} else if p.state == PipeWaitingForDelimiter {
		//  If there are pending messages still available, do nothing.
	} else if p.state == PipeDelimiterReceived {
		//  We've already got delimiter, but not term command yet. We can ignore
		//  the delimiter and ack synchronously terminate as if we were in
		//  active state.
		p.SendPipeTerm(p.peer)
		p.state = PipeTermReqSent1
	} else {
		//  There are no other states.
		base.ZmqAssert(false)
	}

	//  Stop outbound flow of messages.
	p.outActive = false

	if p.outPipe != nil {
		//  Drop any unfinished outbound messages.
		p.Rollback()

		//  Write the delimiter into the pipe. Note that watermarks are not
		//  checked; thus the delimiter can be written even when the pipe is full.
		var msg Msg
		msg.InitDelimiter()
		p.outPipe.Write(&msg, false)
		p.Flush()
	}
}

// pipeIsDelimiter returns true if the message is delimiter; false otherwise.
func pipeIsDelimiter(msg *Msg) bool {
	return msg.IsDelimiter()
}

// pipeComputeLwm computes appropriate low watermark from the given high
// watermark.
func pipeComputeLwm(hwm int) int {
	//  Compute the low water mark. Following point should be taken
	//  into consideration:
	//
	//  1. LWM has to be less than HWM.
	//  2. LWM cannot be set to very low value (such as zero) as after filling
	//     the queue it would start to refill only after all the messages are
	//     read from it and thus unnecessarily hold the progress back.
	//  3. LWM cannot be set to very high value (such as HWM-1) as it would
	//     result in lock-step filling of the queue - if a single message is
	//     read from a full queue, writer thread is resumed to write exactly one
	//     message to the queue and go back to sleep immediately. This would
	//     result in low performance.
	//
	//  Given the 3. it would be good to keep HWM and LWM as far apart as
	//  possible to reduce the thread switching overhead to almost zero.
	//  Let's make LWM 1/2 of HWM.
	result := (hwm + 1) / 2

	return result
}

// pipeDeleteUpipe deletes an underlying pipe. YpipeBase has no Delete
// method, so this switches on the implementation; YpipeConflate releases the
// messages its Dbuffer still holds.
func pipeDeleteUpipe(upipe base.YpipeBase[Msg]) {
	switch p := upipe.(type) {
	case *YpipeConflate:
		p.Delete()
	case *base.Ypipe[Msg]:
		p.Delete()
	}
}

// processDelimiter is the handler for delimiter read from the pipe.
func (p *Pipe) ProcessDelimiter() {
	base.ZmqAssert(p.state == PipeActive || p.state == PipeWaitingForDelimiter)

	if p.state == PipeActive {
		p.state = PipeDelimiterReceived
	} else {
		p.Rollback()
		p.outPipe = nil
		p.SendPipeTermAck(p.peer)
		p.state = PipeTermAckSent
	}
}

// Hiccup temporarily disconnects the inbound message stream and drops all
// the messages on the fly. Causes 'hiccuped' event to be generated in the
// peer.
func (p *Pipe) Hiccup() {
	//  If termination is already under way do nothing.
	if p.state != PipeActive {
		return
	}

	//  We'll drop the pointer to the inpipe. From now on, the peer is
	//  responsible for deallocating it.

	//  Create new inpipe.
	if p.conflate {
		p.inPipe = NewYpipeConflate()
	} else {
		p.inPipe = base.NewYpipe[Msg](base.MessagePipeGranularity)
	}

	p.inActive = true

	//  Notify the peer about the hiccup.
	p.SendHiccup(p.peer, p.inPipe)
}

// SetHwms sets the high water marks.
func (p *Pipe) SetHwms(inhwm int, outhwm int) {
	in := inhwm + max(p.inHwmBoost, 0)
	out := outhwm + max(p.outHwmBoost, 0)

	// if either send or recv side has hwm <= 0 it means infinite so we should set hwms infinite
	if inhwm <= 0 || p.inHwmBoost == 0 {
		in = 0
	}

	if outhwm <= 0 || p.outHwmBoost == 0 {
		out = 0
	}

	p.lwm = pipeComputeLwm(in)
	p.hwm = out
}

// SetHwmsBoost sets the boost to high water marks, used by inproc sockets so
// total hwm are sum of connect and bind sockets watermarks.
func (p *Pipe) SetHwmsBoost(inhwmboost int, outhwmboost int) {
	p.inHwmBoost = inhwmboost
	p.outHwmBoost = outhwmboost
}

// CheckHwm returns true if HWM is not reached.
func (p *Pipe) CheckHwm() bool {
	full := p.hwm > 0 && p.msgsWritten-p.peersMsgsRead >= uint64(p.hwm)
	return !full
}

// SendHwmsToPeer sends command to peer for notify the change of hwm.
func (p *Pipe) SendHwmsToPeer(inhwm int, outhwm int) {
	p.SendPipeHwm(p.peer, inhwm, outhwm)
}

func (p *Pipe) SetEndpointPair(endpointPair base.EndpointUriPair) {
	p.endpointPair = endpointPair
}

func (p *Pipe) EndpointPair() *base.EndpointUriPair {
	return &p.endpointPair
}

func (p *Pipe) SendStatsToPeer(socketBase *Own) {
	ep := new(base.EndpointUriPair)
	*ep = p.endpointPair
	p.SendPipePeerStats(p.peer, p.msgsWritten-p.peersMsgsRead, socketBase, ep)
}

func (p *Pipe) ProcessPipePeerStats(queueCount uint64, socketBase *Own, endpointPair *base.EndpointUriPair) {
	p.SendPipeStatsPublish(socketBase, queueCount,
		p.msgsWritten-p.peersMsgsRead, endpointPair)
}

func (p *Pipe) SendDisconnectMsg() {
	if p.disconnectMsg.Size() > 0 && p.outPipe != nil {
		// Rollback any incomplete message in the pipe, and push the disconnect message.
		p.Rollback()

		p.outPipe.Write(&p.disconnectMsg, false)
		p.Flush()
		p.disconnectMsg.Init()
	}
}

func (p *Pipe) SetDisconnectMsg(disconnect []byte) {
	p.disconnectMsg.Close()
	err := p.disconnectMsg.InitBuffer(disconnect)
	base.NoError(err)
}

func (p *Pipe) SendHiccupMsg(hiccup []byte) {
	if len(hiccup) != 0 && p.outPipe != nil {
		var msg Msg
		err := msg.InitBuffer(hiccup)
		base.NoError(err)

		p.outPipe.Write(&msg, false)
		p.Flush()
	}
}

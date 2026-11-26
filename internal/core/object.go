package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// IObject holds the command handlers of Object: these handlers can be
// overridden by the derived objects. They are called when command arrives from
// another thread.
type IObject interface {
	ProcessStop()
	ProcessPlug()
	ProcessOwn(object *Own)
	ProcessAttach(engine IEngine)
	ProcessBind(pipe *Pipe)
	ProcessActivateRead()
	ProcessActivateWrite(msgsRead uint64)
	ProcessHiccup(pipe base.YpipeBase[Msg])
	ProcessPipePeerStats(queueCount uint64, socketBase *Own, endpointPair *base.EndpointUriPair)
	ProcessPipeStatsPublish(outboundQueueCount uint64, inboundQueueCount uint64, endpointPair *base.EndpointUriPair)
	ProcessPipeTerm()
	ProcessPipeTermAck()
	ProcessPipeHwm(inhwm int, outhwm int)
	ProcessTermReq(object *Own)
	ProcessTerm(linger int)
	ProcessTermAck()
	ProcessTermEndpoint(endpoint *string)
	ProcessReap(socket *SocketBase)
	ProcessReaped()
	ProcessConnFailed()
	//  Special handler called after a command that requires a seqnum
	//  was processed. The implementation should catch up with its counter
	//  of processed commands here.
	ProcessSeqnum()
}

// Object is the base for all objects that participate in inter-thread
// communication.
type Object struct {
	//  The most derived object; virtual methods are called through it.
	vObject IObject

	//  Context provides access to the global state.
	ctx *Ctx

	//  Thread ID of the thread the object belongs to.
	tid uint32
}

func (o *Object) CtorObject(ctx *Ctx, tid uint32) {
	o.ctx = ctx
	o.tid = tid
}

func (o *Object) CtorObjectParent(parent *Object) {
	o.ctx = parent.ctx
	o.tid = parent.tid
}

// SetVirtualObject records the most derived object.
func (o *Object) SetVirtualObject(v IObject) {
	o.vObject = v
}

func (o *Object) Delete() {
}

func (o *Object) Tid() uint32 {
	return o.tid
}

func (o *Object) SetTid(id uint32) {
	o.tid = id
}

func (o *Object) Ctx() *Ctx {
	return o.ctx
}

func (o *Object) ProcessCommand(cmd *Command) {
	switch cmd.type_ {
	case CommandActivateRead:
		o.vObject.ProcessActivateRead()

	case CommandActivateWrite:
		o.vObject.ProcessActivateWrite(cmd.args.activateWrite.msgsRead)

	case CommandStop:
		o.vObject.ProcessStop()

	case CommandPlug:
		o.vObject.ProcessPlug()
		o.vObject.ProcessSeqnum()

	case CommandOwn:
		o.vObject.ProcessOwn(cmd.args.own.object)
		o.vObject.ProcessSeqnum()

	case CommandAttach:
		o.vObject.ProcessAttach(cmd.args.attach.engine)
		o.vObject.ProcessSeqnum()

	case CommandBind:
		o.vObject.ProcessBind(cmd.args.bind.pipe)
		o.vObject.ProcessSeqnum()

	case CommandHiccup:
		o.vObject.ProcessHiccup(cmd.args.hiccup.pipe)

	case CommandPipePeerStats:
		o.vObject.ProcessPipePeerStats(cmd.args.pipePeerStats.queueCount,
			cmd.args.pipePeerStats.socketBase,
			cmd.args.pipePeerStats.endpointPair)

	case CommandPipeStatsPublish:
		o.vObject.ProcessPipeStatsPublish(
			cmd.args.pipeStatsPublish.outboundQueueCount,
			cmd.args.pipeStatsPublish.inboundQueueCount,
			cmd.args.pipeStatsPublish.endpointPair)

	case CommandPipeTerm:
		o.vObject.ProcessPipeTerm()

	case CommandPipeTermAck:
		o.vObject.ProcessPipeTermAck()

	case CommandPipeHwm:
		o.vObject.ProcessPipeHwm(cmd.args.pipeHwm.inhwm,
			cmd.args.pipeHwm.outhwm)

	case CommandTermReq:
		o.vObject.ProcessTermReq(cmd.args.termReq.object)

	case CommandTerm:
		o.vObject.ProcessTerm(cmd.args.term.linger)

	case CommandTermAck:
		o.vObject.ProcessTermAck()

	case CommandTermEndpoint:
		o.vObject.ProcessTermEndpoint(cmd.args.termEndpoint.endpoint)

	case CommandReap:
		o.vObject.ProcessReap(cmd.args.reap.socket)

	case CommandReaped:
		o.vObject.ProcessReaped()

	case CommandInprocConnected:
		o.vObject.ProcessSeqnum()

	case CommandConnFailed:
		o.vObject.ProcessConnFailed()

	case CommandDone:
		fallthrough
	default:
		base.ZmqAssert(false)
	}
}

//  Using following function, socket is able to access global
//  repository of inproc endpoints.

func (o *Object) RegisterEndpoint(addr string, endpoint *Endpoint) error {
	return o.ctx.RegisterEndpoint(addr, endpoint)
}

func (o *Object) UnregisterEndpoint(addr string, socket *SocketBase) error {
	return o.ctx.UnregisterEndpoint(addr, socket)
}

func (o *Object) UnregisterEndpoints(socket *SocketBase) {
	o.ctx.UnregisterEndpoints(socket)
}

// FindEndpoint returns the endpoint registered under addr; when there is
// none, its socket is nil and the error is ECONNREFUSED.
func (o *Object) FindEndpoint(addr string) (Endpoint, error) {
	return o.ctx.FindEndpoint(addr)
}

func (o *Object) PendConnection(addr string, endpoint *Endpoint, pipes *[2]*Pipe) {
	o.ctx.PendConnection(addr, endpoint, pipes)
}

func (o *Object) ConnectPending(addr string, bindSocket *SocketBase) {
	o.ctx.ConnectPending(addr, bindSocket)
}

func (o *Object) DestroySocket(socket *SocketBase) {
	o.ctx.DestroySocket(socket)
}

// ChooseIoThread chooses least loaded I/O thread.
func (o *Object) ChooseIoThread(affinity uint64) *IoThread {
	return o.ctx.ChooseIoThread(affinity)
}

//  Derived object can use these functions to send commands
//  to other objects.

func (o *Object) SendStop() {
	//  'stop' command goes always from administrative thread to
	//  the current object.
	var cmd Command
	cmd.destination = o
	cmd.type_ = CommandStop
	o.ctx.SendCommand(o.tid, &cmd)
}

func (o *Object) SendPlug(destination *Own, incSeqnum bool) {
	if incSeqnum {
		destination.IncSeqnum()
	}

	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandPlug
	o.SendCommand(&cmd)
}

func (o *Object) SendOwn(destination *Own, object *Own) {
	destination.IncSeqnum()
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandOwn
	cmd.args.own.object = object
	o.SendCommand(&cmd)
}

func (o *Object) SendAttach(destination *SessionBase, engine IEngine, incSeqnum bool) {
	if incSeqnum {
		destination.IncSeqnum()
	}

	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandAttach
	cmd.args.attach.engine = engine
	o.SendCommand(&cmd)
}

func (o *Object) SendConnFailed(destination *SessionBase) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandConnFailed
	o.SendCommand(&cmd)
}

func (o *Object) SendBind(destination *Own, pipe *Pipe, incSeqnum bool) {
	if incSeqnum {
		destination.IncSeqnum()
	}

	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandBind
	cmd.args.bind.pipe = pipe
	o.SendCommand(&cmd)
}

func (o *Object) SendActivateRead(destination *Pipe) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandActivateRead
	o.SendCommand(&cmd)
}

func (o *Object) SendActivateWrite(destination *Pipe, msgsRead uint64) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandActivateWrite
	cmd.args.activateWrite.msgsRead = msgsRead
	o.SendCommand(&cmd)
}

func (o *Object) SendHiccup(destination *Pipe, pipe base.YpipeBase[Msg]) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandHiccup
	cmd.args.hiccup.pipe = pipe
	o.SendCommand(&cmd)
}

func (o *Object) SendPipePeerStats(destination *Pipe, queueCount uint64, socketBase *Own, endpointPair *base.EndpointUriPair) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandPipePeerStats
	cmd.args.pipePeerStats.queueCount = queueCount
	cmd.args.pipePeerStats.socketBase = socketBase
	cmd.args.pipePeerStats.endpointPair = endpointPair
	o.SendCommand(&cmd)
}

func (o *Object) SendPipeStatsPublish(destination *Own, outboundQueueCount uint64, inboundQueueCount uint64, endpointPair *base.EndpointUriPair) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandPipeStatsPublish
	cmd.args.pipeStatsPublish.outboundQueueCount = outboundQueueCount
	cmd.args.pipeStatsPublish.inboundQueueCount = inboundQueueCount
	cmd.args.pipeStatsPublish.endpointPair = endpointPair
	o.SendCommand(&cmd)
}

func (o *Object) SendPipeTerm(destination *Pipe) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandPipeTerm
	o.SendCommand(&cmd)
}

func (o *Object) SendPipeTermAck(destination *Pipe) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandPipeTermAck
	o.SendCommand(&cmd)
}

func (o *Object) SendPipeHwm(destination *Pipe, inhwm int, outhwm int) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandPipeHwm
	cmd.args.pipeHwm.inhwm = inhwm
	cmd.args.pipeHwm.outhwm = outhwm
	o.SendCommand(&cmd)
}

func (o *Object) SendTermReq(destination *Own, object *Own) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandTermReq
	cmd.args.termReq.object = object
	o.SendCommand(&cmd)
}

func (o *Object) SendTerm(destination *Own, linger int) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandTerm
	cmd.args.term.linger = linger
	o.SendCommand(&cmd)
}

func (o *Object) SendTermAck(destination *Own) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandTermAck
	o.SendCommand(&cmd)
}

func (o *Object) SendTermEndpoint(destination *Own, endpoint *string) {
	var cmd Command
	cmd.destination = &destination.Object
	cmd.type_ = CommandTermEndpoint
	cmd.args.termEndpoint.endpoint = endpoint
	o.SendCommand(&cmd)
}

func (o *Object) SendReap(socket *SocketBase) {
	var cmd Command
	cmd.destination = o.ctx.Reaper()
	cmd.type_ = CommandReap
	cmd.args.reap.socket = socket
	o.SendCommand(&cmd)
}

func (o *Object) SendReaped() {
	var cmd Command
	cmd.destination = o.ctx.Reaper()
	cmd.type_ = CommandReaped
	o.SendCommand(&cmd)
}

func (o *Object) SendInprocConnected(socket *SocketBase) {
	var cmd Command
	cmd.destination = &socket.Object
	cmd.type_ = CommandInprocConnected
	o.SendCommand(&cmd)
}

func (o *Object) SendDone() {
	var cmd Command
	cmd.destination = nil
	cmd.type_ = CommandDone
	o.ctx.SendCommand(CtxTermTid, &cmd)
}

func (o *Object) ProcessStop() {
	base.ZmqAssert(false)
}

func (o *Object) ProcessPlug() {
	base.ZmqAssert(false)
}

func (o *Object) ProcessOwn(object *Own) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessAttach(engine IEngine) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessBind(pipe *Pipe) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessActivateRead() {
	base.ZmqAssert(false)
}

func (o *Object) ProcessActivateWrite(msgsRead uint64) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessHiccup(pipe base.YpipeBase[Msg]) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessPipePeerStats(queueCount uint64, socketBase *Own, endpointPair *base.EndpointUriPair) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessPipeStatsPublish(outboundQueueCount uint64, inboundQueueCount uint64, endpointPair *base.EndpointUriPair) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessPipeTerm() {
	base.ZmqAssert(false)
}

func (o *Object) ProcessPipeTermAck() {
	base.ZmqAssert(false)
}

func (o *Object) ProcessPipeHwm(inhwm int, outhwm int) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessTermReq(object *Own) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessTerm(linger int) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessTermAck() {
	base.ZmqAssert(false)
}

func (o *Object) ProcessTermEndpoint(endpoint *string) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessReap(socket *SocketBase) {
	base.ZmqAssert(false)
}

func (o *Object) ProcessReaped() {
	base.ZmqAssert(false)
}

func (o *Object) ProcessConnFailed() {
	base.ZmqAssert(false)
}

func (o *Object) ProcessSeqnum() {
	base.ZmqAssert(false)
}

func (o *Object) SendCommand(cmd *Command) {
	o.ctx.SendCommand(cmd.destination.Tid(), cmd)
}

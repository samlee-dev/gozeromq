package core

import (
	"github.com/samlee-dev/gozeromq/internal/base"
)

// IOwn holds the methods of Own that derived objects can override.
type IOwn interface {
	IObject

	//  A place to hook in when physical destruction of the object
	//  is to be delayed.
	ProcessDestroy()

	//  The destructor.
	Delete()
}

// Own is the base for objects forming a part of ownership hierarchy. It
// handles initialisation and destruction of such objects.
type Own struct {
	Object

	//  The most derived object; virtual methods are called through it.
	vOwn IOwn

	//  Socket options associated with this object.
	Options Options

	//  True if termination was already initiated. If so, we can destroy
	//  the object if there are no more child objects or pending term acks.
	terminating bool

	//  Sequence number of the last command sent to this object.
	sentSeqnum base.AtomicCounter

	//  Sequence number of the last command processed by this object.
	processedSeqnum uint64

	//  Socket owning this object. It's responsible for shutting down
	//  this object.
	owner *Own

	//  List of all objects owned by this socket. We are responsible
	//  for deallocating them before we quit.
	owned map[*Own]struct{}

	//  Number of events we have to get before we can destroy the object.
	termAcks int
}

// CtorOwn initialises an object that does not live in an I/O thread. Note that
// the owner is unspecified in the constructor. It'll be supplied later on when
// the object is plugged in.
//
// The object is not living within an I/O thread. It has its own thread
// outside of 0MQ infrastructure.
func (o *Own) CtorOwn(parent *Ctx, tid uint32) {
	o.Object.CtorObject(parent, tid)
	o.Options.CtorOptions()
	o.terminating = false
	o.sentSeqnum.Set(0)
	o.processedSeqnum = 0
	o.owner = nil
	o.owned = make(map[*Own]struct{})
	o.termAcks = 0
}

// CtorOwnIoThread initialises an object living within I/O thread.
func (o *Own) CtorOwnIoThread(ioThread *IoThread, options *Options) {
	o.Object.CtorObjectParent(&ioThread.Object)
	o.Options = options.Copy()
	o.terminating = false
	o.sentSeqnum.Set(0)
	o.processedSeqnum = 0
	o.owner = nil
	o.owned = make(map[*Own]struct{})
	o.termAcks = 0
}

// GetOwn returns the Own part of an object, for objects only known through an
// interface (see IListener).
func (o *Own) GetOwn() *Own {
	return o
}

// SetVirtualOwn records the most derived object.
func (o *Own) SetVirtualOwn(v IOwn) {
	o.vOwn = v
	o.Object.SetVirtualObject(v)
}

// Delete destroys the object. A socket owning this object is the only one
// allowed to destroy it.
func (o *Own) Delete() {
	o.Object.Delete()
}

// setOwner sets owner of the object
func (o *Own) SetOwner(owner *Own) {
	base.ZmqAssert(o.owner == nil)
	o.owner = owner
}

// IncSeqnum: when another owned object wants to send command to this object
// it calls this function to let it know it should not shut down before the
// command is delivered.
func (o *Own) IncSeqnum() {
	//  This function may be called from a different thread!
	o.sentSeqnum.Add(1)
}

func (o *Own) ProcessSeqnum() {
	//  Catch up with counter of processed commands.
	o.processedSeqnum++

	//  We may have catched up and still have pending terms acks.
	o.CheckTermAcks()
}

// LaunchChild launches the supplied object and become its owner.
func (o *Own) LaunchChild(object *Own) {
	//  Specify the owner of the object.
	object.SetOwner(o)

	//  Plug the object into the I/O thread.
	o.SendPlug(object, true)

	//  Take ownership of the object.
	o.SendOwn(o, object)
}

// TermChild terminates owned object
func (o *Own) TermChild(object *Own) {
	o.vObject.ProcessTermReq(object)
}

func (o *Own) ProcessTermReq(object *Own) {
	//  When shutting down we can ignore termination requests from owned
	//  objects. The termination request was already sent to the object.
	if o.terminating {
		return
	}

	//  If not found, we assume that termination request was already sent to
	//  the object so we can safely ignore the request.
	if _, ok := o.owned[object]; !ok {
		return
	}
	delete(o.owned, object)

	//  If I/O object is well and alive let's ask it to terminate.
	o.RegisterTermAcks(1)

	//  Note that this object is the root of the (partial shutdown) thus, its
	//  value of linger is used, rather than the value stored by the children.
	o.SendTerm(object, o.Options.Linger.Load())
}

func (o *Own) ProcessOwn(object *Own) {
	//  If the object is already being shut down, new owned objects are
	//  immediately asked to terminate. Note that linger is set to zero.
	if o.terminating {
		o.RegisterTermAcks(1)
		o.SendTerm(object, 0)
		return
	}

	//  Store the reference to the owned object.
	o.owned[object] = struct{}{}
}

// Terminate asks owner object to terminate this object. It may take a while
// while actual termination is started. This function should not be called
// more than once.
func (o *Own) Terminate() {
	//  If termination is already underway, there's no point
	//  in starting it anew.
	if o.terminating {
		return
	}

	//  As for the root of the ownership tree, there's no one to terminate it,
	//  so it has to terminate itself.
	if o.owner == nil {
		o.vObject.ProcessTerm(o.Options.Linger.Load())
		return
	}

	//  If I am an owned object, I'll ask my owner to terminate me.
	o.SendTermReq(o.owner, o)
}

// IsTerminating returns true if the object is in process of termination.
func (o *Own) IsTerminating() bool {
	return o.terminating
}

// ProcessTerm: term handler is protected rather than private so that it can
// be intercepted by the derived class. This is useful to add custom steps to
// the beginning of the termination process.
func (o *Own) ProcessTerm(linger int) {
	//  Double termination should never happen.
	base.ZmqAssert(!o.terminating)

	//  Send termination request to all owned objects.
	for it := range o.owned {
		o.SendTerm(it, linger)
	}
	o.RegisterTermAcks(len(o.owned))
	o.owned = make(map[*Own]struct{})

	//  Start termination process and check whether by chance we cannot
	//  terminate immediately.
	o.terminating = true
	o.CheckTermAcks()
}

// RegisterTermAcks: use following two functions to wait for arbitrary events
// before terminating. Just add number of events to wait for using
// RegisterTermAcks. When event occurs, call UnregisterTermAck. When number of
// pending acks reaches zero object will be deallocated.
func (o *Own) RegisterTermAcks(count int) {
	o.termAcks += count
}

func (o *Own) UnregisterTermAck() {
	base.ZmqAssert(o.termAcks > 0)
	o.termAcks--

	//  This may be a last ack we are waiting for before termination...
	o.CheckTermAcks()
}

func (o *Own) ProcessTermAck() {
	o.UnregisterTermAck()
}

// checkTermAcks checks whether all the pending term acks were delivered. If
// so, deallocate this object.
func (o *Own) CheckTermAcks() {
	if o.terminating && o.processedSeqnum == uint64(o.sentSeqnum.Get()) && o.termAcks == 0 {
		//  Sanity check. There should be no active children at this point.
		base.ZmqAssert(len(o.owned) == 0)

		//  The root object has nobody to confirm the termination to.
		//  Other nodes will confirm the termination to the owner.
		if o.owner != nil {
			o.SendTermAck(o.owner)
		}

		//  Deallocate the resources.
		o.vOwn.ProcessDestroy()
	}
}

func (o *Own) ProcessDestroy() {
	o.vOwn.Delete()
}

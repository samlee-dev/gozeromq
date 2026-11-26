package route

import (
	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
)

// Dist manages a set of outbound pipes. It sends
// each messages to each of them.
type Dist struct {
	//  List of outbound pipes.
	pipes base.Array[core.Pipe]

	//  Number of all the pipes to send the next message to.
	matching int

	//  Number of active pipes. All the active pipes are located at the
	//  beginning of the pipes array. These are the pipes the messages
	//  can be sent to at the moment.
	active int

	//  Number of pipes eligible for sending messages to. This includes all
	//  the active pipes plus all the pipes that we can in theory send
	//  messages to (the HWM is not yet reached), but sending a message
	//  to them would result in partial message being delivered, ie. message
	//  with initial parts missing.
	eligible int

	//  True if last we are in the middle of a multipart message.
	more bool
}

func (d *Dist) CtorDist() {
	d.pipes.CtorArray(core.PipeArrayItem2)
	d.matching = 0
	d.active = 0
	d.eligible = 0
	d.more = false
}

func (d *Dist) Delete() {
	base.ZmqAssert(d.pipes.Empty())
}

// Attach adds the pipe to the distributor object.
func (d *Dist) Attach(pipe *core.Pipe) {
	//  If we are in the middle of sending a message, we'll add new pipe
	//  into the list of eligible pipes. Otherwise we add it to the list
	//  of active pipes.
	if d.more {
		d.pipes.PushBack(pipe)
		d.pipes.Swap(d.eligible, d.pipes.Size()-1)
		d.eligible++
	} else {
		d.pipes.PushBack(pipe)
		d.pipes.Swap(d.active, d.pipes.Size()-1)
		d.active++
		d.eligible++
	}
}

// HasPipe checks if this pipe is present in the distributor.
func (d *Dist) HasPipe(pipe *core.Pipe) bool {
	//  Converted to uint so that an unset index (-1) is out of range.
	claimedIndex := uint(d.pipes.Index(pipe))

	// If pipe claims to be outside the available index space it can't be in the distributor.
	if claimedIndex >= uint(d.pipes.Size()) {
		return false
	}

	return d.pipes.At(int(claimedIndex)) == pipe
}

// Match marks the pipe as matching. Subsequent call to send_to_matching
// will send message also to this pipe.
func (d *Dist) Match(pipe *core.Pipe) {
	//  If pipe is already matching do nothing.
	if d.pipes.Index(pipe) < d.matching {
		return
	}

	//  If the pipe isn't eligible, ignore it.
	if d.pipes.Index(pipe) >= d.eligible {
		return
	}

	//  Mark the pipe as matching.
	d.pipes.Swap(d.pipes.Index(pipe), d.matching)
	d.matching++
}

// ReverseMatch marks all pipes that are not matched as matched and
// vice-versa.
func (d *Dist) ReverseMatch() {
	prevMatching := d.matching

	// Reset matching to 0
	d.Unmatch()

	// Mark all matching pipes as not matching and vice-versa.
	// To do this, push all pipes that are eligible but not
	// matched - i.e. between "matching" and "eligible" -
	// to the beginning of the queue.
	for i := prevMatching; i < d.eligible; i++ {
		d.pipes.Swap(i, d.matching)
		d.matching++
	}
}

// Unmatch marks all pipes as non-matching.
func (d *Dist) Unmatch() {
	d.matching = 0
}

// PipeTerminated removes the pipe from the distributor object.
func (d *Dist) PipeTerminated(pipe *core.Pipe) {
	//  Remove the pipe from the list; adjust number of matching, active and/or
	//  eligible pipes accordingly.
	if d.pipes.Index(pipe) < d.matching {
		d.pipes.Swap(d.pipes.Index(pipe), d.matching-1)
		d.matching--
	}
	if d.pipes.Index(pipe) < d.active {
		d.pipes.Swap(d.pipes.Index(pipe), d.active-1)
		d.active--
	}
	if d.pipes.Index(pipe) < d.eligible {
		d.pipes.Swap(d.pipes.Index(pipe), d.eligible-1)
		d.eligible--
	}

	d.pipes.Erase(pipe)
}

// Activated activates pipe that have previously reached high watermark.
func (d *Dist) Activated(pipe *core.Pipe) {
	//  Move the pipe from passive to eligible state.
	if d.eligible < d.pipes.Size() {
		d.pipes.Swap(d.pipes.Index(pipe), d.eligible)
		d.eligible++
	}

	//  If there's no message being sent at the moment, move it to
	//  the active state.
	if !d.more && d.active < d.pipes.Size() {
		d.pipes.Swap(d.eligible-1, d.active)
		d.active++
	}
}

// SendToAll sends the message to all the outbound pipes.
func (d *Dist) SendToAll(msg *core.Msg) error {
	d.matching = d.active
	return d.SendToMatching(msg)
}

// SendToMatching sends the message to the matching outbound pipes.
func (d *Dist) SendToMatching(msg *core.Msg) error {
	//  Is this end of a multipart message?
	msgMore := (msg.Flags() & core.MsgMore) != 0

	//  Push the message to matching pipes.
	d.Distribute(msg)

	//  If multipart message is fully sent, activate all the eligible pipes.
	if !msgMore {
		d.active = d.eligible
	}

	d.more = msgMore

	return nil
}

// Distribute puts the message to all active pipes.
func (d *Dist) Distribute(msg *core.Msg) {
	//  If there are no matching pipes available, simply drop the message.
	if d.matching == 0 {
		err := msg.Close()
		base.NoError(err)
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
		return
	}

	if msg.IsVsm() {
		for i := 0; i < d.matching; {
			if !d.Write(d.pipes.At(i), msg) {
				//  Use same index again because entry will have been removed.
			} else {
				i++
			}
		}
		rc := msg.Init()
		base.ErrnoAssert(rc == 0, nil)
		return
	}

	//  Add matching-1 references to the message. We already hold one reference,
	//  that's why -1.
	msg.AddRefs(d.matching - 1)

	//  Push copy of the message to each matching pipe.
	failed := 0
	for i := 0; i < d.matching; {
		if !d.Write(d.pipes.At(i), msg) {
			failed++
			//  Use same index again because entry will have been removed.
		} else {
			i++
		}
	}
	if failed != 0 {
		msg.RmRefs(failed)
	}

	//  Detach the original message from the data buffer. Note that we don't
	//  close the message. That's because we've already used all the references.
	rc := msg.Init()
	base.ErrnoAssert(rc == 0, nil)
}

// DistHasOut reports whether a Dist can send: it always can.
func DistHasOut() bool {
	return true
}

// Write writes the message to the pipe. Make the pipe inactive if writing
// fails. In such a case false is returned.
func (d *Dist) Write(pipe *core.Pipe, msg *core.Msg) bool {
	if !pipe.Write(msg) {
		d.pipes.Swap(d.pipes.Index(pipe), d.matching-1)
		d.matching--
		d.pipes.Swap(d.pipes.Index(pipe), d.active-1)
		d.active--
		d.pipes.Swap(d.active, d.eligible-1)
		d.eligible--
		return false
	}
	if (msg.Flags() & core.MsgMore) == 0 {
		pipe.Flush()
	}
	return true
}

// CheckHwm checks HWM of all pipes matching.
func (d *Dist) CheckHwm() bool {
	for i := 0; i < d.matching; i++ {
		if !d.pipes.At(i).CheckHwm() {
			return false
		}
	}

	return true
}

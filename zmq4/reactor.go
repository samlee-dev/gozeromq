// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"errors"
	"fmt"
	"time"
)

// reactorChannel is a channel registered in a Reactor.
type reactorChannel struct {
	ch      <-chan interface{}
	limit   int
	handler func(interface{}) error
}

// Reactor is an event loop that calls a handler for each socket with
// events and for each value received from a channel.
//
// A Reactor must not be used from several goroutines at once, but its
// methods may be called from the handlers it runs.
type Reactor struct {
	poller   *Poller
	sockets  map[*Socket]func(State) error
	channels map[uint64]*reactorChannel
	removals []uint64
	nextID   uint64
	verbose  bool
}

// NewReactor returns a reactor without sockets or channels.
func NewReactor() *Reactor {
	return &Reactor{
		poller:   NewPoller(),
		sockets:  make(map[*Socket]func(State) error),
		channels: make(map[uint64]*reactorChannel),
	}
}

// SetVerbose turns on or off a trace, on standard output, of what the
// reactor does.
func (r *Reactor) SetVerbose(verbose bool) {
	r.verbose = verbose
}

// AddSocket registers handler to be called by Run with the ready events
// whenever soc has one of events. It replaces any handler soc already had.
func (r *Reactor) AddSocket(soc *Socket, events State, handler func(State) error) {
	r.RemoveSocket(soc)
	r.sockets[soc] = handler
	r.poller.Add(soc, events)
}

// RemoveSocket unregisters soc; it does nothing if soc is not registered.
func (r *Reactor) RemoveSocket(soc *Socket) {
	if _, ok := r.sockets[soc]; ok {
		delete(r.sockets, soc)
		r.poller.RemoveBySocket(soc)
	}
}

// AddChannel registers handler to be called by Run with each value
// received from ch, and returns an id for RemoveChannel. At most limit
// values are taken from ch in each cycle of Run; with limit <= 0, values
// are taken as long as some are ready. A closed channel is removed.
func (r *Reactor) AddChannel(ch <-chan interface{}, limit int, handler func(interface{}) error) (id uint64) {
	r.nextID++
	id = r.nextID
	r.channels[id] = &reactorChannel{ch: ch, limit: limit, handler: handler}
	return id
}

// AddChannelTime is AddChannel for a channel of time.Time values, such as
// the one of a time.Ticker. The handler receives each value as an
// interface{} holding a time.Time.
func (r *Reactor) AddChannelTime(ch <-chan time.Time, limit int, handler func(interface{}) error) (id uint64) {
	fwd := make(chan interface{})
	go func() {
		for t := range ch {
			fwd <- t
		}
		close(fwd)
	}()
	return r.AddChannel(fwd, limit, handler)
}

// RemoveChannel unregisters the channel with the given id at the start of
// the next cycle of Run, so a handler may call it. Unknown ids are ignored.
func (r *Reactor) RemoveChannel(id uint64) {
	r.removals = append(r.removals, id)
}

// Run runs the event loop until a handler returns an error, or an error
// occurs, and returns that error; it never returns nil.
//
// Each cycle reads, without waiting, the values ready on the channels and
// passes them to their handlers, then polls the sockets for up to interval
// and calls the handlers of those with events. With no sockets, a cycle
// sleeps for interval instead. A negative interval polls without a
// time-out, which is an error when there are channels. Run also fails
// when there is nothing left to poll or read.
func (r *Reactor) Run(interval time.Duration) (err error) {
	for {
		for _, id := range r.removals {
			delete(r.channels, id)
		}
		r.removals = r.removals[:0]

		for id, c := range r.channels {
			if err := r.readChannel(id, c); err != nil {
				return err
			}
		}

		if len(r.channels) > 0 && interval < 0 {
			return errors.New("There are channels, but polling time-out is infinite")
		}

		if len(r.sockets) == 0 {
			if len(r.channels) == 0 {
				return errors.New("No sockets to poll, no channels to read")
			}
			time.Sleep(interval)
			continue
		}

		polled, err := r.poller.Poll(interval)
		if err != nil {
			return err
		}
		for _, item := range polled {
			handler, ok := r.sockets[item.Socket]
			if !ok {
				continue // removed by an earlier handler of this round
			}
			if r.verbose {
				fmt.Printf("Reactor(%p) %v\n", r, item)
			}
			if err := handler(item.Events); err != nil {
				return err
			}
		}
	}
}

// readChannel passes to the handler of channel id the values ready on it,
// up to its limit, and schedules the removal of the channel when it is
// closed.
func (r *Reactor) readChannel(id uint64, c *reactorChannel) error {
	for n := 0; c.limit <= 0 || n < c.limit; n++ {
		select {
		case v, ok := <-c.ch:
			if !ok {
				if r.verbose {
					fmt.Printf("Reactor(%p) removing closed channel %d\n", r, id)
				}
				r.RemoveChannel(id)
				return nil
			}
			if r.verbose {
				fmt.Printf("Reactor(%p) channel %d: %v\n", r, id, v)
			}
			if err := c.handler(v); err != nil {
				return err
			}
		default:
			return nil
		}
	}
	return nil
}

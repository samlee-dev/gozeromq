// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"fmt"
	"time"

	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// Polled is one result of Poller.Poll or Poller.PollAll: a socket of the
// poller and the events that are ready on it.
type Polled struct {
	Socket *Socket // the socket, as given to Poller.Add
	Events State   // all the events ready on the socket
}

// pollItem is a socket registered in a Poller with the events requested.
type pollItem struct {
	soc    *Socket
	events State
}

// Poller waits for events on a set of sockets, like zmq_poll.
//
// Each registered socket has an id, its index in the poller: the first
// socket added has id 0, the next one id 1, and so on. Removing a socket
// shifts the ids of the sockets added after it down by one.
//
// A Poller must not be used from several goroutines at once.
type Poller struct {
	items []pollItem
	pi    []zmq.ZmqPollitem // reused between polls
}

// NewPoller returns a poller with no sockets.
func NewPoller() *Poller {
	return &Poller{}
}

// Add registers soc with the events to wait for (POLLIN, POLLOUT or both;
// 0 polls nothing but keeps the place) and returns its id. A socket may be
// added more than once.
func (p *Poller) Add(soc *Socket, events State) int {
	p.items = append(p.items, pollItem{soc: soc, events: events})
	return len(p.items) - 1
}

// Update replaces the events requested for the socket with the given id
// and returns the previous ones. It returns ErrorNoSocket when there is
// no such id.
func (p *Poller) Update(id int, events State) (previous State, err error) {
	if id < 0 || id >= len(p.items) {
		return 0, ErrorNoSocket
	}
	previous = p.items[id].events
	p.items[id].events = events
	return previous, nil
}

// UpdateBySocket is Update for the first item registered for soc. It
// returns ErrorNoSocket when soc is not in the poller.
func (p *Poller) UpdateBySocket(soc *Socket, events State) (previous State, err error) {
	return p.Update(p.find(soc), events)
}

// Remove removes the socket with the given id; the ids of the sockets
// added after it decrease by one. It returns ErrorNoSocket when there is
// no such id.
func (p *Poller) Remove(id int) error {
	if id < 0 || id >= len(p.items) {
		return ErrorNoSocket
	}
	copy(p.items[id:], p.items[id+1:])
	p.items[len(p.items)-1] = pollItem{}
	p.items = p.items[:len(p.items)-1]
	return nil
}

// RemoveBySocket removes the first item registered for soc. It returns
// ErrorNoSocket when soc is not in the poller.
func (p *Poller) RemoveBySocket(soc *Socket) error {
	return p.Remove(p.find(soc))
}

// find returns the id of the first item for soc, or -1.
func (p *Poller) find(soc *Socket) int {
	for i, it := range p.items {
		if it.soc == soc {
			return i
		}
	}
	return -1
}

// Poll waits until at least one socket has one of the events requested
// for it, or until timeout has passed, and returns, in id order, the
// sockets that have one (Events holds all their ready events). A negative
// timeout waits forever, zero (or less than a millisecond) does not wait.
//
// A poller without sockets returns at once. If one of the sockets is
// closed, Poll returns ErrorSocketClosed without polling.
func (p *Poller) Poll(timeout time.Duration) ([]Polled, error) {
	return p.poll(timeout, false)
}

// PollAll is Poll, but it returns one Polled for every socket of the
// poller, in id order, with Events 0 for the sockets that have no event.
func (p *Poller) PollAll(timeout time.Duration) ([]Polled, error) {
	return p.poll(timeout, true)
}

func (p *Poller) poll(timeout time.Duration, all bool) ([]Polled, error) {
	result := make([]Polled, 0, len(p.items))
	if len(p.items) == 0 {
		return result, nil
	}

	if cap(p.pi) < len(p.items) {
		p.pi = make([]zmq.ZmqPollitem, len(p.items))
	}
	pi := p.pi[:len(p.items)]
	for i, it := range p.items {
		if it.soc == nil || !it.soc.opened {
			return result, ErrorSocketClosed
		}
		pi[i] = zmq.ZmqPollitem{Socket: it.soc.soc, Events: int16(it.events)}
	}

	ms := -1
	if timeout >= 0 {
		ms = int(timeout / time.Millisecond)
	}
	ctx := p.items[0].soc.ctx
	for {
		_, err := zmq.ZmqPoll(pi, ms)
		if err == nil {
			break
		}
		if !interrupted(ctx, err) {
			return result, errget(err)
		}
	}

	for i, it := range p.items {
		got := State(pi[i].Revents)
		if all || it.events&got != 0 {
			result = append(result, Polled{Socket: it.soc, Events: got})
		}
		pi[i] = zmq.ZmqPollitem{} // do not keep the port sockets alive
	}
	return result, nil
}

// String describes the poller: "Poller[...]" listing each socket followed
// by the events requested for it.
func (p *Poller) String() string {
	parts := make([]string, len(p.items))
	for i, it := range p.items {
		name := "Socket(CLOSED)"
		if it.soc != nil {
			name = it.soc.String()
		}
		parts[i] = name + it.events.String()
	}
	return "Poller" + fmt.Sprint(parts)
}

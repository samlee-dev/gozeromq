// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import "encoding/binary"

// RecvEvent reads one event from a PAIR socket connected to the endpoint
// of a socket monitor (see Monitor). It returns the event, the endpoint
// address it concerns, and its value (an errno, an interval, a status
// code... depending on the event; see zmq_socket_monitor).
func (soc *Socket) RecvEvent(flags Flag) (eventType Event, addr string, value int, err error) {
	if !soc.opened {
		return EVENT_ALL, "", 0, ErrorSocketClosed
	}
	// First frame: a 16-bit event number and a 32-bit value.
	first, err := soc.RecvBytes(flags)
	if err != nil {
		return 0, "", 0, err
	}
	var head [6]byte
	copy(head[:], first)
	ev := binary.NativeEndian.Uint16(head[0:2])
	val := int32(binary.NativeEndian.Uint32(head[2:6]))

	more, err := soc.rcvmore()
	if err != nil {
		return 0, "", 0, err
	}
	if !more {
		return 0, "", 0, ErrorMoreExpected
	}
	// Second frame: the endpoint.
	addr, err = soc.Recv(flags)
	if err != nil {
		return 0, "", 0, err
	}
	return Event(ev), addr, int(val), nil
}

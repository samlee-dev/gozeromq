// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"fmt"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	"github.com/samlee-dev/gozeromq/internal/zmq"
)

// Send sends data as one frame; it is SendBytes([]byte(data), flags,
// options...).
func (soc *Socket) Send(data string, flags Flag, options ...interface{}) (int, error) {
	return soc.SendBytes([]byte(data), flags, options...)
}

// SendBytes sends data as one frame of a message and returns its size.
// With SNDMORE, more frames of the same message follow; with DONTWAIT the
// call fails with EAGAIN instead of blocking. See zmq_send.
//
// options are DRAFT message options: an OptRoutingId sets the routing id
// of the message (for a SERVER socket), an OptGroup its group (for a RADIO
// socket). Any other value is an error.
func (soc *Socket) SendBytes(data []byte, flags Flag, options ...interface{}) (int, error) {
	if len(options) > 0 {
		return soc.sendWithOptions(data, flags, options)
	}
	if !soc.opened {
		return 0, ErrorSocketClosed
	}
	for {
		n, err := zmq.ZmqSend(soc.soc, data, int(flags))
		if interrupted(soc.ctx, err) {
			continue
		}
		if err != nil {
			return -1, errget(err)
		}
		return n, nil
	}
}

// sendWithOptions sends data as a message with DRAFT message options.
func (soc *Socket) sendWithOptions(data []byte, flags Flag, options []interface{}) (int, error) {
	var (
		routingID    OptRoutingId
		group        OptGroup
		hasRoutingID bool
		hasGroup     bool
	)
	for _, opt := range options {
		switch o := opt.(type) {
		case OptRoutingId:
			routingID, hasRoutingID = o, true
		case OptGroup:
			group, hasGroup = o, true
		default:
			return 0, fmt.Errorf("Invalid message option: %#v", opt)
		}
	}
	if !soc.opened {
		return 0, ErrorSocketClosed
	}

	msg := core.GetMsg()
	defer core.PutMsg(msg)
	if err := zmq.ZmqMsgInitBuffer(msg, data); err != nil {
		return -1, errget(err)
	}
	defer zmq.ZmqMsgClose(msg)
	if hasRoutingID {
		if err := zmq.ZmqMsgSetRoutingId(msg, uint32(routingID)); err != nil {
			return -1, errget(err)
		}
	}
	if hasGroup {
		if err := zmq.ZmqMsgSetGroup(msg, string(group)); err != nil {
			return -1, errget(err)
		}
	}
	for {
		n, err := zmq.ZmqMsgSend(msg, soc.soc, int(flags))
		if interrupted(soc.ctx, err) {
			continue
		}
		if err != nil {
			return -1, errget(err)
		}
		return n, nil
	}
}

// SendMessage sends parts as one multipart message and returns the total
// number of bytes sent.
//
// A part of type string or []byte is one frame; a []string or [][]byte
// gives one frame per element (none when it is empty); any other value is
// one frame holding its fmt "%v" formatting. If a frame fails, the error
// is returned at once and the frames already sent stay sent.
func (soc *Socket) SendMessage(parts ...interface{}) (total int, err error) {
	return soc.sendMessage(0, parts)
}

// SendMessageDontwait is SendMessage with the DONTWAIT flag on every frame.
func (soc *Socket) SendMessageDontwait(parts ...interface{}) (total int, err error) {
	return soc.sendMessage(DONTWAIT, parts)
}

func (soc *Socket) sendMessage(dw Flag, parts []interface{}) (int, error) {
	// The last part that gives a frame holds the last frame.
	last := -1
	for i, p := range parts {
		switch v := p.(type) {
		case []string:
			if len(v) > 0 {
				last = i
			}
		case [][]byte:
			if len(v) > 0 {
				last = i
			}
		default:
			last = i
		}
	}

	total := 0
	flagsFor := func(i, j, n int) Flag {
		if i == last && j == n-1 {
			return dw
		}
		return SNDMORE | dw
	}
	for i, p := range parts {
		if i > last {
			break
		}
		var (
			n   int
			err error
		)
		switch v := p.(type) {
		case string:
			n, err = soc.Send(v, flagsFor(i, 0, 1))
		case []byte:
			n, err = soc.SendBytes(v, flagsFor(i, 0, 1))
		case []string:
			for j, s := range v {
				n, err = soc.Send(s, flagsFor(i, j, len(v)))
				if err != nil {
					break
				}
				total += n
			}
			n = 0
		case [][]byte:
			for j, b := range v {
				n, err = soc.SendBytes(b, flagsFor(i, j, len(v)))
				if err != nil {
					break
				}
				total += n
			}
			n = 0
		default:
			n, err = soc.Send(fmt.Sprintf("%v", v), flagsFor(i, 0, 1))
		}
		if err != nil {
			return -1, err
		}
		total += n
	}
	return total, nil
}

// recvMsg receives one frame into a pooled message, which the caller must
// release with freeMsg, also on failure.
func (soc *Socket) recvMsg(flags Flag) (*core.Msg, error) {
	msg := core.GetMsg()
	zmq.ZmqMsgInit(msg)
	for {
		_, err := zmq.ZmqMsgRecv(msg, soc.soc, int(flags))
		if interrupted(soc.ctx, err) {
			continue
		}
		return msg, errget(err)
	}
}

// freeMsg closes a message of recvMsg and gives it back to the pool.
func freeMsg(msg *core.Msg) {
	zmq.ZmqMsgClose(msg)
	core.PutMsg(msg)
}

// takeData returns the data of a received message for the caller to keep;
// an empty frame gives a non-nil empty slice.
func takeData(msg *core.Msg) []byte {
	if zmq.ZmqMsgSize(msg) == 0 {
		return []byte{}
	}
	return msg.DetachData()
}

// copyData returns a copy of the data of a message; an empty frame gives a
// non-nil empty slice.
func copyData(msg *core.Msg) []byte {
	return append([]byte{}, zmq.ZmqMsgData(msg)...)
}

// RecvBytes receives one frame. With DONTWAIT it fails with EAGAIN when no
// message is ready. The slice returned belongs to the caller. See
// zmq_msg_recv.
func (soc *Socket) RecvBytes(flags Flag) ([]byte, error) {
	if !soc.opened {
		return []byte{}, ErrorSocketClosed
	}
	msg, err := soc.recvMsg(flags)
	if err != nil {
		freeMsg(msg)
		return []byte{}, err
	}
	data := takeData(msg)
	freeMsg(msg)
	return data, nil
}

// Recv receives one frame and returns it as a string; see RecvBytes.
func (soc *Socket) Recv(flags Flag) (string, error) {
	b, err := soc.RecvBytes(flags)
	return string(b), err
}

// rcvmore tells whether the last frame received is followed by more.
func (soc *Socket) rcvmore() (bool, error) {
	return soc.getBool(base.ZMQ_RCVMORE)
}

// RecvMessageBytes receives all the frames of a multipart message. On
// failure the frames already received are dropped and an empty slice is
// returned with the error.
func (soc *Socket) RecvMessageBytes(flags Flag) (msg [][]byte, err error) {
	msg = make([][]byte, 0, 1)
	for {
		b, err := soc.RecvBytes(flags)
		if err != nil {
			return [][]byte{}, err
		}
		msg = append(msg, b)
		more, err := soc.rcvmore()
		if err != nil {
			return [][]byte{}, err
		}
		if !more {
			return msg, nil
		}
	}
}

// RecvMessage receives all the frames of a multipart message as strings;
// see RecvMessageBytes.
func (soc *Socket) RecvMessage(flags Flag) (msg []string, err error) {
	frames, err := soc.RecvMessageBytes(flags)
	if err != nil {
		return []string{}, err
	}
	msg = make([]string, len(frames))
	for i, f := range frames {
		msg[i] = string(f)
	}
	return msg, nil
}

// RecvBytesWithMetadata receives one frame and returns, besides its data,
// the metadata properties asked for that the message has, such as
// "Socket-Type", "Routing-Id", "User-Id", "Peer-Address" or a property set
// by the ZAP handler. Properties the message lacks are left out of the
// map. See zmq_msg_gets.
func (soc *Socket) RecvBytesWithMetadata(flags Flag, properties ...string) (msg []byte, metadata map[string]string, err error) {
	metadata = make(map[string]string)
	if !soc.opened {
		return []byte{}, metadata, ErrorSocketClosed
	}
	m, err := soc.recvMsg(flags)
	if err != nil {
		freeMsg(m)
		return []byte{}, metadata, err
	}
	for _, p := range properties {
		if v, err := zmq.ZmqMsgGets(m, p); err == nil {
			metadata[p] = v
		}
	}
	msg = copyData(m)
	freeMsg(m)
	return msg, metadata, nil
}

// RecvWithMetadata is RecvBytesWithMetadata with the data as a string.
func (soc *Socket) RecvWithMetadata(flags Flag, properties ...string) (msg string, metadata map[string]string, err error) {
	b, metadata, err := soc.RecvBytesWithMetadata(flags, properties...)
	return string(b), metadata, err
}

// RecvMessageBytesWithMetadata receives a multipart message, with the
// metadata properties of its first frame (see RecvBytesWithMetadata). If a
// later frame fails, the frames received so far are returned with the
// metadata and the error.
func (soc *Socket) RecvMessageBytesWithMetadata(flags Flag, properties ...string) (msg [][]byte, metadata map[string]string, err error) {
	first, metadata, err := soc.RecvBytesWithMetadata(flags, properties...)
	if err != nil {
		return [][]byte{}, metadata, err
	}
	msg = [][]byte{first}
	for {
		more, err := soc.rcvmore()
		if err != nil {
			return msg, metadata, err
		}
		if !more {
			return msg, metadata, nil
		}
		b, err := soc.RecvBytes(flags)
		if err != nil {
			return msg, metadata, err
		}
		msg = append(msg, b)
	}
}

// RecvMessageWithMetadata is RecvMessageBytesWithMetadata with the frames
// as strings.
func (soc *Socket) RecvMessageWithMetadata(flags Flag, properties ...string) (msg []string, metadata map[string]string, err error) {
	frames, metadata, err := soc.RecvMessageBytesWithMetadata(flags, properties...)
	msg = make([]string, len(frames))
	for i, f := range frames {
		msg[i] = string(f)
	}
	return msg, metadata, err
}

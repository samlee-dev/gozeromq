// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build unix

package zmq4

import "github.com/samlee-dev/gozeromq/internal/base"

// GetFd returns ZMQ_FD, a file descriptor that becomes readable when the
// value of ZMQ_EVENTS (see GetEvents) may have changed. It is
// edge-triggered: check GetEvents after each wake-up, and do not read from
// or write to the descriptor.
func (soc *Socket) GetFd() (int, error) { return soc.getInt(base.ZMQ_FD) }

// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import "github.com/samlee-dev/gozeromq/internal/zmq"

// Version returns the version of ZeroMQ this package implements (4.3.5).
func Version() (major, minor, patch int) {
	return zmq.ZmqVersion()
}

// HasIpc tells whether the ipc transport is available (where the system
// has unix-domain sockets).
func HasIpc() bool {
	return zmq.ZmqHas("ipc") != 0
}

// HasPgm tells whether the pgm and epgm transports are available. They
// are not.
func HasPgm() bool {
	return zmq.ZmqHas("pgm") != 0
}

// HasTipc tells whether the tipc transport is available. It is not.
func HasTipc() bool {
	return zmq.ZmqHas("tipc") != 0
}

// HasNorm tells whether the norm transport is available. It is not.
func HasNorm() bool {
	return zmq.ZmqHas("norm") != 0
}

// HasCurve tells whether the CURVE security mechanism is available. It is.
func HasCurve() bool {
	return zmq.ZmqHas("curve") != 0
}

// HasGssapi tells whether the GSSAPI security mechanism is available. It
// is not.
func HasGssapi() bool {
	return zmq.ZmqHas("gssapi") != 0
}

// HasDraft tells whether the DRAFT API is available. It always is.
func HasDraft() bool {
	return true
}

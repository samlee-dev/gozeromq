// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build windows

package zmq4

// threadOptionsSupported tells whether the thread scheduling options of a
// context can be set: not on Windows.
const threadOptionsSupported = false

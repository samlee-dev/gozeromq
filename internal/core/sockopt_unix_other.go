//go:build unix && !linux && !darwin && !freebsd

package core

// The socket options of the system: none of the optional ones is used on
// the other Unix systems.
const (
	tcpKeepcnt     = -1
	tcpKeepidle    = -1
	tcpKeepintvl   = -1
	tcpUserTimeout = -1
	soBusyPoll     = -1
	soPriority     = -1
	soBindToDevice = -1
	soNosigpipe    = -1
	ipv6Tclass     = -1
)

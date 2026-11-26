package core

import "golang.org/x/sys/unix"

// The optional socket options of the system; -1 where there is none. The
// keep-alive idle time is TCP_KEEPALIVE.
const (
	tcpKeepcnt     = unix.TCP_KEEPCNT
	tcpKeepidle    = unix.TCP_KEEPALIVE
	tcpKeepintvl   = unix.TCP_KEEPINTVL
	tcpUserTimeout = -1
	soBusyPoll     = -1
	soPriority     = -1
	soBindToDevice = -1
	soNosigpipe    = unix.SO_NOSIGPIPE
	ipv6Tclass     = unix.IPV6_TCLASS
)

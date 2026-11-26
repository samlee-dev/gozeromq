package core

import "golang.org/x/sys/unix"

// The optional socket options of the system; -1 where there is none.
const (
	tcpKeepcnt     = unix.TCP_KEEPCNT
	tcpKeepidle    = unix.TCP_KEEPIDLE
	tcpKeepintvl   = unix.TCP_KEEPINTVL
	tcpUserTimeout = -1
	soBusyPoll     = -1
	soPriority     = -1
	soBindToDevice = -1
	soNosigpipe    = unix.SO_NOSIGPIPE
	ipv6Tclass     = unix.IPV6_TCLASS
)

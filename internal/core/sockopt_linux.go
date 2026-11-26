package core

import "golang.org/x/sys/unix"

// The optional socket options of the system; -1 where there is none.
const (
	tcpKeepcnt     = unix.TCP_KEEPCNT
	tcpKeepidle    = unix.TCP_KEEPIDLE
	tcpKeepintvl   = unix.TCP_KEEPINTVL
	tcpUserTimeout = unix.TCP_USER_TIMEOUT
	soBusyPoll     = unix.SO_BUSY_POLL
	soPriority     = unix.SO_PRIORITY
	soBindToDevice = unix.SO_BINDTODEVICE
	soNosigpipe    = -1
	ipv6Tclass     = unix.IPV6_TCLASS
)

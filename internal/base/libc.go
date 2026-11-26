// Stand-ins for the few C library functions that the library needs and Go
// has no equivalent of.

package base

import (
	"net"
	"strconv"

	"github.com/samlee-dev/gozeromq/internal/sys"
)

// Flags of Addrinfo.aiFlags (netdb.h).
const (
	AI_PASSIVE     = 0x0001
	AI_NUMERICHOST = 0x0004
	AI_V4MAPPED    = 0x0008
)

// Error values of getaddrinfo (netdb.h).
const (
	EAI_BADFLAGS   = -1
	EAI_NONAME     = -2
	EAI_AGAIN      = -3
	EAI_FAIL       = -4
	EAI_FAMILY     = -6
	EAI_SERVICE    = -8
	EAI_ADDRFAMILY = -9
	EAI_MEMORY     = -10
)

// Atoi is the C library atoi, used by zmq_msg_get: optional white
// space and sign, then digits; anything else ends the number.
func Atoi(s string) int {
	i := 0
	for i < len(s) && (s[i] == ' ' || (s[i] >= '\t' && s[i] <= '\r')) {
		i++
	}
	negative := false
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		negative = s[i] == '-'
		i++
	}
	value := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		value = value*10 + int(s[i]-'0')
		i++
	}
	if negative {
		return -value
	}
	return value
}

// sockaddrFamily returns the sa_family of a socket address, 0 (AF_UNSPEC)
// when it is none of the families this library deals with.
func SockaddrFamily(sa sys.Sockaddr) int {
	switch sa.(type) {
	case *sys.SockaddrInet4:
		return sys.AF_INET
	case *sys.SockaddrInet6:
		return sys.AF_INET6
	case *sys.SockaddrUnix:
		return sys.AF_UNIX
	default:
		return sys.AF_UNSPEC
	}
}

// getnameinfoNumerichost stands in for the libc call
// `getnameinfo (sa, salen, host, hostlen, NULL, 0, NI_NUMERICHOST)`, which
// has no equivalent without cgo: the address is formatted here the way glibc
// does it (inet_ntop, plus the "%zone" of a scoped IPv6 address; the name of
// the zone of a link-local address comes from net.InterfaceByIndex, standing
// in for if_indextoname). Returns the host and 0, or an EAI_ error code.
func GetnameinfoNumerichost(sa sys.Sockaddr) (string, int) {
	switch sa := sa.(type) {
	case *sys.SockaddrInet4:
		return InetNtop4(sa.Addr[:]), 0

	case *sys.SockaddrInet6:
		host := inetNtop6(sa.Addr[:])

		scopeid := sa.ZoneId
		if scopeid != 0 {
			//  IN6_IS_ADDR_LINKLOCAL || IN6_IS_ADDR_MC_LINKLOCAL
			if (sa.Addr[0] == 0xfe && sa.Addr[1]&0xc0 == 0x80) ||
				(sa.Addr[0] == 0xff && sa.Addr[1]&0x0f == 0x02) {
				ifi, err := net.InterfaceByIndex(int(scopeid))
				if err == nil {
					host += "%" + ifi.Name
				} else {
					host += "%" + strconv.FormatUint(uint64(scopeid), 10)
				}
			} else {
				host += "%" + strconv.FormatUint(uint64(scopeid), 10)
			}
		}
		return host, 0

	case *sys.SockaddrUnix:
		//  What glibc answers for AF_LOCAL when the name of the host may
		//  not be looked up.
		return "localhost", 0

	default:
		return "", EAI_FAMILY
	}
}

// inetNtop4 stands in for the libc inet_ntop (AF_INET, ...).
func InetNtop4(src []byte) string {
	return strconv.Itoa(int(src[0])) + "." + strconv.Itoa(int(src[1])) + "." +
		strconv.Itoa(int(src[2])) + "." + strconv.Itoa(int(src[3]))
}

// inetNtop6 stands in for the libc inet_ntop (AF_INET6, ...). It follows the
// glibc implementation so that the text is the same: the longest run of zero
// words is shortened to "::", IPv4-compatible and IPv4-mapped addresses end
// with a dotted quad.
func inetNtop6(src []byte) string {
	const nwords = 8
	var words [nwords]uint
	for i := 0; i < 16; i += 2 {
		words[i/2] = uint(src[i])<<8 | uint(src[i+1])
	}

	//  Find the longest run of 0x00's in src[] for :: shorthanding.
	bestBase, bestLen := -1, 0
	curBase, curLen := -1, 0
	for i := 0; i < nwords; i++ {
		if words[i] == 0 {
			if curBase == -1 {
				curBase, curLen = i, 1
			} else {
				curLen++
			}
		} else {
			if curBase != -1 {
				if bestBase == -1 || curLen > bestLen {
					bestBase, bestLen = curBase, curLen
				}
				curBase = -1
			}
		}
	}
	if curBase != -1 {
		if bestBase == -1 || curLen > bestLen {
			bestBase, bestLen = curBase, curLen
		}
	}
	if bestBase != -1 && bestLen < 2 {
		bestBase = -1
	}

	//  Format the result.
	tp := ""
	for i := 0; i < nwords; i++ {
		//  Are we inside the best run of 0x00's?
		if bestBase != -1 && i >= bestBase && i < bestBase+bestLen {
			if i == bestBase {
				tp += ":"
			}
			continue
		}
		//  Are we following an initial run of 0x00s or any real hex?
		if i != 0 {
			tp += ":"
		}
		//  Is this address an encapsulated IPv4?
		if i == 6 && bestBase == 0 &&
			(bestLen == 6 || (bestLen == 5 && words[5] == 0xffff)) {
			tp += InetNtop4(src[12:])
			break
		}
		tp += strconv.FormatUint(uint64(words[i]), 16)
	}
	//  Was it a trailing run of 0x00's?
	if bestBase != -1 && bestBase+bestLen == nwords {
		tp += ":"
	}
	return tp
}

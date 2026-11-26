package ip

import (
	"strconv"
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// WsAddress is the address of a ws (WebSocket) endpoint.
type WsAddress struct {
	address IpAddr

	host string
	path string
}

func (wa *WsAddress) CtorWsAddress() {
	wa.address = IpAddr{}
}

func NewWsAddress() *WsAddress {
	wa := &WsAddress{}
	wa.CtorWsAddress()
	return wa
}

// CtorWsAddressFromSockaddr initializes the address from a socket address,
// taking the host from its numeric form.
func (wa *WsAddress) CtorWsAddressFromSockaddr(sa sys.Sockaddr) {
	base.ZmqAssert(sa != nil)
	wa.address = IpAddr{}
	if base.SockaddrFamily(sa) == sys.AF_INET {
		wa.address = IpAddrFromSockaddr(sa)
	} else if base.SockaddrFamily(sa) == sys.AF_INET6 {
		wa.address = IpAddrFromSockaddr(sa)
	}

	wa.path = ""

	hbuf, rc := base.GetnameinfoNumerichost(wa.Addr())
	if rc != 0 {
		wa.host = "localhost"
		return
	}

	var os strings.Builder
	if wa.address.Family() == sys.AF_INET6 {
		os.WriteString("[")
	}
	os.WriteString(hbuf)
	if wa.address.Family() == sys.AF_INET6 {
		os.WriteString("]")
	}
	wa.host = os.String()
}

// Resolve translates textual WS address into an address structure. If
// 'local' is true, names are resolved as local interface names. If it is
// false, names are resolved as remote hostnames. If 'ipv6' is true, the name
// may resolve to IPv6 address.
func (wa *WsAddress) Resolve(name string, local bool, ipv6 bool) error {
	//  find the host part, It's important to use str*r*chr to only get
	//  the latest colon since IPv6 addresses use colons as delemiters.
	delim := strings.LastIndexByte(name, ':')
	if delim == -1 {
		return base.EINVAL
	}
	wa.host = name[:delim]

	// find the path part, which is optional
	delim = strings.LastIndexByte(name, '/')
	var hostName string
	if delim != -1 {
		wa.path = name[delim:]
		// remove the path, otherwise resolving the port will fail with wildcard
		hostName = name[:delim]
	} else {
		wa.path = "/"
		hostName = name
	}

	var resolverOpts IpResolverOptions
	resolverOpts.CtorIpResolverOptions()
	resolverOpts.Bindable(local).
		AllowDns(!local).
		AllowNicName(local).
		Ipv6(ipv6).
		AllowPath(true).
		ExpectPort(true)

	var resolver IpResolver
	resolver.CtorIpResolver(resolverOpts)

	return resolver.Resolve(&wa.address, hostName)
}

// ToString is the opposite to Resolve.
func (wa *WsAddress) ToString(addr *string) int {
	*addr = "ws://" + wa.Host() + ":" +
		strconv.Itoa(int(wa.address.Port())) + wa.path
	return 0
}

// Family returns the address family.
func (wa *WsAddress) Family() int {
	return wa.address.Family()
}

// Addr returns the address as a socket address.
func (wa *WsAddress) Addr() sys.Sockaddr {
	return wa.address.AsSockaddr()
}

func (wa *WsAddress) Host() string {
	return wa.host
}

func (wa *WsAddress) Path() string {
	return wa.path
}

package ip

import (
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// UdpAddress is the address of a udp endpoint: a target address, and the
// address and interface to bind to.
type UdpAddress struct {
	bindAddress   IpAddr
	bindInterface int
	targetAddress IpAddr
	isMulticast   bool
	address       string
}

func (ua *UdpAddress) CtorUdpAddress() {
	ua.bindInterface = -1
	ua.isMulticast = false
	ua.bindAddress = IpAddrAny(sys.AF_INET)
	ua.targetAddress = IpAddrAny(sys.AF_INET)
}

func NewUdpAddress() *UdpAddress {
	ua := &UdpAddress{}
	ua.CtorUdpAddress()
	return ua
}

func (ua *UdpAddress) Resolve(name string, bind bool, ipv6 bool) error {
	//  No IPv6 support yet
	hasInterface := false

	ua.address = name

	//  If we have a semicolon then we should have an interface specifier in the
	//  URL
	srcDelimiter := strings.LastIndexByte(name, ';')
	if srcDelimiter != -1 {
		srcName := name[:srcDelimiter]

		var srcResolverOpts IpResolverOptions
		srcResolverOpts.CtorIpResolverOptions()

		srcResolverOpts.
			Bindable(true).
			//  Restrict hostname/service to literals to avoid any DNS
			//  lookups or service-name irregularity due to
			//  indeterminate socktype.
			AllowDns(false).
			AllowNicName(true).
			Ipv6(ipv6).
			ExpectPort(false)

		var srcResolver IpResolver
		srcResolver.CtorIpResolver(srcResolverOpts)

		if err := srcResolver.Resolve(&ua.bindAddress, srcName); err != nil {
			return err
		}

		if ua.bindAddress.IsMulticast() {
			//  It doesn't make sense to have a multicast address as a source
			return base.EINVAL
		}

		//  This is a hack because we need the interface index when binding
		//  multicast IPv6, we can't do it by address. Unfortunately for the
		//  time being we don't have a generic platform-independent function to
		//  resolve an interface index from an address, so we only support it
		//  when an actual interface name is provided.
		if srcName == "*" {
			ua.bindInterface = 0
		} else {
			ua.bindInterface = int(ifNametoindex(srcName))
			if ua.bindInterface == 0 {
				//  Error, probably not an interface name.
				ua.bindInterface = -1
			}
		}

		hasInterface = true
		name = name[srcDelimiter+1:]
	}

	var resolverOpts IpResolverOptions
	resolverOpts.CtorIpResolverOptions()

	resolverOpts.Bindable(bind).
		AllowDns(true).
		AllowNicName(bind).
		ExpectPort(true).
		Ipv6(ipv6)

	var resolver IpResolver
	resolver.CtorIpResolver(resolverOpts)

	if err := resolver.Resolve(&ua.targetAddress, name); err != nil {
		return err
	}

	ua.isMulticast = ua.targetAddress.IsMulticast()
	port := ua.targetAddress.Port()

	if hasInterface {
		//  If we have an interface specifier then the target address must be a
		//  multicast address
		if !ua.isMulticast {
			return base.EINVAL
		}

		ua.bindAddress.SetPort(port)
	} else {
		//  If we don't have an explicit interface specifier then the URL is
		//  ambiguous: if the target address is multicast then it's the
		//  destination address and the bind address is ANY, if it's unicast
		//  then it's the bind address when 'bind' is true and the destination
		//  otherwise
		if ua.isMulticast || !bind {
			ua.bindAddress = IpAddrAny(ua.targetAddress.Family())
			ua.bindAddress.SetPort(port)
			ua.bindInterface = 0
		} else {
			//  If we were asked for a bind socket and the address
			//  provided was not multicast then it was really meant as
			//  a bind address and the targetAddress is useless.
			ua.bindAddress = ua.targetAddress
		}
	}

	if ua.bindAddress.Family() != ua.targetAddress.Family() {
		return base.EINVAL
	}

	//  For IPv6 multicast we *must* have an interface index since we can't
	//  bind by address.
	if ipv6 && ua.isMulticast && ua.bindInterface < 0 {
		return base.ENODEV
	}

	return nil
}

func (ua *UdpAddress) Family() int {
	return ua.bindAddress.Family()
}

func (ua *UdpAddress) IsMcast() bool {
	return ua.isMulticast
}

func (ua *UdpAddress) BindAddr() *IpAddr {
	return &ua.bindAddress
}

func (ua *UdpAddress) BindIf() int {
	return ua.bindInterface
}

func (ua *UdpAddress) TargetAddr() *IpAddr {
	return &ua.targetAddress
}

// ToString is the opposite to Resolve.
func (ua *UdpAddress) ToString(addr *string) int {
	// XXX what do (factor TCP code?)
	*addr = ua.address
	return 0
}

// ifNametoindex stands in for the libc if_nametoindex, which is not
// available without cgo: net.InterfaceByName gives the index. Returns 0 when
// there is no interface of that name.

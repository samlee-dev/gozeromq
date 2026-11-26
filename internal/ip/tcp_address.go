package ip

import (
	"bytes"
	"strconv"
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// TcpAddress is the address of a tcp endpoint, with an optional source
// address.
type TcpAddress struct {
	address       IpAddr
	sourceAddress IpAddr
	hasSrcAddr    bool
}

func (ta *TcpAddress) CtorTcpAddress() {
	ta.hasSrcAddr = false
	ta.address = IpAddr{}
	ta.sourceAddress = IpAddr{}
}

func NewTcpAddress() *TcpAddress {
	ta := &TcpAddress{}
	ta.CtorTcpAddress()
	return ta
}

// CtorTcpAddressFromSockaddr initializes the address from a socket address;
// anything but an AF_INET or AF_INET6 address leaves it empty.
func (ta *TcpAddress) CtorTcpAddressFromSockaddr(sa sys.Sockaddr) {
	ta.hasSrcAddr = false
	base.ZmqAssert(sa != nil)

	ta.address = IpAddr{}
	ta.sourceAddress = IpAddr{}
	if base.SockaddrFamily(sa) == sys.AF_INET {
		ta.address = IpAddrFromSockaddr(sa)
	} else if base.SockaddrFamily(sa) == sys.AF_INET6 {
		ta.address = IpAddrFromSockaddr(sa)
	}
}

func NewTcpAddressFromSockaddr(sa sys.Sockaddr) *TcpAddress {
	ta := &TcpAddress{}
	ta.CtorTcpAddressFromSockaddr(sa)
	return ta
}

// Resolve translates textual TCP address into an address structure. If
// 'local' is true, names are resolved as local interface names. If it is
// false, names are resolved as remote hostnames. If 'ipv6' is true, the name
// may resolve to IPv6 address.
func (ta *TcpAddress) Resolve(name string, local bool, ipv6 bool) error {
	// Test the ';' to know if we have a source address in name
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
			ExpectPort(true)

		var srcResolver IpResolver
		srcResolver.CtorIpResolver(srcResolverOpts)

		if err := srcResolver.Resolve(&ta.sourceAddress, srcName); err != nil {
			return err
		}
		name = name[srcDelimiter+1:]
		ta.hasSrcAddr = true
	}

	var resolverOpts IpResolverOptions
	resolverOpts.CtorIpResolverOptions()

	resolverOpts.Bindable(local).
		AllowDns(true).
		AllowNicName(local).
		Ipv6(ipv6).
		ExpectPort(true)

	var resolver IpResolver
	resolver.CtorIpResolver(resolverOpts)

	return resolver.Resolve(&ta.address, name)
}

// makeAddressString formats a host and a port as a tcp:// endpoint. The port
// is in host byte order.
func makeAddressString(hbuf string, port uint16, ipv6Prefix string, ipv6Suffix string) string {
	const maxPortStrLength = 5
	var buf bytes.Buffer
	buf.WriteString(ipv6Prefix)
	buf.WriteString(hbuf)
	buf.WriteString(ipv6Suffix)
	res := strconv.Itoa(int(port))
	base.ZmqAssert(len(res) > 0 && len(res) < maxPortStrLength+1)
	buf.WriteString(res)
	return buf.String()
}

// ToString is the opposite to Resolve.
func (ta *TcpAddress) ToString(addr *string) int {
	if ta.address.Family() != sys.AF_INET &&
		ta.address.Family() != sys.AF_INET6 {
		*addr = ""
		return -1
	}

	//  Numeric host only: the port is formatted directly, without service
	//  resolving.
	hbuf, rc := base.GetnameinfoNumerichost(ta.Addr())
	if rc != 0 {
		*addr = ""
		return rc
	}

	const ipv4Prefix = "tcp://"
	const ipv4Suffix = ":"
	const ipv6Prefix = "tcp://["
	const ipv6Suffix = "]:"
	if ta.address.Family() == sys.AF_INET6 {
		*addr = makeAddressString(hbuf, ta.address.sinPort, ipv6Prefix,
			ipv6Suffix)
	} else {
		*addr = makeAddressString(hbuf, ta.address.sinPort, ipv4Prefix,
			ipv4Suffix)
	}
	return 0
}

// Addr returns the address as a socket address.
func (ta *TcpAddress) Addr() sys.Sockaddr {
	return ta.address.AsSockaddr()
}

// SrcAddr returns the source address as a socket address.
func (ta *TcpAddress) SrcAddr() sys.Sockaddr {
	return ta.sourceAddress.AsSockaddr()
}

func (ta *TcpAddress) HasSrcAddr() bool {
	return ta.hasSrcAddr
}

func (ta *TcpAddress) Family() int {
	return ta.address.Family()
}

// TcpAddressMask is a network address with a CIDR mask. It is a plain
// struct that may be copied.
type TcpAddressMask struct {
	networkAddress IpAddr
	addressMask    int
}

func (tam *TcpAddressMask) CtorTcpAddressMask() {
	tam.addressMask = -1
	tam.networkAddress = IpAddr{}
}

func NewTcpAddressMask() *TcpAddressMask {
	tam := &TcpAddressMask{}
	tam.CtorTcpAddressMask()
	return tam
}

// Resolve enhances TcpAddress.Resolve with ability to parse additional
// cidr-like(/xx) mask value at the end of the name string. Works only with
// remote hostnames.
func (tam *TcpAddressMask) Resolve(name string, ipv6 bool) error {
	// Find '/' at the end that separates address from the cidr mask number.
	// Allow empty mask clause and treat it like '/32' for ipv4 or '/128' for ipv6.
	var addrStr, maskStr string
	delimiter := strings.LastIndexByte(name, '/')
	if delimiter != -1 {
		addrStr = name[:delimiter]
		maskStr = name[delimiter+1:]
		if maskStr == "" {
			return base.EINVAL
		}
	} else {
		addrStr = name
	}

	// Parse address part using standard routines.
	var resolverOpts IpResolverOptions
	resolverOpts.CtorIpResolverOptions()

	resolverOpts.Bindable(false).
		AllowDns(false).
		AllowNicName(false).
		Ipv6(ipv6).
		ExpectPort(false)

	var resolver IpResolver
	resolver.CtorIpResolver(resolverOpts)

	if err := resolver.Resolve(&tam.networkAddress, addrStr); err != nil {
		return err
	}

	// Parse the cidr mask number.
	const fullMaskIpv4 = len(tam.networkAddress.SinAddr) * 8
	const fullMaskIpv6 = len(tam.networkAddress.Sin6Addr) * 8
	if maskStr == "" {
		if tam.networkAddress.Family() == sys.AF_INET6 {
			tam.addressMask = fullMaskIpv6
		} else {
			tam.addressMask = fullMaskIpv4
		}
	} else if maskStr == "0" {
		tam.addressMask = 0
	} else {
		//  Leading decimal digits; 0 when there are none.
		mask := base.Atoi(maskStr)
		if (mask < 1) ||
			(tam.networkAddress.Family() == sys.AF_INET6 && mask > fullMaskIpv6) ||
			(tam.networkAddress.Family() != sys.AF_INET6 && mask > fullMaskIpv4) {
			return base.EINVAL
		}
		tam.addressMask = mask
	}

	return nil
}

func (tam *TcpAddressMask) MatchAddress(ss sys.Sockaddr) bool {
	base.ZmqAssert(tam.addressMask != -1 && ss != nil)

	if base.SockaddrFamily(ss) != tam.networkAddress.SaFamily {
		return false
	}

	if tam.addressMask > 0 {
		var mask int
		var ourBytes, theirBytes []byte
		if base.SockaddrFamily(ss) == sys.AF_INET6 {
			theirBytes = ss.(*sys.SockaddrInet6).Addr[:]
			ourBytes = tam.networkAddress.Sin6Addr[:]
			mask = len(tam.networkAddress.Sin6Addr) * 8
		} else {
			theirBytes = ss.(*sys.SockaddrInet4).Addr[:]
			ourBytes = tam.networkAddress.SinAddr[:]
			mask = len(tam.networkAddress.SinAddr) * 8
		}
		if tam.addressMask < mask {
			mask = tam.addressMask
		}

		fullBytes := mask / 8
		if !bytes.Equal(ourBytes[:fullBytes], theirBytes[:fullBytes]) {
			return false
		}

		lastByteBits := uint8(uint(0xff) << uint(8-mask%8))
		if lastByteBits != 0 {
			if (theirBytes[fullBytes] & lastByteBits) != (ourBytes[fullBytes] & lastByteBits) {
				return false
			}
		}
	}

	return true
}

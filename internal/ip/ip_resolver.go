package ip

import (
	"errors"
	"net"
	"net/netip"
	"strings"
	"syscall"
	"time"

	zmqbase "github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// Addrinfo holds the members of the libc struct addrinfo that the resolver
// sets in the hints it passes to getaddrinfo.
type Addrinfo struct {
	AiFlags    int
	AiFamily   int
	aiSocktype int
}

// IpAddr is an IPv4 or IPv6 socket address (the fields of a sockaddr_in or
// a sockaddr_in6). The port is kept in host byte order.
type IpAddr struct {
	//  Address family: AF_INET or AF_INET6, 0 when unset.
	SaFamily int
	//  Port of either family, in host byte order.
	sinPort uint16
	//  IPv4 address.
	SinAddr [4]byte
	//  IPv6 flow information.
	sin6Flowinfo uint32
	//  IPv6 address.
	Sin6Addr [16]byte
	//  IPv6 scope ID.
	sin6ScopeId uint32
}

func (ia *IpAddr) Family() int {
	return ia.SaFamily
}

func (ia *IpAddr) IsMulticast() bool {
	if ia.Family() == sys.AF_INET {
		//  IPv4 Multicast: address MSBs are 1110
		//  Range: 224.0.0.0 - 239.255.255.255
		return ia.SinAddr[0]&0xf0 == 0xe0
	}
	//  IPv6 Multicast: ff00::/8
	return ia.Sin6Addr[0] == 0xff
}

func (ia *IpAddr) Port() uint16 {
	//  One field holds the port of both families, in host byte order.
	return ia.sinPort
}

// AsSockaddr returns the address as a socket address: anything that is not
// AF_INET6 is taken for an IPv4 address. A new object is returned by
// each call (golang.org/x/sys/unix writes into the socket addresses it is
// given). golang.org/x/sys/unix has no room for sin6_flowinfo: it is sent to
// the kernel as zero.
func (ia *IpAddr) AsSockaddr() sys.Sockaddr {
	if ia.Family() == sys.AF_INET6 {
		return &sys.SockaddrInet6{
			Port:   int(ia.sinPort),
			ZoneId: ia.sin6ScopeId,
			Addr:   ia.Sin6Addr,
		}
	}
	return &sys.SockaddrInet4{
		Port: int(ia.sinPort),
		Addr: ia.SinAddr,
	}
}

func (ia *IpAddr) SetPort(port uint16) {
	//  One field holds the port of both families, in host byte order.
	ia.sinPort = port
}

// IpAddrAny constructs an "ANY" address for the given family.
func IpAddrAny(family int) IpAddr {
	var addr IpAddr

	if family == sys.AF_INET {
		addr = IpAddr{}
		addr.SaFamily = sys.AF_INET
		//  htonl (INADDR_ANY)
		addr.SinAddr = [4]byte{0, 0, 0, 0}
	} else if family == sys.AF_INET6 {
		addr = IpAddr{}
		addr.SaFamily = sys.AF_INET6
		//  in6addr_any
		addr.Sin6Addr = [16]byte{}
	} else {
		zmqbase.ZmqAssert(false)
	}

	return addr
}

// IpAddrFromSockaddr converts a socket address to an IpAddr. An address that
// is neither AF_INET nor AF_INET6 gives a zeroed IpAddr.
func IpAddrFromSockaddr(sa sys.Sockaddr) IpAddr {
	var addr IpAddr

	switch sa := sa.(type) {
	case *sys.SockaddrInet4:
		addr.SaFamily = sys.AF_INET
		addr.sinPort = uint16(sa.Port)
		addr.SinAddr = sa.Addr
	case *sys.SockaddrInet6:
		addr.SaFamily = sys.AF_INET6
		addr.sinPort = uint16(sa.Port)
		addr.Sin6Addr = sa.Addr
		addr.sin6ScopeId = sa.ZoneId
	}

	return addr
}

// IpResolverOptions holds the options of an IpResolver.
type IpResolverOptions struct {
	bindableWanted bool
	nicNameAllowed bool
	ipv6Wanted     bool
	portExpected   bool
	dnsAllowed     bool
	pathAllowed    bool
}

func (iro *IpResolverOptions) CtorIpResolverOptions() {
	iro.bindableWanted = false
	iro.nicNameAllowed = false
	iro.ipv6Wanted = false
	iro.portExpected = false
	iro.dnsAllowed = false
	iro.pathAllowed = false
}

func NewIpResolverOptions() *IpResolverOptions {
	iro := &IpResolverOptions{}
	iro.CtorIpResolverOptions()
	return iro
}

func (iro *IpResolverOptions) Bindable(bindable bool) *IpResolverOptions {
	iro.bindableWanted = bindable

	return iro
}

func (iro *IpResolverOptions) AllowNicName(allow bool) *IpResolverOptions {
	iro.nicNameAllowed = allow

	return iro
}

func (iro *IpResolverOptions) Ipv6(ipv6 bool) *IpResolverOptions {
	iro.ipv6Wanted = ipv6

	return iro
}

// ExpectPort: if true we expect that the host will be followed by a colon
// and a port number or service name
func (iro *IpResolverOptions) ExpectPort(expect bool) *IpResolverOptions {
	iro.portExpected = expect

	return iro
}

func (iro *IpResolverOptions) AllowDns(allow bool) *IpResolverOptions {
	iro.dnsAllowed = allow

	return iro
}

func (iro *IpResolverOptions) AllowPath(allow bool) *IpResolverOptions {
	iro.pathAllowed = allow

	return iro
}

// GetBindable reports whether a bindable address is wanted.
func (iro *IpResolverOptions) GetBindable() bool {
	return iro.bindableWanted
}

// GetAllowNicName reports whether a network interface name is allowed.
func (iro *IpResolverOptions) GetAllowNicName() bool {
	return iro.nicNameAllowed
}

// GetIpv6 reports whether IPv6 is wanted.
func (iro *IpResolverOptions) GetIpv6() bool {
	return iro.ipv6Wanted
}

// GetExpectPort reports whether a port is expected after the host.
func (iro *IpResolverOptions) GetExpectPort() bool {
	return iro.portExpected
}

// GetAllowDns reports whether DNS lookups are allowed.
func (iro *IpResolverOptions) GetAllowDns() bool {
	return iro.dnsAllowed
}

// GetAllowPath reports whether a path after the address is allowed.
func (iro *IpResolverOptions) GetAllowPath() bool {
	return iro.pathAllowed
}

// IIpResolver holds the methods of IpResolver that tests override.
type IIpResolver interface {
	//  Returns the candidate addresses and 0, or an EAI_ error value.
	DoGetaddrinfo(node string, service *string, hints *Addrinfo) (res []IpAddr, rc int)

	DoIfNametoindex(ifname string) uint32
}

// IpResolver resolves the textual form of an IP address, with options
// saying what is accepted.
type IpResolver struct {
	//  The most derived object; virtual methods are called through it.
	vIpResolver IIpResolver

	options IpResolverOptions
}

func (ir *IpResolver) CtorIpResolver(opts IpResolverOptions) {
	ir.SetVirtualIpResolver(ir)
	ir.options = opts
}

func NewIpResolver(opts IpResolverOptions) *IpResolver {
	ir := &IpResolver{}
	ir.CtorIpResolver(opts)
	return ir
}

// SetVirtualIpResolver records the most derived object.
func (ir *IpResolver) SetVirtualIpResolver(v IIpResolver) {
	ir.vIpResolver = v
}

func (ir *IpResolver) Delete() {
}

func (ir *IpResolver) Resolve(ipAddr *IpAddr, name string) error {
	var addr string
	var port uint16

	if ir.options.GetExpectPort() {
		//  We expect 'addr:port'. It's important to use str*r*chr to only get
		//  the latest colon since IPv6 addresses use colons as delemiters.
		delim := strings.LastIndexByte(name, ':')

		if delim == -1 {
			return zmqbase.EINVAL
		}

		addr = name[:delim]
		portStr := name[delim+1:]

		if portStr == "*" {
			if ir.options.GetBindable() {
				//  Resolve wildcard to 0 to allow autoselection of port
				port = 0
			} else {
				return zmqbase.EINVAL
			}
		} else if portStr == "0" {
			//  Using "0" for a bind address is equivalent to using "*". For a
			//  connectable address it could be used to connect to port 0.
			port = 0
		} else {
			//  Parse the port number (0 is not a valid port).
			port = uint16(zmqbase.Atoi(portStr))
			if port == 0 {
				return zmqbase.EINVAL
			}
		}
	} else {
		addr = name
		port = 0
	}

	// Check if path is allowed in ip address, if allowed it must be truncated
	if ir.options.GetAllowPath() {
		pos := strings.IndexByte(addr, '/')
		if pos != -1 {
			addr = addr[:pos]
		}
	}

	//  Trim any square brackets surrounding the address. Used for
	//  IPv6 addresses to remove the confusion with the port
	//  delimiter.
	//  TODO Should we validate that the brackets are present if
	//  'addr' contains ':' ?
	const bracketsLength = 2
	if len(addr) >= bracketsLength && addr[0] == '[' &&
		addr[len(addr)-1] == ']' {
		addr = addr[1 : 1+len(addr)-bracketsLength]
	}

	//  Look for an interface name / zone_id in the address
	//  Reference: https://tools.ietf.org/html/rfc4007
	pos := strings.LastIndexByte(addr, '%')
	var zoneId uint32 = 0

	if pos != -1 {
		ifStr := addr[pos+1:]
		if ifStr == "" {
			return zmqbase.EINVAL
		}
		addr = addr[:pos]

		if Isalpha(ifStr[0]) {
			zoneId = ir.vIpResolver.DoIfNametoindex(ifStr)
		} else {
			zoneId = uint32(zmqbase.Atoi(ifStr))
		}

		if zoneId == 0 {
			return zmqbase.EINVAL
		}
	}

	resolved := false
	addrStr := addr

	if ir.options.GetBindable() && addr == "*" {
		//  Return an ANY address
		if ir.options.GetIpv6() {
			*ipAddr = IpAddrAny(sys.AF_INET6)
		} else {
			*ipAddr = IpAddrAny(sys.AF_INET)
		}
		resolved = true
	}

	if !resolved && ir.options.GetAllowNicName() {
		//  Try to resolve the string as a NIC name.
		err := ir.ResolveNicName(ipAddr, addrStr)

		if err == nil {
			resolved = true
		} else if err != zmqbase.ENODEV {
			return err
		}
	}

	if !resolved {
		if err := ir.ResolveGetaddrinfo(ipAddr, addrStr); err != nil {
			return err
		}
		resolved = true
	}

	//  Store the port into the structure. We could get 'getaddrinfo' to do it
	//  for us but since we don't resolve service names it's a bit overkill and
	//  we'd still have to do it manually when the address is resolved by
	//  'ResolveNicName'
	ipAddr.SetPort(port)

	if ipAddr.Family() == sys.AF_INET6 {
		ipAddr.sin6ScopeId = zoneId
	}

	zmqbase.ZmqAssert(resolved == true)
	return nil
}

func (ir *IpResolver) ResolveGetaddrinfo(ipAddr *IpAddr, addr string) error {
	var res []IpAddr
	var req Addrinfo

	//  Choose IPv4 or IPv6 protocol family. Note that IPv6 allows for
	//  IPv4-in-IPv6 addresses.
	if ir.options.GetIpv6() {
		req.AiFamily = sys.AF_INET6
	} else {
		req.AiFamily = sys.AF_INET
	}

	//  Arbitrary, not used in the output, but avoids duplicate results.
	req.aiSocktype = sys.SOCK_STREAM

	req.AiFlags = 0

	if ir.options.GetBindable() {
		req.AiFlags |= zmqbase.AI_PASSIVE
	}

	if !ir.options.GetAllowDns() {
		req.AiFlags |= zmqbase.AI_NUMERICHOST
	}

	//  In this API we only require IPv4-mapped addresses when
	//  no native IPv6 interfaces are available (~AI_ALL).
	//  This saves an additional DNS roundtrip for IPv4 addresses.
	if req.AiFamily == sys.AF_INET6 {
		req.AiFlags |= zmqbase.AI_V4MAPPED
	}

	//  Resolve the literal address. Some of the error info is lost in case
	//  of error, however, there's no way to report EAI errors via errno.
	res, rc := ir.vIpResolver.DoGetaddrinfo(addr, nil, &req)

	// Some OS do have AI_V4MAPPED defined but it is not supported in getaddrinfo()
	// returning EAI_BADFLAGS. Detect this and retry
	if rc == zmqbase.EAI_BADFLAGS && req.AiFlags&zmqbase.AI_V4MAPPED != 0 {
		req.AiFlags &^= zmqbase.AI_V4MAPPED
		res, rc = ir.vIpResolver.DoGetaddrinfo(addr, nil, &req)
	}

	if rc != 0 {
		switch rc {
		case zmqbase.EAI_MEMORY:
			return zmqbase.ENOMEM
		default:
			if ir.options.GetBindable() {
				return zmqbase.ENODEV
			} else {
				return zmqbase.EINVAL
			}
		}
	}

	//  Use the first result.
	zmqbase.ZmqAssert(len(res) != 0)
	*ipAddr = res[0]

	return nil
}

// ResolveNicName resolves a network interface name to the address of that
// interface. On these platforms, network interface name can be queried
// using getifaddrs function.
func (ir *IpResolver) ResolveNicName(ipAddr *IpAddr, nic string) error {
	//  Get the addresses.
	var ifa []IpAddr
	var err error
	const maxAttempts = 10
	const backoffMsec = 1
	for i := 0; i < maxAttempts; i++ {
		ifa, err = getifaddrs(nic)
		if err != zmqbase.ECONNREFUSED {
			break
		}
		time.Sleep(time.Duration((backoffMsec<<i)*1000) * time.Microsecond)
	}

	if err == zmqbase.EINVAL || err == sys.EOPNOTSUPP {
		// Windows Subsystem for Linux compatibility
		return zmqbase.ENODEV
	}
	zmqbase.NoError(err)
	//  The list only holds the addresses of the interface called 'nic';
	//  there may be none.

	//  Find the corresponding network interface.
	found := false
	for ifp := 0; ifp != len(ifa); ifp++ {
		family := ifa[ifp].Family()
		wanted := sys.AF_INET
		if ir.options.GetIpv6() {
			wanted = sys.AF_INET6
		}
		//  Every entry belongs to the interface called nic (see getifaddrs).
		if family == wanted {
			*ipAddr = ifa[ifp]
			found = true
			break
		}
	}

	if !found {
		return zmqbase.ENODEV
	}
	return nil
}

// DoGetaddrinfo calls getaddrinfo; tests override it.
func (ir *IpResolver) DoGetaddrinfo(node string, service *string, hints *Addrinfo) (res []IpAddr, rc int) {
	return Getaddrinfo(node, service, hints)
}

// DoIfNametoindex returns the index of the interface called ifname, or 0
// when there is no interface of that name.
func (ir *IpResolver) DoIfNametoindex(ifname string) uint32 {
	return ifNametoindex(ifname)
}

// ifNametoindex stands in for the libc if_nametoindex (not available without
// cgo): the index of the interface called ifname, 0 when there is none.
func ifNametoindex(ifname string) uint32 {
	if index, ok := nametoindex(ifname); ok {
		return index
	}
	ifi, err := net.InterfaceByName(ifname)
	if err != nil {
		return 0
	}
	return uint32(ifi.Index)
}

// getifaddrs stands in for the libc getifaddrs, which is not available
// without cgo: net.InterfaceByName and net.Interface.Addrs give the
// addresses of the interface called nic, in the order the kernel reports
// them. Unlike the libc function the list is already restricted to that one
// interface, and it is empty when there is no such interface. An error is
// returned when the system calls made on the way fail.
func getifaddrs(nic string) (ifa []IpAddr, err error) {
	//  net.InterfaceByName reads the whole interface table: first see
	//  whether there is an interface of that name (a bind or connect to a
	//  numeric address always asks).
	if index, ok := nametoindex(nic); ok && index == 0 {
		return nil, nil
	}
	ifi, err := net.InterfaceByName(nic)
	var addrs []net.Addr
	if err == nil {
		addrs, err = ifi.Addrs()
	}
	if err != nil {
		var en syscall.Errno
		if errors.As(err, &en) {
			return nil, sys.TranslateErrno(en)
		}
		//  No interface of that name.
		return nil, nil
	}

	for _, addr := range addrs {
		ipnet, ok := addr.(*net.IPNet)
		if !ok {
			continue
		}

		var ifp IpAddr
		if ip4 := ipnet.IP.To4(); ip4 != nil {
			ifp.SaFamily = sys.AF_INET
			copy(ifp.SinAddr[:], ip4)
		} else if len(ipnet.IP) == net.IPv6len {
			ifp.SaFamily = sys.AF_INET6
			copy(ifp.Sin6Addr[:], ipnet.IP)
			//  As getifaddrs does for the link-local addresses
			//  (IN6_IS_ADDR_LINKLOCAL || IN6_IS_ADDR_MC_LINKLOCAL).
			if (ifp.Sin6Addr[0] == 0xfe && ifp.Sin6Addr[1]&0xc0 == 0x80) ||
				(ifp.Sin6Addr[0] == 0xff && ifp.Sin6Addr[1]&0x0f == 0x02) {
				ifp.sin6ScopeId = uint32(ifi.Index)
			}
		} else {
			continue
		}
		ifa = append(ifa, ifp)
	}
	return ifa, nil
}

// getaddrinfo stands in for the libc getaddrinfo, which is not available
// without cgo. It returns the candidate addresses and 0, or an EAI_ error
// value. Only what the resolver asks for is implemented:
//
//   - hints.aiFamily is AF_INET (IPv4 results only) or AF_INET6 (IPv6
//     results; with AI_V4MAPPED the IPv4 addresses are returned as
//     IPv4-mapped IPv6 addresses when there is no IPv6 address).
//   - Numeric addresses are parsed here as glibc does: inet_aton for IPv4,
//     net/netip.ParseAddr standing in for inet_pton (AF_INET6).
//   - With AI_NUMERICHOST nothing else is tried. Otherwise the name is looked
//     up with net.LookupIP, standing in for the name service switch of libc.
//   - AI_PASSIVE only changes the result for a missing node, which the
//     resolver never passes: it is accepted and has no effect.
//   - Service names are not supported (the resolver always passes nil).
func Getaddrinfo(node string, service *string, hints *Addrinfo) ([]IpAddr, int) {
	if hints.AiFlags&^(zmqbase.AI_PASSIVE|zmqbase.AI_NUMERICHOST|zmqbase.AI_V4MAPPED) != 0 {
		return nil, zmqbase.EAI_BADFLAGS
	}
	if hints.AiFamily != sys.AF_INET && hints.AiFamily != sys.AF_INET6 {
		return nil, zmqbase.EAI_FAMILY
	}
	if service != nil {
		return nil, zmqbase.EAI_SERVICE
	}

	//  A numeric IPv4 address.
	if ip4, ok := InetAtonExact(node); ok {
		if hints.AiFamily == sys.AF_INET {
			return []IpAddr{getaddrinfoIpv4(ip4)}, 0
		}
		if hints.AiFlags&zmqbase.AI_V4MAPPED != 0 {
			return []IpAddr{getaddrinfoIpv4Mapped(ip4)}, 0
		}
		return nil, zmqbase.EAI_ADDRFAMILY
	}

	//  A numeric IPv6 address (scopes are handled by the caller).
	if ip6, err := netip.ParseAddr(node); err == nil && ip6.Is6() && ip6.Zone() == "" {
		if hints.AiFamily == sys.AF_INET6 {
			return []IpAddr{getaddrinfoIpv6(ip6.As16())}, 0
		}
		if ip6.Is4In6() {
			return []IpAddr{getaddrinfoIpv4(ip6.Unmap().As4())}, 0
		}
		return nil, zmqbase.EAI_ADDRFAMILY
	}

	if hints.AiFlags&zmqbase.AI_NUMERICHOST != 0 || node == "" {
		return nil, zmqbase.EAI_NONAME
	}

	//  A host name.
	ips, err := net.LookupIP(node)
	if err != nil {
		var dnsError *net.DNSError
		if errors.As(err, &dnsError) && !dnsError.IsNotFound {
			if dnsError.IsTemporary || dnsError.IsTimeout {
				return nil, zmqbase.EAI_AGAIN
			}
			return nil, zmqbase.EAI_FAIL
		}
		return nil, zmqbase.EAI_NONAME
	}

	var res4 []IpAddr
	var res4Mapped []IpAddr
	var res6 []IpAddr
	for _, ip := range ips {
		if ip4 := ip.To4(); ip4 != nil {
			res4 = append(res4, getaddrinfoIpv4([4]byte(ip4)))
			res4Mapped = append(res4Mapped, getaddrinfoIpv4Mapped([4]byte(ip4)))
		} else if len(ip) == net.IPv6len {
			res6 = append(res6, getaddrinfoIpv6([16]byte(ip)))
		}
	}

	res := res4
	if hints.AiFamily == sys.AF_INET6 {
		res = res6
		if len(res) == 0 && hints.AiFlags&zmqbase.AI_V4MAPPED != 0 {
			res = res4Mapped
		}
	}
	if len(res) == 0 {
		return nil, zmqbase.EAI_NONAME
	}
	return res, 0
}

// getaddrinfoIpv4 makes the sockaddr_in of a getaddrinfo result.
func getaddrinfoIpv4(ip4 [4]byte) IpAddr {
	var addr IpAddr
	addr.SaFamily = sys.AF_INET
	addr.SinAddr = ip4
	return addr
}

// getaddrinfoIpv4Mapped makes the sockaddr_in6 of a getaddrinfo result
// holding an IPv4-mapped IPv6 address (::ffff:a.b.c.d).
func getaddrinfoIpv4Mapped(ip4 [4]byte) IpAddr {
	var addr IpAddr
	addr.SaFamily = sys.AF_INET6
	addr.Sin6Addr[10] = 0xff
	addr.Sin6Addr[11] = 0xff
	copy(addr.Sin6Addr[12:], ip4[:])
	return addr
}

// getaddrinfoIpv6 makes the sockaddr_in6 of a getaddrinfo result.
func getaddrinfoIpv6(ip6 [16]byte) IpAddr {
	var addr IpAddr
	addr.SaFamily = sys.AF_INET6
	addr.Sin6Addr = ip6
	return addr
}

// inetAtonExact stands in for the libc inet_aton as getaddrinfo uses it (the
// whole string must be an address). The forms a.b.c.d, a.b.c, a.b and a are
// accepted, each part being a C number: 0x for hexadecimal, a leading 0 for
// octal, decimal otherwise.
func InetAtonExact(cp string) ([4]byte, bool) {
	var res [4]byte
	max := [4]uint64{0xffffffff, 0xffffff, 0xffff, 0xff}
	var val uint64
	pp := 0
	i := 0

	for {
		//  Collect number up to ``.''.
		//  Values are specified as for C:
		//  0x=hex, 0=octal, isdigit=decimal.
		if i >= len(cp) || cp[i] < '0' || cp[i] > '9' {
			return res, false
		}

		//  strtoul (cp, &endp, 0)
		base := uint64(10)
		if cp[i] == '0' {
			if i+2 < len(cp) && (cp[i+1] == 'x' || cp[i+1] == 'X') && inetAtonDigit(cp[i+2]) < 16 {
				base = 16
				i += 2
			} else {
				base = 8
			}
		}
		val = 0
		for i < len(cp) && inetAtonDigit(cp[i]) < base {
			val = val*base + inetAtonDigit(cp[i])
			if val > 0xffffffff {
				return res, false
			}
			i++
		}

		if i < len(cp) && cp[i] == '.' {
			//  Internet format:
			//    a.b.c.d
			//    a.b.c   (with c treated as 16 bits)
			//    a.b     (with b treated as 24 bits)
			if pp > 2 || val > 0xff {
				return res, false
			}
			res[pp] = byte(val)
			pp++
			i++
		} else {
			break
		}
	}

	//  Check for trailing garbage.
	if i != len(cp) {
		return res, false
	}

	//  Check whether the last part is in its limits depending on
	//  the number of parts in total.
	if val > max[pp] {
		return res, false
	}

	res[0] |= byte(val >> 24)
	res[1] |= byte(val >> 16)
	res[2] |= byte(val >> 8)
	res[3] |= byte(val)
	return res, true
}

// inetAtonDigit returns the value of a digit in bases up to 16, 16 for
// anything else.
func inetAtonDigit(c byte) uint64 {
	switch {
	case c >= '0' && c <= '9':
		return uint64(c - '0')
	case c >= 'a' && c <= 'f':
		return uint64(c-'a') + 10
	case c >= 'A' && c <= 'F':
		return uint64(c-'A') + 10
	default:
		return 16
	}
}

// isalpha stands in for the libc isalpha, in the "C" locale.
func Isalpha(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

package core

import (
	"bytes"
	"encoding/binary"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
	"github.com/samlee-dev/gozeromq/internal/utils"
)

const (
	//  Normal base 256 key is 32 bytes
	CURVE_KEYSIZE = 32
	//  Key encoded using Z85 is 40 bytes
	CURVE_KEYSIZE_Z85 = 40
)

const BINDDEVSIZ = sys.IFNAMSIZ

// Options holds the options of a socket.
type Options struct {
	//  High-water marks for message pipes.
	sndhwm int
	rcvhwm int

	//  I/O thread affinity.
	Affinity uint64

	//  Socket routing id.
	RoutingIdSize uint8
	RoutingId     [256]byte

	//  Maximum transfer rate [kb/s]. Default 100kb/s.
	rate int

	//  Reliability time interval [ms]. Default 10 seconds.
	recoveryIvl int

	// Sets the time-to-live field in every multicast packet sent.
	MulticastHops int

	// Sets the maximum transport data unit size in every multicast
	// packet sent.
	multicastMaxtpdu int

	// SO_SNDBUF and SO_RCVBUF to be passed to underlying transport sockets.
	sndbuf int
	rcvbuf int

	// Type of service (containing DSCP and ECN socket options)
	Tos int

	// Protocol-defined priority
	Priority int

	//  Socket type.
	Type int8

	//  Linger time, in milliseconds.
	Linger base.AtomicValue

	//  Maximum interval in milliseconds beyond which userspace will
	//  timeout connect().
	//  Default 0 (unused)
	ConnectTimeout int

	//  Maximum interval in milliseconds beyond which TCP will timeout
	//  retransmitted packets.
	//  Default 0 (unused)
	TcpMaxrt int

	//  Disable reconnect under certain conditions
	//  Default 0
	ReconnectStop int

	//  Minimum interval between attempts to reconnect, in milliseconds.
	//  Default 100ms
	ReconnectIvl int

	//  Maximum interval between attempts to reconnect, in milliseconds.
	//  Default 0ms (meaning to use ReconnectIvl)
	ReconnectIvlMax int

	//  Maximum backlog for pending connections.
	Backlog int

	//  Maximal size of message to handle.
	Maxmsgsize int64

	// The timeout for send/recv operations for this socket, in milliseconds.
	rcvtimeo int
	sndtimeo int

	//  If true, IPv6 is enabled (as well as IPv4)
	Ipv6 bool

	//  If 1, connecting pipes are not attached immediately, meaning a send()
	//  on a socket with only connecting pipes would block
	Immediate int

	//  If 1, (x)sub socket should filter the messages. If 0, it should not.
	Filter bool

	//  If true, the subscription matching on (X)PUB and (X)SUB sockets
	//  is reversed. Messages are sent to and received by non-matching
	//  sockets.
	InvertMatching bool

	//  If true, the routing id message is forwarded to the socket.
	RecvRoutingId bool

	// if true, router socket accepts non-zmq tcp connections
	RawSocket bool
	RawNotify bool //  Provide connect notifications

	//  Address of SOCKS proxy
	socksProxyAddress string

	// Credentials for SOCKS proxy.
	// Connection method will be basic auth if username
	// is not empty, no auth otherwise.
	socksProxyUsername string
	socksProxyPassword string

	//  TCP keep-alive settings.
	//  Defaults to -1 = do not change socket options
	TcpKeepalive      int
	TcpKeepaliveCnt   int
	TcpKeepaliveIdle  int
	TcpKeepaliveIntvl int

	// TCP accept() filters
	TcpAcceptFilters []ip.TcpAddressMask

	// IPC accept() filters
	IpcUidAcceptFilters map[uint32]struct{}
	IpcGidAcceptFilters map[uint32]struct{}
	IpcPidAcceptFilters map[int32]struct{}

	//  Security mechanism for all connections on this socket
	Mechanism int

	//  If peer is acting as server for PLAIN or CURVE mechanisms
	AsServer int

	//  ZAP authentication domain
	ZapDomain string

	//  Security credentials for PLAIN mechanism
	PlainUsername string
	PlainPassword string

	//  Security credentials for CURVE mechanism
	CurvePublicKey [CURVE_KEYSIZE]byte
	CurveSecretKey [CURVE_KEYSIZE]byte
	CurveServerKey [CURVE_KEYSIZE]byte

	//  Principals for GSSAPI mechanism
	gssPrincipal        string
	gssServicePrincipal string

	//  Name types GSSAPI principals
	gssPrincipalNt        int
	gssServicePrincipalNt int

	//  If true, gss encryption will be disabled
	gssPlaintext bool

	//  ID of the socket.
	socketId int

	//  If true, socket conflates outgoing/incoming messages.
	//  Applicable to dealer, push/pull, pub/sub socket types.
	//  Cannot receive multi-part messages.
	//  Ignores hwm
	conflate bool

	//  If connection handshake is not done after this many milliseconds,
	//  close socket.  Default is 30 secs.  0 means no handshake timeout.
	HandshakeIvl int

	connected bool
	//  If remote peer receives a PING message and doesn't receive another
	//  message within the ttl value, it should close the connection
	//  (measured in tenths of a second)
	HeartbeatTtl uint16
	//  Time in milliseconds between sending heartbeat PING messages.
	HeartbeatInterval int
	//  Time in milliseconds to wait for a PING response before disconnecting
	HeartbeatTimeout int

	//  When creating a new ZMQ socket, if this option is set the value
	//  will be used as the File Descriptor instead of allocating a new
	//  one via the socket () system call.
	UseFd int

	// Device to bind the underlying socket to, eg. VRF or interface
	BoundDevice string

	//  Enforce a non-empty ZAP domain requirement for PLAIN auth
	ZapEnforceDomain bool

	// Use of loopback fastpath.
	loopbackFastpath bool

	//  Loop sent multicast packets to local sockets
	MulticastLoop bool

	//  Maximal batching size for engines with receiving functionality.
	//  So, if there are 10 messages that fit into the batch size, all of
	//  them may be read by a single 'recv' system call, thus avoiding
	//  unnecessary network stack traversals.
	InBatchSize int
	//  Maximal batching size for engines with sending functionality.
	//  So, if there are 10 messages that fit into the batch size, all of
	//  them may be written by a single 'send' system call, thus avoiding
	//  unnecessary network stack traversals.
	OutBatchSize int

	// Use zero copy strategy for storing message content when decoding.
	ZeroCopy bool

	// Router socket ZMQ_NOTIFY_CONNECT/ZMQ_NOTIFY_DISCONNECT notifications
	RouterNotify int

	// Application metadata
	AppMetadata map[string]string

	// Version of monitor events to emit
	monitorEventVersion int

	//  WSS Keys
	WssKeyPem      string
	WssCertPem     string
	WssTrustPem    string
	WssHostname    string
	WssTrustSystem bool

	//  Hello msg
	helloMsg        []byte
	CanSendHelloMsg bool

	//  Disconnect msg
	disconnectMsg        []byte
	CanRecvDisconnectMsg bool

	//  Hiccup msg
	hiccupMsg        []byte
	CanRecvHiccupMsg bool

	// NORM Options
	normMode          int
	normUnicastNacks  bool
	normBufferSize    int
	normSegmentSize   int
	normBlockSize     int
	normNumParity     int
	normNumAutoparity int
	normPushEnable    bool

	//  This option removes several delays caused by scheduling, interrupts and context switching.
	busyPoll int
}

func GetEffectiveConflateOption(options *Options) bool {
	// conflate is only effective for some socket types
	return options.conflate &&
		(options.Type == base.ZMQ_DEALER || options.Type == base.ZMQ_PULL ||
			options.Type == base.ZMQ_PUSH || options.Type == base.ZMQ_PUB ||
			options.Type == base.ZMQ_SUB)
}

// DoGetsockoptInt copies an int value, as 4 bytes in native byte order.
func DoGetsockoptInt(optval []byte, optvallen *int, value int) error {
	var raw [4]byte
	binary.NativeEndian.PutUint32(raw[:], uint32(int32(value)))
	return DoGetsockopt(optval, optvallen, raw[:])
}

// DoGetsockoptFd stores a file descriptor: an int on Unix (4 bytes), a
// SOCKET on Windows (the size of a pointer).
func DoGetsockoptFd(optval []byte, optvallen *int, fd base.Fd) error {
	raw := make([]byte, FdSize)
	PutFd(raw, fd)
	return DoGetsockopt(optval, optvallen, raw)
}

// FdSize is the size of the value of ZMQ_FD.
const FdSize = sys.FdSize

// PutFd stores fd in b, FdSize bytes in the byte order of the machine.
func PutFd(b []byte, fd base.Fd) {
	if FdSize == 4 {
		binary.NativeEndian.PutUint32(b, uint32(fd))
	} else {
		binary.NativeEndian.PutUint64(b, uint64(fd))
	}
}

// GetFd reads the fd PutFd stored.
func GetFd(b []byte) base.Fd {
	if FdSize == 4 {
		return base.Fd(int32(binary.NativeEndian.Uint32(b)))
	}
	return base.Fd(binary.NativeEndian.Uint64(b))
}

func sockoptInvalid() error {
	return base.EINVAL
}

// DoGetsockoptString copies the string and its terminating zero.
func DoGetsockoptString(optval []byte, optvallen *int, value string) error {
	return DoGetsockopt(optval, optvallen, append([]byte(value), 0))
}

// DoGetsockopt copies the raw value.
func DoGetsockopt(optval []byte, optvallen *int, value []byte) error {
	valueLen := len(value)
	// TODO behaviour is inconsistent with Options.Getsockopt; there, an
	// *exact* length match is required except for string-like (but not the
	// CURVE keys!) (and therefore null-ing remaining memory is a no-op, see
	// comment below)
	if *optvallen < valueLen {
		return sockoptInvalid()
	}
	copy(optval, value)
	// TODO why is the remaining memory null-ed?
	clear(optval[valueLen:*optvallen])
	*optvallen = valueLen
	return nil
}

func doGetsockoptCurveKey(optval []byte, optvallen *int, curveKey *[CURVE_KEYSIZE]byte) error {
	if *optvallen == CURVE_KEYSIZE {
		copy(optval, curveKey[:])
		return nil
	}
	if *optvallen == CURVE_KEYSIZE_Z85+1 {
		//  zmq_z85_encode writes the string and its terminating zero.
		dest, _ := utils.ZmqZ85Encode(curveKey[:])
		copy(optval, dest)
		optval[len(dest)] = 0
		return nil
	}
	return sockoptInvalid()
}

// sockoptValue lists the types an integer option value is read as: int,
// int32 and uint32 values are 4 bytes long, the others 8.
type sockoptValue interface {
	int | int32 | uint32 | int64 | uint64
}

// sockoptSizeof returns the size in bytes of an option value of type T.
func sockoptSizeof[T sockoptValue]() int {
	var value T
	switch any(value).(type) {
	case int, int32, uint32:
		return 4
	default:
		return 8
	}
}

// sockoptMemcpy reads an option value of type T from optval, in native byte
// order.
func sockoptMemcpy[T sockoptValue](outValue *T, optval []byte) {
	if sockoptSizeof[T]() == 4 {
		*outValue = T(int32(binary.NativeEndian.Uint32(optval)))
	} else {
		*outValue = T(binary.NativeEndian.Uint64(optval))
	}
}

func doSetsockopt[T sockoptValue](optval []byte, outValue *T) error {
	if len(optval) == sockoptSizeof[T]() {
		sockoptMemcpy(outValue, optval)
		return nil
	}
	return sockoptInvalid()
}

func DoSetsockoptIntAsBoolStrict(optval []byte, outValue *bool) error {
	// TODO handling of values other than 0 or 1 is not consistent,
	// here it is disallowed, but for other options such as
	// ZMQ_ROUTER_RAW any positive value is accepted
	value := -1
	if err := doSetsockopt(optval, &value); err != nil {
		return err
	}
	if value == 0 || value == 1 {
		*outValue = (value != 0)
		return nil
	}
	return sockoptInvalid()
}

func DoSetsockoptIntAsBoolRelaxed(optval []byte, outValue *bool) error {
	value := -1
	if err := doSetsockopt(optval, &value); err != nil {
		return err
	}
	*outValue = (value != 0)
	return nil
}

// doSetsockoptStringAllowEmptyStrict sets a string option. A nil optval sets
// the empty string; a non-nil empty one is rejected.
func doSetsockoptStringAllowEmptyStrict(optval []byte, outValue *string, maxLen uint) error {
	optvallen := len(optval)
	// TODO why is a non-nil optval not allowed when it is empty?
	// TODO why are empty strings allowed for some socket options, but not for others?
	if optval == nil && optvallen == 0 {
		*outValue = ""
		return nil
	}
	if optval != nil && optvallen > 0 && uint(optvallen) <= maxLen {
		*outValue = string(optval)
		return nil
	}
	return sockoptInvalid()
}

func doSetsockoptStringAllowEmptyRelaxed(optval []byte, outValue *string, maxLen uint) error {
	optvallen := len(optval)
	// TODO use either doSetsockoptStringAllowEmptyRelaxed or
	// doSetsockoptStringAllowEmptyStrict everywhere
	if optvallen > 0 && uint(optvallen) <= maxLen {
		*outValue = string(optval)
		return nil
	}
	return sockoptInvalid()
}

func doSetsockoptSet[T sockoptValue](optval []byte, set *map[T]struct{}) error {
	optvallen := len(optval)
	if optvallen == 0 && optval == nil {
		clear(*set)
		return nil
	}
	if optvallen == sockoptSizeof[T]() && optval != nil {
		var value T
		sockoptMemcpy(&value, optval)
		(*set)[value] = struct{}{}
		return nil
	}
	return sockoptInvalid()
}

// TODO why is 1000 a sensible default?
const defaultHwm = 1000

// CtorOptions sets every option to its default.
func (o *Options) CtorOptions() {
	o.sndhwm = defaultHwm
	o.rcvhwm = defaultHwm
	o.Affinity = 0
	o.RoutingIdSize = 0
	o.rate = 100
	o.recoveryIvl = 10000
	o.MulticastHops = 1
	o.multicastMaxtpdu = 1500
	o.sndbuf = -1
	o.rcvbuf = -1
	o.Tos = 0
	o.Priority = 0
	o.Type = -1
	o.Linger.Store(-1)
	o.ConnectTimeout = 0
	o.TcpMaxrt = 0
	o.ReconnectStop = 0
	o.ReconnectIvl = 100
	o.ReconnectIvlMax = 0
	o.Backlog = 100
	o.Maxmsgsize = -1
	o.rcvtimeo = -1
	o.sndtimeo = -1
	o.Ipv6 = false
	o.Immediate = 0
	o.Filter = false
	o.InvertMatching = false
	o.RecvRoutingId = false
	o.RawSocket = false
	o.RawNotify = true
	o.TcpKeepalive = -1
	o.TcpKeepaliveCnt = -1
	o.TcpKeepaliveIdle = -1
	o.TcpKeepaliveIntvl = -1
	o.TcpAcceptFilters = nil
	o.IpcUidAcceptFilters = make(map[uint32]struct{})
	o.IpcGidAcceptFilters = make(map[uint32]struct{})
	o.IpcPidAcceptFilters = make(map[int32]struct{})
	o.Mechanism = base.ZMQ_NULL
	o.AsServer = 0
	o.gssPrincipalNt = base.ZMQ_GSSAPI_NT_HOSTBASED
	o.gssServicePrincipalNt = base.ZMQ_GSSAPI_NT_HOSTBASED
	o.gssPlaintext = false
	o.socketId = 0
	o.conflate = false
	o.HandshakeIvl = 30000
	o.connected = false
	o.HeartbeatTtl = 0
	o.HeartbeatInterval = 0
	o.HeartbeatTimeout = -1
	o.UseFd = -1
	o.ZapEnforceDomain = false
	o.loopbackFastpath = false
	o.MulticastLoop = true
	o.InBatchSize = 8192
	o.OutBatchSize = 8192
	o.ZeroCopy = true
	o.RouterNotify = 0
	o.AppMetadata = make(map[string]string)
	o.monitorEventVersion = 1
	o.WssTrustSystem = false
	o.helloMsg = nil
	o.CanSendHelloMsg = false
	o.disconnectMsg = nil
	o.CanRecvDisconnectMsg = false
	o.hiccupMsg = nil
	o.CanRecvHiccupMsg = false
	o.normMode = base.ZMQ_NORM_CC
	o.normUnicastNacks = false
	o.normBufferSize = 2048
	o.normSegmentSize = 1400
	o.normBlockSize = 16
	o.normNumParity = 4
	o.normNumAutoparity = 0
	o.normPushEnable = false
	o.busyPoll = 0

	o.CurvePublicKey = [CURVE_KEYSIZE]byte{}
	o.CurveSecretKey = [CURVE_KEYSIZE]byte{}
	o.CurveServerKey = [CURVE_KEYSIZE]byte{}
	// TODO(port): VMCI options (ZMQ_VMCI_BUFFER_SIZE, ZMQ_VMCI_BUFFER_MIN_SIZE, ZMQ_VMCI_BUFFER_MAX_SIZE, ZMQ_VMCI_CONNECT_TIMEOUT)
}

// Copy returns a deep copy: no slice or map is shared with the original.
func (o *Options) Copy() Options {
	options := *o
	options.Linger.Store(o.Linger.Load())
	options.TcpAcceptFilters = slices.Clone(o.TcpAcceptFilters)
	options.IpcUidAcceptFilters = maps.Clone(o.IpcUidAcceptFilters)
	options.IpcGidAcceptFilters = maps.Clone(o.IpcGidAcceptFilters)
	options.IpcPidAcceptFilters = maps.Clone(o.IpcPidAcceptFilters)
	options.AppMetadata = maps.Clone(o.AppMetadata)
	options.helloMsg = bytes.Clone(o.helloMsg)
	options.disconnectMsg = bytes.Clone(o.disconnectMsg)
	options.hiccupMsg = bytes.Clone(o.hiccupMsg)
	return options
}

func (o *Options) SetCurveKey(destination []byte, optval []byte) error {
	optvallen := len(optval)
	switch optvallen {
	case CURVE_KEYSIZE:
		copy(destination, optval)
		o.Mechanism = base.ZMQ_CURVE
		return nil

	case CURVE_KEYSIZE_Z85 + 1:
		{
			//  ZmqZ85DecodeInto reads s up to its first zero byte.
			s := string(optval)

			if dest, _ := utils.ZmqZ85DecodeInto(destination, s); dest != nil {
				o.Mechanism = base.ZMQ_CURVE
				return nil
			}
		}

	case CURVE_KEYSIZE_Z85:
		var z85Key [CURVE_KEYSIZE_Z85 + 1]byte
		copy(z85Key[:], optval)
		z85Key[CURVE_KEYSIZE_Z85] = 0
		if dest, _ := utils.ZmqZ85DecodeInto(destination, string(z85Key[:])); dest != nil {
			o.Mechanism = base.ZMQ_CURVE
			return nil
		}

	default:
	}
	//  The error is the EINVAL of zmq_z85_decode, or the one the caller sets.
	return base.EINVAL
}

const decisecondsPerMillisecond = 100

// Setsockopt sets a socket option. A nil optval stands for no value.
func (o *Options) Setsockopt(option int, optval []byte) error {
	optvallen := len(optval)
	isInt := (optvallen == 4)
	value := 0
	if isInt {
		value = int(int32(binary.NativeEndian.Uint32(optval)))
	}

	switch option {
	case base.ZMQ_SNDHWM:
		if isInt && value >= 0 {
			o.sndhwm = value
			return nil
		}

	case base.ZMQ_RCVHWM:
		if isInt && value >= 0 {
			o.rcvhwm = value
			return nil
		}

	case base.ZMQ_AFFINITY:
		return doSetsockopt(optval, &o.Affinity)

	case base.ZMQ_ROUTING_ID:
		//  Routing id is any binary string from 1 to 255 octets
		if optvallen > 0 && optvallen <= math.MaxUint8 {
			o.RoutingIdSize = uint8(optvallen)
			copy(o.RoutingId[:], optval[:o.RoutingIdSize])
			return nil
		}

	case base.ZMQ_RATE:
		if isInt && value > 0 {
			o.rate = value
			return nil
		}

	case base.ZMQ_RECOVERY_IVL:
		if isInt && value >= 0 {
			o.recoveryIvl = value
			return nil
		}

	case base.ZMQ_SNDBUF:
		if isInt && value >= -1 {
			o.sndbuf = value
			return nil
		}

	case base.ZMQ_RCVBUF:
		if isInt && value >= -1 {
			o.rcvbuf = value
			return nil
		}

	case base.ZMQ_TOS:
		if isInt && value >= 0 {
			o.Tos = value
			return nil
		}

	case base.ZMQ_LINGER:
		if isInt && value >= -1 {
			o.Linger.Store(value)
			return nil
		}

	case base.ZMQ_CONNECT_TIMEOUT:
		if isInt && value >= 0 {
			o.ConnectTimeout = value
			return nil
		}

	case base.ZMQ_TCP_MAXRT:
		if isInt && value >= 0 {
			o.TcpMaxrt = value
			return nil
		}

	case base.ZMQ_RECONNECT_STOP:
		if isInt {
			o.ReconnectStop = value
			return nil
		}

	case base.ZMQ_RECONNECT_IVL:
		if isInt && value >= -1 {
			o.ReconnectIvl = value
			return nil
		}

	case base.ZMQ_RECONNECT_IVL_MAX:
		if isInt && value >= 0 {
			o.ReconnectIvlMax = value
			return nil
		}

	case base.ZMQ_BACKLOG:
		if isInt && value >= 0 {
			o.Backlog = value
			return nil
		}

	case base.ZMQ_MAXMSGSIZE:
		return doSetsockopt(optval, &o.Maxmsgsize)

	case base.ZMQ_MULTICAST_HOPS:
		if isInt && value > 0 {
			o.MulticastHops = value
			return nil
		}

	case base.ZMQ_MULTICAST_MAXTPDU:
		if isInt && value > 0 {
			o.multicastMaxtpdu = value
			return nil
		}

	case base.ZMQ_RCVTIMEO:
		if isInt && value >= -1 {
			o.rcvtimeo = value
			return nil
		}

	case base.ZMQ_SNDTIMEO:
		if isInt && value >= -1 {
			o.sndtimeo = value
			return nil
		}

	/*  Deprecated in favor of ZMQ_IPV6  */
	case base.ZMQ_IPV4ONLY:
		var value bool
		err := DoSetsockoptIntAsBoolStrict(optval, &value)
		if err == nil {
			o.Ipv6 = !value
		}
		return err

	/*  To replace the somewhat surprising IPV4ONLY */
	case base.ZMQ_IPV6:
		return DoSetsockoptIntAsBoolStrict(optval, &o.Ipv6)

	case base.ZMQ_SOCKS_PROXY:
		return doSetsockoptStringAllowEmptyStrict(optval, &o.socksProxyAddress, math.MaxUint)

	case base.ZMQ_SOCKS_USERNAME:
		/* Make empty string or NULL equivalent. */
		if optval == nil || optvallen == 0 {
			o.socksProxyUsername = ""
			return nil
		} else {
			return doSetsockoptStringAllowEmptyStrict(optval, &o.socksProxyUsername, 255)
		}
	case base.ZMQ_SOCKS_PASSWORD:
		/* Make empty string or NULL equivalent. */
		if optval == nil || optvallen == 0 {
			o.socksProxyPassword = ""
			return nil
		} else {
			return doSetsockoptStringAllowEmptyStrict(optval, &o.socksProxyPassword, 255)
		}
	case base.ZMQ_TCP_KEEPALIVE:
		if isInt && (value == -1 || value == 0 || value == 1) {
			o.TcpKeepalive = value
			return nil
		}

	case base.ZMQ_TCP_KEEPALIVE_CNT:
		if isInt && (value == -1 || value >= 0) {
			o.TcpKeepaliveCnt = value
			return nil
		}

	case base.ZMQ_TCP_KEEPALIVE_IDLE:
		if isInt && (value == -1 || value >= 0) {
			o.TcpKeepaliveIdle = value
			return nil
		}

	case base.ZMQ_TCP_KEEPALIVE_INTVL:
		if isInt && (value == -1 || value >= 0) {
			o.TcpKeepaliveIntvl = value
			return nil
		}

	case base.ZMQ_IMMEDIATE:
		// TODO why is immediate not bool (and called NonImmediate, as its meaning appears to be reversed)
		if isInt && (value == 0 || value == 1) {
			o.Immediate = value
			return nil
		}

	case base.ZMQ_TCP_ACCEPT_FILTER:
		var filterStr string
		err := doSetsockoptStringAllowEmptyStrict(optval, &filterStr, math.MaxUint8)
		if err == nil {
			if filterStr == "" {
				o.TcpAcceptFilters = nil
			} else {
				var mask ip.TcpAddressMask
				mask.CtorTcpAddressMask()
				err = mask.Resolve(filterStr, o.Ipv6)
				if err == nil {
					o.TcpAcceptFilters = append(o.TcpAcceptFilters, mask)
				}
			}
		}
		return err

	//  The ipc filters need the peer credentials of a unix-domain socket,
	//  and the process filter needs the process id among them.
	case base.ZMQ_IPC_FILTER_UID:
		if sys.HavePeerCred {
			return doSetsockoptSet(optval, &o.IpcUidAcceptFilters)
		}

	case base.ZMQ_IPC_FILTER_GID:
		if sys.HavePeerCred {
			return doSetsockoptSet(optval, &o.IpcGidAcceptFilters)
		}

	case base.ZMQ_IPC_FILTER_PID:
		if sys.HavePeerCredPid {
			return doSetsockoptSet(optval, &o.IpcPidAcceptFilters)
		}

	case base.ZMQ_PLAIN_SERVER:
		if isInt && (value == 0 || value == 1) {
			o.AsServer = value
			if value != 0 {
				o.Mechanism = base.ZMQ_PLAIN
			} else {
				o.Mechanism = base.ZMQ_NULL
			}
			return nil
		}

	case base.ZMQ_PLAIN_USERNAME:
		if optvallen == 0 && optval == nil {
			o.Mechanism = base.ZMQ_NULL
			return nil
		} else if optvallen > 0 && optvallen <= math.MaxUint8 && optval != nil {
			o.PlainUsername = string(optval)
			o.AsServer = 0
			o.Mechanism = base.ZMQ_PLAIN
			return nil
		}

	case base.ZMQ_PLAIN_PASSWORD:
		if optvallen == 0 && optval == nil {
			o.Mechanism = base.ZMQ_NULL
			return nil
		} else if optvallen > 0 && optvallen <= math.MaxUint8 && optval != nil {
			o.PlainPassword = string(optval)
			o.AsServer = 0
			o.Mechanism = base.ZMQ_PLAIN
			return nil
		}

	case base.ZMQ_ZAP_DOMAIN:
		return doSetsockoptStringAllowEmptyRelaxed(optval, &o.ZapDomain, math.MaxUint8)

	//  If curve encryption isn't built, these options provoke EINVAL
	case base.ZMQ_CURVE_SERVER:
		if isInt && (value == 0 || value == 1) {
			o.AsServer = value
			if value != 0 {
				o.Mechanism = base.ZMQ_CURVE
			} else {
				o.Mechanism = base.ZMQ_NULL
			}
			return nil
		}

	case base.ZMQ_CURVE_PUBLICKEY:
		if err := o.SetCurveKey(o.CurvePublicKey[:], optval); err == nil {
			return nil
		}

	case base.ZMQ_CURVE_SECRETKEY:
		if err := o.SetCurveKey(o.CurveSecretKey[:], optval); err == nil {
			return nil
		}

	case base.ZMQ_CURVE_SERVERKEY:
		if err := o.SetCurveKey(o.CurveServerKey[:], optval); err == nil {
			o.AsServer = 0
			return nil
		}

	case base.ZMQ_CONFLATE:
		return DoSetsockoptIntAsBoolStrict(optval, &o.conflate)

	//  If libgssapi isn't installed, these options provoke EINVAL
	// TODO(port): ZMQ_GSSAPI_SERVER, ZMQ_GSSAPI_PRINCIPAL, ZMQ_GSSAPI_SERVICE_PRINCIPAL, ZMQ_GSSAPI_PLAINTEXT, ZMQ_GSSAPI_PRINCIPAL_NAMETYPE, ZMQ_GSSAPI_SERVICE_PRINCIPAL_NAMETYPE (HAVE_LIBGSSAPI_KRB5)

	case base.ZMQ_HANDSHAKE_IVL:
		if isInt && value >= 0 {
			o.HandshakeIvl = value
			return nil
		}

	case base.ZMQ_INVERT_MATCHING:
		return DoSetsockoptIntAsBoolRelaxed(optval, &o.InvertMatching)

	case base.ZMQ_HEARTBEAT_IVL:
		if isInt && value >= 0 {
			o.HeartbeatInterval = value
			return nil
		}

	case base.ZMQ_HEARTBEAT_TTL:
		// Convert this to deciseconds from milliseconds
		value = value / decisecondsPerMillisecond
		if isInt && value >= 0 && value <= math.MaxUint16 {
			o.HeartbeatTtl = uint16(value)
			return nil
		}

	case base.ZMQ_HEARTBEAT_TIMEOUT:
		if isInt && value >= 0 {
			o.HeartbeatTimeout = value
			return nil
		}

	// TODO(port): ZMQ_VMCI_BUFFER_SIZE, ZMQ_VMCI_BUFFER_MIN_SIZE, ZMQ_VMCI_BUFFER_MAX_SIZE, ZMQ_VMCI_CONNECT_TIMEOUT (ZMQ_HAVE_VMCI)

	case base.ZMQ_USE_FD:
		if isInt && value >= -1 {
			o.UseFd = value
			return nil
		}

	case base.ZMQ_BINDTODEVICE:
		return doSetsockoptStringAllowEmptyStrict(optval, &o.BoundDevice, BINDDEVSIZ)

	case base.ZMQ_ZAP_ENFORCE_DOMAIN:
		return DoSetsockoptIntAsBoolRelaxed(optval, &o.ZapEnforceDomain)

	case base.ZMQ_LOOPBACK_FASTPATH:
		return DoSetsockoptIntAsBoolRelaxed(optval, &o.loopbackFastpath)

	case base.ZMQ_METADATA:
		if optvallen > 0 && !isInt {
			s := string(optval)
			pos := strings.IndexByte(s, ':')
			if pos != -1 && pos != 0 && pos != len(s)-1 {
				key := s[:pos]
				if strings.HasPrefix(key, "X-") && len(key) <= math.MaxUint8 {
					val := s[pos+1:]
					//  An existing key keeps its value.
					if _, ok := o.AppMetadata[key]; !ok {
						o.AppMetadata[key] = val
					}
					return nil
				}
			}
		}
		return base.EINVAL

	case base.ZMQ_MULTICAST_LOOP:
		return DoSetsockoptIntAsBoolRelaxed(optval, &o.MulticastLoop)

	case base.ZMQ_IN_BATCH_SIZE:
		if isInt && value > 0 {
			o.InBatchSize = value
			return nil
		}

	case base.ZMQ_OUT_BATCH_SIZE:
		if isInt && value > 0 {
			o.OutBatchSize = value
			return nil
		}

	case base.ZMQ_BUSY_POLL:
		if isInt {
			o.busyPoll = value
			return nil
		}

	case base.ZMQ_WSS_KEY_PEM:
		// TODO: check if valid certificate
		o.WssKeyPem = string(optval)
		return nil

	case base.ZMQ_WSS_CERT_PEM:
		// TODO: check if valid certificate
		o.WssCertPem = string(optval)
		return nil

	case base.ZMQ_WSS_TRUST_PEM:
		// TODO: check if valid certificate
		o.WssTrustPem = string(optval)
		return nil

	case base.ZMQ_WSS_HOSTNAME:
		o.WssHostname = string(optval)
		return nil

	case base.ZMQ_WSS_TRUST_SYSTEM:
		return DoSetsockoptIntAsBoolStrict(optval, &o.WssTrustSystem)

	// TODO(port): ZMQ_NORM_MODE, ZMQ_NORM_UNICAST_NACK, ZMQ_NORM_BUFFER_SIZE, ZMQ_NORM_SEGMENT_SIZE, ZMQ_NORM_BLOCK_SIZE, ZMQ_NORM_NUM_PARITY, ZMQ_NORM_NUM_AUTOPARITY, ZMQ_NORM_PUSH (ZMQ_HAVE_NORM)

	case base.ZMQ_HELLO_MSG:
		if optvallen > 0 {
			o.helloMsg = append([]byte{}, optval...)
		} else {
			o.helloMsg = []byte{}
		}

		return nil

	case base.ZMQ_DISCONNECT_MSG:
		if optvallen > 0 {
			o.disconnectMsg = append([]byte{}, optval...)
		} else {
			o.disconnectMsg = []byte{}
		}

		return nil

	case base.ZMQ_PRIORITY:
		if isInt && value >= 0 {
			o.Priority = value
			return nil
		}

	case base.ZMQ_HICCUP_MSG:
		if optvallen > 0 {
			o.hiccupMsg = append([]byte{}, optval...)
		} else {
			o.hiccupMsg = []byte{}
		}

		return nil

	default:
	}

	// TODO mechanism should either be set explicitly, or determined when
	// connecting. currently, it depends on the order of setsockopt calls
	// if there is some inconsistency, which is confusing. in addition,
	// the assumed or set mechanism should be queryable (as a socket option)

	return base.EINVAL
}

// Getsockopt: on input *optvallen is the size of optval; on output it is the
// size of the value written.
func (o *Options) Getsockopt(option int, optval []byte, optvallen *int) error {
	isInt := (*optvallen == 4)
	//  setValue writes an int value into optval.
	setValue := func(value int) {
		binary.NativeEndian.PutUint32(optval, uint32(int32(value)))
	}
	boolValue := func(value bool) int {
		if value {
			return 1
		}
		return 0
	}

	switch option {
	case base.ZMQ_SNDHWM:
		if isInt {
			setValue(o.sndhwm)
			return nil
		}

	case base.ZMQ_RCVHWM:
		if isInt {
			setValue(o.rcvhwm)
			return nil
		}

	case base.ZMQ_AFFINITY:
		if *optvallen == 8 {
			binary.NativeEndian.PutUint64(optval, o.Affinity)
			return nil
		}

	case base.ZMQ_ROUTING_ID:
		return DoGetsockopt(optval, optvallen, o.RoutingId[:o.RoutingIdSize])

	case base.ZMQ_RATE:
		if isInt {
			setValue(o.rate)
			return nil
		}

	case base.ZMQ_RECOVERY_IVL:
		if isInt {
			setValue(o.recoveryIvl)
			return nil
		}

	case base.ZMQ_SNDBUF:
		if isInt {
			setValue(o.sndbuf)
			return nil
		}

	case base.ZMQ_RCVBUF:
		if isInt {
			setValue(o.rcvbuf)
			return nil
		}

	case base.ZMQ_TOS:
		if isInt {
			setValue(o.Tos)
			return nil
		}

	case base.ZMQ_TYPE:
		if isInt {
			setValue(int(o.Type))
			return nil
		}

	case base.ZMQ_LINGER:
		if isInt {
			setValue(o.Linger.Load())
			return nil
		}

	case base.ZMQ_CONNECT_TIMEOUT:
		if isInt {
			setValue(o.ConnectTimeout)
			return nil
		}

	case base.ZMQ_TCP_MAXRT:
		if isInt {
			setValue(o.TcpMaxrt)
			return nil
		}

	case base.ZMQ_RECONNECT_STOP:
		if isInt {
			setValue(o.ReconnectStop)
			return nil
		}

	case base.ZMQ_RECONNECT_IVL:
		if isInt {
			setValue(o.ReconnectIvl)
			return nil
		}

	case base.ZMQ_RECONNECT_IVL_MAX:
		if isInt {
			setValue(o.ReconnectIvlMax)
			return nil
		}

	case base.ZMQ_BACKLOG:
		if isInt {
			setValue(o.Backlog)
			return nil
		}

	case base.ZMQ_MAXMSGSIZE:
		if *optvallen == 8 {
			binary.NativeEndian.PutUint64(optval, uint64(o.Maxmsgsize))
			*optvallen = 8
			return nil
		}

	case base.ZMQ_MULTICAST_HOPS:
		if isInt {
			setValue(o.MulticastHops)
			return nil
		}

	case base.ZMQ_MULTICAST_MAXTPDU:
		if isInt {
			setValue(o.multicastMaxtpdu)
			return nil
		}

	case base.ZMQ_RCVTIMEO:
		if isInt {
			setValue(o.rcvtimeo)
			return nil
		}

	case base.ZMQ_SNDTIMEO:
		if isInt {
			setValue(o.sndtimeo)
			return nil
		}

	case base.ZMQ_IPV4ONLY:
		if isInt {
			setValue(1 - boolValue(o.Ipv6))
			return nil
		}

	case base.ZMQ_IPV6:
		if isInt {
			setValue(boolValue(o.Ipv6))
			return nil
		}

	case base.ZMQ_IMMEDIATE:
		if isInt {
			setValue(o.Immediate)
			return nil
		}

	case base.ZMQ_SOCKS_PROXY:
		return DoGetsockoptString(optval, optvallen, o.socksProxyAddress)

	case base.ZMQ_SOCKS_USERNAME:
		return DoGetsockoptString(optval, optvallen, o.socksProxyUsername)

	case base.ZMQ_SOCKS_PASSWORD:
		return DoGetsockoptString(optval, optvallen, o.socksProxyPassword)

	case base.ZMQ_TCP_KEEPALIVE:
		if isInt {
			setValue(o.TcpKeepalive)
			return nil
		}

	case base.ZMQ_TCP_KEEPALIVE_CNT:
		if isInt {
			setValue(o.TcpKeepaliveCnt)
			return nil
		}

	case base.ZMQ_TCP_KEEPALIVE_IDLE:
		if isInt {
			setValue(o.TcpKeepaliveIdle)
			return nil
		}

	case base.ZMQ_TCP_KEEPALIVE_INTVL:
		if isInt {
			setValue(o.TcpKeepaliveIntvl)
			return nil
		}

	case base.ZMQ_MECHANISM:
		if isInt {
			setValue(o.Mechanism)
			return nil
		}

	case base.ZMQ_PLAIN_SERVER:
		if isInt {
			setValue(boolValue(o.AsServer != 0 && o.Mechanism == base.ZMQ_PLAIN))
			return nil
		}

	case base.ZMQ_PLAIN_USERNAME:
		return DoGetsockoptString(optval, optvallen, o.PlainUsername)

	case base.ZMQ_PLAIN_PASSWORD:
		return DoGetsockoptString(optval, optvallen, o.PlainPassword)

	case base.ZMQ_ZAP_DOMAIN:
		return DoGetsockoptString(optval, optvallen, o.ZapDomain)

	//  If curve encryption isn't built, these options provoke EINVAL
	case base.ZMQ_CURVE_SERVER:
		if isInt {
			setValue(boolValue(o.AsServer != 0 && o.Mechanism == base.ZMQ_CURVE))
			return nil
		}

	case base.ZMQ_CURVE_PUBLICKEY:
		return doGetsockoptCurveKey(optval, optvallen, &o.CurvePublicKey)

	case base.ZMQ_CURVE_SECRETKEY:
		return doGetsockoptCurveKey(optval, optvallen, &o.CurveSecretKey)

	case base.ZMQ_CURVE_SERVERKEY:
		return doGetsockoptCurveKey(optval, optvallen, &o.CurveServerKey)

	case base.ZMQ_CONFLATE:
		if isInt {
			setValue(boolValue(o.conflate))
			return nil
		}

	//  If libgssapi isn't installed, these options provoke EINVAL
	// TODO(port): ZMQ_GSSAPI_SERVER, ZMQ_GSSAPI_PRINCIPAL, ZMQ_GSSAPI_SERVICE_PRINCIPAL, ZMQ_GSSAPI_PLAINTEXT, ZMQ_GSSAPI_PRINCIPAL_NAMETYPE, ZMQ_GSSAPI_SERVICE_PRINCIPAL_NAMETYPE (HAVE_LIBGSSAPI_KRB5)

	case base.ZMQ_HANDSHAKE_IVL:
		if isInt {
			setValue(o.HandshakeIvl)
			return nil
		}

	case base.ZMQ_INVERT_MATCHING:
		if isInt {
			setValue(boolValue(o.InvertMatching))
			return nil
		}

	case base.ZMQ_HEARTBEAT_IVL:
		if isInt {
			setValue(o.HeartbeatInterval)
			return nil
		}

	case base.ZMQ_HEARTBEAT_TTL:
		if isInt {
			// Convert the internal deciseconds value to milliseconds
			setValue(int(o.HeartbeatTtl) * 100)
			return nil
		}

	case base.ZMQ_HEARTBEAT_TIMEOUT:
		if isInt {
			setValue(o.HeartbeatTimeout)
			return nil
		}

	case base.ZMQ_USE_FD:
		if isInt {
			setValue(o.UseFd)
			return nil
		}

	case base.ZMQ_BINDTODEVICE:
		return DoGetsockoptString(optval, optvallen, o.BoundDevice)

	case base.ZMQ_ZAP_ENFORCE_DOMAIN:
		if isInt {
			setValue(boolValue(o.ZapEnforceDomain))
			return nil
		}

	case base.ZMQ_LOOPBACK_FASTPATH:
		if isInt {
			setValue(boolValue(o.loopbackFastpath))
			return nil
		}

	case base.ZMQ_MULTICAST_LOOP:
		if isInt {
			setValue(boolValue(o.MulticastLoop))
			return nil
		}

	case base.ZMQ_ROUTER_NOTIFY:
		if isInt {
			setValue(o.RouterNotify)
			return nil
		}

	case base.ZMQ_IN_BATCH_SIZE:
		if isInt {
			setValue(o.InBatchSize)
			return nil
		}

	case base.ZMQ_OUT_BATCH_SIZE:
		if isInt {
			setValue(o.OutBatchSize)
			return nil
		}

	case base.ZMQ_PRIORITY:
		if isInt {
			setValue(o.Priority)
			return nil
		}

	case base.ZMQ_BUSY_POLL:
		//  The value is written, but EINVAL is still returned.
		if isInt {
			setValue(o.busyPoll)
		}

	// TODO(port): ZMQ_NORM_MODE, ZMQ_NORM_UNICAST_NACK, ZMQ_NORM_BUFFER_SIZE, ZMQ_NORM_SEGMENT_SIZE, ZMQ_NORM_BLOCK_SIZE, ZMQ_NORM_NUM_PARITY, ZMQ_NORM_NUM_AUTOPARITY, ZMQ_NORM_PUSH (ZMQ_HAVE_NORM)

	default:
	}
	return base.EINVAL
}

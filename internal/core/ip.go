package core

import (
	"os"
	"strings"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// Acceptable temporary directory environment variables
var tmpEnvVars = []string{"TMPDIR", "TEMPDIR", "TMP"}

// OpenSocket is the same as socket(2), but allows for transparent tweaking the
// options.
func OpenSocket(domain int, type_ int, protocol int) (base.Fd, error) {
	var rc int

	//  Setting this option result in sane behaviour when exec() functions
	//  are used. Old sockets are closed and don't block TCP ports etc.
	//  (sys.Socket makes the socket close-on-exec, or non-inheritable on
	//  Windows.)
	s, err := sys.Socket(domain, type_, protocol)
	if err != nil {
		return base.RetiredFd, err
	}

	MakeSocketNoninheritable(s)

	//  Socket is not yet connected so EINVAL is not a valid networking error
	rc = SetNosigpipe(s)
	base.ErrnoAssert(rc == 0, base.EINVAL)

	return s, nil
}

// EnableIpv4Mapping enables IPv4-mapping of addresses in case it is disabled
// by default.
func EnableIpv4Mapping(s base.Fd) {
	flag := 0
	err := sys.SetsockoptInt(s, sys.IPPROTO_IPV6, sys.IPV6_V6ONLY, flag)
	base.NoError(err)
}

// GetPeerIpAddress returns string representation of peer's address. Socket
// sockfd must be connected. Returns the address family, 0 if it failed.
func GetPeerIpAddress(sockfd base.Fd, ipAddr *string) int {
	ss, err := GetSocketAddress(sockfd, SocketEndRemote)

	if ss == nil {
		base.ErrnoAssert(err != base.EBADF && err != base.EFAULT && err != base.ENOTSOCK, err)
		return 0
	}

	host, rc := base.GetnameinfoNumerichost(ss)
	if rc != 0 {
		return 0
	}

	*ipAddr = host

	return base.SockaddrFamily(ss)
}

// SetIpTypeOfService sets the IP Type-Of-Service for the underlying socket.
func SetIpTypeOfService(s base.Fd, iptos int) {
	err := sys.SetsockoptInt(s, sys.IPPROTO_IP, sys.IP_TOS, iptos)

	base.NoError(err)

	//  Windows and Hurd do not support IPV6_TCLASS
	setIpv6Tclass(s, iptos)
}

// InitializeNetwork initializes the network subsystem. May be called multiple
// times. Each call must be matched by a call to ShutdownNetwork.
func InitializeNetwork() bool {
	// TODO(port): OpenPGM initialisation (pgm_init)

	return true
}

// ShutdownNetwork shuts down the network subsystem. Must be called once for
// each call to InitializeNetwork before terminating.
func ShutdownNetwork() {
	// TODO(port): OpenPGM shutdown (pgm_shutdown)
}

// MakeSocketNoninheritable makes a socket non-inheritable to child processes.
// Asserts on any failure. sys.Socket and sys.Accept make the sockets so:
// there is nothing left to do.
func MakeSocketNoninheritable(sock base.Fd) {
}

// AssertSuccessOrRecoverable asserts that:
//   - an internal 0MQ error did not occur,
//   - and, if a socket error occurred, it can be recovered from.
//
// failure is the error of the call that failed, nil when it succeeded.
func AssertSuccessOrRecoverable(s base.Fd, failure error) {
	if failure == nil {
		return
	}

	//  Check whether an error occurred
	soError, e := sys.GetsockoptInt(s, sys.SOL_SOCKET, sys.SO_ERROR)
	err := sys.SocketError(soError)

	//  Assert if the error was caused by 0MQ bug.
	//  Networking problems are OK. No need to assert.

	//  Following code should handle both Berkeley-derived socket
	//  implementations and Solaris.
	if e != nil {
		err = e
	}
	if err != nil {
		base.ErrnoAssert(recoverableSocketError(err), err)
	}
}

// CreateIpcWildcardAddress creates a temporary directory and the path of a
// socket file inside it.
func CreateIpcWildcardAddress(path *string, file *string) error {
	var tmpPath string

	// If TMPDIR, TEMPDIR, or TMP are available and are directories, create
	// the socket directory there.
	tmpEnv := 0
	for tmpPath == "" && tmpEnv != len(tmpEnvVars) {
		tmpdir, tmpdirSet := os.LookupEnv(tmpEnvVars[tmpEnv])

		// Confirm it is actually a directory before trying to use
		if tmpdirSet && sys.IsDir(tmpdir) {
			tmpPath = tmpdir
			if tmpPath[len(tmpPath)-1] != '/' {
				tmpPath += "/"
			}
		}

		// Try the next environment variable
		tmpEnv++
	}

	// Append a directory name
	tmpPath += "tmpXXXXXX"

	// Create the directory.  POSIX requires that mkdtemp() creates the
	// directory with 0700 permissions, meaning the only possible race
	// with socket creation could be the same user.  However, since
	// each socket is created in a directory created by mkdtemp(), and
	// mkdtemp() guarantees a unique directory name, there will be no
	// collision.
	buffer, err := mkdtemp(tmpPath)
	if err != nil {
		return err
	}

	*path = buffer
	*file = *path + "/socket"

	return nil
}

// mkdtemp stands in for the libc mkdtemp(3): it replaces the trailing
// "XXXXXX" of the template with random characters and creates that directory
// with 0700 permissions. Returns the name of the directory, or an error.
func mkdtemp(template string) (string, error) {
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	const xs = "XXXXXX"
	//  TMP_MAX of glibc: the number of names tried before giving up.
	const attempts = 238328

	if !strings.HasSuffix(template, xs) {
		return "", base.EINVAL
	}
	prefix := template[:len(template)-len(xs)]

	for i := 0; i < attempts; i++ {
		value := uint64(base.GenerateRandom())<<32 | uint64(base.GenerateRandom())
		var suffix [len(xs)]byte
		for j := 0; j < len(suffix); j++ {
			suffix[j] = letters[value%uint64(len(letters))]
			value /= uint64(len(letters))
		}

		name := prefix + string(suffix[:])
		err := sys.Mkdir(name, 0700)
		if err == nil {
			return name, nil
		}
		if err != base.EEXIST {
			return "", err
		}
	}

	return "", base.EEXIST
}

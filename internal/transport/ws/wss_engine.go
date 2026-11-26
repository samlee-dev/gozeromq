package ws

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"strings"
	"sync"

	"github.com/samlee-dev/gozeromq/internal/base"
	"github.com/samlee-dev/gozeromq/internal/core"
	zmqengine "github.com/samlee-dev/gozeromq/internal/engine"
	"github.com/samlee-dev/gozeromq/internal/ip"
	"github.com/samlee-dev/gozeromq/internal/sys"
)

// WssEngine is the ws engine over TLS.
//
// The TLS session cannot be driven from the I/O thread on the non-blocking
// TCP socket: with Go's crypto/tls a handshake that stops on EAGAIN fails
// for good (handshake errors are sticky). So the TLS runs beside the engine
// instead of inside it:
//
//   - the engine is a plain ws engine running on one end of a socket pair
//     (sys.StreamPair: a unix-domain socketpair, a loopback TCP connection
//     on Windows), a non-blocking descriptor in the I/O thread's poller like
//     any other;
//   - a bridge owns the TCP socket. It wraps it in a net.Conn (on Go's
//     netpoller; blocking calls on Windows, see sys.NewConn) and a tls.Conn, client or server, and two goroutines copy
//     between the tls.Conn and the other end of the socketpair, one in each
//     direction; the first one runs the TLS handshake first;
//   - when either side ends (handshake failure, peer close, I/O error, or
//     the engine closing its end, see Delete) the bridge closes both its
//     descriptors. The engine then sees an error or end of file on the
//     socketpair and tears down as for a broken connection; the goroutines
//     return.
//
// The peer address of the engine (ZAP, the Peer-Address property) is the
// one of the TCP peer, not of the socketpair (SetPeerAddress). The "__fd"
// property and the fd of the disconnect monitor event are the socketpair's.
type WssEngine struct {
	zmqengine.WsEngine

	bridge *wssBridge
}

// NewWssEngine returns a wss engine on the TCP socket fd. tlsServerCred is
// the certificate of the listener (server side), hostname the name to
// verify the server against (client side, empty for none).
//
// It fails when the socketpair cannot be created (EMFILE...). It takes ownership of fd either way: on failure, fd
// is closed.
func NewWssEngine(fd base.Fd, options *core.Options, endpointUriPair *base.EndpointUriPair, address *ip.WsAddress, client bool, tlsServerCred *tls.Certificate, hostname string) (*WssEngine, error) {
	var config *tls.Config
	if client {
		// TODO: move to SessionBase, to allow changing the socket options between connect calls
		config = wssClientConfig(options, hostname)
	} else {
		base.ZmqAssert(tlsServerCred != nil)
		config = &tls.Config{Certificates: []tls.Certificate{*tlsServerCred}}
	}

	//  The address of the TCP peer, as StreamEngineBase takes it.
	var peerAddress string
	if core.GetPeerIpAddress(fd, &peerAddress) == 0 {
		peerAddress = ""
	}

	bridge, engineFd, err := newWssBridge(fd, config, client)
	if err != nil {
		return nil, err
	}

	we := &WssEngine{}
	we.WsEngine.CtorWsEngine(engineFd, options, endpointUriPair, address, client)
	we.SetVirtualStreamEngineBase(we)
	we.SetPeerAddress(peerAddress)
	we.bridge = bridge

	bridge.start()
	return we, nil
}

func (we *WssEngine) Delete() {
	//  The engine is gone, so is the TLS connection.
	we.WsEngine.Delete()
	we.bridge.close()
}

// wssBridge carries the bytes between the TLS connection and the engine.
type wssBridge struct {
	//  The TCP connection, under tlsConn.
	tcp     net.Conn
	tlsConn *tls.Conn
	//  The bridge's end of the socketpair.
	engine net.Conn

	closeOnce sync.Once
}

// newWssBridge takes ownership of the TCP socket fd and makes the
// socketpair. It returns the engine's end of it.
func newWssBridge(fd base.Fd, config *tls.Config, client bool) (*wssBridge, base.Fd, error) {
	tcp, err := fileConn(fd, "wss")
	if err != nil {
		return nil, base.RetiredFd, err
	}

	engineFd, bridgeFd, err := sys.StreamPair()
	if err != nil {
		tcp.Close()
		return nil, base.RetiredFd, err
	}
	engine, err := fileConn(bridgeFd, "wss-bridge")
	if err != nil {
		tcp.Close()
		sys.Close(engineFd)
		return nil, base.RetiredFd, err
	}

	b := &wssBridge{tcp: tcp, engine: engine}
	if client {
		b.tlsConn = tls.Client(tcp, config)
	} else {
		b.tlsConn = tls.Server(tcp, config)
	}
	return b, engineFd, nil
}

// fileConn turns the socket fd into a net.Conn, which owns it.
func fileConn(fd base.Fd, name string) (net.Conn, error) {
	return sys.NewConn(fd, name)
}

func (b *wssBridge) start() {
	//  TLS to engine. The handshake is run here: the copy in the other
	//  direction waits for it in tlsConn.Write.
	go func() {
		if err := b.tlsConn.Handshake(); err == nil {
			io.Copy(b.engine, b.tlsConn)
		}
		b.close()
	}()

	//  Engine to TLS.
	go func() {
		io.Copy(b.tlsConn, b.engine)
		b.close()
	}()
}

// close closes the TCP connection and the bridge's end of the socketpair,
// which ends both goroutines. No TLS close_notify is sent. It may be called
// more than once, from any goroutine.
func (b *wssBridge) close() {
	b.closeOnce.Do(func() {
		b.tcp.Close()
		b.engine.Close()
	})
}

// wssClientConfig is the TLS configuration of a client, from the options:
// the trusted roots and the verification of the server certificate.
func wssClientConfig(options *core.Options, hostname string) *tls.Config {
	roots := x509.NewCertPool()
	if options.WssTrustSystem {
		if system, err := x509.SystemCertPool(); err == nil {
			roots = system
		}
	}
	if len(options.WssTrustPem) > 0 {
		ok := roots.AppendCertsFromPEM([]byte(options.WssTrustPem))
		base.ZmqAssert(ok)
	}

	return &tls.Config{
		//  SNI, when there is a hostname.
		ServerName: hostname,
		//  The certificate is verified by VerifyConnection: see
		//  wssVerifyCertificate.
		InsecureSkipVerify: true,
		VerifyConnection: func(cs tls.ConnectionState) error {
			return wssVerifyCertificate(cs.PeerCertificates, roots, hostname)
		},
	}
}

// wssVerifyCertificate verifies the server certificate: the chain must lead
// to one of the trusted roots and, when there is a hostname, the certificate
// must be issued for it.
//
// Go's own verification is not used because of the hostname check: it only
// looks at the subjectAltName extension, and rejects a certificate that
// only names its host in the CN, which other ZeroMQ implementations accept
// (the certificate of test_wss_transport is one: CN=zeromq.org, no
// subjectAltName). So the chain is verified here with
// x509.Certificate.Verify, without a name, and the hostname by
// wssCheckHostname.
func wssVerifyCertificate(certs []*x509.Certificate, roots *x509.CertPool, hostname string) error {
	if len(certs) == 0 {
		return errors.New("wss: the server sent no certificate")
	}

	intermediates := x509.NewCertPool()
	for _, cert := range certs[1:] {
		intermediates.AddCert(cert)
	}
	_, err := certs[0].Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		//  The key purpose is not checked.
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	})
	if err != nil {
		return err
	}

	if hostname != "" {
		return wssCheckHostname(certs[0], hostname)
	}
	return nil
}

// wssCheckHostname checks the certificate against the hostname: with the
// subjectAltName DNS names and IP addresses when the certificate has any,
// else with the Common Name of its subject, which must be unique. A Common Name matches when it is
// equal to the hostname, ignoring case, or when it is a wildcard "*." name
// that the hostname matches in its first label only.
func wssCheckHostname(cert *x509.Certificate, hostname string) error {
	if len(cert.DNSNames) != 0 || len(cert.IPAddresses) != 0 {
		return cert.VerifyHostname(hostname)
	}

	commonNames := 0
	for _, name := range cert.Subject.Names {
		if name.Type.Equal([]int{2, 5, 4, 3}) {
			commonNames++
		}
	}
	if commonNames == 1 && wssMatchHostname(cert.Subject.CommonName, hostname) {
		return nil
	}
	return x509.HostnameError{Certificate: cert, Host: hostname}
}

func wssMatchHostname(pattern string, hostname string) bool {
	pattern = strings.TrimSuffix(strings.ToLower(pattern), ".")
	hostname = strings.TrimSuffix(strings.ToLower(hostname), ".")
	if pattern == "" || hostname == "" {
		return false
	}
	if pattern == hostname {
		return true
	}
	if rest, ok := strings.CutPrefix(pattern, "*."); ok && rest != "" {
		dot := strings.IndexByte(hostname, '.')
		return dot > 0 && hostname[dot+1:] == rest
	}
	return false
}

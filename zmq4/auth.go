// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import (
	"encoding/binary"
	"errors"
	"log"
	"net"
	"sync"
	"sync/atomic"

	"github.com/samlee-dev/gozeromq/internal/base"
)

// zapEndpoint is the inproc endpoint where libzmq sockets send their ZAP
// requests (RFC 27).
const zapEndpoint = "inproc://zeromq.zap.01"

// metadataHandler is the type of the function installed with
// AuthSetMetadataHandler.
type metadataHandler = func(version, requestID, domain, address, identity, mechanism string, credentials ...string) (metadata map[string]string)

// addressPolicy is the allow or deny list of one domain.
type addressPolicy struct {
	addrs map[string]bool
	nets  []*net.IPNet
}

func (p *addressPolicy) empty() bool {
	return p == nil || (len(p.addrs) == 0 && len(p.nets) == 0)
}

func (p *addressPolicy) contains(address string, ip net.IP) bool {
	if p == nil {
		return false
	}
	if p.addrs[address] {
		return true
	}
	if ip != nil {
		for _, n := range p.nets {
			if n.Contains(ip) {
				return true
			}
		}
	}
	return false
}

var (
	// authMu protects the configuration tables below and the metadata
	// handler. They may be changed while the handler goroutine reads them.
	authMu       sync.Mutex
	authAllowed                  = map[string]*addressPolicy{}
	authDenied                   = map[string]*addressPolicy{}
	authUsers                    = map[string]map[string]string{}
	authPubkeys                  = map[string]map[string]bool{}
	authMetaFunc metadataHandler = defaultMetadataHandler

	authVerbose atomic.Bool

	// authRunMu serialises AuthStart and AuthStop and protects the state
	// of the running handler.
	authRunMu   sync.Mutex
	authStarted bool
	authQuitter *Socket // REQ socket used to stop the handler
)

func defaultMetadataHandler(version, requestID, domain, address, identity, mechanism string, credentials ...string) map[string]string {
	return map[string]string{}
}

func authLogf(format string, args ...interface{}) {
	if authVerbose.Load() {
		log.Printf(format, args...)
	}
}

// AuthSetVerbose turns the logging of the ZAP handler on or off. When on,
// the handler reports every start, stop and authentication decision through
// the standard log package.
func AuthSetVerbose(verbose bool) {
	authVerbose.Store(verbose)
}

// AuthSetMetadataHandler installs the function that the ZAP handler calls
// for every accepted connection. The map it returns becomes the metadata of
// the connection, readable on received messages (see RecvWithMetadata).
// The value of the key "User-Id", if present, is sent as the user id of
// the connection. Keys longer than 255 bytes are ignored. A nil handler
// restores the default, which adds no metadata.
func AuthSetMetadataHandler(handler func(version string, requestID string, domain string, address string, identity string, mechanism string, credentials ...string) (metadata map[string]string)) {
	if handler == nil {
		handler = defaultMetadataHandler
	}
	authMu.Lock()
	authMetaFunc = handler
	authMu.Unlock()
}

// AuthMetaBlob encodes one metadata property the way ZMTP does: a one-byte
// key length, the key, a four-byte big-endian value length and the value.
// Keys longer than 255 bytes cannot be encoded and give an error.
func AuthMetaBlob(key, value string) (blob []byte, err error) {
	if len(key) > 255 {
		return []byte{}, errors.New("Key too long")
	}
	blob = make([]byte, 0, 1+len(key)+4+len(value))
	blob = append(blob, byte(len(key)))
	blob = append(blob, key...)
	blob = binary.BigEndian.AppendUint32(blob, uint32(len(value)))
	blob = append(blob, value...)
	return blob, nil
}

func isAddressOrNetwork(s string) bool {
	if net.ParseIP(s) != nil {
		return true
	}
	_, _, err := net.ParseCIDR(s)
	return err == nil
}

// addAddresses adds addresses to the policy table of domain. what names the
// table in log lines ("Allow" or "Deny").
func addAddresses(table map[string]*addressPolicy, what, domain string, addresses []string) {
	if isAddressOrNetwork(domain) {
		addresses = append([]string{domain}, addresses...)
		domain = "*"
	}
	authMu.Lock()
	defer authMu.Unlock()
	p := table[domain]
	if p == nil {
		p = &addressPolicy{addrs: map[string]bool{}}
		table[domain] = p
	}
	for _, a := range addresses {
		if _, n, err := net.ParseCIDR(a); err == nil {
			p.nets = append(p.nets, n)
		} else if net.ParseIP(a) != nil {
			p.addrs[a] = true
		} else {
			authLogf("AUTH: %s for domain %q: %q is not a valid address or network", what, domain, a)
		}
	}
}

// AuthAllow lets connections to domain through when they come from one of
// addresses: IP addresses or networks in CIDR notation. Once a domain (or
// the domain "*", which applies to all domains) has allowed addresses,
// connections from any other address are refused and the deny list is not
// consulted. Addresses that cannot be parsed are ignored.
//
// For compatibility with older versions, when domain is itself an address
// or a network, it and all of addresses are allowed for every domain.
func AuthAllow(domain string, addresses ...string) {
	addAddresses(authAllowed, "Allow", domain, addresses)
}

// AuthDeny refuses connections to domain from addresses: IP addresses or
// networks in CIDR notation. The deny list is only consulted when no
// allowed addresses apply to the domain (see AuthAllow). Addresses that
// cannot be parsed are ignored.
//
// For compatibility with older versions, when domain is itself an address
// or a network, it and all of addresses are denied for every domain.
func AuthDeny(domain string, addresses ...string) {
	addAddresses(authDenied, "Deny", domain, addresses)
}

// AuthPlainAdd registers the PLAIN user username with password for domain,
// replacing any previous password of that user. The domain "*" applies to
// all domains.
func AuthPlainAdd(domain, username, password string) {
	authMu.Lock()
	defer authMu.Unlock()
	users := authUsers[domain]
	if users == nil {
		users = map[string]string{}
		authUsers[domain] = users
	}
	users[username] = password
}

// AuthPlainRemove removes PLAIN users from domain.
func AuthPlainRemove(domain string, usernames ...string) {
	authMu.Lock()
	defer authMu.Unlock()
	if users := authUsers[domain]; users != nil {
		for _, u := range usernames {
			delete(users, u)
		}
	}
}

// AuthPlainRemoveAll removes all PLAIN users of domain.
func AuthPlainRemoveAll(domain string) {
	authMu.Lock()
	defer authMu.Unlock()
	delete(authUsers, domain)
}

// AuthCurveAdd accepts CURVE clients with the given public keys (Z85
// encoded) for domain. The key CURVE_ALLOW_ANY accepts every CURVE client.
// The domain "*" applies to all domains.
func AuthCurveAdd(domain string, pubkeys ...string) {
	authMu.Lock()
	defer authMu.Unlock()
	keys := authPubkeys[domain]
	if keys == nil {
		keys = map[string]bool{}
		authPubkeys[domain] = keys
	}
	for _, k := range pubkeys {
		keys[k] = true
	}
}

// AuthCurveRemove withdraws CURVE public keys from domain.
func AuthCurveRemove(domain string, pubkeys ...string) {
	authMu.Lock()
	defer authMu.Unlock()
	if keys := authPubkeys[domain]; keys != nil {
		for _, k := range pubkeys {
			delete(keys, k)
		}
	}
}

// AuthCurveRemoveAll withdraws all CURVE public keys of domain.
func AuthCurveRemoveAll(domain string) {
	authMu.Lock()
	defer authMu.Unlock()
	delete(authPubkeys, domain)
}

// AuthStart starts the ZAP handler (RFC 27) in the default context. From
// then on, sockets of that context that act as a security server (see
// ServerAuthNull, ServerAuthPlain and ServerAuthCurve) have their incoming
// connections checked against the address lists, PLAIN users and CURVE
// keys configured with the other Auth functions. With no configuration,
// NULL connections are accepted and PLAIN and CURVE ones refused.
//
// The configuration may be changed at any time, before or while the
// handler runs, and is kept across AuthStop and AuthStart.
//
// AuthStart fails if the handler already runs, or if the ZAP endpoint
// cannot be bound (for instance because another handler is bound to it).
func AuthStart() (err error) {
	authRunMu.Lock()
	defer authRunMu.Unlock()
	if authStarted {
		authLogf("AUTH: Already running")
		return errors.New("Auth is already running")
	}

	handler, err := NewSocket(REP)
	if err != nil {
		return err
	}
	if err = handler.setInt(base.ZMQ_LINGER, 0); err == nil {
		err = handler.Bind(zapEndpoint)
	}
	if err != nil {
		handler.Close()
		return err
	}

	quitter, err := NewSocket(REQ)
	if err != nil {
		handler.Close()
		return err
	}
	if err = quitter.setInt(base.ZMQ_LINGER, 0); err == nil {
		err = quitter.Connect(zapEndpoint)
	}
	if err != nil {
		quitter.Close()
		handler.Close()
		return err
	}

	go authHandle(handler)
	authLogf("AUTH: Starting")
	authQuitter = quitter
	authStarted = true
	return nil
}

// AuthStop stops the ZAP handler started by AuthStart. While it is
// stopped, connections to servers with a ZAP domain or using PLAIN or
// CURVE cannot be authenticated.
//
// The handler releases its endpoint shortly after AuthStop returns, so an
// AuthStart that follows immediately may fail with "address already in
// use".
func AuthStop() {
	authRunMu.Lock()
	defer authRunMu.Unlock()
	if !authStarted {
		authLogf("AUTH: Not running, can't stop")
		return
	}
	authLogf("AUTH: Stopping")
	if _, err := authQuitter.SendMessageDontwait("QUIT"); err != nil {
		authLogf("AUTH: Stopping: SendMessageDontwait(\"QUIT\"): %v", err)
	}
	if _, err := authQuitter.RecvMessage(0); err != nil {
		authLogf("AUTH: Stopping: RecvMessage: %v", err)
	}
	if err := authQuitter.Close(); err != nil {
		authLogf("AUTH: Stopping: Close: %v", err)
	}
	authQuitter = nil
	authLogf("AUTH: Stopped")
	authStarted = false
}

// authHandle is the handler goroutine: it answers ZAP requests on soc
// until it receives QUIT or the socket fails.
func authHandle(soc *Socket) {
	for {
		msg, err := soc.RecvMessage(0)
		if err != nil {
			authLogf("AUTH: Quitting: %v", err)
			break
		}
		if len(msg) > 0 && msg[0] == "QUIT" {
			authLogf("AUTH: Quitting: received QUIT message")
			if _, err := soc.SendMessage("QUIT"); err != nil {
				authLogf("AUTH: Quitting: bouncing QUIT message: %v", err)
			}
			break
		}
		authReply(soc, msg)
	}
	if err := soc.Close(); err != nil {
		authLogf("AUTH: Quitting: Close: %v", err)
	}
	authLogf("AUTH: Quit")
}

// authReply decides on one ZAP request and sends the reply.
func authReply(soc *Socket, msg []string) {
	// A well-formed request has at least six frames; read missing ones as
	// empty.
	for len(msg) < 6 {
		msg = append(msg, "")
	}
	version, requestID, domain, address, identity, mechanism := msg[0], msg[1], msg[2], msg[3], msg[4], msg[5]
	credentials := msg[6:]
	if version != "1.0" {
		panic("AUTH: version != 1.0")
	}

	var username, password, clientKey string
	switch mechanism {
	case "PLAIN":
		if len(credentials) > 0 {
			username = credentials[0]
		}
		if len(credentials) > 1 {
			password = credentials[1]
		}
	case "CURVE":
		if len(credentials) == 0 || len(credentials[0]) != 32 {
			panic("AUTH: len(client_key) != 32")
		}
		clientKey = Z85encode(credentials[0])
	}

	authMu.Lock()
	allowed, denied := checkAddress(domain, address)
	if !denied {
		switch mechanism {
		case "NULL":
			if !allowed {
				allowed = true
				authLogf("AUTH: ALLOWED (NULL)")
			}
		case "PLAIN":
			allowed = checkPlain(domain, username, password)
		case "CURVE":
			allowed = checkCurve(domain, clientKey)
		}
	}
	metaFunc := authMetaFunc
	authMu.Unlock()

	if !allowed {
		soc.SendMessage(version, requestID, "400", "NO ACCESS", "", "")
		return
	}

	metadata := metaFunc(version, requestID, domain, address, identity, mechanism, credentials...)
	userID := ""
	blob := []byte{}
	for k, v := range metadata {
		if k == "User-Id" {
			userID = v
			continue
		}
		if b, err := AuthMetaBlob(k, v); err == nil {
			blob = append(blob, b...)
		}
	}
	soc.SendMessage(version, requestID, "200", "OK", userID, blob)
}

// checkAddress applies the allow and deny lists to address for domain.
// It must be called with authMu held.
func checkAddress(domain, address string) (allowed, denied bool) {
	ip := net.ParseIP(address)
	if !authAllowed[domain].empty() || !authAllowed["*"].empty() {
		if authAllowed[domain].contains(address, ip) || authAllowed["*"].contains(address, ip) {
			authLogf("AUTH: PASSED (whitelist) domain=%q address=%q", domain, address)
			return true, false
		}
		authLogf("AUTH: DENIED (not in whitelist) domain=%q address=%q", domain, address)
		return false, true
	}
	if !authDenied[domain].empty() || !authDenied["*"].empty() {
		if authDenied[domain].contains(address, ip) || authDenied["*"].contains(address, ip) {
			authLogf("AUTH: DENIED (blacklist) domain=%q address=%q", domain, address)
			return false, true
		}
		authLogf("AUTH: PASSED (not in blacklist) domain=%q address=%q", domain, address)
		return true, false
	}
	return false, false
}

// checkPlain checks a PLAIN user name and password. It must be called with
// authMu held.
func checkPlain(domain, username, password string) bool {
	for _, d := range []string{domain, "*"} {
		if users, ok := authUsers[d]; ok && users[username] == password {
			authLogf("AUTH: ALLOWED (PLAIN) domain=%q username=%q password=%q", d, username, password)
			return true
		}
	}
	authLogf("AUTH: DENIED (PLAIN) domain=%q username=%q password=%q", domain, username, password)
	return false
}

// checkCurve checks a CURVE client key (Z85). It must be called with authMu
// held.
func checkCurve(domain, clientKey string) bool {
	for _, d := range []string{domain, "*"} {
		keys, ok := authPubkeys[d]
		if !ok {
			continue
		}
		if keys[CURVE_ALLOW_ANY] {
			authLogf("AUTH: ALLOWED (CURVE any client) domain=%q", d)
			return true
		}
		if keys[clientKey] {
			authLogf("AUTH: ALLOWED (CURVE) domain=%q client_key=%q", d, clientKey)
			return true
		}
	}
	authLogf("AUTH: DENIED (CURVE) domain=%q client_key=%q", domain, clientKey)
	return false
}

// Package zmq is the top of the ZeroMQ engine, the Go port of libzmq. This
// package holds the C-style API (ZmqSocket, ZmqSend...), modelled on zmq.h;
// the rest of the implementation is in the sibling packages under internal/
// (the Go API, in zmq4/, is built on top of this one).
//
// # Packages
//
// Go forbids import cycles, so the packages follow the direction of the
// dependencies, from the bottom:
//
//   - sys: the operating system (socket calls, descriptor type, errno
//     values), one implementation per system.
//   - base: what every unit uses (zmq.h constants, errno and asserts,
//     atomics, mutexes, threads, clock, ypipe, signaler, blob, metadata...)
//     and libc.go, the stand-ins for the few libc functions Go lacks.
//   - sodium: the libsodium functions the CURVE code calls.
//   - utils: Z85, CURVE keys, stopwatch, atomic counters.
//   - ip: name resolution and addresses (tcp, ipc, udp, ws, wss).
//   - core: messages, pipes, options, the object/ownership model,
//     mailboxes, context, I/O threads, reaper, pollers (epoll on Linux,
//     select elsewhere), the socket base
//     (including socket monitoring), the session base, address, ip and tcp
//     helpers.
//   - codec: the encoders and decoders, the WebSocket framing included.
//     security: mechanism, ZAP client, NULL; security/plain,
//     security/curve. engine: the stream engine base, ZMTP, raw and
//     WebSocket engines.
//   - transport: the stream listener and connecter bases; transport/tcp,
//     ipc, udp, socks, ws (including the wss engine). TIPC, VMCI, PGM and
//     NORM are not implemented.
//   - socket/route: fair queueing, load balancing, distribution. trie: the
//     subscription tries. socket/<type>: one package per socket type
//     (socket/req, socket/pub...).
//   - poll (the socket poller), proxy, timers.
//
// In a few places the core creates objects of the upper layers: sockets of
// every type, the REQ, RADIO and DISH sessions, the listeners on bind, the
// connecters and the udp engine on connect. There, the upper packages
// register their constructors from an init function (core.RegisterSocketType,
// RegisterSessionType, RegisterListener, RegisterConnecter,
// RegisterSocksConnecter, RegisterWsConnecter, RegisterUdpEngine) and the
// core looks them up. This package imports every registering package, so
// that importing it is enough to have the whole library.
//
// # Errors
//
// A function that can fail returns a Go error, the errno value itself (a
// sys.Errno, compared with ==, never wrapped): `func F() error`, or
// `func F() (T, error)` when it also returns a value. base.ErrnoOf turns the
// error back into an errno number, at the C API boundary only (capi,
// and the error values of zmq4).
//
// # EINTR
//
// The Go runtime sends signals to its own threads all the time, so poll is
// restarted when it is interrupted (pollRetryingEINTR): blocking calls do not
// fail with EINTR.
//
// # Embedding and virtual methods
//
// A base type is an embedded struct. Methods that a derived type overrides
// are declared in an interface (IObject, IOwn, ISocketBase,
// IPollEvents...). Each base struct that calls its own overridable methods
// keeps a field holding the most derived object (vObject, vOwn,
// vSocketBase...) and calls through it: `o.vObject.ProcessTerm(linger)`.
// Every constructor sets that field right after initialising its embedded
// bases, e.g. `p.SetVirtualSocketBase(p)`. Calling such a method directly on
// the base (`sb.Xsend`) runs the base version.
//
// # Construction and destruction
//
// CtorFoo initialises a Foo in place (so that embedded bases can be
// initialised); instantiable types also have `NewFoo(...) *Foo`. Delete
// releases what an object holds, then calls the Delete of its members and of
// its embedded bases, in reverse order.
//
// # Types
//
//   - (data, size) pairs are a single []byte.
//   - Maps are Go maps: iteration order must not be relied upon; blob keys
//     are string(blob).
//   - Threads are goroutines (thread.go); mutexes wrap sync.Mutex.
//   - Linux, Windows, macOS and the BSDs: what differs between them is in
//     files named after the system (_linux.go, _windows.go, _unix.go), in
//     package sys first of all. The build tag gozmq_portable selects on
//     Linux the select poller and the socket pair signaler of the other
//     systems.
package zmq

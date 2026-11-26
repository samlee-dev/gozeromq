package bench_test

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	zmq "github.com/samlee-dev/gozeromq/zmq4"
)

var transports = []string{"inproc", "ipc", "tcp"}

var endpointSeq atomic.Int64

// endpoint returns a fresh endpoint to bind on for the transport. tcp binds
// to an ephemeral port: the actual address is read back with
// GetLastEndpoint after the bind.
func endpoint(transport string) string {
	n := endpointSeq.Add(1)
	switch transport {
	case "inproc":
		return fmt.Sprintf("inproc://bench-%d", n)
	case "ipc":
		return fmt.Sprintf("ipc://@gozmq-bench-%d-%d", os.Getpid(), n)
	case "tcp":
		return "tcp://127.0.0.1:*"
	}
	panic("unknown transport " + transport)
}

// pair creates two sockets in a new context, binds the first and connects
// the second to it. The sockets have no linger, so that closing them never
// waits.
type pair struct {
	ctx      *zmq.Context
	bound    *zmq.Socket
	connects []*zmq.Socket
}

func newPair(b *testing.B, transport string, bindType zmq.Type, connectType zmq.Type, connects int, hwm int) *pair {
	b.Helper()
	ctx, err := zmq.NewContext()
	if err != nil {
		b.Fatal(err)
	}
	p := &pair{ctx: ctx}
	newSocket := func(t zmq.Type) *zmq.Socket {
		s, err := ctx.NewSocket(t)
		if err != nil {
			b.Fatal(err)
		}
		must(b, s.SetLinger(0))
		if hwm >= 0 {
			must(b, s.SetSndhwm(hwm))
			must(b, s.SetRcvhwm(hwm))
		}
		return s
	}
	p.bound = newSocket(bindType)
	must(b, p.bound.Bind(endpoint(transport)))
	addr, err := p.bound.GetLastEndpoint()
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < connects; i++ {
		s := newSocket(connectType)
		must(b, s.Connect(addr))
		p.connects = append(p.connects, s)
	}
	return p
}

func (p *pair) close(b *testing.B) {
	b.Helper()
	for _, s := range p.connects {
		must(b, s.Close())
	}
	must(b, p.bound.Close())
	must(b, p.ctx.Term())
}

func must(b *testing.B, err error) {
	b.Helper()
	if err != nil {
		b.Fatal(err)
	}
}

func sizeName(size int) string {
	switch {
	case size >= 1<<20 && size%(1<<20) == 0:
		return fmt.Sprintf("%dM", size>>20)
	case size >= 1<<10 && size%(1<<10) == 0:
		return fmt.Sprintf("%dK", size>>10)
	}
	return fmt.Sprint(size)
}

func reportRate(b *testing.B, messages int, elapsed time.Duration) {
	b.ReportMetric(float64(messages)/elapsed.Seconds(), "msg/s")
}

// BenchmarkThroughput sends b.N messages from a PUSH socket to a PULL
// socket as fast as possible. The sender is the benchmark goroutine, the
// receiver another goroutine; the time runs until the last message is
// received.
func BenchmarkThroughput(b *testing.B) {
	for _, transport := range transports {
		for _, size := range []int{16, 256, 4 << 10, 64 << 10, 1 << 20} {
			b.Run(fmt.Sprintf("transport=%s/size=%s", transport, sizeName(size)), func(b *testing.B) {
				benchThroughput(b, transport, size)
			})
		}
	}
}

func benchThroughput(b *testing.B, transport string, size int) {
	p := newPair(b, transport, zmq.PULL, zmq.PUSH, 1, -1)
	defer p.close(b)
	pull, push := p.bound, p.connects[0]
	buf := make([]byte, size)

	// One message through, so that the connection exists before timing.
	_, err := push.SendBytes(buf, 0)
	must(b, err)
	_, err = pull.RecvBytes(0)
	must(b, err)

	b.SetBytes(int64(size))
	b.ReportAllocs()
	errs := make(chan error, 1)
	b.ResetTimer()
	start := time.Now()
	go func() {
		for i := 0; i < b.N; i++ {
			if _, err := pull.RecvBytes(0); err != nil {
				errs <- err
				return
			}
		}
		errs <- nil
	}()
	for i := 0; i < b.N; i++ {
		if _, err := push.SendBytes(buf, 0); err != nil {
			b.Fatal(err)
		}
	}
	must(b, <-errs)
	elapsed := time.Since(start)
	b.StopTimer()
	reportRate(b, b.N, elapsed)
}

// BenchmarkLatency measures the round trip of a request to a REP socket
// that echoes it back. ns/op is one round trip.
func BenchmarkLatency(b *testing.B) {
	for _, transport := range transports {
		for _, size := range []int{16, 4 << 10, 64 << 10} {
			b.Run(fmt.Sprintf("transport=%s/size=%s", transport, sizeName(size)), func(b *testing.B) {
				benchLatency(b, transport, size)
			})
		}
	}
}

func benchLatency(b *testing.B, transport string, size int) {
	p := newPair(b, transport, zmq.REP, zmq.REQ, 1, -1)
	defer p.close(b)
	rep, req := p.bound, p.connects[0]
	buf := make([]byte, size)

	echo := func(n int) chan error {
		errs := make(chan error, 1)
		go func() {
			for i := 0; i < n; i++ {
				msg, err := rep.RecvBytes(0)
				if err == nil {
					_, err = rep.SendBytes(msg, 0)
				}
				if err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}()
		return errs
	}

	// One round trip first, so that the connection exists before timing.
	errs := echo(1)
	_, err := req.SendBytes(buf, 0)
	must(b, err)
	_, err = req.RecvBytes(0)
	must(b, err)
	must(b, <-errs)

	b.ReportAllocs()
	errs = echo(b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := req.SendBytes(buf, 0); err != nil {
			b.Fatal(err)
		}
		if _, err := req.RecvBytes(0); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	must(b, <-errs)
}

// BenchmarkPubSub publishes b.N messages from one PUB socket to four SUB
// sockets subscribed to everything; the time runs until every subscriber
// has received every message. The high water marks are disabled, so that a
// slow subscriber does not lose messages.
func BenchmarkPubSub(b *testing.B) {
	const subscribers = 4
	for _, transport := range transports {
		for _, size := range []int{16, 256, 4 << 10} {
			b.Run(fmt.Sprintf("transport=%s/size=%s/subs=%d", transport, sizeName(size), subscribers), func(b *testing.B) {
				benchPubSub(b, transport, size, subscribers)
			})
		}
	}
}

func benchPubSub(b *testing.B, transport string, size int, subscribers int) {
	p := newPair(b, transport, zmq.PUB, zmq.SUB, subscribers, 0)
	defer p.close(b)
	pub, subs := p.bound, p.connects
	for _, sub := range subs {
		must(b, sub.SetSubscribe(""))
	}
	buf := make([]byte, size)

	// Subscriptions travel asynchronously: publish until every subscriber
	// has received something, then drain what is left.
	for _, sub := range subs {
		must(b, sub.SetRcvtimeo(10*time.Millisecond))
	}
	waiting := map[*zmq.Socket]bool{}
	for _, sub := range subs {
		waiting[sub] = true
	}
	for deadline := time.Now().Add(10 * time.Second); len(waiting) > 0; {
		if time.Now().After(deadline) {
			b.Fatal("subscriptions did not arrive")
		}
		_, err := pub.SendBytes(buf, 0)
		must(b, err)
		for sub := range waiting {
			if _, err := sub.RecvBytes(0); err == nil {
				delete(waiting, sub)
			}
		}
	}
	for _, sub := range subs {
		for {
			if _, err := sub.RecvBytes(0); err != nil {
				break
			}
		}
		must(b, sub.SetRcvtimeo(-1))
	}

	b.SetBytes(int64(size))
	b.ReportAllocs()
	var wg sync.WaitGroup
	errs := make(chan error, subscribers)
	b.ResetTimer()
	start := time.Now()
	for _, sub := range subs {
		wg.Add(1)
		go func(sub *zmq.Socket) {
			defer wg.Done()
			for i := 0; i < b.N; i++ {
				if _, err := sub.RecvBytes(0); err != nil {
					errs <- err
					return
				}
			}
		}(sub)
	}
	for i := 0; i < b.N; i++ {
		if _, err := pub.SendBytes(buf, 0); err != nil {
			b.Fatal(err)
		}
	}
	wg.Wait()
	elapsed := time.Since(start)
	b.StopTimer()
	close(errs)
	for err := range errs {
		b.Fatal(err)
	}
	reportRate(b, b.N, elapsed)
}

// BenchmarkConnect measures the cost of setting up a connection: two new
// sockets in an existing context, bind, connect, one message exchanged so
// that the connection is complete, then both sockets closed.
//
// A closed socket is destroyed later by the context's reaper and keeps its
// slot until then, so a loop faster than the reaper reaches the context's
// socket limit (EMFILE). newSocketWaiting waits for
// the reaper then, inside the timed loop: ns/op is the rate a program can
// sustain, reaping included.
func BenchmarkConnect(b *testing.B) {
	for _, transport := range transports {
		b.Run("transport="+transport, func(b *testing.B) {
			ctx, err := zmq.NewContext()
			if err != nil {
				b.Fatal(err)
			}
			defer func() { must(b, ctx.Term()) }()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				pull := newSocketWaiting(b, ctx, zmq.PULL)
				push := newSocketWaiting(b, ctx, zmq.PUSH)
				must(b, pull.SetLinger(0))
				must(b, push.SetLinger(0))
				must(b, pull.Bind(endpoint(transport)))
				addr, err := pull.GetLastEndpoint()
				must(b, err)
				must(b, push.Connect(addr))
				_, err = push.Send("x", 0)
				must(b, err)
				_, err = pull.Recv(0)
				must(b, err)
				must(b, push.Close())
				must(b, pull.Close())
			}
		})
	}
}

// newSocketWaiting creates a socket, waiting while the context is at its
// socket limit because closed sockets have not been reaped yet.
func newSocketWaiting(b *testing.B, ctx *zmq.Context, t zmq.Type) *zmq.Socket {
	b.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		s, err := ctx.NewSocket(t)
		if err == nil {
			return s
		}
		if zmq.AsErrno(err) != zmq.Errno(syscall.EMFILE) || time.Now().After(deadline) {
			b.Fatal(err)
		}
		time.Sleep(100 * time.Microsecond)
	}
}

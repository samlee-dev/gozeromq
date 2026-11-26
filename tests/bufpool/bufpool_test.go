// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

// Package bufpool_test checks that the reuse of large message buffers
// (internal/core/bufpool.go) never hands out a buffer that is still in use:
// every message carries a pattern derived from its sequence number and
// size, checked on arrival, while the sender reuses its own buffer at once.
package bufpool_test

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	zmq "github.com/samlee-dev/gozeromq/zmq4"
)

// Sizes around the pool's size classes (1 KiB and up) and around the
// decoder's 8 KiB batch, plus small ones that do not use the pool.
var sizes = []int{
	40, 1000, 1023, 1024, 1025, 1279, 1281, 4096, 8191, 8192, 8193,
	12345, 65536, 65537, 100000, 1 << 20, 1<<20 + 1, 3 << 20,
}

const rounds = 400

// fill writes into buf a pattern that depends on seq; check verifies it.
func fill(buf []byte, seq uint32) {
	for i := 0; i+4 <= len(buf); i += 4 {
		binary.LittleEndian.PutUint32(buf[i:], seq*2654435761+uint32(i))
	}
	for i := len(buf) &^ 3; i < len(buf); i++ {
		buf[i] = byte(seq + uint32(i))
	}
}

// check reports whether got is message seq of size bytes, and the first
// difference as a test error when it is not.
func check(t *testing.T, who string, got []byte, seq uint32, size int) bool {
	t.Helper()
	if len(got) != size {
		t.Errorf("%s: message %d: %d bytes, want %d", who, seq, len(got), size)
		return false
	}
	want := make([]byte, size)
	fill(want, seq)
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("%s: message %d (%d bytes): byte %d is %#x, want %#x",
				who, seq, size, i, got[i], want[i])
			return false
		}
	}
	return true
}

func endpoint(transport string, n int) string {
	switch transport {
	case "inproc":
		return fmt.Sprintf("inproc://bufpool-%d", n)
	case "ipc":
		name := fmt.Sprintf("gozeromq-bufpool-%d-%d", os.Getpid(), n)
		if runtime.GOOS == "linux" {
			return "ipc://@" + name //  abstract namespace: no file
		}
		return "ipc://" + filepath.Join(os.TempDir(), name)
	}
	return "tcp://127.0.0.1:*"
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func socket(t *testing.T, ctx *zmq.Context, typ zmq.Type) *zmq.Socket {
	t.Helper()
	s, err := ctx.NewSocket(typ)
	must(t, err)
	must(t, s.SetLinger(0))
	must(t, s.SetSndhwm(0))
	must(t, s.SetRcvhwm(0))
	return s
}

func bind(t *testing.T, s *zmq.Socket, transport string, n int) string {
	t.Helper()
	must(t, s.Bind(endpoint(transport, n)))
	addr, err := s.GetLastEndpoint()
	must(t, err)
	return addr
}

// send sends rounds messages of every size from one reused buffer, which
// is overwritten as soon as SendBytes returns.
func send(t *testing.T, s *zmq.Socket) {
	buf := make([]byte, 3<<20+1)
	seq := uint32(0)
	for r := 0; r < rounds; r++ {
		size := sizes[r%len(sizes)]
		fill(buf[:size], seq)
		if _, err := s.SendBytes(buf[:size], 0); err != nil {
			t.Error(err)
			return
		}
		for i := range buf[:size] {
			buf[i] = 0xEE //  a reuse of this memory would show
		}
		seq++
	}
}

func receive(t *testing.T, who string, s *zmq.Socket) {
	for seq := uint32(0); seq < rounds; seq++ {
		got, err := s.RecvBytes(0)
		if err != nil {
			t.Errorf("%s: %v", who, err)
			return
		}
		if !check(t, who, got, seq, sizes[int(seq)%len(sizes)]) {
			return
		}
	}
}

// TestPushPull: one sender, one receiver.
func TestPushPull(t *testing.T) {
	for i, transport := range []string{"inproc", "ipc", "tcp"} {
		t.Run(transport, func(t *testing.T) {
			ctx, err := zmq.NewContext()
			must(t, err)
			defer ctx.Term()
			pull := socket(t, ctx, zmq.PULL)
			defer pull.Close()
			push := socket(t, ctx, zmq.PUSH)
			defer push.Close()
			must(t, push.Connect(bind(t, pull, transport, i)))
			done := make(chan struct{})
			go func() { send(t, push); close(done) }()
			receive(t, "pull", pull)
			<-done
		})
	}
}

// TestPubSub: one message shared by several receivers (one buffer
// referenced by several pipes, freed by the last one).
func TestPubSub(t *testing.T) {
	for i, transport := range []string{"inproc", "ipc", "tcp"} {
		t.Run(transport, func(t *testing.T) {
			ctx, err := zmq.NewContext()
			must(t, err)
			defer ctx.Term()
			pub := socket(t, ctx, zmq.PUB)
			defer pub.Close()
			addr := bind(t, pub, transport, 10+i)
			var subs []*zmq.Socket
			for j := 0; j < 3; j++ {
				sub := socket(t, ctx, zmq.SUB)
				defer sub.Close()
				must(t, sub.SetSubscribe(""))
				must(t, sub.Connect(addr))
				subs = append(subs, sub)
			}
			//  Wait for the subscriptions: a probe until every SUB has one.
			for _, sub := range subs {
				must(t, sub.SetRcvtimeo(20*time.Millisecond))
				for {
					_, err := pub.Send("probe", 0)
					must(t, err)
					if _, err := sub.Recv(0); err == nil {
						break
					}
				}
			}
			for _, sub := range subs {
				for {
					if _, err := sub.Recv(0); err != nil {
						break
					}
				}
				must(t, sub.SetRcvtimeo(-1))
			}
			var wg sync.WaitGroup
			for j, sub := range subs {
				wg.Add(1)
				go func() {
					defer wg.Done()
					receive(t, fmt.Sprintf("sub %d", j), sub)
				}()
			}
			send(t, pub)
			wg.Wait()
		})
	}
}

// TestRelay: messages received over tcp and sent on (the receive side's
// buffers become the send side's, as in a proxy), then checked.
func TestRelay(t *testing.T) {
	ctx, err := zmq.NewContext()
	must(t, err)
	defer ctx.Term()
	in := socket(t, ctx, zmq.PULL)
	defer in.Close()
	out := socket(t, ctx, zmq.PUSH)
	defer out.Close()
	sink := socket(t, ctx, zmq.PULL)
	defer sink.Close()
	src := socket(t, ctx, zmq.PUSH)
	defer src.Close()
	must(t, src.Connect(bind(t, in, "tcp", 0)))
	must(t, out.Connect(bind(t, sink, "tcp", 0)))
	sent := make(chan struct{})
	relayed := make(chan struct{})
	go func() { send(t, src); close(sent) }()
	go func() {
		defer close(relayed)
		for r := 0; r < rounds; r++ {
			msg, err := in.RecvBytes(0)
			if err == nil {
				_, err = out.SendBytes(msg, 0)
			}
			if err != nil {
				t.Error(err)
				return
			}
			for i := range msg {
				msg[i] = 0xDD
			}
		}
	}()
	receive(t, "sink", sink)
	<-sent
	<-relayed
}

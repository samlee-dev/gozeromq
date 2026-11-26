// Package bench holds the performance benchmarks of gozeromq. It has no
// code of its own: the benchmarks are in bench_test.go and use only the
// public API (import "github.com/samlee-dev/gozeromq/zmq4"), so they
// measure what an application sees, API layer included.
//
// Run them with `make bench`, which writes the results to
// bench/results/; compare two result files with benchstat
// (golang.org/x/perf/cmd/benchstat). `make bench-reference` runs the same
// benchmarks against the C libzmq through pebbe/zmq4, as a point of
// comparison.
//
// The benchmarks:
//
//   - Throughput: PUSH to PULL, one sender and one receiver goroutine.
//     ns/op is the time per message; msg/s and MB/s (from SetBytes) the
//     rates.
//   - Latency: REQ to REP round trip. ns/op is the time of one round trip.
//   - PubSub: one PUB to four SUB, every subscriber receives every message.
//     ns/op is the time per published message.
//   - Connect: creating a pair of sockets, binding, connecting and
//     exchanging one message, then closing them.
//
// Each runs over inproc, ipc (abstract namespace) and tcp (loopback), with
// several message sizes. Memory allocations are reported (allocs/op and
// B/op count both sides of the exchange).
package bench

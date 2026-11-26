# gozeromq

This is a pure Go implementation of ZeroMQ and a drop-in replacement
for the popular [pebbe/zmq4](https://github.com/pebbe/zmq4) without CGO.

It is essentially a transpilation of the C++ libzmq library (as of v4.3.5)
with some adaptations to make it idiomatic Go (goroutines instead of OS-threads,
less allocations).
It is meant to mimic exactly the behaviour of libzmq whilst not requiring CGO
and keeping the same level of performance by reducing overhead.

## Status

All main platforms are supported (Windows, Linux, MacOS) as well 32 and 64bit variants.

All socket types are supported:

| Socket type | Supported |
|---|---|
| PAIR | yes |
| PUB | yes |
| SUB | yes |
| XPUB | yes |
| XSUB | yes |
| REQ | yes |
| REP | yes |
| DEALER | yes |
| ROUTER | yes |
| PUSH | yes |
| PULL | yes |
| STREAM | yes |
| CLIENT (draft) | yes |
| SERVER (draft) | yes |
| PEER (draft) | yes |
| CHANNEL (draft) | yes |
| SCATTER (draft) | yes |
| GATHER (draft) | yes |
| RADIO (draft) | yes |
| DISH (draft) | yes |
| DGRAM (draft) | yes |

A few transport types are not supported but rarely used :

| Transport | Supported |
|---|---|
| inproc | yes |
| tcp | yes |
| ipc | yes |
| udp | yes |
| ws | yes |
| wss | yes |
| tipc | no |
| vmci | no |
| pgm / epgm | no |
| norm | no |

| ZMTP version | Supported |
|---|---|
| 1.0 | yes |
| 2.0 | yes |
| 3.0 | yes |
| 3.1 | yes |

## Testing

Testing is done using some already available test suites :

- libzqm v4.3.5 C++ test suite (`tests/libzmq/`) with fuzzer tests (Go code built as lib)
- pebbe/zmq4 v1.4.0 tests (`tests/pebbe/`)

### Requirements :

- CMake
- C/C++ compiler
- libsodium (for test_security_curve)

Currently two tests do not pass : `test_fork` and `test_zmq_ppoll_signals`
as they are not compatible with a Go runtime.

| Platform | Tested |
|---|---|
| Linux amd64 | everything |
| Linux armv7 | under qemu: Go tests pass, 118 / 122 upstream tests |
| Windows amd64 | under Wine: Go tests pass except ipc, 90 / 91 upstream tests |
| Linux arm64 / 386, Windows arm64 / 386, macOS, BSDs | builds, not run |

## Quick start

```sh
go get github.com/samlee-dev/gozeromq/zmq4
```

```go
import zmq "github.com/samlee-dev/gozeromq/zmq4" // instead of "github.com/pebbe/zmq4"

rep, _ := zmq.NewSocket(zmq.REP)
defer rep.Close()
rep.Bind("tcp://127.0.0.1:5555")
msg, _ := rep.Recv(0)
rep.Send("re: "+msg, 0)
```

## Performance

Benchmarks (see `bench/`) have been run to compare the current implementation with

- pebbe/zmq (cgo)
- pure C libzmq library

Overall gozeromq is **23% faster** than pebbe/zmq and 14% slower than the pure C library.

To run benchmarks :

```sh
make bench              # gozeromq (~10 min)
make bench-pebbe        # pebbe/zmq4 on the system's C libzmq
make bench-c            # C on the system's C libzmq
make benchstat OLD=a.txt NEW=b.txt
```

Here are the results for an Intel i7-13800H (More than 1x is better)

| Benchmark | C libzmq | pebbe/zmq4 | **gozeromq** | vs C | vs pebbe |
|---|---:|---:|---:|---:|---:|
| Throughput inproc 16 B | 8.8 M msg/s | 3.2 M msg/s | 6.8 M msg/s | 0.8x | 2.1x |
| Throughput inproc 4 KB | 2.4 M msg/s | 760 k msg/s | 1.1 M msg/s | 0.45x | 1.4x |
| Throughput tcp 16 B | 6.6 M msg/s | 3.1 M msg/s | 4.9 M msg/s | 0.75x | 1.6x |
| Throughput tcp 4 KB | 286 k msg/s | 296 k msg/s | 221 k msg/s | 0.8x | 0.75x |
| Throughput tcp 1 MB | 5.2 k msg/s | 3.0 k msg/s | 4.5 k msg/s | 0.85x | 1.5x |
| Throughput ipc 4 KB | 722 k msg/s | 620 k msg/s | 408 k msg/s | 0.57x | 0.66x |
| Round trip inproc 16 B | 6.7 µs | 6.0 µs | 1.4 µs | 4.9x | 4.3x |
| Round trip tcp 16 B | 24 µs | 22 µs | 15 µs | 1.7x | 1.5x |
| Round trip tcp 64 KB | 49 µs | 79 µs | 78 µs | 0.63x | 1.0x |
| PubSub tcp 16 B, 4 subscribers | 2.8 M msg/s | 2.0 M msg/s | 2.1 M msg/s | 0.73x | 1.0x |
| PubSub tcp 4 KB, 4 subscribers | 73 k msg/s | 63 k msg/s | 60 k msg/s | 0.83x | 0.95x |
| Connect + close tcp | 143 µs | 165 µs | 205 µs | 0.7x | 0.8x |

# Pipelines fail when a command of the pipeline fails (bench | tee).
SHELL       := /bin/bash
.SHELLFLAGS := -o pipefail -c

BUILD ?= build
JOBS  ?= 4
# Regular expressions selecting the tests to run and to skip, e.g.
# make test TESTS=reqrep TESTS_EXCLUDE='test_fork|test_zmq_ppoll_signals'
TESTS ?=
TESTS_EXCLUDE ?=
CTEST_SELECT = $(if $(TESTS),-R '$(TESTS)') $(if $(TESTS_EXCLUDE),-E '$(TESTS_EXCLUDE)')
# Build tags. gozmq_portable selects on Linux the poller and the signaler
# the other systems use (select () and a socket pair instead of epoll and
# an eventfd), to test them there:
#   make test test-go GOTAGS=gozmq_portable BUILD=build/portable
GOTAGS ?=

# Same soname as libzmq 4.3.x, so that it is a drop-in replacement.
SONAME := libzmq.so.5
GOLIB  := $(BUILD)/lib/$(SONAME)

.PHONY: lib test test-go test-reference lib-windows test-windows test-go-windows lib-armv7 test-armv7 test-go-armv7 bench bench-pebbe bench-c benchstat clean

# The Go implementation as a libzmq shared library.
lib:
	go build -tags '$(GOTAGS)' -buildmode=c-shared -ldflags=-extldflags=-Wl,-soname,$(SONAME) -o $(GOLIB) ./capi

# Upstream libzmq test suite against the Go implementation.
test: lib
	cmake -S tests -B $(BUILD)/tests -DZMQ_LIBRARY=$(abspath $(GOLIB))
	cmake --build $(BUILD)/tests -j
	ctest --test-dir $(BUILD)/tests -j $(JOBS) $(CTEST_SELECT)

# Go tests: pebbe/zmq4's own tests on the public API (root and draft) and
# the Go ports of upstream unit tests. One package at a time: pebbe's root
# and draft tests use the same TCP ports.
test-go:
	go test -tags '$(GOTAGS)' -p 1 -count=1 ./...

# Windows, from Linux: the library is cross-compiled with MinGW-w64
# (x86_64-w64-mingw32-gcc), and the tests run under Wine. Wine has no
# AF_UNIX sockets, so ipc is left out (and fails in the Go tests).
WINBUILD := $(BUILD)/windows
WINLIB   := $(WINBUILD)/lib/libzmq.dll
WINE_ENV := WINEDEBUG=-all

lib-windows:
	CGO_ENABLED=1 GOOS=windows GOARCH=amd64 CC=x86_64-w64-mingw32-gcc go build -tags '$(GOTAGS)' -buildmode=c-shared -o $(WINLIB) ./capi

test-windows: lib-windows
	cmake -S tests -B $(WINBUILD)/tests -DCMAKE_TOOLCHAIN_FILE=$(abspath tests/mingw-w64.cmake) -DZMQ_LIBRARY=$(abspath $(WINLIB))
	cmake --build $(WINBUILD)/tests -j
	@# Start the Wine server first, kept alive between tests: its start-up
	@# would otherwise eat the time limit of the first tests.
	-$(WINE_ENV) wineserver -p 60 </dev/null >/dev/null 2>&1
	-$(WINE_ENV) wine cmd /c exit </dev/null >/dev/null 2>&1
	$(WINE_ENV) ctest --test-dir $(WINBUILD)/tests -j $(JOBS) $(CTEST_SELECT)

test-go-windows:
	$(WINE_ENV) GOOS=windows go test -exec wine -tags '$(GOTAGS)' -p 1 -count=1 ./...

# Linux armv7 (32-bit ARM, hard float), from an x86-64 Linux: the library
# is cross-compiled (arm-linux-gnueabihf-gcc, and g++ for the tests) and
# everything runs under qemu-arm (user mode: on the host's kernel).
ARMBUILD := $(BUILD)/armv7
ARMLIB   := $(ARMBUILD)/lib/$(SONAME)
ARM_ENV  := GOOS=linux GOARCH=arm GOARM=7

lib-armv7:
	CGO_ENABLED=1 $(ARM_ENV) CC=arm-linux-gnueabihf-gcc go build -tags '$(GOTAGS)' -buildmode=c-shared -ldflags=-extldflags=-Wl,-soname,$(SONAME) -o $(ARMLIB) ./capi

test-armv7: lib-armv7
	cmake -S tests -B $(ARMBUILD)/tests -DCMAKE_TOOLCHAIN_FILE=$(abspath tests/arm-linux-gnueabihf.cmake) -DZMQ_LIBRARY=$(abspath $(ARMLIB))
	cmake --build $(ARMBUILD)/tests -j
	ctest --test-dir $(ARMBUILD)/tests -j $(JOBS) $(CTEST_SELECT)

test-go-armv7:
	$(ARM_ENV) go test -exec qemu-arm -tags '$(GOTAGS)' -p 1 -count=1 ./...

# Same suite against a C++ libzmq, to check the harness itself:
#   make test-reference ZMQ_LIBRARY=/path/to/libzmq.so
# The library must be built with drafts, CURVE and WebSocket support
# (cmake -DENABLE_DRAFTS=ON -DENABLE_CURVE=ON -DWITH_LIBSODIUM=ON).
ZMQ_HAVE_TIPC ?= ON
test-reference:
	@test -n "$(ZMQ_LIBRARY)" || { echo "usage: make test-reference ZMQ_LIBRARY=/path/to/libzmq.so"; exit 2; }
	cmake -S tests -B $(BUILD)/tests-reference -DZMQ_LIBRARY=$(abspath $(ZMQ_LIBRARY)) -DZMQ_HAVE_TIPC=$(ZMQ_HAVE_TIPC)
	cmake --build $(BUILD)/tests-reference -j
	ctest --test-dir $(BUILD)/tests-reference -j $(JOBS) $(CTEST_SELECT)

# Benchmarks (bench/bench_test.go). The result file can be compared with
# another one with `make benchstat OLD=... NEW=...`.
#   make bench                              all, 10 runs each, ~10 minutes
#   make bench BENCH=Latency BENCH_COUNT=3  a subset
BENCH       ?= .
BENCH_COUNT ?= 10
BENCH_TIME  ?= 1s
BENCH_OUT   ?= bench/results/$(shell date +%Y-%m-%d)-$(shell git rev-parse --short HEAD).txt
BENCHSTAT   := GOTOOLCHAIN=local go run golang.org/x/perf/cmd/benchstat@v0.0.0-20250813145418-2f7363a06fe1

bench:
	@mkdir -p $(dir $(BENCH_OUT))
	go test ./bench -run '^$$' -bench '$(BENCH)' -benchtime $(BENCH_TIME) -count $(BENCH_COUNT) | tee $(BENCH_OUT)

# The same benchmarks against the C libzmq installed on the system, through
# pebbe/zmq4 (cgo). Same code: only the import path is changed.
# A benchmark that fails there is reported in the output and the others
# still run.
LIBZMQ_VERSION := $(shell pkg-config --modversion libzmq 2>/dev/null)
BENCH_PEBBE_OUT ?= bench/results/pebbe-libzmq-$(LIBZMQ_VERSION).txt

bench-pebbe:
	@mkdir -p $(dir $(BENCH_PEBBE_OUT))
	rm -rf $(BUILD)/bench-pebbe
	mkdir -p $(BUILD)/bench-pebbe
	cp bench/doc.go $(BUILD)/bench-pebbe/
	sed 's#zmq "github.com/samlee-dev/gozeromq/zmq4"#zmq "github.com/pebbe/zmq4"#' bench/bench_test.go > $(BUILD)/bench-pebbe/bench_test.go
	printf 'module github.com/samlee-dev/gozeromq/bench\n\ngo 1.25\n\nrequire github.com/pebbe/zmq4 v1.4.0\n' > $(BUILD)/bench-pebbe/go.mod
	cd $(BUILD)/bench-pebbe && { GOFLAGS=-mod=mod go test . -run '^$$' -bench '$(BENCH)' -benchtime $(BENCH_TIME) -count $(BENCH_COUNT) || true; } | tee $(abspath $(BENCH_PEBBE_OUT))

# The same benchmarks written in C (bench/c/bench.c) against the C libzmq
# installed on the system: no Go, no cgo. Same output format, so benchstat
# compares the three.
BENCH_C_OUT ?= bench/results/c-libzmq-$(LIBZMQ_VERSION).txt

bench-c:
	@mkdir -p $(dir $(BENCH_C_OUT)) $(BUILD)
	$(CC) -O2 -Wall -Wextra -o $(BUILD)/bench-c bench/c/bench.c $$(pkg-config --cflags --libs libzmq) -lpthread
	$(BUILD)/bench-c -bench '$(BENCH)' -benchtime $(BENCH_TIME) -count $(BENCH_COUNT) | tee $(BENCH_C_OUT)

benchstat:
	@test -n "$(OLD)" -a -n "$(NEW)" || { echo "usage: make benchstat OLD=old.txt NEW=new.txt"; exit 2; }
	$(BENCHSTAT) $(OLD) $(NEW)

clean:
	rm -rf $(BUILD)

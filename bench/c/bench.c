/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

/*
 * The benchmarks of bench/bench_test.go in C, against libzmq directly, as
 * a baseline. Same sockets, sizes and timed sections; output in Go's
 * benchmark format for benchstat. Built and run by `make bench-c`.
 *
 * Usage: bench [-bench regexp] [-count n] [-benchtime 1s|500ms]
 */

#include <errno.h>
#include <pthread.h>
#include <regex.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/utsname.h>
#include <time.h>
#include <unistd.h>

#include <zmq.h>

static const char *transports[] = {"inproc", "ipc", "tcp"};
#define NTRANSPORTS 3

static double benchtime = 1.0; /* seconds, as go test -benchtime */
static int ncpu;
static long endpoint_seq;

static void die (const char *what)
{
    fprintf (stderr, "%s: %s\n", what, zmq_strerror (zmq_errno ()));
    exit (1);
}

static void check (int rc, const char *what)
{
    if (rc == -1)
        die (what);
}

static double now (void)
{
    struct timespec ts;
    clock_gettime (CLOCK_MONOTONIC, &ts);
    return (double) ts.tv_sec + (double) ts.tv_nsec / 1e9;
}

/* A fresh endpoint to bind on; tcp binds to an ephemeral port. */
static void endpoint (const char *transport, char *buf, size_t len)
{
    long n = __atomic_add_fetch (&endpoint_seq, 1, __ATOMIC_SEQ_CST);
    if (strcmp (transport, "inproc") == 0)
        snprintf (buf, len, "inproc://bench-%ld", n);
    else if (strcmp (transport, "ipc") == 0)
        snprintf (buf, len, "ipc://@czmq-bench-%d-%ld", (int) getpid (), n);
    else
        snprintf (buf, len, "tcp://127.0.0.1:*");
}

static const char *size_name (int size, char *buf, size_t len)
{
    if (size >= 1 << 20 && size % (1 << 20) == 0)
        snprintf (buf, len, "%dM", size >> 20);
    else if (size >= 1 << 10 && size % (1 << 10) == 0)
        snprintf (buf, len, "%dK", size >> 10);
    else
        snprintf (buf, len, "%d", size);
    return buf;
}

static void *new_socket (void *ctx, int type, int hwm)
{
    void *s = zmq_socket (ctx, type);
    if (!s)
        die ("zmq_socket");
    int zero = 0;
    check (zmq_setsockopt (s, ZMQ_LINGER, &zero, sizeof zero), "linger");
    if (hwm >= 0) {
        check (zmq_setsockopt (s, ZMQ_SNDHWM, &hwm, sizeof hwm), "sndhwm");
        check (zmq_setsockopt (s, ZMQ_RCVHWM, &hwm, sizeof hwm), "rcvhwm");
    }
    return s;
}

static void bind_any (void *s, const char *transport, char *addr, size_t len)
{
    char ep[128];
    endpoint (transport, ep, sizeof ep);
    check (zmq_bind (s, ep), "zmq_bind");
    check (zmq_getsockopt (s, ZMQ_LAST_ENDPOINT, addr, &len), "last_endpoint");
}

static void recv_msg (void *s)
{
    zmq_msg_t msg;
    zmq_msg_init (&msg);
    check (zmq_msg_recv (&msg, s, 0), "zmq_msg_recv");
    zmq_msg_close (&msg);
}

/* One run of a benchmark with n iterations; returns the timed seconds. */
typedef double (*bench_fn) (const char *transport, int size, long n);

/* ---- Throughput: PUSH to PULL, receiver in another thread ---- */

struct recv_arg
{
    void *s;
    long n;
};

static void *receiver (void *p)
{
    struct recv_arg *a = p;
    for (long i = 0; i < a->n; i++)
        recv_msg (a->s);
    return NULL;
}

static double bench_throughput (const char *transport, int size, long n)
{
    void *ctx = zmq_ctx_new ();
    void *pull = new_socket (ctx, ZMQ_PULL, -1);
    void *push = new_socket (ctx, ZMQ_PUSH, -1);
    char addr[256];
    bind_any (pull, transport, addr, sizeof addr);
    check (zmq_connect (push, addr), "zmq_connect");
    char *buf = calloc (1, size);

    check (zmq_send (push, buf, size, 0), "zmq_send");
    recv_msg (pull);

    struct recv_arg a = {pull, n};
    pthread_t t;
    double start = now ();
    pthread_create (&t, NULL, receiver, &a);
    for (long i = 0; i < n; i++)
        check (zmq_send (push, buf, size, 0), "zmq_send");
    pthread_join (t, NULL);
    double elapsed = now () - start;

    free (buf);
    zmq_close (push);
    zmq_close (pull);
    zmq_ctx_term (ctx);
    return elapsed;
}

/* ---- Latency: REQ to an echoing REP in another thread ---- */

static void *echo (void *p)
{
    struct recv_arg *a = p;
    for (long i = 0; i < a->n; i++) {
        zmq_msg_t msg;
        zmq_msg_init (&msg);
        check (zmq_msg_recv (&msg, a->s, 0), "zmq_msg_recv");
        check (zmq_msg_send (&msg, a->s, 0), "zmq_msg_send");
    }
    return NULL;
}

static double bench_latency (const char *transport, int size, long n)
{
    void *ctx = zmq_ctx_new ();
    void *rep = new_socket (ctx, ZMQ_REP, -1);
    void *req = new_socket (ctx, ZMQ_REQ, -1);
    char addr[256];
    bind_any (rep, transport, addr, sizeof addr);
    check (zmq_connect (req, addr), "zmq_connect");
    char *buf = calloc (1, size);
    pthread_t t;

    struct recv_arg warm = {rep, 1};
    pthread_create (&t, NULL, echo, &warm);
    check (zmq_send (req, buf, size, 0), "zmq_send");
    recv_msg (req);
    pthread_join (t, NULL);

    struct recv_arg a = {rep, n};
    pthread_create (&t, NULL, echo, &a);
    double start = now ();
    for (long i = 0; i < n; i++) {
        check (zmq_send (req, buf, size, 0), "zmq_send");
        recv_msg (req);
    }
    double elapsed = now () - start;
    pthread_join (t, NULL);

    free (buf);
    zmq_close (req);
    zmq_close (rep);
    zmq_ctx_term (ctx);
    return elapsed;
}

/* ---- PubSub: one PUB to four SUB, every SUB gets every message ---- */

#define SUBSCRIBERS 4

static double bench_pubsub (const char *transport, int size, long n)
{
    void *ctx = zmq_ctx_new ();
    void *pub = new_socket (ctx, ZMQ_PUB, 0);
    void *subs[SUBSCRIBERS];
    char addr[256];
    bind_any (pub, transport, addr, sizeof addr);
    for (int i = 0; i < SUBSCRIBERS; i++) {
        subs[i] = new_socket (ctx, ZMQ_SUB, 0);
        check (zmq_connect (subs[i], addr), "zmq_connect");
        check (zmq_setsockopt (subs[i], ZMQ_SUBSCRIBE, "", 0), "subscribe");
    }
    char *buf = calloc (1, size);

    /* Publish until every subscriber has received something, then drain. */
    int timeout = 10;
    for (int i = 0; i < SUBSCRIBERS; i++)
        check (zmq_setsockopt (subs[i], ZMQ_RCVTIMEO, &timeout, sizeof timeout),
               "rcvtimeo");
    int waiting[SUBSCRIBERS], left = SUBSCRIBERS;
    for (int i = 0; i < SUBSCRIBERS; i++)
        waiting[i] = 1;
    double deadline = now () + 10;
    while (left > 0) {
        if (now () > deadline) {
            fprintf (stderr, "subscriptions did not arrive\n");
            exit (1);
        }
        check (zmq_send (pub, buf, size, 0), "zmq_send");
        for (int i = 0; i < SUBSCRIBERS; i++) {
            if (!waiting[i])
                continue;
            zmq_msg_t msg;
            zmq_msg_init (&msg);
            if (zmq_msg_recv (&msg, subs[i], 0) >= 0) {
                waiting[i] = 0;
                left--;
            }
            zmq_msg_close (&msg);
        }
    }
    timeout = -1;
    for (int i = 0; i < SUBSCRIBERS; i++) {
        for (;;) {
            zmq_msg_t msg;
            zmq_msg_init (&msg);
            int rc = zmq_msg_recv (&msg, subs[i], 0);
            zmq_msg_close (&msg);
            if (rc < 0)
                break;
        }
        check (zmq_setsockopt (subs[i], ZMQ_RCVTIMEO, &timeout, sizeof timeout),
               "rcvtimeo");
    }

    struct recv_arg a[SUBSCRIBERS];
    pthread_t t[SUBSCRIBERS];
    double start = now ();
    for (int i = 0; i < SUBSCRIBERS; i++) {
        a[i] = (struct recv_arg){subs[i], n};
        pthread_create (&t[i], NULL, receiver, &a[i]);
    }
    for (long i = 0; i < n; i++)
        check (zmq_send (pub, buf, size, 0), "zmq_send");
    for (int i = 0; i < SUBSCRIBERS; i++)
        pthread_join (t[i], NULL);
    double elapsed = now () - start;

    free (buf);
    for (int i = 0; i < SUBSCRIBERS; i++)
        zmq_close (subs[i]);
    zmq_close (pub);
    zmq_ctx_term (ctx);
    return elapsed;
}

/* ---- Connect: new socket pair, bind, connect, one message, close ---- */

/* Waits while the context is at its socket limit because closed sockets
   have not been reaped yet (EMFILE), as the Go benchmark does. */
static void *new_socket_waiting (void *ctx, int type)
{
    double deadline = now () + 10;
    for (;;) {
        void *s = zmq_socket (ctx, type);
        if (s)
            return s;
        if (zmq_errno () != EMFILE || now () > deadline)
            die ("zmq_socket");
        usleep (100);
    }
}

static double bench_connect (const char *transport, int size, long n)
{
    (void) size;
    void *ctx = zmq_ctx_new ();
    double start = now ();
    for (long i = 0; i < n; i++) {
        void *pull = new_socket_waiting (ctx, ZMQ_PULL);
        void *push = new_socket_waiting (ctx, ZMQ_PUSH);
        int zero = 0;
        check (zmq_setsockopt (pull, ZMQ_LINGER, &zero, sizeof zero), "linger");
        check (zmq_setsockopt (push, ZMQ_LINGER, &zero, sizeof zero), "linger");
        char addr[256];
        bind_any (pull, transport, addr, sizeof addr);
        check (zmq_connect (push, addr), "zmq_connect");
        check (zmq_send (push, "x", 1, 0), "zmq_send");
        recv_msg (pull);
        check (zmq_close (push), "zmq_close");
        check (zmq_close (pull), "zmq_close");
    }
    double elapsed = now () - start;
    zmq_ctx_term (ctx);
    return elapsed;
}

/* ---- Driver: Go's way of choosing the iteration count ---- */

static void run (const char *name, bench_fn fn, const char *transport,
                 int size, int report_bytes, int report_rate)
{
    /* As testing.B: grow n by the prediction plus 20% (at most 100x)
       until a run takes benchtime. */
    long n = 1;
    double elapsed = fn (transport, size, n);
    while (elapsed < benchtime && n < 1000000000) {
        long prev = n;
        double per = elapsed / (double) n;
        long next = per > 0 ? (long) (benchtime / per * 1.2) : prev * 100;
        if (next > prev * 100)
            next = prev * 100;
        if (next < prev + 1)
            next = prev + 1;
        n = next;
        elapsed = fn (transport, size, n);
    }
    printf ("Benchmark%s-%d \t%10ld\t%12.1f ns/op", name, ncpu, n,
            elapsed * 1e9 / (double) n);
    if (report_bytes)
        printf ("\t%8.2f MB/s", (double) size * (double) n / elapsed / 1e6);
    if (report_rate)
        printf ("\t%10.0f msg/s", (double) n / elapsed);
    printf ("\n");
    fflush (stdout);
}

int main (int argc, char **argv)
{
    const char *pattern = ".";
    int count = 1;
    for (int i = 1; i + 1 < argc; i += 2) {
        if (strcmp (argv[i], "-bench") == 0)
            pattern = argv[i + 1];
        else if (strcmp (argv[i], "-count") == 0)
            count = atoi (argv[i + 1]);
        else if (strcmp (argv[i], "-benchtime") == 0) {
            /* Seconds, or a Go-style duration: 1s, 500ms. */
            char *end;
            benchtime = strtod (argv[i + 1], &end);
            if (strcmp (end, "ms") == 0)
                benchtime /= 1000;
        }
        else {
            fprintf (stderr,
                     "usage: %s [-bench regexp] [-count n] [-benchtime s]\n",
                     argv[0]);
            return 2;
        }
    }
    regex_t re;
    if (regcomp (&re, pattern, REG_EXTENDED | REG_NOSUB) != 0) {
        fprintf (stderr, "invalid -bench pattern\n");
        return 2;
    }
    ncpu = (int) sysconf (_SC_NPROCESSORS_ONLN);

    struct utsname u;
    uname (&u);
    printf ("goos: linux\ngoarch: %s\npkg: github.com/samlee-dev/gozeromq/bench\n",
            strcmp (u.machine, "x86_64") == 0 ? "amd64" : u.machine);
    FILE *f = fopen ("/proc/cpuinfo", "r");
    char line[512];
    while (f && fgets (line, sizeof line, f)) {
        if (strncmp (line, "model name", 10) == 0) {
            char *v = strchr (line, ':');
            if (v)
                printf ("cpu: %s", v + 2);
            break;
        }
    }
    if (f)
        fclose (f);
    int major, minor, patch;
    zmq_version (&major, &minor, &patch);
    fprintf (stderr, "libzmq %d.%d.%d\n", major, minor, patch);

    static const int thr_sizes[] = {16, 256, 4 << 10, 64 << 10, 1 << 20};
    static const int lat_sizes[] = {16, 4 << 10, 64 << 10};
    static const int ps_sizes[] = {16, 256, 4 << 10};
    char name[256], sz[16];

#define MATCH() (regexec (&re, name, 0, NULL, 0) == 0)
    for (int t = 0; t < NTRANSPORTS; t++)
        for (int s = 0; s < 5; s++) {
            snprintf (name, sizeof name, "Throughput/transport=%s/size=%s",
                      transports[t], size_name (thr_sizes[s], sz, sizeof sz));
            for (int c = 0; MATCH () && c < count; c++)
                run (name, bench_throughput, transports[t], thr_sizes[s], 1, 1);
        }
    for (int t = 0; t < NTRANSPORTS; t++)
        for (int s = 0; s < 3; s++) {
            snprintf (name, sizeof name, "Latency/transport=%s/size=%s",
                      transports[t], size_name (lat_sizes[s], sz, sizeof sz));
            for (int c = 0; MATCH () && c < count; c++)
                run (name, bench_latency, transports[t], lat_sizes[s], 0, 0);
        }
    for (int t = 0; t < NTRANSPORTS; t++)
        for (int s = 0; s < 3; s++) {
            snprintf (name, sizeof name,
                      "PubSub/transport=%s/size=%s/subs=%d", transports[t],
                      size_name (ps_sizes[s], sz, sizeof sz), SUBSCRIBERS);
            for (int c = 0; MATCH () && c < count; c++)
                run (name, bench_pubsub, transports[t], ps_sizes[s], 1, 1);
        }
    for (int t = 0; t < NTRANSPORTS; t++) {
        snprintf (name, sizeof name, "Connect/transport=%s", transports[t]);
        for (int c = 0; MATCH () && c < count; c++)
            run (name, bench_connect, transports[t], 0, 0, 0);
    }
    printf ("PASS\n");
    regfree (&re);
    return 0;
}

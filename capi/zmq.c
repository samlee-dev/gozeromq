//  C ABI of the Go implementation: every function declared in zmq.h.
//
//  The definitions live in C rather than in exported Go functions so that
//  each one is checked against the upstream prototype in zmq.h, and so that
//  errno is set on the caller's thread right before returning: a function
//  gozmq_<name> exported by the Go files returns the errno value through its
//  last argument, alongside the result, and the C function stores it in
//  errno when the call failed.
//
//  The contexts, sockets, pollers and other objects the API gives as a
//  void * are handles (see handles.go): they go to and from Go as uintptr_t.
//
//  A function that is not ported yet reports ENOTSUP. To port one, replace
//  its NOT_IMPLEMENTED body with a call to an exported Go function.

#include <errno.h>
#include <signal.h>
#include <stddef.h>
#include <stdint.h>

#include "zmq.h"
#include "shim.h"
#include "_cgo_export.h"

#define NOT_IMPLEMENTED(failure_)                                              \
    do {                                                                       \
        errno = gozmq_not_implemented ((char *) __func__);                     \
        return failure_;                                                       \
    } while (0)

#define NOT_IMPLEMENTED_VOID()                                                 \
    do {                                                                       \
        errno = gozmq_not_implemented ((char *) __func__);                     \
        return;                                                                \
    } while (0)

//  Helpers called from Go (see shim.h).

void gozmq_call_free_fn (uintptr_t ffn_, uintptr_t data_, uintptr_t hint_)
{
    ((zmq_free_fn *) ffn_) ((void *) data_, (void *) hint_);
}

void gozmq_call_thread_fn (uintptr_t func_, uintptr_t arg_)
{
    ((zmq_thread_fn *) func_) ((void *) arg_);
}

void gozmq_call_timer_fn (uintptr_t handler_, int timer_id_, uintptr_t arg_)
{
    ((zmq_timer_fn *) handler_) (timer_id_, (void *) arg_);
}

//  The API.

int zmq_errno (void)
{
    return errno;
}

const char *zmq_strerror (int errnum_)
{
    return gozmq_strerror (errnum_);
}

void zmq_version (int *major_, int *minor_, int *patch_)
{
    gozmq_version (major_, minor_, patch_);
}

void *zmq_ctx_new (void)
{
    int err = 0;
    void *const ctx = (void *) gozmq_ctx_new (&err);
    if (!ctx)
        errno = err;
    return ctx;
}

int zmq_ctx_term (void *context_)
{
    int err = 0;
    const int rc = gozmq_ctx_term ((uintptr_t) context_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_ctx_shutdown (void *context_)
{
    int err = 0;
    const int rc = gozmq_ctx_shutdown ((uintptr_t) context_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_ctx_set (void *context_, int option_, int optval_)
{
    int err = 0;
    const int rc = gozmq_ctx_set ((uintptr_t) context_, option_, optval_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_ctx_get (void *context_, int option_)
{
    int err = 0;
    const int rc = gozmq_ctx_get ((uintptr_t) context_, option_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

void *zmq_init (int io_threads_)
{
    int err = 0;
    void *const ctx = (void *) gozmq_init (io_threads_, &err);
    if (!ctx)
        errno = err;
    return ctx;
}

int zmq_term (void *context_)
{
    int err = 0;
    const int rc = gozmq_term ((uintptr_t) context_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_ctx_destroy (void *context_)
{
    int err = 0;
    const int rc = gozmq_ctx_destroy ((uintptr_t) context_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_msg_init (zmq_msg_t *msg_)
{
    return gozmq_msg_init (msg_);
}

int zmq_msg_init_size (zmq_msg_t *msg_, size_t size_)
{
    int err = 0;
    const int rc = gozmq_msg_init_size (msg_, size_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_msg_init_data (
  zmq_msg_t *msg_, void *data_, size_t size_, zmq_free_fn *ffn_, void *hint_)
{
    int err = 0;
    const int rc = gozmq_msg_init_data (msg_, data_, size_, (uintptr_t) ffn_,
                                        (uintptr_t) hint_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_msg_send (zmq_msg_t *msg_, void *s_, int flags_)
{
    int err = 0;
    const int rc = gozmq_msg_send (msg_, (uintptr_t) s_, flags_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_msg_recv (zmq_msg_t *msg_, void *s_, int flags_)
{
    int err = 0;
    const int rc = gozmq_msg_recv (msg_, (uintptr_t) s_, flags_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_msg_close (zmq_msg_t *msg_)
{
    int err = 0;
    const int rc = gozmq_msg_close (msg_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_msg_move (zmq_msg_t *dest_, zmq_msg_t *src_)
{
    int err = 0;
    const int rc = gozmq_msg_move (dest_, src_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_msg_copy (zmq_msg_t *dest_, zmq_msg_t *src_)
{
    int err = 0;
    const int rc = gozmq_msg_copy (dest_, src_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

void *zmq_msg_data (zmq_msg_t *msg_)
{
    return (void *) gozmq_msg_data (msg_);
}

size_t zmq_msg_size (const zmq_msg_t *msg_)
{
    return gozmq_msg_size ((zmq_msg_t *) msg_);
}

int zmq_msg_more (const zmq_msg_t *msg_)
{
    return gozmq_msg_more ((zmq_msg_t *) msg_);
}

int zmq_msg_get (const zmq_msg_t *msg_, int property_)
{
    int err = 0;
    const int rc = gozmq_msg_get ((zmq_msg_t *) msg_, property_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_msg_set (zmq_msg_t *msg_, int property_, int optval_)
{
    int err = 0;
    const int rc = gozmq_msg_set (msg_, property_, optval_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

const char *zmq_msg_gets (const zmq_msg_t *msg_, const char *property_)
{
    int err = 0;
    const char *const value =
      gozmq_msg_gets ((zmq_msg_t *) msg_, (char *) property_, &err);
    if (!value)
        errno = err;
    return value;
}

void *zmq_socket (void *context_, int type_)
{
    int err = 0;
    void *const s = (void *) gozmq_socket ((uintptr_t) context_, type_, &err);
    if (!s)
        errno = err;
    return s;
}

int zmq_close (void *s_)
{
    int err = 0;
    const int rc = gozmq_close ((uintptr_t) s_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_setsockopt (void *s_,
                    int option_,
                    const void *optval_,
                    size_t optvallen_)
{
    int err = 0;
    const int rc = gozmq_setsockopt ((uintptr_t) s_, option_, (void *) optval_,
                                     optvallen_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_getsockopt (void *s_, int option_, void *optval_, size_t *optvallen_)
{
    int err = 0;
    const int rc =
      gozmq_getsockopt ((uintptr_t) s_, option_, optval_, optvallen_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_bind (void *s_, const char *addr_)
{
    int err = 0;
    const int rc = gozmq_bind ((uintptr_t) s_, (char *) addr_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_connect (void *s_, const char *addr_)
{
    int err = 0;
    const int rc = gozmq_connect ((uintptr_t) s_, (char *) addr_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_unbind (void *s_, const char *addr_)
{
    int err = 0;
    const int rc = gozmq_unbind ((uintptr_t) s_, (char *) addr_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_disconnect (void *s_, const char *addr_)
{
    int err = 0;
    const int rc = gozmq_disconnect ((uintptr_t) s_, (char *) addr_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_send (void *s_, const void *buf_, size_t len_, int flags_)
{
    int err = 0;
    const int rc =
      gozmq_send ((uintptr_t) s_, (void *) buf_, len_, flags_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_send_const (void *s_, const void *buf_, size_t len_, int flags_)
{
    int err = 0;
    const int rc =
      gozmq_send_const ((uintptr_t) s_, (void *) buf_, len_, flags_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_recv (void *s_, void *buf_, size_t len_, int flags_)
{
    int err = 0;
    const int rc = gozmq_recv ((uintptr_t) s_, buf_, len_, flags_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_socket_monitor (void *s_, const char *addr_, int events_)
{
    int err = 0;
    const int rc =
      gozmq_socket_monitor ((uintptr_t) s_, (char *) addr_, events_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_poll (zmq_pollitem_t *items_, int nitems_, long timeout_)
{
    int err = 0;
    const int rc = gozmq_poll (items_, nitems_, timeout_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_proxy (void *frontend_, void *backend_, void *capture_)
{
    int err = 0;
    const int rc = gozmq_proxy ((uintptr_t) frontend_, (uintptr_t) backend_,
                                (uintptr_t) capture_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_proxy_steerable (void *frontend_,
                         void *backend_,
                         void *capture_,
                         void *control_)
{
    int err = 0;
    const int rc =
      gozmq_proxy_steerable ((uintptr_t) frontend_, (uintptr_t) backend_,
                             (uintptr_t) capture_, (uintptr_t) control_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_has (const char *capability_)
{
    return gozmq_has ((char *) capability_);
}

int zmq_device (int type_, void *frontend_, void *backend_)
{
    int err = 0;
    const int rc = gozmq_device (type_, (uintptr_t) frontend_,
                                 (uintptr_t) backend_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_sendmsg (void *s_, zmq_msg_t *msg_, int flags_)
{
    int err = 0;
    const int rc = gozmq_sendmsg ((uintptr_t) s_, msg_, flags_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_recvmsg (void *s_, zmq_msg_t *msg_, int flags_)
{
    int err = 0;
    const int rc = gozmq_recvmsg ((uintptr_t) s_, msg_, flags_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_sendiov (void *s_, struct iovec *iov_, size_t count_, int flags_)
{
    int err = 0;
    const int rc = gozmq_sendiov ((uintptr_t) s_, iov_, count_, flags_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_recviov (void *s_, struct iovec *iov_, size_t *count_, int flags_)
{
    int err = 0;
    const int rc = gozmq_recviov ((uintptr_t) s_, iov_, count_, flags_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

char *zmq_z85_encode (char *dest_, const uint8_t *data_, size_t size_)
{
    int err = 0;
    char *const dest = gozmq_z85_encode (dest_, (uint8_t *) data_, size_, &err);
    if (!dest)
        errno = err;
    return dest;
}

uint8_t *zmq_z85_decode (uint8_t *dest_, const char *string_)
{
    int err = 0;
    uint8_t *const dest = gozmq_z85_decode (dest_, (char *) string_, &err);
    if (!dest)
        errno = err;
    return dest;
}

int zmq_curve_keypair (char *z85_public_key_, char *z85_secret_key_)
{
    int err = 0;
    const int rc = gozmq_curve_keypair (z85_public_key_, z85_secret_key_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_curve_public (char *z85_public_key_, const char *z85_secret_key_)
{
    int err = 0;
    const int rc =
      gozmq_curve_public (z85_public_key_, (char *) z85_secret_key_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

void *zmq_atomic_counter_new (void)
{
    return (void *) gozmq_atomic_counter_new ();
}

void zmq_atomic_counter_set (void *counter_, int value_)
{
    gozmq_atomic_counter_set ((uintptr_t) counter_, value_);
}

int zmq_atomic_counter_inc (void *counter_)
{
    return gozmq_atomic_counter_inc ((uintptr_t) counter_);
}

int zmq_atomic_counter_dec (void *counter_)
{
    return gozmq_atomic_counter_dec ((uintptr_t) counter_);
}

int zmq_atomic_counter_value (void *counter_)
{
    return gozmq_atomic_counter_value ((uintptr_t) counter_);
}

void zmq_atomic_counter_destroy (void **counter_p_)
{
    gozmq_atomic_counter_destroy ((uintptr_t) *counter_p_);
    *counter_p_ = NULL;
}

void *zmq_timers_new (void)
{
    int err = 0;
    void *const timers = (void *) gozmq_timers_new (&err);
    if (!timers)
        errno = err;
    return timers;
}

int zmq_timers_destroy (void **timers_p)
{
    //  As upstream, timers_p itself is not checked.
    int err = 0;
    const int rc = gozmq_timers_destroy ((uintptr_t) *timers_p, &err);
    if (rc == -1)
        errno = err;
    else
        *timers_p = NULL;
    return rc;
}

int zmq_timers_add (void *timers,
                    size_t interval,
                    zmq_timer_fn handler,
                    void *arg)
{
    int err = 0;
    const int rc = gozmq_timers_add ((uintptr_t) timers, interval,
                                     (uintptr_t) handler, (uintptr_t) arg, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_timers_cancel (void *timers, int timer_id)
{
    int err = 0;
    const int rc = gozmq_timers_cancel ((uintptr_t) timers, timer_id, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_timers_set_interval (void *timers, int timer_id, size_t interval)
{
    int err = 0;
    const int rc =
      gozmq_timers_set_interval ((uintptr_t) timers, timer_id, interval, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_timers_reset (void *timers, int timer_id)
{
    int err = 0;
    const int rc = gozmq_timers_reset ((uintptr_t) timers, timer_id, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

long zmq_timers_timeout (void *timers)
{
    //  -1 is also the result when there is no timer: this is not an error,
    //  and as upstream errno is then left as it is.
    int err = 0;
    const long timeout = gozmq_timers_timeout ((uintptr_t) timers, &err);
    if (timeout == -1 && err != 0)
        errno = err;
    return timeout;
}

int zmq_timers_execute (void *timers)
{
    int err = 0;
    const int rc = gozmq_timers_execute ((uintptr_t) timers, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

void *zmq_stopwatch_start (void)
{
    return (void *) gozmq_stopwatch_start ();
}

unsigned long zmq_stopwatch_intermediate (void *watch_)
{
    return gozmq_stopwatch_intermediate ((uintptr_t) watch_);
}

unsigned long zmq_stopwatch_stop (void *watch_)
{
    return gozmq_stopwatch_stop ((uintptr_t) watch_);
}

void zmq_sleep (int seconds_)
{
    gozmq_sleep (seconds_);
}

void *zmq_threadstart (zmq_thread_fn *func_, void *arg_)
{
    return (void *) gozmq_threadstart ((uintptr_t) func_, (uintptr_t) arg_);
}

void zmq_threadclose (void *thread_)
{
    gozmq_threadclose ((uintptr_t) thread_);
}

int zmq_ctx_set_ext (void *context_,
                     int option_,
                     const void *optval_,
                     size_t optvallen_)
{
    int err = 0;
    const int rc = gozmq_ctx_set_ext ((uintptr_t) context_, option_,
                                      (void *) optval_, optvallen_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_ctx_get_ext (void *context_,
                     int option_,
                     void *optval_,
                     size_t *optvallen_)
{
    int err = 0;
    const int rc = gozmq_ctx_get_ext ((uintptr_t) context_, option_, optval_,
                                      optvallen_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_join (void *s, const char *group)
{
    int err = 0;
    const int rc = gozmq_join ((uintptr_t) s, (char *) group, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_leave (void *s, const char *group)
{
    int err = 0;
    const int rc = gozmq_leave ((uintptr_t) s, (char *) group, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

uint32_t zmq_connect_peer (void *s_, const char *addr_)
{
    int err = 0;
    const uint32_t routing_id =
      gozmq_connect_peer ((uintptr_t) s_, (char *) addr_, &err);
    if (routing_id == 0)
        errno = err;
    return routing_id;
}

int zmq_msg_set_routing_id (zmq_msg_t *msg, uint32_t routing_id)
{
    int err = 0;
    const int rc = gozmq_msg_set_routing_id (msg, routing_id, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

uint32_t zmq_msg_routing_id (zmq_msg_t *msg)
{
    return gozmq_msg_routing_id (msg);
}

int zmq_msg_set_group (zmq_msg_t *msg, const char *group)
{
    int err = 0;
    const int rc = gozmq_msg_set_group (msg, (char *) group, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

const char *zmq_msg_group (zmq_msg_t *msg)
{
    return gozmq_msg_group (msg);
}

int zmq_msg_init_buffer (zmq_msg_t *msg_, const void *buf_, size_t size_)
{
    int err = 0;
    const int rc = gozmq_msg_init_buffer (msg_, (void *) buf_, size_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

void *zmq_poller_new (void)
{
    int err = 0;
    void *const poller = (void *) gozmq_poller_new (&err);
    if (!poller)
        errno = err;
    return poller;
}

int zmq_poller_destroy (void **poller_p)
{
    int err = 0;
    const int rc =
      gozmq_poller_destroy ((uintptr_t) (poller_p ? *poller_p : NULL), &err);
    if (rc == -1)
        errno = err;
    else
        *poller_p = NULL;
    return rc;
}

int zmq_poller_size (void *poller)
{
    int err = 0;
    const int rc = gozmq_poller_size ((uintptr_t) poller, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_poller_add (void *poller, void *socket, void *user_data, short events)
{
    int err = 0;
    const int rc = gozmq_poller_add ((uintptr_t) poller, (uintptr_t) socket,
                                     (uintptr_t) user_data, events, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_poller_modify (void *poller, void *socket, short events)
{
    int err = 0;
    const int rc = gozmq_poller_modify ((uintptr_t) poller, (uintptr_t) socket,
                                        events, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_poller_remove (void *poller, void *socket)
{
    int err = 0;
    const int rc =
      gozmq_poller_remove ((uintptr_t) poller, (uintptr_t) socket, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_poller_wait (void *poller, zmq_poller_event_t *event, long timeout)
{
    int err = 0;
    const int rc = gozmq_poller_wait ((uintptr_t) poller, event, timeout, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_poller_wait_all (void *poller,
                         zmq_poller_event_t *events,
                         int n_events,
                         long timeout)
{
    int err = 0;
    const int rc =
      gozmq_poller_wait_all ((uintptr_t) poller, events, n_events, timeout, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_poller_fd (void *poller, zmq_fd_t *fd)
{
    int err = 0;
    const int rc = gozmq_poller_fd ((uintptr_t) poller, fd, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_poller_add_fd (void *poller,
                       zmq_fd_t fd,
                       void *user_data,
                       short events)
{
    int err = 0;
    const int rc = gozmq_poller_add_fd ((uintptr_t) poller, fd,
                                        (uintptr_t) user_data, events, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_poller_modify_fd (void *poller, zmq_fd_t fd, short events)
{
    int err = 0;
    const int rc =
      gozmq_poller_modify_fd ((uintptr_t) poller, fd, events, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_poller_remove_fd (void *poller, zmq_fd_t fd)
{
    int err = 0;
    const int rc = gozmq_poller_remove_fd ((uintptr_t) poller, fd, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_socket_get_peer_state (void *socket,
                               const void *routing_id,
                               size_t routing_id_size)
{
    int err = 0;
    const int rc = gozmq_socket_get_peer_state (
      (uintptr_t) socket, (void *) routing_id, routing_id_size, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_socket_monitor_versioned (
  void *s_, const char *addr_, uint64_t events_, int event_version_, int type_)
{
    int err = 0;
    const int rc = gozmq_socket_monitor_versioned (
      (uintptr_t) s_, (char *) addr_, events_, event_version_, type_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

int zmq_socket_monitor_pipes_stats (void *s)
{
    int err = 0;
    const int rc = gozmq_socket_monitor_pipes_stats ((uintptr_t) s, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

#if !defined _WIN32
int zmq_ppoll (zmq_pollitem_t *items_,
               int nitems_,
               long timeout_,
               const sigset_t *sigmask_)
#else
// Windows has no sigset_t
int zmq_ppoll (zmq_pollitem_t *items_,
               int nitems_,
               long timeout_,
               const void *sigmask_)
#endif
{
    int err = 0;
    const int rc =
      gozmq_ppoll (items_, nitems_, timeout_, (void *) sigmask_, &err);
    if (rc == -1)
        errno = err;
    return rc;
}

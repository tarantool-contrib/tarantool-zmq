/*
 * zmq.lib: the native core of the ZeroMQ binding for Tarantool. Internal:
 * zmq/init.lua is its only user and makes the public API of it.
 *
 * Each Lua state of the process (tx, application threads) loads the module
 * for itself; the library and its statics are one. Everything of a state
 * runs in its thread: a blocking operation is tried with ZMQ_DONTWAIT and,
 * on EAGAIN, the fiber waits for ZMQ_FD in the event loop of its thread
 * (coio_wait), so other fibers keep running. A socket belongs to the state
 * that made it and is used by its thread only.
 *
 * ZMQ_FD is edge-triggered and signals "the mailbox of the socket has
 * commands", not "readable": any call that processes the mailbox (send,
 * recv, getsockopt(ZMQ_EVENTS), bind, connect, unbind, disconnect) may
 * consume the signal, whether it succeeds or fails. Hence:
 *  - a fiber waits for a direction (ZMQ_POLLIN or ZMQ_POLLOUT); right before
 *    it waits it reads ZMQ_EVENTS, which processes every command (a failed
 *    send processes them throttled, if at all), so that ZMQ_FD is
 *    consistent, and tries again at once if the direction is ready;
 *  - after any such call on a socket that has waiters, ZMQ_EVENTS is read
 *    and the waiters whose direction is ready are woken (notify()): the
 *    call may have consumed the edge they sleep on. Waiters whose
 *    direction is not ready stay asleep: no wake-up storms;
 *  - POLLOUT is a poll result, not a promise for one message (a ROUTER with
 *    ROUTER_MANDATORY is writable when any peer is): when a send fails
 *    although POLLOUT was set, the fiber waits with a backoff, yielding;
 *  - closing a socket wakes its waiters, which then fail with ENOTSOCK;
 *    the zmq socket (and its fd, which their coio_wait watches) is closed
 *    when the last of them is out.
 *
 * Contexts: a zmq context is a struct zshared, refcounted; a named one is in
 * a process-wide registry, so that every state that opens the name gets the
 * same zmq context (and its inproc:// endpoints). Each state has its own
 * struct zctx of it (the context userdata), with the list of the sockets of
 * that state; it holds one reference. The references are the zctx objects
 * and the proxy threads; zmq_ctx_term runs when the last one goes, and a
 * name is free again then (or once the context is shut down).
 *
 * Lifetime: a socket keeps its zctx alive (the context userdata is in the
 * environment of the socket userdata). A zctx that is collected or
 * terminated closes the sockets of its state still open first and stops
 * the proxy threads made of them, so zmq_ctx_term never waits for a socket
 * that only a later finalizer would close. The term itself, which waits
 * for the linger of the closed sockets, never runs in the thread of a
 * state: ctx:term() does it in the coio thread pool, the finalizer of the
 * context in a detached thread, a proxy thread that is the last user in
 * itself.
 *
 * Linger: a zmq socket lingers 0 from zmq_socket on. The linger the user
 * sets is kept in zsock.linger and given to the zmq socket only by an
 * explicit close or term (in a proxy thread: by its stop or term), right
 * before zmq_close, and not once the context is shut down: a socket that
 * processed the stop refuses every option, a linger of -1 set before
 * would hold zmq_ctx_term forever. The finalizers, lua_close() and a
 * shutdown drop what the sockets queued.
 *
 * Failures of libzmq return nil and the errno; zmq/init.lua turns them into
 * errors. Wrong arguments raise.
 */
#ifndef TARANTOOL_ZMQ_LIB_INTERNAL_H
#define TARANTOOL_ZMQ_LIB_INTERNAL_H

#ifndef _GNU_SOURCE
#define _GNU_SOURCE /* dladdr() */
#endif
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>
#include <unistd.h>

/* Internal to the module: only luaopen_zmq_lib is exported. */
#define ZMQ_HIDDEN __attribute__((visibility("hidden")))

/*
 * <stddef.h> of C23 defines unreachable(), which module.h of Tarantool
 * defines again: drop the first, so that the module builds with the
 * default standard of the compiler and no warning.
 */
#undef unreachable
#include <module.h>
#include <lua.h>
#include <lauxlib.h>

#include <zmq.h>

#if ZMQ_VERSION < ZMQ_MAKE_VERSION(4, 3, 0)
#error "libzmq >= 4.3 is required"
#endif

#define CTX_MT "zmq.context"
#define SOCK_MT "zmq.socket"
#define PROXY_MT "zmq.proxy"
#define CHAN_MT "zmq.channel"

/** The longest linger, seconds: its ms fit an int (lctx_new checks). */
#define LINGER_MAX (INT_MAX / 1000)

/* Wait forever: what TIMEOUT_INFINITY of Tarantool is, not in module.h. */
#define TIMEOUT_INFINITY (365.0 * 86400 * 100)

/**
 * A fiber in coio_wait on ZMQ_FD of a socket: on the list of the socket
 * from before coio_wait starts until it returns, whatever wakes it.
 */
struct zwaiter {
	struct fiber *fiber;
	/** ZMQ_POLLIN or ZMQ_POLLOUT: what it waits for; 0: a backoff. */
	int interest;
	/** Woken, not run yet: it reads ZMQ_EVENTS before it sleeps again. */
	bool woken;
	struct zwaiter *prev, *next;
};

struct zsock;
struct zproxy;

/**
 * A zmq context, shared by the states that use it. Every field but ctx is
 * under registry_mutex.
 */
struct zshared {
	void *ctx;
	/** The name; NULL for an anonymous context. */
	char *name;
	/** In the registry: named and not shut down. */
	bool linked;
	bool shut_down;
	/** The zctx objects of it, in any state, and the proxy threads. */
	int refs;
	/** The linger of its new sockets, seconds. */
	double linger;
	struct zshared *next;
};

/** A context in one Lua state: a reference to the shared one. */
struct zctx {
	/** NULL once this state terminated it. */
	void *ctx;
	/** NULL once the reference is dropped. */
	struct zshared *sh;
	/** Sockets of this state in this context that are still open. */
	struct zsock *socks;
	/** Proxy threads made of sockets of it whose control is open. */
	struct zproxy *proxies;
};

struct zsock {
	/** The last frame tntzmq_recv() received. */
	zmq_msg_t rmsg;
	void *s;
	int fd;
	struct zctx *ctx;
	struct zsock *prev, *next;
	/** Fibers waiting for ZMQ_FD of this socket. */
	struct zwaiter *waiters;
	/** Of them, those with an interest not woken yet: notify() has work. */
	int sleepers;
	/**
	 * ZMQ_EVENTS as notify() read it after the last tntzmq_recv(), 0 if
	 * it did not: that read processed the commands that came after the
	 * recv, the edge of ZMQ_FD of a message among them (see sock_wait).
	 */
	int seen;
	/** The times a fiber slept in sock_wait, in a backoff: tests. */
	double waits, backoffs;
	/**
	 * The zmq socket closed while fibers waited for its ZMQ_FD: closed
	 * for real when the last of them returns from coio_wait, for the fd
	 * stays theirs until then. s is NULL meanwhile.
	 */
	void *closing;
	/**
	 * ZMQ_LINGER as the user set it, ms (-1: forever). The zmq socket
	 * itself lingers 0 from its start to its close: an explicit close or
	 * term gives it this one right before zmq_close, unless the context
	 * is shut down. Anything else drops what it queued.
	 */
	int linger;
};

/* The counters of a proxy thread: zproxy.stats[]. */
enum {
	PS_FRONT_IN, PS_FRONT_IN_BYTES, PS_FRONT_OUT, PS_FRONT_OUT_BYTES,
	PS_BACK_IN, PS_BACK_IN_BYTES, PS_BACK_OUT, PS_BACK_OUT_BYTES,
	PS_CAPTURE_DROPPED, PS_COUNT,
};

/**
 * A proxy thread: the forwarding loop of proxy.c over sockets handed over
 * to it. The state steers it with flags and a byte to its wake-up pipe;
 * nothing of the state is in the context. Freed by the last of the thread
 * and the Lua object (and a fiber waiting for it) to let it go.
 */
struct zproxy {
	/* {{{ Shared with the thread */
	int refs; /* atomic */
	/** Atomic: set by the state, read by the thread at each turn. */
	int stop, paused;
	/** Atomic: ms the thread sleeps before it says done (tests). */
	int exit_delay_ms;
	/** Atomic: the counters, PS_*. */
	uint64_t stats[PS_COUNT];
	/** The counters when the stop flag was set (tests). */
	uint64_t stats_at_stop[PS_COUNT];
	pthread_mutex_t mutex;
	/**
	 * Under mutex: the thread ended (and let its reference to the
	 * context go); err is its errno, 0 if stopped, op the call failed.
	 */
	bool done;
	int err;
	const char *op;
	/** Under mutex: the linger the thread closes the sockets with (< -1:
	 * as the user set it on each, front_linger...). */
	int close_linger;
	/** ZMQ_LINGER of the sockets as the user set it (zsock.linger). */
	int front_linger, back_linger, capture_linger;
	/** The state writes a byte to wake_pipe[1]: the loop polls [0]. */
	int wake_pipe[2];
	/** The thread writes a byte to [1] when done: a fiber waits on [0]. */
	int done_pipe[2];
	struct zshared *sh;
	/* The sockets of the thread. */
	void *front, *back, *capture;
	/* }}} */
	/* {{{ Of the state */
	/** stop() or a term asked for the end. */
	bool stopping;
	struct zctx *owner;
	struct zproxy *prev, *next;
	/* }}} */
};

/*
 * Any call of libzmq that processes the commands of a socket may fail with
 * EINTR (a signal interrupted the poll of its mailbox): try it again.
 */
#define RETRY_EINTR(rc, call) \
	do { (rc) = (call); } while ((rc) == -1 && zmq_errno() == EINTR)

/*
 * How init.lua presents an option: bool and ms are ints of libzmq, a
 * boolean and seconds in Lua.
 */
enum opt_type { T_INT, T_BOOL, T_MS, T_I64, T_U64, T_STR, T_BIN, T_KEY };
enum opt_mode { M_R = 1, M_W = 2, M_RW = 3 };

struct opt_def {
	const char *name;
	int id;
	enum opt_type type;
	enum opt_mode mode;
};

struct named_int {
	const char *name;
	int value;
};

/* module.c */

ZMQ_HIDDEN int
push_errno(lua_State *L, int err);

ZMQ_HIDDEN int
push_true(lua_State *L);

ZMQ_HIDDEN void *
check_obj(lua_State *L, int idx, const char *mt);

ZMQ_HIDDEN struct zsock *
check_sock(lua_State *L, int idx);

ZMQ_HIDDEN struct zctx *
check_ctx(lua_State *L, int idx);

ZMQ_HIDDEN void
push_ud(lua_State *L, int idx);

ZMQ_HIDDEN void
keep_alive(lua_State *L, int idx);

/* wait.c */

ZMQ_HIDDEN double
now(void);

ZMQ_HIDDEN void
wake_ready(struct zsock *z, int events);

ZMQ_HIDDEN void
notify_slow(struct zsock *z);

ZMQ_HIDDEN int
sock_wait(struct zsock *z, double deadline, int interest, double *backoff,
	  bool checked, const int *abort, int abort_mask);

ZMQ_HIDDEN void
sock_wake_all(struct zsock *z);

ZMQ_HIDDEN void *
sock_detach(struct zsock *z);

ZMQ_HIDDEN void
sock_close(struct zsock *z);

ZMQ_HIDDEN void
sock_close_now(struct zsock *z);

ZMQ_HIDDEN void
linger_for_close(void *s, int linger);

/* options.c */

extern ZMQ_HIDDEN const struct opt_def socket_opts[];

extern ZMQ_HIDDEN const struct opt_def context_opts[];

extern ZMQ_HIDDEN const struct named_int sock_types[];

extern ZMQ_HIDDEN const struct named_int monitor_events[];

ZMQ_HIDDEN void
push_opt_table(lua_State *L, const struct opt_def *defs);

ZMQ_HIDDEN void
push_named_ints(lua_State *L, const struct named_int *t);

ZMQ_HIDDEN enum opt_type
check_opt_type(lua_State *L, int idx);

/* context.c */

ZMQ_HIDDEN void
shared_ref(struct zshared *sh);

ZMQ_HIDDEN void *
shared_unref(struct zshared *sh);

ZMQ_HIDDEN long long
unique_id(void);

ZMQ_HIDDEN void *
ctx_term_thread(void *ctx);

ZMQ_HIDDEN int
lctx_new(lua_State *L);

ZMQ_HIDDEN int
lctx_gc(lua_State *L);

ZMQ_HIDDEN int
lctx_term(lua_State *L);

ZMQ_HIDDEN int
lctx_shutdown(lua_State *L);

ZMQ_HIDDEN int
lctx_closed(lua_State *L);

ZMQ_HIDDEN int
lctx_info(lua_State *L);

ZMQ_HIDDEN int
lctx_linger(lua_State *L);

ZMQ_HIDDEN int
lctx_set_linger(lua_State *L);

ZMQ_HIDDEN int
ctx_linger_ms(struct zctx *c);

ZMQ_HIDDEN int
lctx_get(lua_State *L);

ZMQ_HIDDEN int
lctx_set(lua_State *L);

/* socket.c */

ZMQ_HIDDEN int
lctx_socket(lua_State *L);

ZMQ_HIDDEN int
lsock_gc(lua_State *L);

ZMQ_HIDDEN int
lsock_close(lua_State *L);

ZMQ_HIDDEN int
lsock_closed(lua_State *L);

ZMQ_HIDDEN int
lsock_wait(lua_State *L);

ZMQ_HIDDEN int
lsock_getopt(lua_State *L);

ZMQ_HIDDEN int
lsock_setopt(lua_State *L);

ZMQ_HIDDEN int
lsock_meta(lua_State *L);

ZMQ_HIDDEN int
lsock_monitor(lua_State *L);

ZMQ_HIDDEN int
lsock_waits(lua_State *L);

ZMQ_HIDDEN int
lsock_native_linger(lua_State *L);

ZMQ_HIDDEN int
lsock_bind(lua_State *L);

ZMQ_HIDDEN int
lsock_connect(lua_State *L);

ZMQ_HIDDEN int
lsock_unbind(lua_State *L);

ZMQ_HIDDEN int
lsock_disconnect(lua_State *L);

/* fastpath.c */

ZMQ_HIDDEN int
tntzmq_send(struct zsock *z, const char *data, size_t len, int more);

ZMQ_HIDDEN int64_t
tntzmq_recv(struct zsock *z);

ZMQ_HIDDEN const char *
tntzmq_rdata(struct zsock *z);

ZMQ_HIDDEN int
tntzmq_rmore(struct zsock *z);

ZMQ_HIDDEN void
tntzmq_rrelease(struct zsock *z);

/* proxy.c */

ZMQ_HIDDEN int
events_of(void *s);

ZMQ_HIDDEN void
drain_fd(int fd);

ZMQ_HIDDEN void
write_byte(int fd);

ZMQ_HIDDEN int
make_pipe(int fds[2]);

ZMQ_HIDDEN bool
proxy_done(struct zproxy *p);

ZMQ_HIDDEN void
proxy_give_up(struct zproxy *p, int linger, bool wait);

ZMQ_HIDDEN int
lproxy_new(lua_State *L);

ZMQ_HIDDEN int
lproxy_gc(lua_State *L);

ZMQ_HIDDEN int
lproxy_command(lua_State *L);

ZMQ_HIDDEN int
lproxy_stats(lua_State *L);

ZMQ_HIDDEN int
lproxy_stop(lua_State *L);

ZMQ_HIDDEN int
lproxy_is_running(lua_State *L);

ZMQ_HIDDEN int
lproxy_test_delay(lua_State *L);

ZMQ_HIDDEN int
lproxy_test_stats_at_stop(lua_State *L);

/* channel.c */

ZMQ_HIDDEN int
lchan_open(lua_State *L);

ZMQ_HIDDEN int
lchan_gc(lua_State *L);

ZMQ_HIDDEN int
lchan_release(lua_State *L);

ZMQ_HIDDEN int
lchan_close(lua_State *L);

ZMQ_HIDDEN int
lchan_state(lua_State *L);

ZMQ_HIDDEN int
lchan_wait(lua_State *L);

ZMQ_HIDDEN int
lchan_connect(lua_State *L);

ZMQ_HIDDEN int
lchan_wake(lua_State *L);

ZMQ_HIDDEN int
lchan_context(lua_State *L);

ZMQ_HIDDEN int
lchan_info(lua_State *L);

ZMQ_HIDDEN int
lchan_latest(lua_State *L);

ZMQ_HIDDEN int
lchan_version(lua_State *L);

ZMQ_HIDDEN int
lchan_test_delay(lua_State *L);

ZMQ_HIDDEN int
lchan_test_drain_on_connect(lua_State *L);

ZMQ_HIDDEN int
lchan_tostring(lua_State *L);

ZMQ_HIDDEN int
tntzmq_chan_put(void *local, struct zsock *z, const char *data, size_t len);

/* crypto.c */

ZMQ_HIDDEN int
lz85_encode(lua_State *L);

ZMQ_HIDDEN int
lz85_decode(lua_State *L);

ZMQ_HIDDEN int
lcurve_keypair(lua_State *L);

ZMQ_HIDDEN int
lcurve_public(lua_State *L);

/**
 * Called after any call that may have processed the mailbox of the socket
 * (send, recv, getsockopt(ZMQ_EVENTS), bind, connect, unbind, disconnect),
 * whether it succeeded or failed: it may have consumed the edge of ZMQ_FD
 * that the waiters sleep on, so wake those whose direction is ready now.
 * Keeps errno; costs nothing without waiters still asleep (a woken one
 * reads ZMQ_EVENTS itself before it sleeps again).
 */
static inline void
notify(struct zsock *z)
{
	if (z->sleepers > 0 && z->s != NULL)
		notify_slow(z);
}

#endif /* TARANTOOL_ZMQ_LIB_INTERNAL_H */

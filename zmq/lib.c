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
 * Failures of libzmq return nil and the errno; zmq/init.lua turns them into
 * errors. Wrong arguments raise.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE /* dladdr() */
#endif
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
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

/* Wait forever: what TIMEOUT_INFINITY of Tarantool is, not in module.h. */
#define TIMEOUT_INFINITY (365.0 * 86400 * 100)

/* {{{ Structures */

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
	 * The zmq socket closed while fibers waited for its ZMQ_FD: closed
	 * for real when the last of them returns from coio_wait, for the fd
	 * stays theirs until then. s is NULL meanwhile.
	 */
	void *closing;
};

/**
 * A proxy thread: zmq_proxy_steerable over sockets handed over to it, and
 * the control PAIR of the state that started it. Freed by the last of the
 * thread and the Lua object (and a fiber waiting for it) to let it go.
 */
struct zproxy {
	/* {{{ Shared with the thread */
	int refs; /* atomic */
	pthread_mutex_t mutex;
	/** Under mutex: the thread ended; err is its errno, 0 if stopped. */
	bool done;
	int err;
	/**
	 * Under mutex: the linger the thread closes the sockets with (< -1:
	 * as set on them), and the control socket of the state, left to the
	 * thread to close when the state gave the proxy up before its end.
	 */
	int close_linger;
	void *orphan;
	/** The thread writes a byte to [1] when done: a fiber waits on [0]. */
	int done_pipe[2];
	struct zshared *sh;
	/* The sockets of the thread. */
	void *front, *back, *capture, *peer;
	/* }}} */
	/* {{{ Of the state */
	/** The control socket; ctl.s is NULL once closed. */
	struct zsock ctl;
	/** TERMINATE is sent. */
	bool stopping;
	/** STATISTICS sent and not answered yet. */
	int stats_pending;
	/** Commands are swapped and answered: libzmq 4.3.5. */
	bool v435;
	struct zctx *owner;
	struct zproxy *prev, *next;
	/* }}} */
};

/* }}} */

/* {{{ Helpers */

static double
now(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return ts.tv_sec + ts.tv_nsec / 1e9;
}

/*
 * Any call of libzmq that processes the commands of a socket may fail with
 * EINTR (a signal interrupted the poll of its mailbox): try it again.
 */
#define RETRY_EINTR(rc, call) \
	do { (rc) = (call); } while ((rc) == -1 && zmq_errno() == EINTR)

/** Push nil and the errno; return 2. */
static int
push_errno(lua_State *L, int err)
{
	lua_pushnil(L);
	lua_pushinteger(L, err);
	return 2;
}

static int
push_true(lua_State *L)
{
	lua_pushboolean(L, 1);
	return 1;
}

/**
 * The object at idx: the userdata itself or the Lua wrapper table of it,
 * whose [1] is the userdata.
 */
static void *
check_obj(lua_State *L, int idx, const char *mt)
{
	void *p;
	if (lua_type(L, idx) == LUA_TTABLE) {
		lua_rawgeti(L, idx, 1);
		p = luaL_testudata(L, -1, mt);
		lua_pop(L, 1);
	} else {
		p = luaL_testudata(L, idx, mt);
	}
	if (p == NULL)
		luaL_error(L, "zmq: %s expected", mt);
	return p;
}

static struct zsock *
check_sock(lua_State *L, int idx)
{
	struct zsock *z = check_obj(L, idx, SOCK_MT);
	if (z->s == NULL)
		luaL_error(L, "zmq: socket is closed");
	return z;
}

static struct zctx *
check_ctx(lua_State *L, int idx)
{
	struct zctx *c = check_obj(L, idx, CTX_MT);
	if (c->ctx == NULL)
		luaL_error(L, "zmq: context is terminated");
	return c;
}

static void
wake_one(struct zsock *z, struct zwaiter *w)
{
	if (w->woken)
		return;
	w->woken = true;
	if (w->interest != 0)
		z->sleepers--;
	fiber_wakeup(w->fiber);
}

static void
wake_waiters(struct zsock *z)
{
	for (struct zwaiter *w = z->waiters; w != NULL; w = w->next)
		wake_one(z, w);
}

/**
 * Wake the waiters whose direction is in @a events, but for those in a
 * backoff (see sock_wait): their direction was ready and their try failed
 * anyway, waking them would only make them fail again.
 */
static void
wake_ready(struct zsock *z, int events)
{
	for (struct zwaiter *w = z->waiters; w != NULL; w = w->next)
		if ((w->interest & events) != 0)
			wake_one(z, w);
}

static void
notify_slow(struct zsock *z)
{
	int saved = errno;
	int events = 0;
	size_t size = sizeof(events);
	int rc;
	RETRY_EINTR(rc, zmq_getsockopt(z->s, ZMQ_EVENTS, &events, &size));
	/* ETERM and the like: let them all try and see it. */
	if (rc != 0)
		events = ZMQ_POLLIN | ZMQ_POLLOUT;
	wake_ready(z, events);
	errno = saved;
}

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

/* The bounds of the backoff of sock_wait, seconds. */
#define BACKOFF_MIN 0.001
#define BACKOFF_MAX 0.05

/**
 * Wait until the socket may be ready for @a interest (ZMQ_POLLIN or
 * ZMQ_POLLOUT), or the deadline passes. Return 0 when the operation is to
 * be tried again, -1 with errno: ETIMEDOUT, ENOTSOCK (the socket is
 * closed, by another fiber too), ECANCELED (the fiber is cancelled), or
 * that of ZMQ_EVENTS (ETERM).
 *
 * Called after the operation failed with EAGAIN; *backoff is 0 for the
 * first wait of an operation, and the caller keeps it between the waits.
 * ZMQ_EVENTS processes every command of the socket first, so ZMQ_FD is
 * consistent when the fiber starts to wait: the next command signals it.
 * With @a checked the failed operation did that already (a recv processes
 * them all before it fails; a send only throttled): no ZMQ_EVENTS then,
 * which costs about a microsecond a wait.
 * An edge consumed later by a call of another fiber is passed on by
 * notify(). When the direction is ready already, the operation is tried
 * again at once the first time; when it fails once more (POLLOUT of a
 * ROUTER with ROUTER_MANDATORY is any peer, not the one addressed), each
 * next try waits *backoff first, yielding, doubling it up to BACKOFF_MAX.
 */
static int
sock_wait(struct zsock *z, double deadline, int interest, double *backoff,
	  bool checked)
{
	if (z->s == NULL) {
		errno = ENOTSOCK;
		return -1;
	}
	int events = 0;
	if (!checked) {
		size_t size = sizeof(events);
		int rc;
		RETRY_EINTR(rc, zmq_getsockopt(z->s, ZMQ_EVENTS, &events,
					       &size));
		if (rc != 0)
			return -1;
		wake_ready(z, events);
	}
	bool ready = (events & interest) != 0;
	if (ready && *backoff == 0) {
		*backoff = BACKOFF_MIN;
		return 0;
	}
	double timeout = deadline - now();
	if (timeout <= 0) {
		errno = ETIMEDOUT;
		return -1;
	}
	if (fiber_is_cancelled()) {
		errno = ECANCELED;
		return -1;
	}
	struct zwaiter w = { fiber_self(), interest, false, NULL, z->waiters };
	if (ready) {
		if (timeout > *backoff)
			timeout = *backoff;
		*backoff = *backoff * 2 < BACKOFF_MAX ? *backoff * 2 :
			   BACKOFF_MAX;
		w.interest = 0; /* not woken by notify() */
	} else {
		*backoff = 0;
	}
	if (timeout > TIMEOUT_INFINITY)
		timeout = TIMEOUT_INFINITY; /* no inf for the timer of libev */
	if (z->waiters != NULL)
		z->waiters->prev = &w;
	z->waiters = &w;
	if (w.interest != 0)
		z->sleepers++;
	coio_wait(z->fd, COIO_READ, timeout);
	if (w.prev != NULL)
		w.prev->next = w.next;
	else
		z->waiters = w.next;
	if (w.next != NULL)
		w.next->prev = w.prev;
	if (!w.woken && w.interest != 0)
		z->sleepers--;
	if (z->waiters == NULL && z->closing != NULL) {
		/* Closed while fibers watched its fd: the last one is out. */
		zmq_close(z->closing);
		z->closing = NULL;
	}
	if (z->s == NULL) {
		errno = ENOTSOCK;
		return -1;
	}
	if (fiber_is_cancelled()) {
		errno = ECANCELED;
		return -1;
	}
	return 0;
}

/* }}} */

/* {{{ Tables generated from zmq.h */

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

static const char *const type_names[] = {
	"int", "bool", "ms", "int64", "uint64", "string", "binary", "key",
};

#define OPT(name, type, mode) { #name, ZMQ_##name, type, mode },

static const struct opt_def socket_opts[] = {
	OPT(AFFINITY, T_U64, M_RW)
	OPT(ROUTING_ID, T_BIN, M_RW)
	OPT(SUBSCRIBE, T_BIN, M_W)
	OPT(UNSUBSCRIBE, T_BIN, M_W)
	OPT(RATE, T_INT, M_RW)
	OPT(RECOVERY_IVL, T_MS, M_RW)
	OPT(SNDBUF, T_INT, M_RW)
	OPT(RCVBUF, T_INT, M_RW)
	OPT(RCVMORE, T_BOOL, M_R)
	OPT(EVENTS, T_INT, M_R)
	OPT(TYPE, T_INT, M_R)
	OPT(LINGER, T_MS, M_RW)
	OPT(RECONNECT_IVL, T_MS, M_RW)
	OPT(BACKLOG, T_INT, M_RW)
	OPT(RECONNECT_IVL_MAX, T_MS, M_RW)
	OPT(MAXMSGSIZE, T_I64, M_RW)
	OPT(SNDHWM, T_INT, M_RW)
	OPT(RCVHWM, T_INT, M_RW)
	OPT(MULTICAST_HOPS, T_INT, M_RW)
	OPT(LAST_ENDPOINT, T_STR, M_R)
	OPT(ROUTER_MANDATORY, T_BOOL, M_W)
	OPT(TCP_KEEPALIVE, T_INT, M_RW)
	OPT(TCP_KEEPALIVE_CNT, T_INT, M_RW)
	OPT(TCP_KEEPALIVE_IDLE, T_INT, M_RW)
	OPT(TCP_KEEPALIVE_INTVL, T_INT, M_RW)
	OPT(IMMEDIATE, T_BOOL, M_RW)
	OPT(XPUB_VERBOSE, T_BOOL, M_W)
	OPT(ROUTER_RAW, T_BOOL, M_W)
	OPT(IPV6, T_BOOL, M_RW)
	OPT(MECHANISM, T_INT, M_R)
	OPT(PLAIN_SERVER, T_BOOL, M_RW)
	OPT(PLAIN_USERNAME, T_STR, M_RW)
	OPT(PLAIN_PASSWORD, T_STR, M_RW)
	OPT(CURVE_SERVER, T_BOOL, M_RW)
	OPT(CURVE_PUBLICKEY, T_KEY, M_RW)
	OPT(CURVE_SECRETKEY, T_KEY, M_RW)
	OPT(CURVE_SERVERKEY, T_KEY, M_RW)
	OPT(PROBE_ROUTER, T_BOOL, M_W)
	OPT(REQ_CORRELATE, T_BOOL, M_W)
	OPT(REQ_RELAXED, T_BOOL, M_W)
	OPT(CONFLATE, T_BOOL, M_W)
	OPT(ZAP_DOMAIN, T_STR, M_RW)
	OPT(ROUTER_HANDOVER, T_BOOL, M_W)
	OPT(TOS, T_INT, M_RW)
	OPT(CONNECT_ROUTING_ID, T_BIN, M_W)
	OPT(GSSAPI_SERVER, T_BOOL, M_RW)
	OPT(GSSAPI_PRINCIPAL, T_STR, M_RW)
	OPT(GSSAPI_SERVICE_PRINCIPAL, T_STR, M_RW)
	OPT(GSSAPI_PLAINTEXT, T_BOOL, M_RW)
	OPT(HANDSHAKE_IVL, T_MS, M_RW)
	OPT(SOCKS_PROXY, T_STR, M_RW)
	OPT(XPUB_NODROP, T_BOOL, M_W)
	OPT(XPUB_MANUAL, T_BOOL, M_W)
	OPT(XPUB_WELCOME_MSG, T_BIN, M_W)
	OPT(STREAM_NOTIFY, T_BOOL, M_W)
	OPT(INVERT_MATCHING, T_BOOL, M_RW)
	OPT(HEARTBEAT_IVL, T_MS, M_W)
	OPT(HEARTBEAT_TTL, T_MS, M_W)
	OPT(HEARTBEAT_TIMEOUT, T_MS, M_W)
	OPT(XPUB_VERBOSER, T_BOOL, M_W)
	OPT(CONNECT_TIMEOUT, T_MS, M_RW)
	OPT(TCP_MAXRT, T_MS, M_RW)
	OPT(THREAD_SAFE, T_BOOL, M_R)
	OPT(MULTICAST_MAXTPDU, T_INT, M_RW)
	OPT(BINDTODEVICE, T_STR, M_RW)
	{ NULL, 0, 0, 0 },
};

static const struct opt_def context_opts[] = {
	OPT(IO_THREADS, T_INT, M_RW)
	OPT(MAX_SOCKETS, T_INT, M_RW)
	OPT(SOCKET_LIMIT, T_INT, M_R)
	OPT(THREAD_PRIORITY, T_INT, M_W)
	OPT(THREAD_SCHED_POLICY, T_INT, M_W)
	OPT(IPV6, T_BOOL, M_RW)
	OPT(BLOCKY, T_BOOL, M_RW)
	OPT(MAX_MSGSZ, T_INT, M_RW)
	OPT(MSG_T_SIZE, T_INT, M_R)
	{ NULL, 0, 0, 0 },
};

#undef OPT

struct named_int {
	const char *name;
	int value;
};

static const struct named_int sock_types[] = {
	{ "pair", ZMQ_PAIR }, { "pub", ZMQ_PUB }, { "sub", ZMQ_SUB },
	{ "req", ZMQ_REQ }, { "rep", ZMQ_REP }, { "dealer", ZMQ_DEALER },
	{ "router", ZMQ_ROUTER }, { "pull", ZMQ_PULL }, { "push", ZMQ_PUSH },
	{ "xpub", ZMQ_XPUB }, { "xsub", ZMQ_XSUB }, { "stream", ZMQ_STREAM },
	{ NULL, 0 },
};

static const struct named_int monitor_events[] = {
	{ "connected", ZMQ_EVENT_CONNECTED },
	{ "connect_delayed", ZMQ_EVENT_CONNECT_DELAYED },
	{ "connect_retried", ZMQ_EVENT_CONNECT_RETRIED },
	{ "listening", ZMQ_EVENT_LISTENING },
	{ "bind_failed", ZMQ_EVENT_BIND_FAILED },
	{ "accepted", ZMQ_EVENT_ACCEPTED },
	{ "accept_failed", ZMQ_EVENT_ACCEPT_FAILED },
	{ "closed", ZMQ_EVENT_CLOSED },
	{ "close_failed", ZMQ_EVENT_CLOSE_FAILED },
	{ "disconnected", ZMQ_EVENT_DISCONNECTED },
	{ "monitor_stopped", ZMQ_EVENT_MONITOR_STOPPED },
	{ "handshake_failed_no_detail", ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL },
	{ "handshake_succeeded", ZMQ_EVENT_HANDSHAKE_SUCCEEDED },
	{ "handshake_failed_protocol", ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL },
	{ "handshake_failed_auth", ZMQ_EVENT_HANDSHAKE_FAILED_AUTH },
	{ NULL, 0 },
};

/** Push {name = {id = , type = , readable = , writable = }}. */
static void
push_opt_table(lua_State *L, const struct opt_def *defs)
{
	lua_newtable(L);
	char name[64];
	for (const struct opt_def *d = defs; d->name != NULL; d++) {
		size_t i;
		for (i = 0; d->name[i] != '\0' && i < sizeof(name) - 1; i++) {
			char c = d->name[i];
			name[i] = c >= 'A' && c <= 'Z' ? c - 'A' + 'a' : c;
		}
		name[i] = '\0';
		lua_newtable(L);
		lua_pushinteger(L, d->id);
		lua_setfield(L, -2, "id");
		lua_pushstring(L, type_names[d->type]);
		lua_setfield(L, -2, "type");
		lua_pushboolean(L, d->mode & M_R);
		lua_setfield(L, -2, "readable");
		lua_pushboolean(L, d->mode & M_W);
		lua_setfield(L, -2, "writable");
		lua_setfield(L, -2, name);
	}
}

/** Push {name = value}. */
static void
push_named_ints(lua_State *L, const struct named_int *t)
{
	lua_newtable(L);
	for (; t->name != NULL; t++) {
		lua_pushinteger(L, t->value);
		lua_setfield(L, -2, t->name);
	}
}

static enum opt_type
check_opt_type(lua_State *L, int idx)
{
	const char *t = luaL_checkstring(L, idx);
	for (size_t i = 0; i < sizeof(type_names) / sizeof(type_names[0]); i++)
		if (strcmp(t, type_names[i]) == 0)
			return i;
	return luaL_error(L, "zmq: unknown option type '%s'", t);
}

/* }}} */

/* {{{ Context */

static pthread_mutex_t registry_mutex = PTHREAD_MUTEX_INITIALIZER;
/** The named contexts, not shut down. */
static struct zshared *registry;

/** The context of that name in the registry, or NULL. Under the mutex. */
static struct zshared *
registry_find(const char *name)
{
	for (struct zshared *sh = registry; sh != NULL; sh = sh->next)
		if (strcmp(sh->name, name) == 0)
			return sh;
	return NULL;
}

/** Under the mutex. */
static void
registry_unlink(struct zshared *sh)
{
	if (!sh->linked)
		return;
	for (struct zshared **p = &registry; *p != NULL; p = &(*p)->next) {
		if (*p == sh) {
			*p = sh->next;
			break;
		}
	}
	sh->next = NULL;
	sh->linked = false;
}

static void
shared_ref(struct zshared *sh)
{
	pthread_mutex_lock(&registry_mutex);
	sh->refs++;
	pthread_mutex_unlock(&registry_mutex);
}

/**
 * Drop a reference: the zmq context to terminate when it was the last,
 * NULL otherwise. Every socket of it must be closed by then.
 */
static void *
shared_unref(struct zshared *sh)
{
	pthread_mutex_lock(&registry_mutex);
	if (--sh->refs > 0) {
		pthread_mutex_unlock(&registry_mutex);
		return NULL;
	}
	registry_unlink(sh);
	pthread_mutex_unlock(&registry_mutex);
	void *ctx = sh->ctx;
	free(sh->name);
	free(sh);
	return ctx;
}

/** A process-wide unique number, for names of inproc:// endpoints. */
static long long
unique_id(void)
{
	static long long seq;
	return __atomic_add_fetch(&seq, 1, __ATOMIC_RELAXED);
}

/** Take the socket out of its state: the zmq socket, for the caller. */
static void *
sock_detach(struct zsock *z)
{
	void *s = z->s;
	if (s == NULL)
		return NULL;
	z->s = NULL;
	zmq_msg_close(&z->rmsg);
	zmq_msg_init(&z->rmsg);
	if (z->prev != NULL)
		z->prev->next = z->next;
	else if (z->ctx != NULL)
		z->ctx->socks = z->next;
	if (z->next != NULL)
		z->next->prev = z->prev;
	z->prev = z->next = NULL;
	z->ctx = NULL;
	wake_waiters(z);
	return s;
}

/**
 * Close the socket for the state; the zmq socket is closed now, or by the
 * last fiber that watches its fd to leave sock_wait.
 */
static void
sock_close(struct zsock *z)
{
	bool watched = z->waiters != NULL;
	void *s = sock_detach(z);
	if (s == NULL)
		return;
	if (watched)
		z->closing = s;
	else
		zmq_close(s);
}

/**
 * Close the socket now, for a finalizer: no fiber of the state runs again
 * in sock_wait by then (the state is closing when one still is).
 */
static void
sock_close_now(struct zsock *z)
{
	sock_close(z);
	if (z->closing != NULL) {
		zmq_close(z->closing);
		z->closing = NULL;
	}
}

/**
 * Close every socket of the context still open, with linger @a linger
 * (< -1: as set on the socket).
 */
static void
ctx_close_sockets(struct zctx *c, int linger)
{
	while (c->socks != NULL) {
		if (linger >= -1)
			zmq_setsockopt(c->socks->s, ZMQ_LINGER, &linger,
				       sizeof(linger));
		sock_close(c->socks);
	}
}

static void proxy_give_up(struct zproxy *p, int linger, bool wait);

/**
 * Stop the proxy threads made of sockets of the context, closing their
 * sockets with @a linger; with @a wait, until they end (yielding).
 */
static void
ctx_stop_proxies(struct zctx *c, int linger, bool wait)
{
	while (c->proxies != NULL) {
		struct zproxy *p = c->proxies;
		c->proxies = p->next;
		if (p->next != NULL)
			p->next->prev = NULL;
		p->prev = p->next = NULL;
		p->owner = NULL;
		proxy_give_up(p, linger, wait);
	}
}

static void *
ctx_term_thread(void *ctx)
{
	while (zmq_ctx_term(ctx) != 0 && errno == EINTR)
		;
	return NULL;
}

static ssize_t
ctx_term_cb(va_list ap)
{
	void *ctx = va_arg(ap, void *);
	ctx_term_thread(ctx);
	return 0;
}

/** Terminate a zmq context in a detached thread: never wait here. */
static void
ctx_term_detached(void *ctx)
{
	pthread_t t;
	pthread_attr_t attr;
	pthread_attr_init(&attr);
	pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
	if (pthread_create(&t, &attr, ctx_term_thread, ctx) != 0)
		zmq_ctx_shutdown(ctx); /* leak rather than block */
	pthread_attr_destroy(&attr);
}

/** The most context options context() applies. */
#define CTX_SETTINGS_MAX 32

/**
 * context(name | nil, {id, value, ...} | nil, linger | nil, default_linger)
 *   -> ctx | nil, errno[, index]
 * The context of that name (a new one if there is none) or a new
 * anonymous one, with the options set (index: the pair that failed) and
 * the linger of new sockets set if given (default_linger for a new
 * context). A new named context gets its options before any other state
 * can see it.
 */
static int
lctx_new(lua_State *L)
{
	const char *name = luaL_optstring(L, 1, NULL);
	int ids[CTX_SETTINGS_MAX], values[CTX_SETTINGS_MAX];
	int n = 0;
	if (!lua_isnoneornil(L, 2)) {
		luaL_checktype(L, 2, LUA_TTABLE);
		int len = lua_objlen(L, 2);
		if (len % 2 != 0 || len / 2 > CTX_SETTINGS_MAX)
			return luaL_error(L, "zmq: bad context settings");
		for (n = 0; n < len / 2; n++) {
			lua_rawgeti(L, 2, 2 * n + 1);
			lua_rawgeti(L, 2, 2 * n + 2);
			ids[n] = luaL_checkinteger(L, -2);
			values[n] = luaL_checkinteger(L, -1);
			lua_pop(L, 2);
		}
	}
	bool has_linger = !lua_isnoneornil(L, 3);
	double linger = has_linger ? luaL_checknumber(L, 3) :
			luaL_checknumber(L, 4);
	char *name_copy = NULL;
	if (name != NULL && (name_copy = strdup(name)) == NULL)
		return luaL_error(L, "zmq: out of memory");
	struct zctx *c = lua_newuserdata(L, sizeof(*c));
	memset(c, 0, sizeof(*c));
	luaL_getmetatable(L, CTX_MT);
	lua_setmetatable(L, -2);

	/* No Lua below: it may raise, with the mutex held. */
	pthread_mutex_lock(&registry_mutex);
	struct zshared *sh = name != NULL ? registry_find(name) : NULL;
	bool created = false;
	if (sh == NULL) {
		sh = calloc(1, sizeof(*sh));
		void *ctx = sh != NULL ? zmq_ctx_new() : NULL;
		if (ctx == NULL) {
			int err = sh != NULL ? zmq_errno() : ENOMEM;
			pthread_mutex_unlock(&registry_mutex);
			free(sh);
			free(name_copy);
			return push_errno(L, err);
		}
		sh->ctx = ctx;
		sh->linger = linger;
		if (name_copy != NULL) {
			sh->name = name_copy;
			name_copy = NULL;
			sh->linked = true;
			sh->next = registry;
			registry = sh;
		}
		created = true;
	} else if (has_linger) {
		sh->linger = linger;
	}
	for (int i = 0; i < n; i++) {
		if (zmq_ctx_set(sh->ctx, ids[i], values[i]) == 0)
			continue;
		int err = zmq_errno();
		void *ctx = NULL;
		if (created) {
			registry_unlink(sh);
			ctx = sh->ctx;
			free(sh->name);
			free(sh);
		}
		pthread_mutex_unlock(&registry_mutex);
		free(name_copy);
		if (ctx != NULL)
			zmq_ctx_term(ctx); /* no sockets: does not wait */
		lua_pushnil(L);
		lua_pushinteger(L, err);
		lua_pushinteger(L, i + 1);
		return 3;
	}
	sh->refs++;
	pthread_mutex_unlock(&registry_mutex);
	free(name_copy);
	c->sh = sh;
	c->ctx = sh->ctx;
	return 1;
}

static int
lctx_gc(lua_State *L)
{
	struct zctx *c = luaL_checkudata(L, 1, CTX_MT);
	if (c->sh == NULL)
		return 0;
	/*
	 * Garbage: nobody can send through its sockets any more, so drop
	 * what they queued, and never wait in the thread of the state.
	 */
	ctx_close_sockets(c, 0);
	ctx_stop_proxies(c, 0, false);
	struct zshared *sh = c->sh;
	c->sh = NULL;
	c->ctx = NULL;
	void *ctx = shared_unref(sh);
	if (ctx != NULL)
		ctx_term_detached(ctx);
	return 0;
}

/**
 * term(ctx[, linger]) -> true: close the sockets of this state in the
 * context (with @a linger ms if given) and stop the proxy threads made of
 * them, then drop the reference of the state. When it was the last, wait -
 * yielding - until the queued messages are sent or their linger expires.
 */
static int
lctx_term(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	int linger = -2;
	if (!lua_isnoneornil(L, 2))
		linger = luaL_checkinteger(L, 2);
	ctx_close_sockets(c, linger);
	/* Terminated from now on: no new sockets while this fiber waits. */
	c->ctx = NULL;
	ctx_stop_proxies(c, linger, true);
	struct zshared *sh = c->sh;
	c->sh = NULL;
	void *ctx = shared_unref(sh);
	if (ctx != NULL)
		coio_call(ctx_term_cb, ctx);
	return push_true(L);
}

/**
 * shutdown(ctx) -> true | nil, errno: zmq_ctx_shutdown, for every state
 * that uses the context. Its name is free from now on.
 */
static int
lctx_shutdown(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	pthread_mutex_lock(&registry_mutex);
	c->sh->shut_down = true;
	registry_unlink(c->sh);
	pthread_mutex_unlock(&registry_mutex);
	if (zmq_ctx_shutdown(c->ctx) != 0)
		return push_errno(L, zmq_errno());
	return push_true(L);
}

static int
lctx_closed(lua_State *L)
{
	struct zctx *c = check_obj(L, 1, CTX_MT);
	lua_pushboolean(L, c->ctx == NULL);
	return 1;
}

/**
 * info(ctx) -> {name =, refs =, shut_down =} | nil (terminated): what the
 * states share of the context.
 */
static int
lctx_info(lua_State *L)
{
	struct zctx *c = check_obj(L, 1, CTX_MT);
	if (c->ctx == NULL)
		return 0;
	pthread_mutex_lock(&registry_mutex);
	int refs = c->sh->refs;
	bool shut_down = c->sh->shut_down;
	pthread_mutex_unlock(&registry_mutex);
	lua_createtable(L, 0, 3);
	if (c->sh->name != NULL) {
		lua_pushstring(L, c->sh->name);
		lua_setfield(L, -2, "name");
	}
	lua_pushinteger(L, refs);
	lua_setfield(L, -2, "refs");
	lua_pushboolean(L, shut_down);
	lua_setfield(L, -2, "shut_down");
	return 1;
}

/** linger(ctx) -> seconds: the linger of its new sockets. */
static int
lctx_linger(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	pthread_mutex_lock(&registry_mutex);
	double linger = c->sh->linger;
	pthread_mutex_unlock(&registry_mutex);
	lua_pushnumber(L, linger);
	return 1;
}

static int
lctx_get(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	int rc = zmq_ctx_get(c->ctx, luaL_checkinteger(L, 2));
	if (rc == -1)
		return push_errno(L, zmq_errno());
	lua_pushinteger(L, rc);
	return 1;
}

static int
lctx_set(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	int id = luaL_checkinteger(L, 2);
	int value = luaL_checkinteger(L, 3);
	if (zmq_ctx_set(c->ctx, id, value) != 0)
		return push_errno(L, zmq_errno());
	return push_true(L);
}

/** Push the userdata of the object at idx (it or its wrapper table). */
static void
push_ud(lua_State *L, int idx)
{
	if (lua_type(L, idx) == LUA_TTABLE)
		lua_rawgeti(L, idx, 1);
	else
		lua_pushvalue(L, idx);
}

/** Make the userdata on top keep the object at idx alive. */
static void
keep_alive(lua_State *L, int idx)
{
	lua_createtable(L, 1, 0);
	push_ud(L, idx);
	lua_rawseti(L, -2, 1);
	lua_setfenv(L, -2);
}

/** socket(ctx, type) -> socket | nil, errno */
static int
lctx_socket(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	int type = luaL_checkinteger(L, 2);
	struct zsock *z = lua_newuserdata(L, sizeof(*z));
	memset(z, 0, sizeof(*z));
	zmq_msg_init(&z->rmsg);
	luaL_getmetatable(L, SOCK_MT);
	lua_setmetatable(L, -2);
	/* The socket keeps its context alive. */
	keep_alive(L, 1);

	z->s = zmq_socket(c->ctx, type);
	if (z->s == NULL)
		return push_errno(L, zmq_errno());
	size_t size = sizeof(z->fd);
	int rc;
	RETRY_EINTR(rc, zmq_getsockopt(z->s, ZMQ_FD, &z->fd, &size));
	if (rc != 0) {
		int err = zmq_errno();
		zmq_close(z->s);
		z->s = NULL;
		return push_errno(L, err);
	}
	z->ctx = c;
	z->next = c->socks;
	if (c->socks != NULL)
		c->socks->prev = z;
	c->socks = z;
	return 1;
}

/* }}} */

/* {{{ Proxy thread */

/*
 * zmq_proxy_steerable runs in a thread of its own over the sockets handed
 * over to it; the state steers it through a PAIR over inproc:// of their
 * context. libzmq 4.3.5 swaps PAUSE and RESUME (it compares the command
 * with memcmp() inverted) and answers every command with an empty frame,
 * whatever the control socket; 4.3.4 and older, and its master, answer
 * STATISTICS only (master: and the others on a REP). Hence on 4.3.5 the
 * commands are swapped, and empty frames on the control socket are
 * dropped: before a command when no STATISTICS waits for its answer, and
 * while one waits.
 */

static void
proxy_unref(struct zproxy *p)
{
	if (__atomic_sub_fetch(&p->refs, 1, __ATOMIC_ACQ_REL) > 0)
		return;
	close(p->done_pipe[0]);
	close(p->done_pipe[1]);
	pthread_mutex_destroy(&p->mutex);
	free(p);
}

static bool
proxy_done(struct zproxy *p)
{
	pthread_mutex_lock(&p->mutex);
	bool done = p->done;
	pthread_mutex_unlock(&p->mutex);
	return done;
}

static void
close_with_linger(void *s, int linger)
{
	if (s == NULL)
		return;
	if (linger >= -1)
		zmq_setsockopt(s, ZMQ_LINGER, &linger, sizeof(linger));
	zmq_close(s);
}

static void *
proxy_thread_f(void *arg)
{
	struct zproxy *p = arg;
	int rc = zmq_proxy_steerable(p->front, p->back, p->capture, p->peer);
	int err = rc != 0 ? zmq_errno() : 0;
	pthread_mutex_lock(&p->mutex);
	int linger = p->close_linger;
	pthread_mutex_unlock(&p->mutex);
	close_with_linger(p->front, linger);
	close_with_linger(p->back, linger);
	close_with_linger(p->capture, linger);
	zmq_close(p->peer);
	pthread_mutex_lock(&p->mutex);
	p->done = true;
	p->err = err;
	void *orphan = p->orphan;
	p->orphan = NULL;
	pthread_mutex_unlock(&p->mutex);
	if (orphan != NULL)
		zmq_close(orphan);
	ssize_t n;
	do {
		n = write(p->done_pipe[1], "", 1);
	} while (n < 0 && errno == EINTR);
	void *ctx = shared_unref(p->sh);
	proxy_unref(p);
	/* The last user of the context: this thread may wait. */
	if (ctx != NULL)
		ctx_term_thread(ctx);
	return NULL;
}

/** Wait (yielding) until the thread ends: 0, or -1 and ECANCELED. */
static int
proxy_wait_done(struct zproxy *p)
{
	while (!proxy_done(p)) {
		if (fiber_is_cancelled()) {
			errno = ECANCELED;
			return -1;
		}
		coio_wait(p->done_pipe[0], COIO_READ, TIMEOUT_INFINITY);
	}
	return 0;
}

/**
 * Wait for the control socket like sock_wait, but at most a slice: the
 * end of the thread does not signal it. -1 and errno: ENOTSOCK when the
 * control or the thread is gone, ECANCELED.
 */
static int
proxy_ctl_wait(struct zproxy *p, int interest, double *backoff)
{
	if (sock_wait(&p->ctl, now() + 0.1, interest, backoff, false) != 0 &&
	    errno != ETIMEDOUT)
		return -1;
	if (proxy_done(p)) {
		errno = ENOTSOCK;
		return -1;
	}
	return 0;
}

/** Drop the empty answers of 4.3.5 to the commands sent before. */
static void
proxy_drain(struct zproxy *p)
{
	if (!p->v435 || p->stats_pending > 0 || p->ctl.s == NULL)
		return;
	zmq_msg_t m;
	zmq_msg_init(&m);
	while (zmq_msg_recv(&m, p->ctl.s, ZMQ_DONTWAIT) >= 0 ||
	       zmq_errno() == EINTR)
		;
	zmq_msg_close(&m);
	notify(&p->ctl);
}

/**
 * Send a command to the thread: 0, or -1 and errno (ENOTSOCK: the
 * control or the thread is gone). With @a wait, waits (yielding) while
 * the control socket is full.
 */
static int
proxy_send(struct zproxy *p, const char *cmd, bool wait)
{
	struct zsock *z = &p->ctl;
	double backoff = 0;
	proxy_drain(p);
	for (;;) {
		if (z->s == NULL) {
			errno = ENOTSOCK;
			return -1;
		}
		int rc = zmq_send(z->s, cmd, strlen(cmd), ZMQ_DONTWAIT);
		int err = zmq_errno();
		notify(z);
		if (rc >= 0)
			return 0;
		if (err == EINTR)
			continue;
		if (err != EAGAIN || !wait) {
			errno = err;
			return -1;
		}
		if (proxy_ctl_wait(p, ZMQ_POLLOUT, &backoff) != 0)
			return -1;
	}
}

/**
 * Close the control socket of the state, once the thread is done (fibers
 * may still watch it: sock_close). A state that gives the proxy up before
 * its end (a finalizer) leaves the socket to the thread to close: the
 * thread may still answer on it.
 */
static void
proxy_ctl_close(struct zproxy *p)
{
	if (p->ctl.s == NULL)
		return;
	if (proxy_done(p)) {
		sock_close(&p->ctl);
		return;
	}
	void *s = sock_detach(&p->ctl);
	pthread_mutex_lock(&p->mutex);
	bool done = p->done;
	if (!done)
		p->orphan = s;
	pthread_mutex_unlock(&p->mutex);
	if (done)
		zmq_close(s);
}

/**
 * Stop the thread for good: TERMINATE, the sockets closed with @a linger
 * (< -1: as set); with @a wait, wait (yielding) until it ends. The state
 * is done with the control socket then.
 */
static void
proxy_give_up(struct zproxy *p, int linger, bool wait)
{
	if (p->ctl.s == NULL)
		return;
	/* The finalizer of the proxy may run while this fiber waits. */
	__atomic_add_fetch(&p->refs, 1, __ATOMIC_RELAXED);
	pthread_mutex_lock(&p->mutex);
	p->close_linger = linger;
	pthread_mutex_unlock(&p->mutex);
	if (!p->stopping) {
		p->stopping = true;
		/*
		 * Not waiting, the command may not go when the thread does
		 * not read its control (1000 commands queued): it is left
		 * running then.
		 */
		proxy_send(p, "TERMINATE", wait);
	}
	/*
	 * Cancelled: the control stays open (fibers may watch it, the thread
	 * may answer on it), for stop() or the finalizer of the proxy.
	 */
	if (!wait || proxy_wait_done(p) == 0)
		proxy_ctl_close(p);
	proxy_unref(p);
}

static struct zproxy *
check_proxy(lua_State *L, int idx)
{
	struct zproxy **pp = check_obj(L, idx, PROXY_MT);
	if (*pp == NULL)
		luaL_error(L, "zmq: proxy expected");
	return *pp;
}

/** A proxy that takes commands: the thread runs, the state steers it. */
static struct zproxy *
check_proxy_running(lua_State *L, int idx)
{
	struct zproxy *p = check_proxy(L, idx);
	if (p->ctl.s == NULL || p->stopping || proxy_done(p))
		luaL_error(L, "zmq: proxy is stopped");
	return p;
}

static void
proxy_unlink(struct zproxy *p)
{
	struct zctx *c = p->owner;
	if (c == NULL)
		return;
	if (p->prev != NULL)
		p->prev->next = p->next;
	else
		c->proxies = p->next;
	if (p->next != NULL)
		p->next->prev = p->prev;
	p->prev = p->next = NULL;
	p->owner = NULL;
}

/**
 * proxy(frontend, backend[, capture]) -> proxy | nil, errno: start
 * zmq_proxy_steerable over the sockets in a thread; they are its from now
 * on (closed for the state).
 */
static int
lproxy_new(lua_State *L)
{
	struct zsock *front = check_sock(L, 1);
	struct zsock *back = check_sock(L, 2);
	struct zsock *cap = lua_isnoneornil(L, 3) ? NULL : check_sock(L, 3);
	if (front == back || cap == front || cap == back)
		return luaL_error(L, "zmq: proxy: the sockets must differ");
	struct zctx *c = front->ctx;
	if (back->ctx != c || (cap != NULL && cap->ctx != c))
		return luaL_error(L, "zmq: proxy: the sockets must be of one "
				  "context");
	/* Their fds are the thread's from now on: none may be watched. */
	if (front->waiters != NULL || back->waiters != NULL ||
	    (cap != NULL && cap->waiters != NULL))
		return luaL_error(L, "zmq: proxy: a fiber waits on a socket");
	struct zproxy **pp = lua_newuserdata(L, sizeof(*pp));
	*pp = NULL;
	luaL_getmetatable(L, PROXY_MT);
	lua_setmetatable(L, -2);
	/* The proxy keeps the context of the state alive: its control. */
	push_ud(L, 1);
	lua_getfenv(L, -1);
	lua_rawgeti(L, -1, 1);
	lua_replace(L, 1);
	lua_pop(L, 2);
	keep_alive(L, 1);

	struct zproxy *p = calloc(1, sizeof(*p));
	if (p == NULL)
		return push_errno(L, ENOMEM);
	if (pipe(p->done_pipe) != 0) {
		int err = errno;
		free(p);
		return push_errno(L, err);
	}
	for (int i = 0; i < 2; i++) {
		fcntl(p->done_pipe[i], F_SETFD, FD_CLOEXEC);
		fcntl(p->done_pipe[i], F_SETFL, O_NONBLOCK);
	}
	pthread_mutex_init(&p->mutex, NULL);
	zmq_msg_init(&p->ctl.rmsg);
	p->close_linger = -2;
	int major, minor, patch;
	zmq_version(&major, &minor, &patch);
	p->v435 = major == 4 && minor == 3 && patch == 5;

	char endpoint[64];
	snprintf(endpoint, sizeof(endpoint), "inproc://tarantool-zmq-proxy-%lld",
		 unique_id());
	int zero = 0, rc, err = 0;
	size_t size = sizeof(p->ctl.fd);
	p->peer = zmq_socket(c->ctx, ZMQ_PAIR);
	p->ctl.s = p->peer != NULL ? zmq_socket(c->ctx, ZMQ_PAIR) : NULL;
	if (p->ctl.s == NULL)
		goto fail;
	zmq_setsockopt(p->peer, ZMQ_LINGER, &zero, sizeof(zero));
	zmq_setsockopt(p->ctl.s, ZMQ_LINGER, &zero, sizeof(zero));
	RETRY_EINTR(rc, zmq_bind(p->peer, endpoint));
	if (rc != 0)
		goto fail;
	RETRY_EINTR(rc, zmq_connect(p->ctl.s, endpoint));
	if (rc != 0)
		goto fail;
	RETRY_EINTR(rc, zmq_getsockopt(p->ctl.s, ZMQ_FD, &p->ctl.fd, &size));
	if (rc != 0)
		goto fail;

	p->front = front->s;
	p->back = back->s;
	p->capture = cap != NULL ? cap->s : NULL;
	p->sh = c->sh;
	shared_ref(p->sh);
	p->refs = 2; /* the thread and the Lua object */
	pthread_t t;
	pthread_attr_t attr;
	pthread_attr_init(&attr);
	pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
	rc = pthread_create(&t, &attr, proxy_thread_f, p);
	pthread_attr_destroy(&attr);
	if (rc != 0) {
		void *ctx = shared_unref(p->sh);
		/* The state holds a reference: never the last. */
		(void)ctx;
		errno = rc;
		goto fail_errno;
	}
	/* The thread uses the sockets from now on. */
	sock_detach(front);
	sock_detach(back);
	if (cap != NULL)
		sock_detach(cap);
	*pp = p;
	p->owner = c;
	p->next = c->proxies;
	if (c->proxies != NULL)
		c->proxies->prev = p;
	c->proxies = p;
	return 1;
fail:
	errno = zmq_errno();
fail_errno:
	err = errno;
	if (p->ctl.s != NULL)
		zmq_close(p->ctl.s);
	if (p->peer != NULL)
		zmq_close(p->peer);
	zmq_msg_close(&p->ctl.rmsg);
	p->refs = 1;
	proxy_unref(p);
	return push_errno(L, err);
}

static int
lproxy_gc(lua_State *L)
{
	struct zproxy **pp = luaL_checkudata(L, 1, PROXY_MT);
	struct zproxy *p = *pp;
	if (p == NULL)
		return 0;
	*pp = NULL;
	proxy_unlink(p);
	/* Garbage: drop what its sockets queued, never wait. */
	proxy_give_up(p, 0, false);
	sock_close_now(&p->ctl);
	zmq_msg_close(&p->ctl.rmsg);
	proxy_unref(p);
	return 0;
}

/** command(proxy, 'pause' | 'resume') -> true | nil, errno */
static int
lproxy_command(lua_State *L)
{
	struct zproxy *p = check_proxy_running(L, 1);
	const char *cmd = luaL_checkstring(L, 2);
	bool pause = strcmp(cmd, "pause") == 0;
	if (!pause && strcmp(cmd, "resume") != 0)
		return luaL_error(L, "zmq: unknown proxy command '%s'", cmd);
	if (p->v435)
		pause = !pause;
	if (proxy_send(p, pause ? "PAUSE" : "RESUME", true) != 0)
		return push_errno(L, errno);
	return push_true(L);
}

/**
 * stats(proxy) -> 8 counters | nil, errno: of the frontend, then of the
 * backend: messages received, bytes received, messages sent, bytes sent.
 */
static int
lproxy_stats(lua_State *L)
{
	struct zproxy *p = check_proxy_running(L, 1);
	struct zsock *z = &p->ctl;
	if (proxy_send(p, "STATISTICS", true) != 0)
		return push_errno(L, errno);
	p->stats_pending++;
	uint64_t values[8];
	int n = 0;
	double backoff = 0;
	zmq_msg_t m;
	zmq_msg_init(&m);
	for (;;) {
		if (z->s == NULL) {
			errno = ENOTSOCK;
			goto fail;
		}
		int rc = zmq_msg_recv(&m, z->s, ZMQ_DONTWAIT);
		int err = zmq_errno();
		notify(z);
		if (rc < 0) {
			if (err == EINTR)
				continue;
			if (err != EAGAIN) {
				errno = err;
				goto fail;
			}
			if (proxy_ctl_wait(p, ZMQ_POLLIN, &backoff) != 0)
				goto fail;
			continue;
		}
		bool more = zmq_msg_more(&m);
		size_t size = zmq_msg_size(&m);
		if (n == 0 && size == 0 && !more)
			continue; /* an answer of 4.3.5 to another command */
		if (n < 8) {
			values[n] = 0;
			memcpy(&values[n], zmq_msg_data(&m),
			       size < 8 ? size : 8);
		}
		n++;
		if (!more)
			break;
	}
	zmq_msg_close(&m);
	p->stats_pending--;
	if (n != 8)
		return push_errno(L, EPROTO);
	for (int i = 0; i < 8; i++)
		lua_pushnumber(L, (double)values[i]);
	return 8;
fail:;
	int err = errno;
	zmq_msg_close(&m);
	p->stats_pending--;
	return push_errno(L, err);
}

/**
 * stop(proxy) -> true | nil, errno: TERMINATE, then wait (yielding) until
 * the thread ends. The errno is that of zmq_proxy_steerable when the proxy
 * ended by itself on a failure, or ECANCELED.
 */
static int
lproxy_stop(lua_State *L)
{
	struct zproxy *p = check_proxy(L, 1);
	if (p->ctl.s != NULL && !p->stopping) {
		p->stopping = true;
		proxy_send(p, "TERMINATE", true);
	}
	if (proxy_wait_done(p) != 0)
		return push_errno(L, errno);
	proxy_unlink(p);
	proxy_ctl_close(p);
	if (p->err != 0)
		return push_errno(L, p->err);
	return push_true(L);
}

static int
lproxy_is_running(lua_State *L)
{
	lua_pushboolean(L, !proxy_done(check_proxy(L, 1)));
	return 1;
}

/* }}} */

/* {{{ Socket */

static int
lsock_gc(lua_State *L)
{
	struct zsock *z = luaL_checkudata(L, 1, SOCK_MT);
	sock_close_now(z);
	return 0;
}

/** close(socket[, linger]) -> true */
static int
lsock_close(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	if (!lua_isnoneornil(L, 2)) {
		int linger = luaL_checkinteger(L, 2);
		zmq_setsockopt(z->s, ZMQ_LINGER, &linger, sizeof(linger));
	}
	sock_close(z);
	return push_true(L);
}

static int
lsock_closed(lua_State *L)
{
	struct zsock *z = check_obj(L, 1, SOCK_MT);
	lua_pushboolean(L, z->s == NULL);
	return 1;
}

#define ENDPOINT_FUNC(name)						\
static int								\
lsock_##name(lua_State *L)						\
{									\
	struct zsock *z = check_sock(L, 1);				\
	const char *endpoint = luaL_checkstring(L, 2);			\
	int rc;								\
	RETRY_EINTR(rc, zmq_##name(z->s, endpoint));			\
	int err = zmq_errno();						\
	notify(z);							\
	if (rc != 0)							\
		return push_errno(L, err);				\
	return push_true(L);						\
}

ENDPOINT_FUNC(bind)
ENDPOINT_FUNC(connect)
ENDPOINT_FUNC(unbind)
ENDPOINT_FUNC(disconnect)

#undef ENDPOINT_FUNC

/**
 * wait(socket, deadline, interest, backoff[, checked])
 *   -> true, backoff | nil, errno
 * Wait (yielding) until the socket may be ready for @a interest (1:
 * ZMQ_POLLIN, 2: ZMQ_POLLOUT) after an EAGAIN, or the monotonic
 * @a deadline (clock.monotonic()) passes. The caller tries the operation
 * again on true, and passes the backoff back to the next wait of the same
 * operation (0 to the first one); @a checked: right after a failed recv.
 * See sock_wait.
 */
static int
lsock_wait(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	double deadline = luaL_checknumber(L, 2);
	int interest = luaL_checkinteger(L, 3);
	double backoff = luaL_optnumber(L, 4, 0);
	bool checked = lua_toboolean(L, 5);
	if (interest != ZMQ_POLLIN && interest != ZMQ_POLLOUT)
		return luaL_error(L, "zmq: bad wait interest %d", interest);
	if (sock_wait(z, deadline, interest, &backoff, checked) != 0)
		return push_errno(L, errno);
	lua_pushboolean(L, 1);
	lua_pushnumber(L, backoff);
	return 2;
}

/** getopt(socket, id, type) -> value | nil, errno */
static int
lsock_getopt(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	int id = luaL_checkinteger(L, 2);
	enum opt_type type = check_opt_type(L, 3);
	union { int i; int64_t i64; uint64_t u64; char buf[256]; } v;
	size_t size;
	switch (type) {
	case T_I64: size = sizeof(v.i64); break;
	case T_U64: size = sizeof(v.u64); break;
	case T_KEY: size = 41; break; /* Z85 text with its NUL */
	case T_STR:
	case T_BIN: size = sizeof(v.buf); break;
	default: size = sizeof(v.i); break;
	}
	int rc;
	RETRY_EINTR(rc, zmq_getsockopt(z->s, id, &v, &size));
	int err = zmq_errno();
	/* ZMQ_EVENTS processes the mailbox, other options do not. */
	if (id == ZMQ_EVENTS && z->waiters != NULL)
		wake_ready(z, rc == 0 ? v.i : ZMQ_POLLIN | ZMQ_POLLOUT);
	if (rc != 0)
		return push_errno(L, err);
	switch (type) {
	case T_I64: lua_pushnumber(L, (double)v.i64); break;
	case T_U64: lua_pushnumber(L, (double)v.u64); break;
	case T_STR:
	case T_KEY:
		/* Strings come with their NUL. */
		lua_pushlstring(L, v.buf, size > 0 && v.buf[size - 1] == '\0' ?
				size - 1 : size);
		break;
	case T_BIN: lua_pushlstring(L, v.buf, size); break;
	default: lua_pushinteger(L, v.i); break;
	}
	return 1;
}

/** setopt(socket, id, type, value) -> true | nil, errno */
static int
lsock_setopt(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	int id = luaL_checkinteger(L, 2);
	enum opt_type type = check_opt_type(L, 3);
	int rc;
	switch (type) {
	case T_I64: {
		int64_t v = luaL_checknumber(L, 4);
		RETRY_EINTR(rc, zmq_setsockopt(z->s, id, &v, sizeof(v)));
		break;
	}
	case T_U64: {
		uint64_t v = luaL_checknumber(L, 4);
		RETRY_EINTR(rc, zmq_setsockopt(z->s, id, &v, sizeof(v)));
		break;
	}
	case T_STR:
	case T_BIN:
	case T_KEY: {
		size_t len;
		const char *v = luaL_checklstring(L, 4, &len);
		RETRY_EINTR(rc, zmq_setsockopt(z->s, id, v, len));
		break;
	}
	default: {
		int v = luaL_checkinteger(L, 4);
		RETRY_EINTR(rc, zmq_setsockopt(z->s, id, &v, sizeof(v)));
		break;
	}
	}
	/* zmq_setsockopt does not process the mailbox: no notify(). */
	if (rc != 0)
		return push_errno(L, zmq_errno());
	return push_true(L);
}

/**
 * meta(socket, property) -> value | nil: a metadata property of the last
 * frame received ("Socket-Type", "Peer-Address", ...).
 */
static int
lsock_meta(lua_State *L)
{
	struct zsock *z = check_obj(L, 1, SOCK_MT);
	const char *v = zmq_msg_gets(&z->rmsg, luaL_checkstring(L, 2));
	if (v == NULL)
		return 0;
	lua_pushstring(L, v);
	return 1;
}

/**
 * monitor(socket, endpoint | nil, events) -> true | nil, errno:
 * zmq_socket_monitor, a nil endpoint stops it.
 */
static int
lsock_monitor(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	const char *endpoint = lua_isnil(L, 2) ? NULL : luaL_checkstring(L, 2);
	int events = luaL_optinteger(L, 3, ZMQ_EVENT_ALL);
	int rc;
	RETRY_EINTR(rc, zmq_socket_monitor(z->s, endpoint, events));
	if (rc != 0)
		return push_errno(L, zmq_errno());
	return push_true(L);
}

/*
 * The fast path, called through the FFI by zmq/init.lua: a C function the
 * FFI calls is compiled into the trace of the caller, while a lua_CFunction
 * ends it, which costs ~4 times the whole send + recv of a small frame.
 * These never yield (an FFI call must not), they only try: on EAGAIN the
 * Lua side calls wait(), a lua_CFunction, and tries again.
 * They take the socket userdata, which the FFI passes as its address.
 */

/** Send a frame without waiting: 0 or the errno. */
static int
tntzmq_send(struct zsock *z, const char *data, size_t len, int more)
{
	if (z->s == NULL)
		return ENOTSOCK;
	int flags = ZMQ_DONTWAIT | (more ? ZMQ_SNDMORE : 0);
	for (;;) {
		int rc = zmq_send(z->s, data, len, flags);
		int err = zmq_errno();
		notify(z);
		if (rc >= 0)
			return 0;
		if (err != EINTR)
			return err;
	}
}

/**
 * Receive a frame without waiting into the socket: its size, or minus the
 * errno. Its data is tntzmq_rdata() until the next call.
 */
static int64_t
tntzmq_recv(struct zsock *z)
{
	if (z->s == NULL)
		return -ENOTSOCK;
	for (;;) {
		int rc = zmq_msg_recv(&z->rmsg, z->s, ZMQ_DONTWAIT);
		int err = zmq_errno();
		notify(z);
		if (rc >= 0)
			return zmq_msg_size(&z->rmsg);
		if (err != EINTR)
			return -err;
	}
}

static const char *
tntzmq_rdata(struct zsock *z)
{
	return zmq_msg_data(&z->rmsg);
}

static int
tntzmq_rmore(struct zsock *z)
{
	return zmq_msg_more(&z->rmsg);
}

/** Free the data of the last frame received (a big one). */
static void
tntzmq_rrelease(struct zsock *z)
{
	zmq_msg_close(&z->rmsg);
	zmq_msg_init(&z->rmsg);
}

/* }}} */

/* {{{ Module */

static int
lversion(lua_State *L)
{
	int major, minor, patch;
	zmq_version(&major, &minor, &patch);
	lua_pushfstring(L, "%d.%d.%d", major, minor, patch);
	return 1;
}

static int
lstrerror(lua_State *L)
{
	lua_pushstring(L, zmq_strerror(luaL_checkinteger(L, 1)));
	return 1;
}

static int
lhas(lua_State *L)
{
	lua_pushboolean(L, zmq_has(luaL_checkstring(L, 1)));
	return 1;
}

/** z85_encode(data) -> text; #data is a multiple of 4. */
static int
lz85_encode(lua_State *L)
{
	size_t len;
	const char *data = luaL_checklstring(L, 1, &len);
	if (len % 4 != 0)
		return luaL_error(L, "zmq: z85_encode: the length must be a "
				  "multiple of 4");
	luaL_Buffer b;
	luaL_buffinit(L, &b);
	size_t out = len / 4 * 5 + 1;
	char *buf = malloc(out);
	if (buf == NULL)
		return luaL_error(L, "zmq: out of memory");
	zmq_z85_encode(buf, (const uint8_t *)data, len);
	luaL_addlstring(&b, buf, out - 1);
	free(buf);
	luaL_pushresult(&b);
	return 1;
}

/** z85_decode(text) -> data | nil, errno; #text is a multiple of 5. */
static int
lz85_decode(lua_State *L)
{
	size_t len;
	const char *text = luaL_checklstring(L, 1, &len);
	if (len % 5 != 0)
		return luaL_error(L, "zmq: z85_decode: the length must be a "
				  "multiple of 5");
	size_t out = len / 5 * 4;
	uint8_t *buf = malloc(out + 1);
	if (buf == NULL)
		return luaL_error(L, "zmq: out of memory");
	if (zmq_z85_decode(buf, text) == NULL) {
		free(buf);
		return push_errno(L, EINVAL);
	}
	lua_pushlstring(L, (const char *)buf, out);
	free(buf);
	return 1;
}

/** curve_keypair() -> public, secret (Z85) | nil, errno */
static int
lcurve_keypair(lua_State *L)
{
	char public_key[41], secret_key[41];
	if (zmq_curve_keypair(public_key, secret_key) != 0)
		return push_errno(L, zmq_errno());
	lua_pushlstring(L, public_key, 40);
	lua_pushlstring(L, secret_key, 40);
	return 2;
}

/** curve_public(secret) -> public (Z85) | nil, errno */
static int
lcurve_public(lua_State *L)
{
	size_t len;
	const char *secret = luaL_checklstring(L, 1, &len);
	if (len != 40)
		return push_errno(L, EINVAL);
	char public_key[41];
	if (zmq_curve_public(public_key, secret) != 0)
		return push_errno(L, zmq_errno());
	lua_pushlstring(L, public_key, 40);
	return 1;
}

/** unique() -> integer: unique in the process, for inproc:// names. */
static int
lunique(lua_State *L)
{
	lua_pushnumber(L, (double)unique_id());
	return 1;
}

static int
ltostring(lua_State *L)
{
	if (luaL_testudata(L, 1, SOCK_MT)) {
		struct zsock *z = lua_touserdata(L, 1);
		lua_pushfstring(L, "zmq.socket: %p%s", z,
				z->s == NULL ? " (closed)" : "");
	} else if (luaL_testudata(L, 1, PROXY_MT)) {
		struct zproxy *p = *(struct zproxy **)lua_touserdata(L, 1);
		lua_pushfstring(L, "zmq.proxy: %p%s", p,
				p == NULL || proxy_done(p) ? " (stopped)" : "");
	} else {
		struct zctx *c = lua_touserdata(L, 1);
		const char *name = c->sh != NULL ? c->sh->name : NULL;
		lua_pushfstring(L, "zmq.context: %p%s%s%s", c,
				name != NULL ? " " : "",
				name != NULL ? name : "",
				c->ctx == NULL ? " (terminated)" : "");
	}
	return 1;
}

static void
register_type(lua_State *L, const char *name, lua_CFunction gc)
{
	luaL_newmetatable(L, name);
	lua_pushcfunction(L, gc);
	lua_setfield(L, -2, "__gc");
	lua_pushcfunction(L, ltostring);
	lua_setfield(L, -2, "__tostring");
	lua_pushstring(L, name);
	lua_setfield(L, -2, "__name");
	lua_pop(L, 1);
}

/**
 * Never unload the module: Tarantool closes the Lua state on exit, whose
 * dlclose() of the module would unmap libzmq under its I/O threads, still
 * running, and crash the process. Opening the module once more with
 * RTLD_NODELETE pins it and the libzmq it links; -Wl,-z,nodelete would do
 * the same, but is a flag of every way the module is built.
 */
static void
pin_module(void)
{
	Dl_info info;
	if (dladdr((void *)pin_module, &info) != 0 && info.dli_fname != NULL)
		dlopen(info.dli_fname, RTLD_NOW | RTLD_NOLOAD | RTLD_NODELETE);
}

static void
push_fn(lua_State *L, const char *name, void *fn)
{
	lua_pushlightuserdata(L, fn);
	lua_setfield(L, -2, name);
}

LUA_API int
luaopen_zmq_lib(lua_State *L)
{
	pin_module();
	static const struct luaL_Reg funcs[] = {
		{ "context", lctx_new },
		{ "ctx_socket", lctx_socket },
		{ "ctx_term", lctx_term },
		{ "ctx_shutdown", lctx_shutdown },
		{ "ctx_is_closed", lctx_closed },
		{ "ctx_get", lctx_get },
		{ "ctx_set", lctx_set },
		{ "ctx_info", lctx_info },
		{ "ctx_linger", lctx_linger },
		{ "proxy", lproxy_new },
		{ "proxy_command", lproxy_command },
		{ "proxy_stats", lproxy_stats },
		{ "proxy_stop", lproxy_stop },
		{ "proxy_is_running", lproxy_is_running },
		{ "unique", lunique },
		{ "bind", lsock_bind },
		{ "connect", lsock_connect },
		{ "unbind", lsock_unbind },
		{ "disconnect", lsock_disconnect },
		{ "wait", lsock_wait },
		{ "getopt", lsock_getopt },
		{ "setopt", lsock_setopt },
		{ "meta", lsock_meta },
		{ "monitor", lsock_monitor },
		{ "close", lsock_close },
		{ "is_closed", lsock_closed },
		{ "version", lversion },
		{ "strerror", lstrerror },
		{ "has", lhas },
		{ "z85_encode", lz85_encode },
		{ "z85_decode", lz85_decode },
		{ "curve_keypair", lcurve_keypair },
		{ "curve_public", lcurve_public },
		{ NULL, NULL },
	};
	register_type(L, CTX_MT, lctx_gc);
	register_type(L, SOCK_MT, lsock_gc);
	register_type(L, PROXY_MT, lproxy_gc);
	lua_newtable(L);
	luaL_register(L, NULL, funcs);
	push_opt_table(L, socket_opts);
	lua_setfield(L, -2, "socket_options");
	push_opt_table(L, context_opts);
	lua_setfield(L, -2, "context_options");
	push_named_ints(L, sock_types);
	lua_setfield(L, -2, "socket_types");
	push_named_ints(L, monitor_events);
	lua_setfield(L, -2, "monitor_events");
	/* The fast path, for ffi.cast in zmq/init.lua. */
	lua_newtable(L);
	push_fn(L, "send", (void *)tntzmq_send);
	push_fn(L, "recv", (void *)tntzmq_recv);
	push_fn(L, "rdata", (void *)tntzmq_rdata);
	push_fn(L, "rmore", (void *)tntzmq_rmore);
	push_fn(L, "rrelease", (void *)tntzmq_rrelease);
	lua_setfield(L, -2, "ffi");
	return 1;
}

/* }}} */

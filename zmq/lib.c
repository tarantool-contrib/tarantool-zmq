/*
 * zmq.lib: the native core of the ZeroMQ binding for Tarantool. Internal:
 * zmq/init.lua is its only user and makes the public API of it.
 *
 * Everything runs in the tx thread. A blocking operation is tried with
 * ZMQ_DONTWAIT and, on EAGAIN, the fiber waits for ZMQ_FD in the event loop
 * (coio_wait), so other fibers keep running.
 *
 * ZMQ_FD is edge-triggered and signals "the state of the socket may have
 * changed", not "readable": any call into the socket (send, recv,
 * getsockopt) may consume the signal. Hence:
 *  - a fiber waits only right after its operation failed with EAGAIN, when
 *    ZMQ_FD is consistent (see sock_wait), and tries again after any wake-up;
 *  - a fiber that touched a socket wakes the fibers waiting on it, so that
 *    they try again instead of sleeping on a consumed edge;
 *  - closing a socket wakes its waiters, which then fail with ENOTSOCK.
 *
 * Lifetime: a socket keeps its context alive (the context userdata is in
 * the environment of the socket userdata). A context that is collected or
 * terminated closes the sockets still open in it first, so zmq_ctx_term
 * never waits for a socket that only a later finalizer would close. The
 * term itself, which waits for the linger of the closed sockets, never
 * runs in the tx thread: ctx:term() does it in the coio thread pool and the
 * finalizer of the context in a detached thread.
 *
 * Failures of libzmq return nil and the errno; zmq/init.lua turns them into
 * errors. Wrong arguments raise.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE /* dladdr() */
#endif
#include <dlfcn.h>
#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>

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

/* Wait forever: what TIMEOUT_INFINITY of Tarantool is, not in module.h. */
#define TIMEOUT_INFINITY (365.0 * 86400 * 100)

/* {{{ Structures */

struct zwaiter {
	struct fiber *fiber;
	struct zwaiter *prev, *next;
};

struct zsock;

struct zctx {
	void *ctx;
	/** Sockets of this context that are still open. */
	struct zsock *socks;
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
wake_waiters(struct zsock *z)
{
	for (struct zwaiter *w = z->waiters; w != NULL; w = w->next)
		fiber_wakeup(w->fiber);
}

/**
 * Called after the socket was touched: the fibers waiting for it may have
 * lost their edge of ZMQ_FD, wake them up to try again.
 */
static inline void
touched(struct zsock *z)
{
	if (z->waiters != NULL)
		wake_waiters(z);
}

/**
 * Wait until the socket may be ready, or the deadline passes. Return 0 when
 * the operation is to be tried again, -1 with errno: ETIMEDOUT, ENOTSOCK
 * (the socket was closed by another fiber) or ECANCELED (the fiber is
 * cancelled).
 *
 * Called right after the operation failed with EAGAIN, or after
 * getsockopt(ZMQ_EVENTS). With ZMQ_DONTWAIT libzmq processes the pending
 * commands and tries again before failing (socket_base_t::send/recv), and
 * ZMQ_EVENTS processes them too, so ZMQ_FD is consistent then: the next
 * change of the state signals it. An edge consumed by another fiber is
 * handled by touched().
 */
static int
sock_wait(struct zsock *z, double deadline)
{
	double timeout = deadline - now();
	if (timeout > TIMEOUT_INFINITY)
		timeout = TIMEOUT_INFINITY; /* no inf for the timer of libev */
	if (timeout <= 0) {
		errno = ETIMEDOUT;
		return -1;
	}
	if (fiber_is_cancelled()) {
		errno = ECANCELED;
		return -1;
	}
	struct zwaiter w = { fiber_self(), NULL, z->waiters };
	if (z->waiters != NULL)
		z->waiters->prev = &w;
	z->waiters = &w;
	coio_wait(z->fd, COIO_READ, timeout);
	if (w.prev != NULL)
		w.prev->next = w.next;
	else
		z->waiters = w.next;
	if (w.next != NULL)
		w.next->prev = w.prev;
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

static void
sock_close(struct zsock *z)
{
	if (z->s == NULL)
		return;
	zmq_close(z->s);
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

/** context() -> ctx | nil, errno */
static int
lctx_new(lua_State *L)
{
	struct zctx *c = lua_newuserdata(L, sizeof(*c));
	c->ctx = NULL;
	c->socks = NULL;
	luaL_getmetatable(L, CTX_MT);
	lua_setmetatable(L, -2);
	c->ctx = zmq_ctx_new();
	if (c->ctx == NULL)
		return push_errno(L, zmq_errno());
	return 1;
}

static int
lctx_gc(lua_State *L)
{
	struct zctx *c = luaL_checkudata(L, 1, CTX_MT);
	if (c->ctx == NULL)
		return 0;
	/*
	 * Garbage: nobody can send through its sockets any more, so drop
	 * what they queued, and never wait in the tx thread.
	 */
	ctx_close_sockets(c, 0);
	void *ctx = c->ctx;
	c->ctx = NULL;
	pthread_t t;
	pthread_attr_t attr;
	pthread_attr_init(&attr);
	pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
	if (pthread_create(&t, &attr, ctx_term_thread, ctx) != 0)
		zmq_ctx_shutdown(ctx); /* leak rather than block */
	pthread_attr_destroy(&attr);
	return 0;
}

/**
 * term(ctx[, linger]) -> true: close the sockets of the context (with
 * @a linger ms if given), then wait - yielding - until their queued
 * messages are sent or their linger expires.
 */
static int
lctx_term(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	int linger = -2;
	if (!lua_isnoneornil(L, 2))
		linger = luaL_checkinteger(L, 2);
	ctx_close_sockets(c, linger);
	void *ctx = c->ctx;
	c->ctx = NULL;
	coio_call(ctx_term_cb, ctx);
	return push_true(L);
}

static int
lctx_shutdown(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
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
	lua_createtable(L, 1, 0);
	if (lua_type(L, 1) == LUA_TTABLE)
		lua_rawgeti(L, 1, 1);
	else
		lua_pushvalue(L, 1);
	lua_rawseti(L, -2, 1);
	lua_setfenv(L, -2);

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

/* {{{ Socket */

static int
lsock_gc(lua_State *L)
{
	struct zsock *z = luaL_checkudata(L, 1, SOCK_MT);
	sock_close(z);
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
	touched(z);							\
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
 * wait(socket, deadline) -> true | nil, errno
 * Wait (yielding) until the socket may be ready after an EAGAIN, or the
 * monotonic @a deadline (clock.monotonic()) passes. The caller tries the
 * operation again on true.
 */
static int
lsock_wait(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	double deadline = luaL_checknumber(L, 2);
	if (sock_wait(z, deadline) != 0)
		return push_errno(L, errno);
	return push_true(L);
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
	touched(z);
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
	int err = zmq_errno();
	touched(z);
	if (rc != 0)
		return push_errno(L, err);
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
		if (zmq_send(z->s, data, len, flags) >= 0) {
			touched(z);
			return 0;
		}
		int err = zmq_errno();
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
		if (zmq_msg_recv(&z->rmsg, z->s, ZMQ_DONTWAIT) >= 0) {
			touched(z);
			return zmq_msg_size(&z->rmsg);
		}
		int err = zmq_errno();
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

static int
ltostring(lua_State *L)
{
	if (luaL_testudata(L, 1, SOCK_MT)) {
		struct zsock *z = lua_touserdata(L, 1);
		lua_pushfstring(L, "zmq.socket: %p%s", z,
				z->s == NULL ? " (closed)" : "");
	} else {
		struct zctx *c = lua_touserdata(L, 1);
		lua_pushfstring(L, "zmq.context: %p%s", c,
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

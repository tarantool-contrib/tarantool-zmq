/*
 * zmq.lib: Sockets: open, close, endpoints, options, metadata, monitor,
 * wait.
 */
#include "internal.h"

/** socket(ctx, type) -> socket | nil, errno */
int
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
	/* See zsock.linger: 0 until a close that delivers, or no socket. */
	int zero = 0;
	int rc;
	RETRY_EINTR(rc, zmq_setsockopt(z->s, ZMQ_LINGER, &zero, sizeof(zero)));
	if (rc != 0) {
		int err = zmq_errno();
		zmq_close(z->s);
		z->s = NULL;
		return push_errno(L, err);
	}
	z->linger = ctx_linger_ms(c);
	size_t size = sizeof(z->fd);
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

int
lsock_gc(lua_State *L)
{
	struct zsock *z = luaL_checkudata(L, 1, SOCK_MT);
	/*
	 * Garbage: nobody can send through it any more. It lingers 0 (see
	 * zsock.linger): what it queued is dropped.
	 */
	sock_close_now(z);
	return 0;
}

/** close(socket[, linger]) -> true */
int
lsock_close(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	int linger = lua_isnoneornil(L, 2) ? z->linger :
		     (int)luaL_checkinteger(L, 2);
	linger_for_close(z->s, linger);
	sock_close(z);
	return push_true(L);
}

int
lsock_closed(lua_State *L)
{
	struct zsock *z = check_obj(L, 1, SOCK_MT);
	lua_pushboolean(L, z->s == NULL);
	return 1;
}

#define ENDPOINT_FUNC(name)						\
int									\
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
int
lsock_wait(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	double deadline = luaL_checknumber(L, 2);
	int interest = luaL_checkinteger(L, 3);
	double backoff = luaL_optnumber(L, 4, 0);
	bool checked = lua_toboolean(L, 5);
	if (interest != ZMQ_POLLIN && interest != ZMQ_POLLOUT)
		return luaL_error(L, "zmq: bad wait interest %d", interest);
	if (sock_wait(z, deadline, interest, &backoff, checked, NULL, 0) != 0)
		return push_errno(L, errno);
	lua_pushboolean(L, 1);
	lua_pushnumber(L, backoff);
	return 2;
}

/** getopt(socket, id, type) -> value | nil, errno */
int
lsock_getopt(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	int id = luaL_checkinteger(L, 2);
	enum opt_type type = check_opt_type(L, 3);
	if (id == ZMQ_LINGER) {
		lua_pushinteger(L, z->linger);
		return 1;
	}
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
int
lsock_setopt(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	int id = luaL_checkinteger(L, 2);
	enum opt_type type = check_opt_type(L, 3);
	if (id == ZMQ_LINGER) {
		/* The user's, for a close that delivers: see zsock.linger. */
		int v = luaL_checkinteger(L, 4);
		if (v < -1)
			return push_errno(L, EINVAL);
		z->linger = v;
		return push_true(L);
	}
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
int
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
 * waits(socket) -> sleeps, backoffs: the times a fiber slept in sock_wait
 * on it, and of them in a backoff. Internal, for the tests of the wait
 * model.
 */
int
lsock_waits(lua_State *L)
{
	struct zsock *z = check_obj(L, 1, SOCK_MT);
	lua_pushnumber(L, z->waits);
	lua_pushnumber(L, z->backoffs);
	return 2;
}

/**
 * monitor(socket, endpoint | nil, events) -> true | nil, errno:
 * zmq_socket_monitor, a nil endpoint stops it.
 */
int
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

/**
 * native_linger(socket) -> ms | nil, errno: ZMQ_LINGER of the zmq socket
 * itself, not the user's (see zsock.linger). Internal, for the tests.
 */
int
lsock_native_linger(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	int linger;
	size_t size = sizeof(linger);
	if (zmq_getsockopt(z->s, ZMQ_LINGER, &linger, &size) != 0)
		return push_errno(L, zmq_errno());
	lua_pushinteger(L, linger);
	return 1;
}

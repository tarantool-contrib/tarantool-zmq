/*
 * zmq.lib: The module: luaopen_zmq_lib, its types, the helpers of the Lua
 * API.
 */
#include "internal.h"

/** Push nil and the errno; return 2. */
int
push_errno(lua_State *L, int err)
{
	lua_pushnil(L);
	lua_pushinteger(L, err);
	return 2;
}

int
push_true(lua_State *L)
{
	lua_pushboolean(L, 1);
	return 1;
}

/**
 * The object at idx: the userdata itself or the Lua wrapper table of it,
 * whose [1] is the userdata.
 */
void *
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

struct zsock *
check_sock(lua_State *L, int idx)
{
	struct zsock *z = check_obj(L, idx, SOCK_MT);
	if (z->s == NULL)
		luaL_error(L, "zmq: socket is closed");
	return z;
}

struct zctx *
check_ctx(lua_State *L, int idx)
{
	struct zctx *c = check_obj(L, idx, CTX_MT);
	if (c->ctx == NULL)
		luaL_error(L, "zmq: context is terminated");
	return c;
}

/** Push the userdata of the object at idx (it or its wrapper table). */
void
push_ud(lua_State *L, int idx)
{
	if (lua_type(L, idx) == LUA_TTABLE)
		lua_rawgeti(L, idx, 1);
	else
		lua_pushvalue(L, idx);
}

/** Make the userdata on top keep the object at idx alive. */
void
keep_alive(lua_State *L, int idx)
{
	lua_createtable(L, 1, 0);
	push_ud(L, idx);
	lua_rawseti(L, -2, 1);
	lua_setfenv(L, -2);
}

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
	} else if (luaL_testudata(L, 1, CHAN_MT)) {
		return lchan_tostring(L);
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
		{ "ctx_set_linger", lctx_set_linger },
		{ "proxy", lproxy_new },
		{ "proxy_command", lproxy_command },
		{ "proxy_stats", lproxy_stats },
		{ "proxy_stop", lproxy_stop },
		{ "proxy_is_running", lproxy_is_running },
		{ "proxy_test_delay", lproxy_test_delay },
		{ "proxy_test_stats_at_stop", lproxy_test_stats_at_stop },
		{ "chan_open", lchan_open },
		{ "chan_release", lchan_release },
		{ "chan_close", lchan_close },
		{ "chan_state", lchan_state },
		{ "chan_wait", lchan_wait },
		{ "chan_connect", lchan_connect },
		{ "chan_wake", lchan_wake },
		{ "chan_context", lchan_context },
		{ "chan_info", lchan_info },
		{ "chan_latest", lchan_latest },
		{ "chan_version", lchan_version },
		{ "chan_test_delay", lchan_test_delay },
		{ "chan_test_drain_on_connect", lchan_test_drain_on_connect },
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
		{ "waits", lsock_waits },
		{ "native_linger", lsock_native_linger },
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
	register_type(L, CHAN_MT, lchan_gc);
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
	push_fn(L, "chan_put", (void *)tntzmq_chan_put);
	lua_setfield(L, -2, "ffi");
	return 1;
}

/*
 * zmq.lib: The tables generated from zmq.h: options, socket types, monitor
 * events.
 */
#include "internal.h"

static const char *const type_names[] = {
	"int", "bool", "ms", "int64", "uint64", "string", "binary", "key",
};

#define OPT(name, type, mode) { #name, ZMQ_##name, type, mode },

const struct opt_def socket_opts[] = {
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

const struct opt_def context_opts[] = {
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

const struct named_int sock_types[] = {
	{ "pair", ZMQ_PAIR }, { "pub", ZMQ_PUB }, { "sub", ZMQ_SUB },
	{ "req", ZMQ_REQ }, { "rep", ZMQ_REP }, { "dealer", ZMQ_DEALER },
	{ "router", ZMQ_ROUTER }, { "pull", ZMQ_PULL }, { "push", ZMQ_PUSH },
	{ "xpub", ZMQ_XPUB }, { "xsub", ZMQ_XSUB }, { "stream", ZMQ_STREAM },
	{ NULL, 0 },
};

const struct named_int monitor_events[] = {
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
void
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
void
push_named_ints(lua_State *L, const struct named_int *t)
{
	lua_newtable(L);
	for (; t->name != NULL; t++) {
		lua_pushinteger(L, t->value);
		lua_setfield(L, -2, t->name);
	}
}

enum opt_type
check_opt_type(lua_State *L, int idx)
{
	const char *t = luaL_checkstring(L, idx);
	for (size_t i = 0; i < sizeof(type_names) / sizeof(type_names[0]); i++)
		if (strcmp(t, type_names[i]) == 0)
			return i;
	return luaL_error(L, "zmq: unknown option type '%s'", t);
}

/*
 * zmq.lib: Contexts: the process-wide registry of shared ones, the context
 * of a state, term and GC.
 */
#include "internal.h"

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

void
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
void *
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
long long
unique_id(void)
{
	static long long seq;
	return __atomic_add_fetch(&seq, 1, __ATOMIC_RELAXED);
}

/**
 * Close every socket of the context still open, with linger @a linger
 * (< -1: as the user set it on the socket; see linger_for_close).
 */
static void
ctx_close_sockets(struct zctx *c, int linger)
{
	while (c->socks != NULL) {
		struct zsock *z = c->socks;
		linger_for_close(z->s, linger >= -1 ? linger : z->linger);
		sock_close(z);
	}
}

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

void *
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
int
lctx_new(lua_State *L)
{
	size_t name_len = 0;
	const char *name = luaL_optlstring(L, 1, NULL, &name_len);
	/* Names are compared as C strings: one with a NUL is another. */
	if (name != NULL && (name_len == 0 || strlen(name) != name_len))
		return luaL_error(L, "zmq: a context name must be non-empty "
				  "and without NUL");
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
	/* NaN and the infinities fail both: they never reach an int. */
	if (!(linger == -1 || (linger >= 0 && linger <= LINGER_MAX)))
		return luaL_error(L, "zmq: linger must be -1 or a finite "
				  "number >= 0");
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

int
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
 * Not cancellable: the stops of the proxies are prompt, but the term
 * waits for the linger of the sockets (forever with -1); zmq/init.lua
 * raises FiberIsCancelled once it is done.
 */
int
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
int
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

int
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
int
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

/** The linger of the new sockets of the context, ms (-1: forever). */
int
ctx_linger_ms(struct zctx *c)
{
	pthread_mutex_lock(&registry_mutex);
	double linger = c->sh->linger;
	pthread_mutex_unlock(&registry_mutex);
	if (linger < 0)
		return -1;
	return (int)(linger * 1000 + 0.5);
}

/** linger(ctx) -> seconds: the linger of its new sockets. */
int
lctx_linger(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	pthread_mutex_lock(&registry_mutex);
	double linger = c->sh->linger;
	pthread_mutex_unlock(&registry_mutex);
	lua_pushnumber(L, linger);
	return 1;
}

/**
 * set_linger(ctx, seconds): the linger of its new sockets, for every
 * handle of the context (and every thread, for a named one).
 */
int
lctx_set_linger(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	double linger = luaL_checknumber(L, 2);
	/* NaN and the infinities fail both: they never reach an int. */
	if (!(linger == -1 || (linger >= 0 && linger <= LINGER_MAX)))
		return luaL_error(L, "zmq: linger must be -1 or a finite "
				  "number >= 0");
	pthread_mutex_lock(&registry_mutex);
	c->sh->linger = linger;
	pthread_mutex_unlock(&registry_mutex);
	return 0;
}

int
lctx_get(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	int rc = zmq_ctx_get(c->ctx, luaL_checkinteger(L, 2));
	if (rc == -1)
		return push_errno(L, zmq_errno());
	lua_pushinteger(L, rc);
	return 1;
}

int
lctx_set(lua_State *L)
{
	struct zctx *c = check_ctx(L, 1);
	int id = luaL_checkinteger(L, 2);
	int value = luaL_checkinteger(L, 3);
	if (zmq_ctx_set(c->ctx, id, value) != 0)
		return push_errno(L, zmq_errno());
	return push_true(L);
}

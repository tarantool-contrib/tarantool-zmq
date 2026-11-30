/*
 * zmq.lib: zmq.proxy_thread: zmq_proxy_steerable in a thread of its own.
 */
#include "internal.h"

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

bool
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
void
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
int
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

int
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
int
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
int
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
int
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

int
lproxy_is_running(lua_State *L)
{
	lua_pushboolean(L, !proxy_done(check_proxy(L, 1)));
	return 1;
}

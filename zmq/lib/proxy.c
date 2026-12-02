/*
 * zmq.lib: zmq.proxy_thread: a forwarding loop in a thread of its own.
 */
#include "internal.h"

/*
 * Not zmq_proxy_steerable: in libzmq 4.3.5 it sends to the capture socket
 * blocking, and forwards a burst of messages with blocking sends after one
 * check of POLLOUT, not reading its control meanwhile: a capture or a
 * destination that takes nothing more stalls it for good, and no command
 * stops it then (it also swaps PAUSE and RESUME). This loop:
 *  - polls the frontend, the backend and a wake-up pipe of the state, and
 *    reads its flags (stop, pause) at each turn and before each message: a
 *    stop is never refused, never lost, and takes effect at the next
 *    message (one in the middle is abandoned). Paused, it still looks at
 *    its sockets every PAUSED_CHECK ms: a shut down context ends it;
 *  - forwards a message only when ZMQ_EVENTS says that its source has one
 *    and its destination takes one, with ZMQ_DONTWAIT sends: no recv nor
 *    send relies on EAGAIN to learn the state of a socket. When a send is
 *    refused all the same (POLLOUT of a ROUTER with ROUTER_MANDATORY is any
 *    peer), the frame waits, and the direction retries after a backoff of
 *    1 ms doubling to 50 ms;
 *  - keeps the frames of a message together: a direction finishes the
 *    message it started before it yields its turn (BURST counts messages;
 *    the frames after the first are in the source already, and the HWM of
 *    the destination counts messages, so it takes them), and a pause takes
 *    effect between messages;
 *  - sends to the capture with ZMQ_DONTWAIT too, and the capture has one
 *    owner from the first frame of a message to its last: a message of the
 *    other direction meanwhile (when the owner is stopped in the middle of
 *    its message by a refused send) is not captured. Messages the capture
 *    does not get are dropped from it whole and counted,
 *    PS_CAPTURE_DROPPED; a capture that refuses a frame in the middle of a
 *    message (it should not: its HWM counts messages) cannot end it, and
 *    gets nothing more;
 *  - ends on a failure of a call (ETERM: the context is shut down), which
 *    stop() then returns, also when a stop was asked for meanwhile.
 * REQ and REP sockets are not for it (their recv and send alternate):
 * lproxy_new() refuses them.
 */

/** Messages a direction forwards before the loop looks round. */
#define BURST 1000
/* The backoff of a direction whose destination refused a frame, s. */
#define BACKOFF_MIN 0.001
#define BACKOFF_MAX 0.05
/** How often a paused proxy looks at its sockets, ms. */
#define PAUSED_CHECK 100

/** One direction of the proxy: from src to dst. */
struct pdir {
	void *src, *dst;
	/** 0: frontend to backend, 1: back. */
	int index;
	/** The counters, PS_*: frames and bytes in from src, out to dst. */
	int in, out;
	/** A frame received and not sent yet, with ZMQ_SNDMORE if more. */
	zmq_msg_t msg;
	bool pending, more;
	/** Frames of a message are on their way: the next follow first. */
	bool in_msg;
	/** This message is not captured: the rest of it is not sent. */
	bool cap_drop;
	double backoff, retry_at;
};

/** The capture, shared by the directions. */
struct pcap {
	void *s;
	/** The direction whose message it is in the middle of, or -1. */
	int owner;
	/** It refused a frame in the middle of a message: no more of it. */
	bool broken;
};

static void
stat_add(struct zproxy *p, int i, uint64_t n)
{
	__atomic_add_fetch(&p->stats[i], n, __ATOMIC_RELAXED);
}

/** Copy the frame just received to the capture, never waiting. */
static void
capture(struct zproxy *p, struct pcap *cap, struct pdir *d)
{
	bool first = !d->in_msg;
	if (first) {
		/*
		 * A new message: dropped whole if the capture is in the middle
		 * of a message of the other direction, or broken.
		 */
		d->cap_drop = cap->broken ||
			      (cap->owner >= 0 && cap->owner != d->index);
		if (d->cap_drop) {
			stat_add(p, PS_CAPTURE_DROPPED, 1);
			return;
		}
	} else if (d->cap_drop) {
		return;
	}
	zmq_msg_t c;
	zmq_msg_init(&c);
	zmq_msg_copy(&c, &d->msg);
	int flags = ZMQ_DONTWAIT | (d->more ? ZMQ_SNDMORE : 0);
	int rc;
	RETRY_EINTR(rc, zmq_msg_send(&c, cap->s, flags));
	if (rc >= 0) {
		cap->owner = d->more ? d->index : -1;
		return;
	}
	zmq_msg_close(&c);
	/*
	 * Full (or failed: the capture is an aside, the loop ends on the
	 * failures of the sockets it forwards): drop the message from it.
	 * Its HWM counts messages, so it refuses a first frame. One that
	 * refuses a later frame has a message it cannot end: given up.
	 */
	d->cap_drop = true;
	stat_add(p, PS_CAPTURE_DROPPED, 1); /* this message, once */
	if (!first) {
		cap->broken = true;
		cap->owner = -1;
	}
}

/** ZMQ_EVENTS of s: 0 or more of ZMQ_POLLIN, ZMQ_POLLOUT; -1 on a failure. */
int
events_of(void *s)
{
	int events = 0;
	size_t size = sizeof(events);
	int rc;
	RETRY_EINTR(rc, zmq_getsockopt(s, ZMQ_EVENTS, &events, &size));
	return rc != 0 ? -1 : events;
}

/**
 * Forward up to BURST messages from d->src to d->dst, finishing the one
 * started: the number of frames sent, or -1 with errno and *op. Before a
 * message, ZMQ_EVENTS says whether the source has one and the destination
 * takes one: *src_want, *dst_want get what to poll for then. *refused:
 * the destination refused a frame all the same (it waits in d->msg).
 */
static int
forward(struct zproxy *p, struct pcap *cap, struct pdir *d, const char **op,
	short *src_want, short *dst_want, bool *refused)
{
	int sent = 0, msgs = 0;
	*refused = false;
	for (;;) {
		/*
		 * A stop takes effect before the next frame, abandoning a
		 * message in the middle (the loop looks at it then).
		 */
		if (__atomic_load_n(&p->stop, __ATOMIC_ACQUIRE))
			break;
		if (!d->pending && !d->in_msg) {
			/* Between messages: a pause, and the burst ends. */
			if (msgs >= BURST ||
			    __atomic_load_n(&p->paused, __ATOMIC_RELAXED))
				break;
			int ev = events_of(d->dst);
			if (ev < 0)
				goto fail_events;
			if ((ev & ZMQ_POLLOUT) == 0) {
				*dst_want |= ZMQ_POLLOUT;
				break;
			}
			ev = events_of(d->src);
			if (ev < 0)
				goto fail_events;
			if ((ev & ZMQ_POLLIN) == 0) {
				*src_want |= ZMQ_POLLIN;
				break;
			}
		}
		if (!d->pending) {
			int rc;
			RETRY_EINTR(rc, zmq_msg_recv(&d->msg, d->src,
						     ZMQ_DONTWAIT));
			if (rc < 0) {
				/* A message comes whole: not in the middle. */
				if (zmq_errno() == EAGAIN && !d->in_msg) {
					*src_want |= ZMQ_POLLIN;
					break;
				}
				*op = "zmq_msg_recv";
				return -1;
			}
			d->pending = true;
			d->more = zmq_msg_more(&d->msg);
			stat_add(p, d->in, 1);
			stat_add(p, d->in + 1, zmq_msg_size(&d->msg));
			if (cap->s != NULL)
				capture(p, cap, d);
		}
		size_t size = zmq_msg_size(&d->msg);
		int flags = ZMQ_DONTWAIT | (d->more ? ZMQ_SNDMORE : 0);
		int rc;
		RETRY_EINTR(rc, zmq_msg_send(&d->msg, d->dst, flags));
		if (rc < 0) {
			if (zmq_errno() == EAGAIN) {
				*refused = true;
				break;
			}
			*op = "zmq_msg_send";
			return -1;
		}
		stat_add(p, d->out, 1);
		stat_add(p, d->out + 1, size);
		d->pending = false;
		d->in_msg = d->more;
		sent++;
		if (!d->more)
			msgs++;
	}
	return sent;
fail_events:
	*op = "zmq_getsockopt";
	return -1;
}

/** Read what the pipe has, not waiting. */
void
drain_fd(int fd)
{
	char buf[64];
	while (read(fd, buf, sizeof(buf)) > 0 || errno == EINTR)
		;
}

/** -1 with errno and *op when a socket fails (ETERM), 0 otherwise. */
static int
check_sockets(struct zproxy *p, const char **op)
{
	if (events_of(p->front) < 0 || events_of(p->back) < 0) {
		*op = "zmq_getsockopt";
		return -1;
	}
	return 0;
}

/**
 * The loop: 0 when stopped, or -1 with errno and *op on a failure of a
 * call into the sockets.
 */
static int
proxy_loop(struct zproxy *p, struct pdir *dirs, const char **op)
{
	struct pcap cap = { p->capture, -1, false };
	for (int i = 0; i < 2; i++)
		dirs[i].index = i;
	for (;;) {
		/* A stop after a shutdown says so: the failure, not a stop. */
		if (__atomic_load_n(&p->stop, __ATOMIC_ACQUIRE))
			return check_sockets(p, op);
		bool paused = __atomic_load_n(&p->paused, __ATOMIC_RELAXED);
		short want[2] = { 0, 0 }; /* of the frontend, the backend */
		double t = now(), wake_at = -1;
		bool progress = false, idle = true;
		for (int i = 0; i < 2; i++) {
			struct pdir *d = &dirs[i];
			/* The frontend is dirs[0].src, the backend dirs[1].src. */
			short *src_want = &want[i], *dst_want = &want[1 - i];
			if (paused && !d->pending && !d->in_msg)
				continue;
			idle = false;
			if (d->retry_at > t) {
				if (wake_at < 0 || d->retry_at < wake_at)
					wake_at = d->retry_at;
				continue;
			}
			if (d->pending || d->in_msg) {
				/* In the middle of a message: its destination. */
				int ev = events_of(d->dst);
				if (ev < 0) {
					*op = "zmq_getsockopt";
					return -1;
				}
				if ((ev & ZMQ_POLLOUT) == 0) {
					*dst_want |= ZMQ_POLLOUT;
					continue;
				}
			}
			bool refused;
			int sent = forward(p, &cap, d, op, src_want, dst_want,
					   &refused);
			if (sent < 0)
				return -1;
			if (sent > 0)
				progress = true;
			if (refused) {
				d->backoff = d->backoff == 0 ? BACKOFF_MIN :
					     d->backoff * 2 < BACKOFF_MAX ?
					     d->backoff * 2 : BACKOFF_MAX;
				d->retry_at = now() + d->backoff;
				if (wake_at < 0 || d->retry_at < wake_at)
					wake_at = d->retry_at;
			} else if (sent > 0) {
				d->backoff = 0;
			}
		}
		if (progress)
			continue;
		/*
		 * Paused with nothing on its way, the sockets are not polled:
		 * a shutdown of the context would go unseen. Look at them now
		 * and then.
		 */
		if (idle) {
			if (check_sockets(p, op) != 0)
				return -1;
			double at = now() + PAUSED_CHECK / 1000.0;
			if (wake_at < 0 || at < wake_at)
				wake_at = at;
		}
		zmq_pollitem_t items[3] = {
			{ NULL, p->wake_pipe[0], ZMQ_POLLIN, 0 },
		};
		int n = 1;
		void *socks[2] = { p->front, p->back };
		for (int i = 0; i < 2; i++) {
			if (want[i] == 0)
				continue;
			items[n].socket = socks[i];
			items[n].events = want[i];
			n++;
		}
		long timeout = -1;
		if (wake_at >= 0) {
			double ms = (wake_at - now()) * 1000;
			timeout = ms < 1 ? 1 : (long)ms + 1;
		}
		if (zmq_poll(items, n, timeout) < 0) {
			if (zmq_errno() == EINTR)
				continue;
			*op = "zmq_poll";
			return -1;
		}
		if (items[0].revents & ZMQ_POLLIN)
			drain_fd(p->wake_pipe[0]);
	}
}

static void
proxy_unref(struct zproxy *p)
{
	if (__atomic_sub_fetch(&p->refs, 1, __ATOMIC_ACQ_REL) > 0)
		return;
	for (int i = 0; i < 2; i++) {
		close(p->done_pipe[i]);
		close(p->wake_pipe[i]);
	}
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

/**
 * Close a socket of the thread with @a linger, < -1: @a own, the user's;
 * after a shutdown of the context, with 0 whatever it is (see
 * linger_for_close).
 */
static void
close_with_linger(void *s, int linger, int own)
{
	if (s == NULL)
		return;
	linger_for_close(s, linger >= -1 ? linger : own);
	zmq_close(s);
}

/** Write a byte to a pipe, not waiting: a wake-up. */
void
write_byte(int fd)
{
	ssize_t n;
	do {
		n = write(fd, "", 1);
	} while (n < 0 && errno == EINTR);
	/* EAGAIN: the pipe is full, so readable: what it is for. */
}

static void *
proxy_thread_f(void *arg)
{
	struct zproxy *p = arg;
	struct pdir dirs[2] = {
		{ .src = p->front, .dst = p->back,
		  .in = PS_FRONT_IN, .out = PS_BACK_OUT },
		{ .src = p->back, .dst = p->front,
		  .in = PS_BACK_IN, .out = PS_FRONT_OUT },
	};
	for (int i = 0; i < 2; i++)
		zmq_msg_init(&dirs[i].msg);
	const char *op = NULL;
	int err = proxy_loop(p, dirs, &op) == 0 ? 0 : zmq_errno();
	/* A frame taken and not sent: dropped (a message cut short is). */
	for (int i = 0; i < 2; i++)
		zmq_msg_close(&dirs[i].msg);
	pthread_mutex_lock(&p->mutex);
	int linger = p->close_linger;
	pthread_mutex_unlock(&p->mutex);
	/*
	 * Ended by a failure (a shutdown, EHOSTUNREACH of a ROUTER_MANDATORY,
	 * ...), not by a stop or a term: no explicit close, so no linger of
	 * the user; with -1 and a queue that never goes, a later term would
	 * wait for it forever.
	 */
	if (err != 0)
		linger = 0;
	close_with_linger(p->front, linger, p->front_linger);
	close_with_linger(p->back, linger, p->back_linger);
	close_with_linger(p->capture, linger, p->capture_linger);
	/*
	 * The reference to the context goes before the state learns that the
	 * thread is done: a state that waits for it, then drops its own, has
	 * the last one, and its term() waits for the linger of these sockets.
	 */
	void *ctx = shared_unref(p->sh);
	/* A test holds the end back: proxy_test_delay(). */
	int delay = __atomic_load_n(&p->exit_delay_ms, __ATOMIC_RELAXED);
	if (delay > 0) {
		struct timespec ts = { delay / 1000, delay % 1000 * 1000000L };
		while (nanosleep(&ts, &ts) != 0 && errno == EINTR)
			;
	}
	pthread_mutex_lock(&p->mutex);
	p->done = true;
	p->err = err;
	p->op = op;
	pthread_mutex_unlock(&p->mutex);
	write_byte(p->done_pipe[1]);
	/* The last user of the context (the state gave it up): wait here. */
	if (ctx != NULL)
		ctx_term_thread(ctx);
	proxy_unref(p);
	return NULL;
}

/** How often a cancelled fiber that must wait for the thread looks, s. */
#define CANCELLED_POLL 0.002

/**
 * Wait (yielding) until the thread ends: 0, or -1 and ECANCELED when
 * @a cancellable and the fiber is cancelled. A stop takes effect at the
 * next message of the loop, then the thread closes its sockets.
 */
static int
proxy_wait_done(struct zproxy *p, bool cancellable)
{
	while (!proxy_done(p)) {
		if (!fiber_is_cancelled()) {
			coio_wait(p->done_pipe[0], COIO_READ, TIMEOUT_INFINITY);
			continue;
		}
		if (cancellable) {
			errno = ECANCELED;
			return -1;
		}
		/*
		 * coio_wait returns at once in a cancelled fiber, without a
		 * yield: going round it would take the cord. A sleep yields.
		 */
		fiber_sleep(CANCELLED_POLL);
	}
	return 0;
}

/** Ask the thread to stop: a flag and a wake-up, which cannot be lost. */
static void
proxy_request_stop(struct zproxy *p)
{
	p->stopping = true;
	__atomic_store_n(&p->stop, 1, __ATOMIC_SEQ_CST);
	/*
	 * What was forwarded when the flag was set, for the tests. The
	 * counters are relaxed: on a weakly ordered CPU (arm64) the snapshot
	 * may miss a frame the thread counted around the store; the tests
	 * allow for that.
	 */
	__atomic_thread_fence(__ATOMIC_SEQ_CST);
	for (int i = 0; i < PS_COUNT; i++)
		p->stats_at_stop[i] = __atomic_load_n(&p->stats[i],
						      __ATOMIC_RELAXED);
	write_byte(p->wake_pipe[1]);
}

/**
 * Stop the thread for good, the sockets closed with @a linger (< -1: as
 * the user set it on each); with @a wait, wait (yielding) until it ends, cancelled or not: a
 * term that returned before would leave the term to the thread. The stop
 * takes effect at the next message, the close of the sockets does not
 * wait (their linger is for the term of the context).
 */
void
proxy_give_up(struct zproxy *p, int linger, bool wait)
{
	/* The finalizer of the proxy may run while this fiber waits. */
	__atomic_add_fetch(&p->refs, 1, __ATOMIC_RELAXED);
	pthread_mutex_lock(&p->mutex);
	p->close_linger = linger;
	pthread_mutex_unlock(&p->mutex);
	proxy_request_stop(p);
	if (wait)
		proxy_wait_done(p, false);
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

/** A proxy that takes commands: not stopped, not ended. */
static struct zproxy *
check_proxy_running(lua_State *L, int idx)
{
	struct zproxy *p = check_proxy(L, idx);
	if (p->stopping || proxy_done(p))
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

/** A pipe, both ends non-blocking and close-on-exec: 0 or -1 and errno. */
int
make_pipe(int fds[2])
{
	if (pipe(fds) != 0)
		return -1;
	for (int i = 0; i < 2; i++) {
		fcntl(fds[i], F_SETFD, FD_CLOEXEC);
		fcntl(fds[i], F_SETFL, O_NONBLOCK);
	}
	return 0;
}

/**
 * proxy(frontend, backend[, capture]) -> proxy | nil, errno: start the
 * loop over the sockets in a thread; they are its from now on (closed for
 * the state).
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
	/*
	 * A REQ or a REP alternates recv and send (EFSM otherwise): the loop
	 * forwards whatever comes, as zmq_proxy does, which is not for them.
	 */
	struct zsock *all[3] = { front, back, cap };
	for (int i = 0; i < 3; i++) {
		if (all[i] == NULL)
			continue;
		int type = 0;
		size_t size = sizeof(type);
		int rc;
		RETRY_EINTR(rc, zmq_getsockopt(all[i]->s, ZMQ_TYPE, &type, &size));
		if (rc == 0 && (type == ZMQ_REQ || type == ZMQ_REP))
			return luaL_error(L, "zmq: proxy: REQ and REP sockets "
					  "cannot be proxied: use ROUTER and "
					  "DEALER");
	}
	/* Their fds are the thread's from now on: none may be watched. */
	if (front->waiters != NULL || back->waiters != NULL ||
	    (cap != NULL && cap->waiters != NULL))
		return luaL_error(L, "zmq: proxy: a fiber waits on a socket");
	struct zproxy **pp = lua_newuserdata(L, sizeof(*pp));
	*pp = NULL;
	luaL_getmetatable(L, PROXY_MT);
	lua_setmetatable(L, -2);
	/* The proxy keeps the context of the state alive, as its sockets did. */
	push_ud(L, 1);
	lua_getfenv(L, -1);
	lua_rawgeti(L, -1, 1);
	lua_replace(L, 1);
	lua_pop(L, 2);
	keep_alive(L, 1);

	struct zproxy *p = calloc(1, sizeof(*p));
	if (p == NULL)
		return push_errno(L, ENOMEM);
	if (make_pipe(p->done_pipe) != 0) {
		int err = errno;
		free(p);
		return push_errno(L, err);
	}
	if (make_pipe(p->wake_pipe) != 0) {
		int err = errno;
		close(p->done_pipe[0]);
		close(p->done_pipe[1]);
		free(p);
		return push_errno(L, err);
	}
	pthread_mutex_init(&p->mutex, NULL);
	p->close_linger = -2;
	p->front = front->s;
	p->back = back->s;
	p->capture = cap != NULL ? cap->s : NULL;
	p->front_linger = front->linger;
	p->back_linger = back->linger;
	p->capture_linger = cap != NULL ? cap->linger : 0;
	p->sh = c->sh;
	shared_ref(p->sh);
	p->refs = 2; /* the thread and the Lua object */
	pthread_t t;
	pthread_attr_t attr;
	pthread_attr_init(&attr);
	pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
	int rc = pthread_create(&t, &attr, proxy_thread_f, p);
	pthread_attr_destroy(&attr);
	if (rc != 0) {
		/* The state holds a reference: never the last. */
		(void)shared_unref(p->sh);
		p->refs = 1;
		proxy_unref(p);
		return push_errno(L, rc);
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
	if (!proxy_done(p))
		proxy_give_up(p, 0, false);
	proxy_unref(p);
	return 0;
}

/** command(proxy, 'pause' | 'resume') -> true */
int
lproxy_command(lua_State *L)
{
	struct zproxy *p = check_proxy_running(L, 1);
	const char *cmd = luaL_checkstring(L, 2);
	bool pause = strcmp(cmd, "pause") == 0;
	if (!pause && strcmp(cmd, "resume") != 0)
		return luaL_error(L, "zmq: unknown proxy command '%s'", cmd);
	__atomic_store_n(&p->paused, pause ? 1 : 0, __ATOMIC_RELAXED);
	write_byte(p->wake_pipe[1]);
	return push_true(L);
}

/**
 * stats(proxy) -> the PS_* counters: of the frontend, then of the
 * backend, frames received, bytes received, frames sent, bytes sent; the
 * messages the capture dropped.
 */
int
lproxy_stats(lua_State *L)
{
	struct zproxy *p = check_proxy(L, 1);
	for (int i = 0; i < PS_COUNT; i++)
		lua_pushnumber(L, (double)__atomic_load_n(&p->stats[i],
							  __ATOMIC_RELAXED));
	return PS_COUNT;
}

/**
 * stop(proxy) -> true | nil, errno, op: stop the thread and wait
 * (yielding) until it ends. The errno and the call are those of the
 * failure that ended the proxy by itself, or ECANCELED (the thread stops
 * all the same).
 */
int
lproxy_stop(lua_State *L)
{
	struct zproxy *p = check_proxy(L, 1);
	if (!p->stopping)
		proxy_request_stop(p);
	if (proxy_wait_done(p, true) != 0)
		return push_errno(L, errno);
	proxy_unlink(p);
	if (p->err != 0) {
		lua_pushnil(L);
		lua_pushinteger(L, p->err);
		lua_pushstring(L, p->op != NULL ? p->op : "zmq_proxy");
		return 3;
	}
	return push_true(L);
}

/**
 * test_delay(proxy, seconds): the thread sleeps that long after its loop,
 * before it says done. Internal, for the tests of the waits for it.
 */
int
lproxy_test_delay(lua_State *L)
{
	struct zproxy *p = check_proxy(L, 1);
	double delay = luaL_checknumber(L, 2);
	if (!(delay >= 0 && delay <= 10))
		return luaL_error(L, "zmq: proxy_test_delay: 0 to 10 seconds");
	__atomic_store_n(&p->exit_delay_ms, (int)(delay * 1000),
			 __ATOMIC_RELAXED);
	return 0;
}

/**
 * test_stats_at_stop(proxy) -> the PS_* counters as they were when the
 * stop flag was set, in the order of stats(). Internal, for the tests.
 */
int
lproxy_test_stats_at_stop(lua_State *L)
{
	struct zproxy *p = check_proxy(L, 1);
	for (int i = 0; i < PS_COUNT; i++)
		lua_pushnumber(L, (double)p->stats_at_stop[i]);
	return PS_COUNT;
}

int
lproxy_is_running(lua_State *L)
{
	lua_pushboolean(L, !proxy_done(check_proxy(L, 1)));
	return 1;
}

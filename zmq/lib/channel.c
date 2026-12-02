/*
 * zmq.lib: Channels (zmq.channel, zmq/channel.lua): the process-wide
 * registry of named channels, the broker thread of each, the part of a
 * channel in one Lua state, and the fast path of put.
 *
 * A channel is a broker thread over three sockets of a private context
 * (anonymous, for the life of the process, no I/O thread: inproc only),
 * bound to endpoints of its own id, never reused:
 *  - front, a PULL: every producer (a PUSH of each state that puts, queue
 *    and broadcast) sends to it;
 *  - back, a PUSH (queue) or an XPUB (broadcast, latest): the consumers (a
 *    PULL, or a SUB, of each state that gets) connect to it;
 *  - ctl, which sends nothing: every consumer connects to it too, and its
 *    close is what wakes them all once the channel is drained.
 * Every frame has a kind byte first: KIND_DATA and the value of the codec,
 * KIND_WELCOME, the welcome message of the XPUB: a consumer that has one is
 * subscribed, or KIND_TICK (latest).
 *
 * latest keeps no value in a pipe: a put writes its value into zchan.lv
 * itself, over the one before, with a new version, and sets
 * zchan.tick_pending, poking the broker if it was not set; the broker
 * clears the flag and sends a tick to the XPUB (one for any number of
 * puts). A consumer takes the value when its version is newer than the
 * one its state took last (lchan_latest), and waits for a tick otherwise
 * (one it drained before it looked, or one after: no wake-up is lost; a
 * tick an XPUB drops for a full pipe has one pending before it). So a get
 * that starts after a put returned sees that value or a newer one, and
 * the memory is one value whatever the producers do. It is also the
 * last-value cache: a new subscriber takes the value at once. Not
 * ZMQ_CONFLATE: in libzmq 4.3.5 a conflating inproc pipe can hide its
 * newest value until the next write (dbuffer_t::write() moves it to the
 * readable slot only if its try_lock() does not meet the reader; a C
 * repro with a conflating PUSH racing a PULL saw the last of 20000 values
 * unreadable in 6 of 200 rounds), and the close of a writer replaces the
 * unread value by the delimiter.
 *
 * Closing (Go-style): ch:close() in any state sets CHAN_CLOSED and wakes
 * the broker. A put checks the flag with its zchan_local.active set, from
 * before the check to after its send (or its write of zchan.lv): once the
 * broker has seen the flag and no active put (under chan_mutex), no state
 * sends to the front (or writes the value) any more, and what was sent is
 * visible to a recv of the front (the send flushed it, and its command,
 * before active went 0). So the front is
 * drained once a recv of it fails after that, and the broker reads it
 * whole from the close on (it is finite then): the producers waiting in
 * put on a full pipe wake up (the reads send them activate_write) and
 * raise. A put that ends with the flag set pokes the broker. When the
 * front is drained and every message is forwarded, the broker sets
 * CHAN_DRAINED, then closes ctl: the pipe of ctl of each consumer ends,
 * which wakes its fibers; a consumer whose socket has nothing more to read
 * and sees CHAN_DRAINED reports the end (EPIPE). The back is closed only
 * when the channel is freed: a consumer still reads what is in its pipe.
 * The states connect to the broker under chan_mutex, and the broker closes
 * front and ctl under it (see broker_f). The name is free once the channel
 * is drained.
 *
 * Lifetime: a zchan is referenced by the registry (until drained), by its
 * broker thread (until it ends) and by the zchan_local of each state that
 * opened it (until that state releases it or ends). An open channel lives
 * for the life of the process.
 */
#include "internal.h"

enum { CHAN_QUEUE, CHAN_BROADCAST, CHAN_LATEST };

static const char *const mode_names[] = {
	"queue", "broadcast", "latest", NULL,
};

/* zchan.state */
enum { CHAN_CLOSED = 1, CHAN_DRAINED = 2 };

/* The kind byte of a frame. */
#define KIND_DATA 'd'
#define KIND_WELCOME 'w'
#define KIND_TICK 't'

#define CODEC_MAX 16

/**
 * The bound of a size (and of a prefetch, zmq/channel.lua): libzmq 4.3.5
 * adds the HWMs of both ends of an inproc pipe as ints.
 */
#define CHAN_MAX_SIZE (1 << 30)

/** Messages the broker moves in a row before it looks round. */
#define CHAN_BURST 1000

/* The options of the private context. */
#define CHAN_MAX_SOCKETS 16384

struct zchan_local;

struct zchan {
	/* {{{ Immutable */
	char *name;
	int mode;
	int size;
	char codec[CODEC_MAX];
	/** The endpoints are named after it: never the same twice. */
	long long id;
	/** A byte to [1] wakes the broker. Closed when the zchan is freed. */
	int wake_pipe[2];
	/* }}} */
	/** Atomic: CHAN_CLOSED, CHAN_DRAINED. */
	int state;
	/* {{{ Under chan_mutex */
	int refs;
	/** In the registry: the name is taken. */
	bool linked;
	/** The parts of it in the Lua states that opened it. */
	struct zchan_local *locals;
	struct zchan *next;
	/* }}} */
	/*
	 * The sockets of the broker: front and ctl are its until it ends,
	 * back stays open until the zchan is freed.
	 */
	void *front, *back, *ctl;
	/** The failure that ended the broker, if any (tests: chan_info). */
	int err;
	const char *op;
	/*
	 * latest: the newest value (a frame of KIND_DATA) and its version,
	 * 0 before the first, under lv_mutex.
	 */
	pthread_mutex_t lv_mutex;
	zmq_msg_t lv;
	uint64_t lv_version;
	/** Atomic, latest: a value is put that the broker has sent no tick for. */
	int tick_pending;
	/** Atomic: ms the broker sleeps before its next turn (tests). */
	int test_delay_ms;
	/**
	 * Atomic: TEST_DRAIN_AFTER_OUT: the next connect to "out" waits for
	 * the drain after it; TEST_DRAIN_BEFORE_CTL: the next connect to
	 * "ctl" waits for it before (tests: lchan_test_drain_on_connect).
	 */
	int test_drain_on_connect;
};

/**
 * A channel in one Lua state (the userdata of lib.chan_open). Its address
 * is what the fast path takes.
 */
struct zchan_local {
	/** NULL once released. */
	struct zchan *ch;
	/**
	 * Atomic: a put of this state is between its check of CHAN_CLOSED
	 * and the end of its send. A put never yields: one at a time.
	 */
	int active;
	/* Under chan_mutex. */
	struct zchan_local *prev, *next;
};

static pthread_mutex_t chan_mutex = PTHREAD_MUTEX_INITIALIZER;
/** The channels whose name is taken. */
static struct zchan *channels;
/** The private context of the channels, made by the first user. */
static struct zshared *chan_sh;

/** The private context, made if there is none. Under chan_mutex. */
static struct zshared *
chan_shared(int *err)
{
	if (chan_sh != NULL)
		return chan_sh;
	struct zshared *sh = calloc(1, sizeof(*sh));
	void *ctx = sh != NULL ? zmq_ctx_new() : NULL;
	if (ctx == NULL) {
		*err = sh != NULL ? zmq_errno() : ENOMEM;
		free(sh);
		return NULL;
	}
	/* inproc only: no I/O thread. */
	zmq_ctx_set(ctx, ZMQ_IO_THREADS, 0);
	int limit = zmq_ctx_get(ctx, ZMQ_SOCKET_LIMIT);
	zmq_ctx_set(ctx, ZMQ_MAX_SOCKETS, limit > 0 && limit < CHAN_MAX_SOCKETS ?
		    limit : CHAN_MAX_SOCKETS);
	sh->ctx = ctx;
	sh->linger = 0;
	/* The reference of the registry: it is never terminated. */
	sh->refs = 1;
	chan_sh = sh;
	return sh;
}

/**
 * The channel of that name, not drained, or NULL. Under chan_mutex. A
 * drained one frees its name: its broker unlinks it right after.
 */
static struct zchan *
chan_find(const char *name)
{
	for (struct zchan *ch = channels; ch != NULL; ch = ch->next) {
		if (strcmp(ch->name, name) == 0 &&
		    (__atomic_load_n(&ch->state, __ATOMIC_SEQ_CST) &
		     CHAN_DRAINED) == 0)
			return ch;
	}
	return NULL;
}

/** Under chan_mutex. */
static void
chan_unlink(struct zchan *ch)
{
	if (!ch->linked)
		return;
	for (struct zchan **p = &channels; *p != NULL; p = &(*p)->next) {
		if (*p == ch) {
			*p = ch->next;
			break;
		}
	}
	ch->next = NULL;
	ch->linked = false;
	ch->refs--;
}

static void
close_socket(void **s)
{
	if (*s != NULL) {
		zmq_close(*s);
		*s = NULL;
	}
}

/** Free a channel nobody references: never waits (the linger is 0). */
static void
chan_free(struct zchan *ch)
{
	close_socket(&ch->front);
	close_socket(&ch->back);
	close_socket(&ch->ctl);
	for (int i = 0; i < 2; i++)
		if (ch->wake_pipe[i] >= 0)
			close(ch->wake_pipe[i]);
	zmq_msg_close(&ch->lv);
	pthread_mutex_destroy(&ch->lv_mutex);
	free(ch->name);
	free(ch);
}

static void
chan_poke(struct zchan *ch)
{
	write_byte(ch->wake_pipe[1]);
}

/* {{{ The broker */

/** A FIFO of messages: the broker holds one, or what the front had. */
struct mqueue {
	zmq_msg_t *v;
	size_t head, len, cap;
};

static zmq_msg_t *
mqueue_front(struct mqueue *q)
{
	return &q->v[q->head];
}

/** Move @a m to the end: 0, or -1 when out of memory (m is kept). */
static int
mqueue_push(struct mqueue *q, zmq_msg_t *m)
{
	if (q->len == q->cap) {
		size_t cap = q->cap == 0 ? 16 : q->cap * 2;
		zmq_msg_t *v = malloc(cap * sizeof(*v));
		if (v == NULL)
			return -1;
		for (size_t i = 0; i < q->len; i++) {
			zmq_msg_t *old = &q->v[(q->head + i) % q->cap];
			zmq_msg_init(&v[i]);
			zmq_msg_move(&v[i], old);
			zmq_msg_close(old);
		}
		free(q->v);
		q->v = v;
		q->head = 0;
		q->cap = cap;
	}
	zmq_msg_t *slot = &q->v[(q->head + q->len) % q->cap];
	zmq_msg_init(slot);
	zmq_msg_move(slot, m);
	q->len++;
	return 0;
}

static void
mqueue_pop(struct mqueue *q)
{
	zmq_msg_close(mqueue_front(q));
	q->head = (q->head + 1) % q->cap;
	q->len--;
}

static void
mqueue_destroy(struct mqueue *q)
{
	while (q->len > 0)
		mqueue_pop(q);
	free(q->v);
}

/**
 * Whether no put of any state is between its check of CHAN_CLOSED and the
 * end of its send (see zchan_local.active).
 */
static bool
chan_quiet(struct zchan *ch)
{
	bool quiet = true;
	pthread_mutex_lock(&chan_mutex);
	for (struct zchan_local *l = ch->locals; l != NULL; l = l->next) {
		if (__atomic_load_n(&l->active, __ATOMIC_SEQ_CST) != 0) {
			quiet = false;
			break;
		}
	}
	pthread_mutex_unlock(&chan_mutex);
	return quiet;
}

/**
 * Read the front: one message while the channel is open (the broker holds
 * at most one: the HWMs make the capacity), everything once it is closed.
 * 0 when it read what it could, 1 when the front had nothing more, -1 and
 * errno on a failure.
 */
static int
take_front(struct zchan *ch, struct mqueue *q, bool closing, bool *progress)
{
	for (int n = 0; n < CHAN_BURST && (closing || q->len == 0); n++) {
		zmq_msg_t m;
		zmq_msg_init(&m);
		int rc;
		RETRY_EINTR(rc, zmq_msg_recv(&m, ch->front, ZMQ_DONTWAIT));
		if (rc < 0) {
			int err = zmq_errno();
			zmq_msg_close(&m);
			if (err == EAGAIN)
				return 1;
			errno = err;
			return -1;
		}
		if (mqueue_push(q, &m) != 0) {
			zmq_msg_close(&m);
			errno = ENOMEM;
			return -1;
		}
		*progress = true;
	}
	return 0;
}

/**
 * latest: a tick to the XPUB if a value was put since the last one: 0 when
 * it sent one (or the XPUB dropped it), 1 when there was none to send, -1
 * and errno on a failure.
 */
static int
take_latest(struct zchan *ch, bool *progress)
{
	if (__atomic_exchange_n(&ch->tick_pending, 0, __ATOMIC_SEQ_CST) == 0)
		return 1;
	char tick = KIND_TICK;
	int rc;
	RETRY_EINTR(rc, zmq_send(ch->back, &tick, 1, ZMQ_DONTWAIT));
	if (rc < 0 && zmq_errno() != EAGAIN) {
		errno = zmq_errno();
		return -1;
	}
	*progress = true;
	return 0;
}

/** Send what the broker holds to the back while it takes it: 0 or -1. */
static int
give_back(struct zchan *ch, struct mqueue *q, bool *progress)
{
	for (int n = 0; n < CHAN_BURST && q->len > 0; n++) {
		zmq_msg_t *m = mqueue_front(q);
		int rc;
		if (ch->mode == CHAN_QUEUE) {
			int ev = events_of(ch->back);
			if (ev < 0)
				return -1;
			if ((ev & ZMQ_POLLOUT) == 0)
				break;
		}
		RETRY_EINTR(rc, zmq_msg_send(m, ch->back, ZMQ_DONTWAIT));
		if (rc < 0) {
			if (zmq_errno() == EAGAIN)
				break;
			return -1;
		}
		mqueue_pop(q);
		*progress = true;
	}
	return 0;
}

/** Drop what the XPUB received: the (un)subscriptions. 0 or -1. */
static int
drop_subscriptions(struct zchan *ch)
{
	for (int n = 0; n < CHAN_BURST; n++) {
		zmq_msg_t m;
		zmq_msg_init(&m);
		int rc;
		RETRY_EINTR(rc, zmq_msg_recv(&m, ch->back, ZMQ_DONTWAIT));
		int err = zmq_errno();
		zmq_msg_close(&m);
		if (rc < 0) {
			if (err == EAGAIN)
				return 0;
			errno = err;
			return -1;
		}
	}
	return 0;
}

/** The loop of the broker: 0 once the channel is drained, -1 on a failure. */
static int
broker_loop(struct zchan *ch, struct mqueue *q, const char **op)
{
	bool fanout = ch->mode != CHAN_QUEUE;
	/* No put will send any more (see chan_quiet). */
	bool quiet = false;
	/* The front is drained for good. */
	bool final = false;
	for (;;) {
		int state = __atomic_load_n(&ch->state, __ATOMIC_SEQ_CST);
		bool closing = (state & CHAN_CLOSED) != 0;
		if (closing && !quiet)
			quiet = chan_quiet(ch);
		bool progress = false;
		int delay = __atomic_exchange_n(&ch->test_delay_ms, 0,
						__ATOMIC_RELAXED);
		if (delay > 0) {
			struct timespec ts = { delay / 1000,
					       delay % 1000 * 1000000L };
			while (nanosleep(&ts, &ts) != 0 && errno == EINTR)
				;
		}
		if (!final) {
			int rc = ch->mode == CHAN_LATEST ?
				 take_latest(ch, &progress) :
				 take_front(ch, q, closing, &progress);
			if (rc < 0) {
				*op = "zmq_msg_recv";
				return -1;
			}
			/* Quiet before this read: nothing comes after it. */
			if (rc == 1 && quiet)
				final = true;
		}
		if (give_back(ch, q, &progress) != 0) {
			*op = "zmq_msg_send";
			return -1;
		}
		if (fanout && drop_subscriptions(ch) != 0) {
			*op = "zmq_msg_recv";
			return -1;
		}
		if (final && q->len == 0)
			return 0;
		if (progress)
			continue;
		zmq_pollitem_t items[3] = {
			{ NULL, ch->wake_pipe[0], ZMQ_POLLIN, 0 },
		};
		int n = 1;
		if (!final && ch->mode != CHAN_LATEST &&
		    (closing || q->len == 0)) {
			items[n].socket = ch->front;
			items[n].events = ZMQ_POLLIN;
			n++;
		}
		short back = fanout ? ZMQ_POLLIN :
			     q->len > 0 ? ZMQ_POLLOUT : 0;
		if (back != 0) {
			items[n].socket = ch->back;
			items[n].events = back;
			n++;
		}
		if (zmq_poll(items, n, -1) < 0) {
			if (zmq_errno() == EINTR)
				continue;
			*op = "zmq_poll";
			return -1;
		}
		if (items[0].revents & ZMQ_POLLIN)
			drain_fd(ch->wake_pipe[0]);
	}
}

static void *
broker_f(void *arg)
{
	struct zchan *ch = arg;
	/* Named for ps and the tests: at most 15 characters. */
#ifdef __APPLE__
	pthread_setname_np("zmq-channel");
#else
	pthread_setname_np(pthread_self(), "zmq-channel");
#endif
	struct mqueue q = { NULL, 0, 0, 0 };
	const char *op = NULL;
	/*
	 * A failure is not expected (the context is never shut down): the
	 * getters of every state are let go then, what the broker held is
	 * lost. Not logged: say() is not for a thread of no cord.
	 */
	if (broker_loop(ch, &q, &op) != 0) {
		ch->err = zmq_errno();
		ch->op = op;
	}
	mqueue_destroy(&q);
	/*
	 * Under chan_mutex, as the connects of the states (lchan_connect): in
	 * libzmq 4.3.5 an inproc connect that races the close of the bound
	 * socket in another thread can leave that socket never destroyed (a
	 * C repro leaked one in about 6% of 2000 rounds). The flag first: a
	 * consumer woken by the close of ctl sees it, and no state connects
	 * to a channel drained.
	 */
	pthread_mutex_lock(&chan_mutex);
	__atomic_or_fetch(&ch->state, CHAN_DRAINED | CHAN_CLOSED,
			  __ATOMIC_SEQ_CST);
	close_socket(&ch->ctl);
	close_socket(&ch->front);
	chan_unlink(ch);
	bool last = --ch->refs == 0;
	pthread_mutex_unlock(&chan_mutex);
	if (last)
		chan_free(ch);
	return NULL;
}

/* }}} */

static int
set_int(void *s, int option, int value)
{
	int rc;
	RETRY_EINTR(rc, zmq_setsockopt(s, option, &value, sizeof(value)));
	return rc;
}

/**
 * A new channel with its broker running, linked in the registry, with no
 * local reference yet: NULL and *err on a failure. Under chan_mutex.
 */
static struct zchan *
chan_new(const char *name, int mode, int size, const char *codec, int *err)
{
	struct zshared *sh = chan_shared(err);
	if (sh == NULL)
		return NULL;
	struct zchan *ch = calloc(1, sizeof(*ch));
	if (ch == NULL || (ch->name = strdup(name)) == NULL) {
		free(ch);
		*err = ENOMEM;
		return NULL;
	}
	ch->mode = mode;
	ch->size = size;
	snprintf(ch->codec, sizeof(ch->codec), "%s", codec);
	ch->id = unique_id();
	ch->wake_pipe[0] = ch->wake_pipe[1] = -1;
	pthread_mutex_init(&ch->lv_mutex, NULL);
	zmq_msg_init(&ch->lv);
	if (make_pipe(ch->wake_pipe) != 0) {
		*err = errno;
		goto fail;
	}
	bool fanout = mode != CHAN_QUEUE;
	ch->front = zmq_socket(sh->ctx, ZMQ_PULL);
	ch->back = zmq_socket(sh->ctx, fanout ? ZMQ_XPUB : ZMQ_PUSH);
	ch->ctl = zmq_socket(sh->ctx, fanout ? ZMQ_PUB : ZMQ_PUSH);
	if (ch->front == NULL || ch->back == NULL || ch->ctl == NULL)
		goto fail_zmq;
	void *socks[3] = { ch->front, ch->back, ch->ctl };
	static const char *const suffix[3] = { "in", "out", "ctl" };
	for (int i = 0; i < 3; i++) {
		if (set_int(socks[i], ZMQ_LINGER, 0) != 0)
			goto fail_zmq;
	}
	/*
	 * The broker holds one message: the capacity is in the pipes of the
	 * states (sndhwm of a producer, rcvhwm of a consumer), as inproc
	 * adds the HWMs of both ends.
	 */
	if (set_int(ch->front, ZMQ_RCVHWM, 1) != 0 ||
	    set_int(ch->back, ZMQ_SNDHWM, 1) != 0)
		goto fail_zmq;
	if (fanout) {
		char welcome = KIND_WELCOME;
		int rc;
		RETRY_EINTR(rc, zmq_setsockopt(ch->back, ZMQ_XPUB_WELCOME_MSG,
					       &welcome, 1));
		if (rc != 0)
			goto fail_zmq;
	}
	for (int i = 0; i < 3; i++) {
		char endpoint[64];
		snprintf(endpoint, sizeof(endpoint),
			 "inproc://tarantool-zmq.channel.%lld.%s", ch->id,
			 suffix[i]);
		int rc;
		RETRY_EINTR(rc, zmq_bind(socks[i], endpoint));
		if (rc != 0)
			goto fail_zmq;
	}
	/* The registry and the broker. */
	ch->refs = 2;
	pthread_t t;
	pthread_attr_t attr;
	pthread_attr_init(&attr);
	pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
	int rc = pthread_create(&t, &attr, broker_f, ch);
	pthread_attr_destroy(&attr);
	if (rc != 0) {
		*err = rc;
		goto fail;
	}
	ch->linked = true;
	ch->next = channels;
	channels = ch;
	return ch;
fail_zmq:
	*err = zmq_errno();
fail:
	chan_free(ch);
	return NULL;
}

static struct zchan_local *
check_local(lua_State *L, int idx)
{
	return check_obj(L, idx, CHAN_MT);
}

/** The index of a mode name, -1 for nil; raises on another. */
static int
check_mode(lua_State *L, int idx)
{
	if (lua_isnoneornil(L, idx))
		return -1;
	return luaL_checkoption(L, idx, NULL, mode_names);
}

/**
 * chan_open(name, mode | nil, size | nil, codec | nil, default_mode,
 *           default_size, default_codec)
 *   -> local, mode, size, codec, id
 *    | nil, errno
 *    | nil, option, value (an option given differs from the channel's)
 * The channel of that name, a new one with the options given (and the
 * defaults for the others) if there is none or it is drained; a local
 * reference of this state to it.
 */
int
lchan_open(lua_State *L)
{
	size_t name_len;
	const char *name = luaL_checklstring(L, 1, &name_len);
	if (name_len == 0 || strlen(name) != name_len)
		return luaL_error(L, "zmq: a channel name must be non-empty "
				  "and without NUL");
	int mode = check_mode(L, 2);
	int size = luaL_optinteger(L, 3, -1);
	const char *codec = luaL_optstring(L, 4, NULL);
	int def_mode = luaL_checkoption(L, 5, NULL, mode_names);
	int def_size = luaL_checkinteger(L, 6);
	const char *def_codec = luaL_checkstring(L, 7);
	if ((codec != NULL && strlen(codec) >= CODEC_MAX) ||
	    strlen(def_codec) >= CODEC_MAX)
		return luaL_error(L, "zmq: bad channel codec");
	if (size > CHAN_MAX_SIZE || def_size < 1 || def_size > CHAN_MAX_SIZE)
		return luaL_error(L, "zmq: bad channel size");
	struct zchan_local *l = lua_newuserdata(L, sizeof(*l));
	memset(l, 0, sizeof(*l));
	luaL_getmetatable(L, CHAN_MT);
	lua_setmetatable(L, -2);

	/* No Lua below: it may raise, with the mutex held. */
	pthread_mutex_lock(&chan_mutex);
	struct zchan *ch = chan_find(name);
	if (ch != NULL) {
		const char *what = NULL;
		char value[32];
		if (mode >= 0 && mode != ch->mode) {
			what = "mode";
			snprintf(value, sizeof(value), "%s",
				 mode_names[ch->mode]);
		} else if (size >= 0 && size != ch->size) {
			what = "size";
			snprintf(value, sizeof(value), "%d", ch->size);
		} else if (codec != NULL && strcmp(codec, ch->codec) != 0) {
			what = "codec";
			snprintf(value, sizeof(value), "%s", ch->codec);
		}
		if (what != NULL) {
			pthread_mutex_unlock(&chan_mutex);
			lua_pushnil(L);
			lua_pushstring(L, what);
			lua_pushstring(L, value);
			return 3;
		}
	} else {
		int err = 0;
		ch = chan_new(name, mode >= 0 ? mode : def_mode,
			      size >= 0 ? size : def_size,
			      codec != NULL ? codec : def_codec, &err);
		if (ch == NULL) {
			pthread_mutex_unlock(&chan_mutex);
			return push_errno(L, err);
		}
	}
	ch->refs++;
	l->ch = ch;
	l->next = ch->locals;
	if (ch->locals != NULL)
		ch->locals->prev = l;
	ch->locals = l;
	pthread_mutex_unlock(&chan_mutex);
	lua_pushstring(L, mode_names[ch->mode]);
	lua_pushinteger(L, ch->size);
	lua_pushstring(L, ch->codec);
	lua_pushnumber(L, (double)ch->id);
	return 5;
}

/** Let the channel go for this state. Never waits. */
static void
local_release(struct zchan_local *l)
{
	struct zchan *ch = l->ch;
	if (ch == NULL)
		return;
	pthread_mutex_lock(&chan_mutex);
	if (l->prev != NULL)
		l->prev->next = l->next;
	else
		ch->locals = l->next;
	if (l->next != NULL)
		l->next->prev = l->prev;
	l->prev = l->next = NULL;
	l->ch = NULL;
	bool last = --ch->refs == 0;
	pthread_mutex_unlock(&chan_mutex);
	if (last)
		chan_free(ch);
}

int
lchan_gc(lua_State *L)
{
	local_release(luaL_checkudata(L, 1, CHAN_MT));
	return 0;
}

/** chan_release(local): this state is done with the channel. */
int
lchan_release(lua_State *L)
{
	local_release(check_local(L, 1));
	return 0;
}

/** chan_close(local) -> true: close the channel, for every state. */
int
lchan_close(lua_State *L)
{
	struct zchan_local *l = check_local(L, 1);
	struct zchan *ch = l->ch;
	if (ch != NULL) {
		int old = __atomic_fetch_or(&ch->state, CHAN_CLOSED,
					    __ATOMIC_SEQ_CST);
		if ((old & CHAN_CLOSED) == 0)
			chan_poke(ch);
	}
	return push_true(L);
}

static int
local_state(struct zchan_local *l)
{
	if (l->ch == NULL)
		return CHAN_CLOSED | CHAN_DRAINED;
	return __atomic_load_n(&l->ch->state, __ATOMIC_SEQ_CST);
}

/** chan_state(local) -> flags: 1 closed, 2 drained (released: both). */
int
lchan_state(lua_State *L)
{
	lua_pushinteger(L, local_state(check_local(L, 1)));
	return 1;
}

/**
 * chan_wait(socket, local, deadline, interest, backoff, checked, mask)
 *   -> true, backoff | nil, errno
 * wait() of a socket of the channel, which does not start when the state
 * of the channel has a flag of @a mask (true then: try again).
 */
int
lchan_wait(lua_State *L)
{
	struct zsock *z = check_sock(L, 1);
	struct zchan_local *l = check_local(L, 2);
	double deadline = luaL_checknumber(L, 3);
	int interest = luaL_checkinteger(L, 4);
	double backoff = luaL_checknumber(L, 5);
	bool checked = lua_toboolean(L, 6);
	int mask = luaL_checkinteger(L, 7);
	if (interest != ZMQ_POLLIN && interest != ZMQ_POLLOUT)
		return luaL_error(L, "zmq: bad wait interest %d", interest);
	if (l->ch == NULL) {
		lua_pushboolean(L, 1);
		lua_pushnumber(L, backoff);
		return 2;
	}
	if (sock_wait(z, deadline, interest, &backoff, checked,
		      &l->ch->state, mask) != 0)
		return push_errno(L, errno);
	lua_pushboolean(L, 1);
	lua_pushnumber(L, backoff);
	return 2;
}

enum { TEST_DRAIN_AFTER_OUT = 1, TEST_DRAIN_BEFORE_CTL = 2 };

/** The test hook of a connect: wait, at most 2 s, until @a ch is drained. */
static void
test_drain_on_connect(struct zchan *ch, int when)
{
	if (__atomic_load_n(&ch->test_drain_on_connect, __ATOMIC_RELAXED) !=
	    when)
		return;
	__atomic_store_n(&ch->test_drain_on_connect, 0, __ATOMIC_RELAXED);
	struct timespec ms = { 0, 1000000L };
	for (int i = 0; i < 2000 &&
	     (__atomic_load_n(&ch->state, __ATOMIC_SEQ_CST) &
	      CHAN_DRAINED) == 0; i++)
		nanosleep(&ms, NULL);
}

/**
 * chan_connect(local, socket, "in" | "out" | "ctl") -> true | nil, errno:
 * connect a socket of this state to an endpoint of the broker; EPIPE once
 * the channel is drained (and for "in", closed: no put goes on). Under
 * chan_mutex, which the broker holds when it closes front and ctl: see
 * broker_f.
 */
int
lchan_connect(lua_State *L)
{
	struct zchan_local *l = check_local(L, 1);
	struct zsock *z = check_sock(L, 2);
	const char *suffix = luaL_checkstring(L, 3);
	int refuse = strcmp(suffix, "in") == 0 ? CHAN_CLOSED : CHAN_DRAINED;
	if (strcmp(suffix, "in") != 0 && strcmp(suffix, "out") != 0 &&
	    strcmp(suffix, "ctl") != 0)
		return luaL_error(L, "zmq: bad channel endpoint '%s'", suffix);
	struct zchan *ch = l->ch;
	if (ch == NULL)
		return push_errno(L, EPIPE);
	char endpoint[64];
	snprintf(endpoint, sizeof(endpoint),
		 "inproc://tarantool-zmq.channel.%lld.%s", ch->id, suffix);
	if (strcmp(suffix, "ctl") == 0)
		test_drain_on_connect(ch, TEST_DRAIN_BEFORE_CTL);
	pthread_mutex_lock(&chan_mutex);
	if ((__atomic_load_n(&ch->state, __ATOMIC_SEQ_CST) & refuse) != 0) {
		pthread_mutex_unlock(&chan_mutex);
		return push_errno(L, EPIPE);
	}
	int rc;
	RETRY_EINTR(rc, zmq_connect(z->s, endpoint));
	int err = zmq_errno();
	pthread_mutex_unlock(&chan_mutex);
	notify(z);
	if (rc != 0)
		return push_errno(L, err);
	if (strcmp(suffix, "out") == 0)
		test_drain_on_connect(ch, TEST_DRAIN_AFTER_OUT);
	return push_true(L);
}

/** chan_wake(socket): wake the fibers waiting on it, to look again. */
int
lchan_wake(lua_State *L)
{
	struct zsock *z = check_obj(L, 1, SOCK_MT);
	if (z->s != NULL)
		sock_wake_all(z);
	return 0;
}

/** chan_context() -> ctx | nil, errno: the private context, for this state. */
int
lchan_context(lua_State *L)
{
	struct zctx *c = lua_newuserdata(L, sizeof(*c));
	memset(c, 0, sizeof(*c));
	luaL_getmetatable(L, CTX_MT);
	lua_setmetatable(L, -2);
	int err = 0;
	pthread_mutex_lock(&chan_mutex);
	struct zshared *sh = chan_shared(&err);
	if (sh != NULL)
		shared_ref(sh);
	pthread_mutex_unlock(&chan_mutex);
	if (sh == NULL)
		return push_errno(L, err);
	c->sh = sh;
	c->ctx = sh->ctx;
	return 1;
}

/**
 * chan_info(name) -> {id, mode, size, codec, closed, drained, refs,
 * locals} | nil: the channel of that name in the registry (tests).
 */
int
lchan_info(lua_State *L)
{
	const char *name = luaL_checkstring(L, 1);
	pthread_mutex_lock(&chan_mutex);
	struct zchan *ch = chan_find(name);
	if (ch == NULL) {
		pthread_mutex_unlock(&chan_mutex);
		return 0;
	}
	long long id = ch->id;
	int mode = ch->mode, size = ch->size, refs = ch->refs, locals = 0;
	char codec[CODEC_MAX];
	memcpy(codec, ch->codec, sizeof(codec));
	for (struct zchan_local *l = ch->locals; l != NULL; l = l->next)
		locals++;
	int state = __atomic_load_n(&ch->state, __ATOMIC_SEQ_CST);
	pthread_mutex_unlock(&chan_mutex);
	lua_createtable(L, 0, 8);
	lua_pushnumber(L, (double)id);
	lua_setfield(L, -2, "id");
	lua_pushstring(L, mode_names[mode]);
	lua_setfield(L, -2, "mode");
	lua_pushinteger(L, size);
	lua_setfield(L, -2, "size");
	lua_pushstring(L, codec);
	lua_setfield(L, -2, "codec");
	lua_pushboolean(L, (state & CHAN_CLOSED) != 0);
	lua_setfield(L, -2, "closed");
	lua_pushboolean(L, (state & CHAN_DRAINED) != 0);
	lua_setfield(L, -2, "drained");
	lua_pushinteger(L, refs);
	lua_setfield(L, -2, "refs");
	lua_pushinteger(L, locals);
	lua_setfield(L, -2, "locals");
	return 1;
}

/**
 * chan_latest(local, seen) -> value, version | nil: the newest value of a
 * latest channel (its payload, after the kind byte) when its version is
 * above @a seen.
 */
int
lchan_latest(lua_State *L)
{
	struct zchan_local *l = check_local(L, 1);
	uint64_t seen = (uint64_t)luaL_checknumber(L, 2);
	struct zchan *ch = l->ch;
	if (ch == NULL)
		return 0;
	zmq_msg_t m;
	zmq_msg_init(&m);
	pthread_mutex_lock(&ch->lv_mutex);
	uint64_t version = ch->lv_version;
	if (version > seen)
		zmq_msg_copy(&m, &ch->lv); /* a reference, not the data */
	pthread_mutex_unlock(&ch->lv_mutex);
	size_t size = zmq_msg_size(&m);
	if (version <= seen || size == 0) {
		zmq_msg_close(&m);
		return 0;
	}
	/* What lua_pushlstring may raise on is out of memory: m leaks then. */
	lua_pushlstring(L, (const char *)zmq_msg_data(&m) + 1, size - 1);
	zmq_msg_close(&m);
	lua_pushnumber(L, (double)version);
	return 2;
}

/**
 * chan_version(local) -> version: the version of the newest value of a
 * latest channel, 0 before the first (and once released). Not the value:
 * nothing is copied.
 */
int
lchan_version(lua_State *L)
{
	struct zchan_local *l = check_local(L, 1);
	struct zchan *ch = l->ch;
	uint64_t version = 0;
	if (ch != NULL) {
		pthread_mutex_lock(&ch->lv_mutex);
		version = ch->lv_version;
		pthread_mutex_unlock(&ch->lv_mutex);
	}
	lua_pushnumber(L, (double)version);
	return 1;
}

/**
 * chan_test_delay(name, seconds): the broker of the channel sleeps that
 * long before its next turn. Internal, for the tests of a broker behind.
 */
int
lchan_test_delay(lua_State *L)
{
	const char *name = luaL_checkstring(L, 1);
	double delay = luaL_checknumber(L, 2);
	if (!(delay >= 0 && delay <= 10))
		return luaL_error(L, "zmq: chan_test_delay: 0 to 10 seconds");
	pthread_mutex_lock(&chan_mutex);
	struct zchan *ch = chan_find(name);
	if (ch != NULL) {
		__atomic_store_n(&ch->test_delay_ms, (int)(delay * 1000),
				 __ATOMIC_RELAXED);
		chan_poke(ch);
	}
	pthread_mutex_unlock(&chan_mutex);
	lua_pushboolean(L, ch != NULL);
	return 1;
}

/**
 * chan_test_drain_on_connect(name[, "before"]) -> found: the next connect
 * of a socket of any state to the "out" endpoint of the channel waits
 * after it, at most 2 s, until the channel is drained; with "before", the
 * next connect to "ctl" waits before it (and fails then: EPIPE). Internal,
 * for the tests of a get racing the end of the broker.
 */
int
lchan_test_drain_on_connect(lua_State *L)
{
	const char *name = luaL_checkstring(L, 1);
	static const char *const whens[] = { "after", "before", NULL };
	int when = luaL_checkoption(L, 2, "after", whens) == 0 ?
		   TEST_DRAIN_AFTER_OUT : TEST_DRAIN_BEFORE_CTL;
	pthread_mutex_lock(&chan_mutex);
	struct zchan *ch = chan_find(name);
	if (ch != NULL)
		__atomic_store_n(&ch->test_drain_on_connect, when,
				 __ATOMIC_RELAXED);
	pthread_mutex_unlock(&chan_mutex);
	lua_pushboolean(L, ch != NULL);
	return 1;
}

int
lchan_tostring(lua_State *L)
{
	struct zchan_local *l = lua_touserdata(L, 1);
	int state = local_state(l);
	lua_pushfstring(L, "zmq.channel: %p%s", l,
			(state & CHAN_DRAINED) ? " (drained)" :
			(state & CHAN_CLOSED) ? " (closed)" : "");
	return 1;
}

/**
 * put of latest: write the frame of the value over the newest one, and
 * have the broker tick (see the top of the file). 0, the errno, or EPIPE
 * once the channel is closed.
 */
static int
latest_put(struct zchan_local *l, struct zchan *ch, const char *data,
	   size_t len)
{
	zmq_msg_t m;
	if (zmq_msg_init_size(&m, len + 1) != 0)
		return zmq_errno();
	char *p = zmq_msg_data(&m);
	p[0] = KIND_DATA;
	memcpy(p + 1, data, len);
	zmq_msg_t old;
	zmq_msg_init(&old);
	int err = 0;
	__atomic_store_n(&l->active, 1, __ATOMIC_SEQ_CST);
	if ((__atomic_load_n(&ch->state, __ATOMIC_SEQ_CST) &
	     CHAN_CLOSED) != 0) {
		err = EPIPE;
	} else {
		pthread_mutex_lock(&ch->lv_mutex);
		zmq_msg_move(&old, &ch->lv);
		zmq_msg_move(&ch->lv, &m);
		ch->lv_version++;
		pthread_mutex_unlock(&ch->lv_mutex);
		/* After the value: the tick of the broker is for it. */
		if (__atomic_exchange_n(&ch->tick_pending, 1,
					__ATOMIC_SEQ_CST) == 0)
			chan_poke(ch);
	}
	__atomic_store_n(&l->active, 0, __ATOMIC_SEQ_CST);
	if ((__atomic_load_n(&ch->state, __ATOMIC_SEQ_CST) & CHAN_CLOSED) != 0)
		chan_poke(ch);
	/* Out of the lock: the old value may be big to free. */
	zmq_msg_close(&old);
	zmq_msg_close(&m);
	return err;
}

/**
 * The fast path of put, called through the FFI: send the frame of a value
 * (KIND_DATA, then @a data) through the PUSH @a z of the state, not
 * waiting: 0, the errno (EAGAIN: full), or EPIPE once the channel is
 * closed. Never yields. latest has no PUSH (@a z is NULL): see
 * latest_put().
 */
int
tntzmq_chan_put(void *local, struct zsock *z, const char *data, size_t len)
{
	struct zchan_local *l = local;
	struct zchan *ch = l->ch;
	if (ch == NULL)
		return EPIPE;
	if (ch->mode == CHAN_LATEST)
		return latest_put(l, ch, data, len);
	if (z == NULL || z->s == NULL)
		return ENOTSOCK;
	__atomic_store_n(&l->active, 1, __ATOMIC_SEQ_CST);
	int err;
	if ((__atomic_load_n(&ch->state, __ATOMIC_SEQ_CST) &
	     CHAN_CLOSED) != 0) {
		err = EPIPE;
	} else {
		zmq_msg_t m;
		if (zmq_msg_init_size(&m, len + 1) != 0) {
			err = zmq_errno();
		} else {
			char *p = zmq_msg_data(&m);
			p[0] = KIND_DATA;
			memcpy(p + 1, data, len);
			for (;;) {
				int rc = zmq_msg_send(&m, z->s, ZMQ_DONTWAIT);
				err = rc >= 0 ? 0 : zmq_errno();
				notify(z);
				if (err != EINTR)
					break;
			}
			if (err != 0)
				zmq_msg_close(&m);
		}
	}
	__atomic_store_n(&l->active, 0, __ATOMIC_SEQ_CST);
	/* The broker may wait for this put to end (see chan_quiet). */
	if ((__atomic_load_n(&ch->state, __ATOMIC_SEQ_CST) & CHAN_CLOSED) != 0)
		chan_poke(ch);
	return err;
}

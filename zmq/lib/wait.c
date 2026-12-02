/*
 * zmq.lib: Waiting for a socket in the event loop of the thread: the
 * waiters, notify() and the deferred close.
 */
#include "internal.h"

double
now(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return ts.tv_sec + ts.tv_nsec / 1e9;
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
void
wake_ready(struct zsock *z, int events)
{
	for (struct zwaiter *w = z->waiters; w != NULL; w = w->next)
		if ((w->interest & events) != 0)
			wake_one(z, w);
}

void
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
	z->seen = events;
	wake_ready(z, events);
	errno = saved;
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
 * which costs about a microsecond a wait. But notify() after that recv
 * may have read ZMQ_EVENTS, and processed a command that came between
 * (a message from another thread): what it saw is z->seen, taken as
 * the events of this wait.
 * An edge consumed later by a call of another fiber is passed on by
 * notify(). When the direction is ready already, the operation is tried
 * again at once the first time; when it fails once more (POLLOUT of a
 * ROUTER with ROUTER_MANDATORY is any peer, not the one addressed), each
 * next try sleeps *backoff first (a timer: no fd), doubling it up to
 * BACKOFF_MAX.
 *
 * With @a abort, the wait does not start when (*abort & @a abort_mask) is
 * set once the commands of the socket are processed (0: try again): a
 * channel sets its flags (closed, drained) before the command that wakes
 * the sockets of the other states, so a command this wait processed comes
 * with the flag already visible.
 */
int
sock_wait(struct zsock *z, double deadline, int interest, double *backoff,
	  bool checked, const int *abort, int abort_mask)
{
	if (z->s == NULL) {
		errno = ENOTSOCK;
		return -1;
	}
	int events = 0;
	if (checked) {
		events = z->seen;
		z->seen = 0;
	} else {
		size_t size = sizeof(events);
		int rc;
		RETRY_EINTR(rc, zmq_getsockopt(z->s, ZMQ_EVENTS, &events,
					       &size));
		if (rc != 0)
			return -1;
		wake_ready(z, events);
	}
	if (abort != NULL &&
	    (__atomic_load_n(abort, __ATOMIC_SEQ_CST) & abort_mask) != 0)
		return 0;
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
	z->waits++;
	if (ready) {
		/*
		 * A backoff sleeps its time: on ZMQ_FD any traffic of the
		 * socket would cut it short. On the list still: a close
		 * wakes it (fiber_wakeup), and a cancel.
		 */
		z->backoffs++;
		fiber_sleep(timeout);
	} else {
		coio_wait(z->fd, COIO_READ, timeout);
	}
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

/** Wake every fiber waiting on the socket: each tries again. */
void
sock_wake_all(struct zsock *z)
{
	wake_waiters(z);
}

/** Take the socket out of its state: the zmq socket, for the caller. */
void *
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
void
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
 * Give the zmq socket @a s the linger of an explicit close or term, right
 * before its zmq_close; it lingers 0 until then. Not after a shutdown of
 * its context: a socket that processed the stop refuses every option
 * (ETERM) and would keep its linger, and a term would wait for that
 * forever with -1. ZMQ_EVENTS processes the commands of the socket, the
 * stop among them, and fails with ETERM once it has.
 */
void
linger_for_close(void *s, int linger)
{
	if (linger == 0)
		return;
	int events;
	size_t size = sizeof(events);
	int rc;
	RETRY_EINTR(rc, zmq_getsockopt(s, ZMQ_EVENTS, &events, &size));
	if (rc != 0)
		return;
	zmq_setsockopt(s, ZMQ_LINGER, &linger, sizeof(linger));
}

/**
 * Close the socket now, for a finalizer: no fiber of the state runs again
 * in sock_wait by then (the state is closing when one still is).
 */
void
sock_close_now(struct zsock *z)
{
	sock_close(z);
	if (z->closing != NULL) {
		zmq_close(z->closing);
		z->closing = NULL;
	}
}

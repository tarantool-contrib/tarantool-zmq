/*
 * The ceiling of the benchmarks: the same scenarios as thr.lua / lat.lua
 * on bare libzmq, no Tarantool.
 *   native pull|push|rep|req ENDPOINT COUNT SIZE
 *   native inproc-thr|inproc-lat COUNT SIZE     (two threads)
 * cc -O2 -o native native.c -lzmq -lpthread
 */
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <zmq.h>

static int count, size;
static void *ctx;

static double
now(clockid_t c)
{
	struct timespec ts;
	clock_gettime(c, &ts);
	return ts.tv_sec + ts.tv_nsec / 1e9;
}

static void *
mk(int type, const char *ep, int bind)
{
	void *s = zmq_socket(ctx, type);
	int hwm = 100000;
	zmq_setsockopt(s, ZMQ_SNDHWM, &hwm, sizeof(hwm));
	zmq_setsockopt(s, ZMQ_RCVHWM, &hwm, sizeof(hwm));
	if ((bind ? zmq_bind(s, ep) : zmq_connect(s, ep)) != 0) {
		perror(ep);
		exit(1);
	}
	return s;
}

static void
do_push(void *s)
{
	char *buf = calloc(1, size);
	for (int i = 0; i < count; i++)
		zmq_send(s, buf, size, 0);
	free(buf);
	zmq_close(s); /* the default linger delivers what is queued */
}

static double
do_pull(void *s)
{
	char *buf = malloc(size + 1);
	zmq_recv(s, buf, size + 1, 0);
	double t0 = now(CLOCK_MONOTONIC);
	for (int i = 1; i < count; i++)
		if (zmq_recv(s, buf, size + 1, 0) != size)
			abort();
	free(buf);
	return now(CLOCK_MONOTONIC) - t0;
}

static void
do_rep(void *s)
{
	char *buf = malloc(size + 1);
	for (int i = 0; i < count; i++) {
		int n = zmq_recv(s, buf, size + 1, 0);
		zmq_send(s, buf, n, 0);
	}
	free(buf);
}

static double
do_req(void *s)
{
	char *buf = calloc(1, size + 1);
	double t0 = now(CLOCK_MONOTONIC);
	for (int i = 0; i < count; i++) {
		zmq_send(s, buf, size, 0);
		if (zmq_recv(s, buf, size + 1, 0) != size)
			abort();
	}
	free(buf);
	return now(CLOCK_MONOTONIC) - t0;
}

static void *thr_push(void *s) { do_push(s); return NULL; }
static void *thr_rep(void *s) { do_rep(s); return NULL; }

int
main(int argc, char **argv)
{
	const char *mode = argv[1];
	int inproc = strncmp(mode, "inproc", 6) == 0;
	const char *ep = inproc ? "inproc://bench" : argv[2];
	count = atoi(argv[inproc ? 2 : 3]);
	size = atoi(argv[inproc ? 3 : 4]);
	ctx = zmq_ctx_new();
	double c0 = now(CLOCK_PROCESS_CPUTIME_ID);
	if (strcmp(mode, "pull") == 0) {
		double t = do_pull(mk(ZMQ_PULL, ep, 1));
		printf("bench=thr role=pull size=%d count=%d msg_per_sec=%.0f\n",
		       size, count, (count - 1) / t);
	} else if (strcmp(mode, "push") == 0) {
		do_push(mk(ZMQ_PUSH, ep, 0));
		printf("bench=thr role=push size=%d count=%d cpu_ns_per_msg=%.1f\n",
		       size, count, (now(CLOCK_PROCESS_CPUTIME_ID) - c0) / count * 1e9);
	} else if (strcmp(mode, "rep") == 0) {
		do_rep(mk(ZMQ_REP, ep, 1));
	} else if (strcmp(mode, "req") == 0) {
		double t = do_req(mk(ZMQ_REQ, ep, 0));
		printf("bench=lat role=req size=%d count=%d rtt_us=%.3f\n",
		       size, count, t / count * 1e6);
	} else if (strcmp(mode, "inproc-thr") == 0) {
		void *p = mk(ZMQ_PULL, ep, 1), *q = mk(ZMQ_PUSH, ep, 0);
		pthread_t th;
		double t0 = now(CLOCK_MONOTONIC);
		pthread_create(&th, NULL, thr_push, q);
		do_pull(p);
		pthread_join(th, NULL);
		double t = now(CLOCK_MONOTONIC) - t0;
		printf("bench=thr role=inproc size=%d count=%d msg_per_sec=%.0f cpu_ns_per_msg=%.1f\n",
		       size, count, count / t,
		       (now(CLOCK_PROCESS_CPUTIME_ID) - c0) / count * 1e9);
	} else if (strcmp(mode, "inproc-lat") == 0) {
		void *r = mk(ZMQ_REP, ep, 1), *q = mk(ZMQ_REQ, ep, 0);
		pthread_t th;
		pthread_create(&th, NULL, thr_rep, r);
		double t = do_req(q);
		pthread_join(th, NULL);
		printf("bench=lat role=inproc size=%d count=%d rtt_us=%.3f\n",
		       size, count, t / count * 1e6);
	}
	fflush(stdout);
	if (strcmp(mode, "push") == 0)
		zmq_ctx_term(ctx); /* waits for the queue to drain */
	return 0;
}

/*
 * zmq.lib: The fast path of send and recv, called through the FFI.
 */
#include "internal.h"

/*
 * The fast path, called through the FFI by zmq/init.lua: a C function the
 * FFI calls is compiled into the trace of the caller, while a lua_CFunction
 * ends it, which costs ~4 times the whole send + recv of a small frame.
 * These never yield (an FFI call must not), they only try: on EAGAIN the
 * Lua side calls wait(), a lua_CFunction, and tries again.
 * They take the socket userdata, which the FFI passes as its address.
 */

/** Send a frame without waiting: 0 or the errno. */
int
tntzmq_send(struct zsock *z, const char *data, size_t len, int more)
{
	if (z->s == NULL)
		return ENOTSOCK;
	int flags = ZMQ_DONTWAIT | (more ? ZMQ_SNDMORE : 0);
	for (;;) {
		int rc = zmq_send(z->s, data, len, flags);
		int err = zmq_errno();
		notify(z);
		if (rc >= 0)
			return 0;
		if (err != EINTR)
			return err;
	}
}

/**
 * Receive a frame without waiting into the socket: its size, or minus the
 * errno. Its data is tntzmq_rdata() until the next call.
 */
int64_t
tntzmq_recv(struct zsock *z)
{
	if (z->s == NULL)
		return -ENOTSOCK;
	z->seen = 0;
	for (;;) {
		int rc = zmq_msg_recv(&z->rmsg, z->s, ZMQ_DONTWAIT);
		int err = zmq_errno();
		notify(z);
		if (rc >= 0)
			return zmq_msg_size(&z->rmsg);
		if (err != EINTR)
			return -err;
	}
}

const char *
tntzmq_rdata(struct zsock *z)
{
	return zmq_msg_data(&z->rmsg);
}

int
tntzmq_rmore(struct zsock *z)
{
	return zmq_msg_more(&z->rmsg);
}

/** Free the data of the last frame received (a big one). */
void
tntzmq_rrelease(struct zsock *z)
{
	zmq_msg_close(&z->rmsg);
	zmq_msg_init(&z->rmsg);
}

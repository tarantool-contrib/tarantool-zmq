# tarantool-zmq

## About

ZeroMQ bindings for Tarantool 3 with fiber-aware I/O: a blocking operation
waits in the event loop, not in the thread, so other fibers keep running, and
any number of fibers may use one socket.

The core (`zmq/lib/`) owns the sockets, their waits and lifetimes; the hot
path (`send`/`recv`) is an FFI call into it, which LuaJIT compiles into the
trace of the caller.

This is a rewrite of [bigbes/tarantool-zmq](https://github.com/bigbes/tarantool-zmq)
(2018) for Tarantool 3 and tt 3.

## Requirements

* Tarantool 3.8 or newer (3.x)
* libzmq 4.3 or newer and its development package to build
  (`libzmq3-dev` on Debian/Ubuntu, `zeromq-devel` on Fedora/EL)
* tt v3: the only build there is (`app.manifest.toml`)

## Installation

With tt v3, as a dependency of a project (`app.manifest.toml`):

```toml
[dependencies]
zmq = { source = "path", path = "../tarantool-zmq" }
```

```console
$ tt package build
```

From a checkout of this repository:

```console
$ tt binary install tarantool 3     # a project-local Tarantool and its headers
$ tt package build                  # .rocks/share/tarantool/zmq, .rocks/lib/tarantool/zmq/lib.so
$ tt test                           # luatest over test/
$ tt emmylua prepare && tt emmylua check
$ tt package pack --format rock,rock-src    # the binary and the source rock
```

## Example

```lua
local zmq = require('zmq')
local fiber = require('fiber')
local errno = require('errno')

-- Sockets of the default context, declared: options, bind, connect.
local rep = assert(zmq.socket('rep', { bind = 'tcp://127.0.0.1:5555' }))
fiber.create(function()
    while true do
        local req = rep:recv()          -- waits, yielding
        if req == nil then break end    -- the socket is closed
        rep:send('re: ' .. req)
    end
end)

local req = assert(zmq.socket('req', {
    connect = 'tcp://127.0.0.1:5555',
    linger = 0,                         -- seconds
}))
assert(req:send('hello', 1))            -- wait at most 1 s
print(req:recv(1))                      -- re: hello

local sub = assert(zmq.socket('sub', {
    connect = 'tcp://127.0.0.1:5556', subscribe = { 'a.', 'b.' },
}))
local data, err = sub:recv(0.1)         -- nil, ZMQError
print(err.code == errno.ETIMEDOUT, err.op, err)  -- true zmq_recv zmq_recv: Connection timed out

zmq.default_context():term()
```

## API

Usage errors (a wrong argument, an unknown option, a closed object) raise.
Failures of libzmq return `nil, err`: `err` is a `box.error` of type
`ZMQError`, with `err.code` the errno and `err.op` the libzmq call
(`"zmq_recv"`, ...); a timeout is `errno.ETIMEDOUT`. Timeouts, intervals and
lingers are seconds: a timeout of `nil` waits forever, `0` does not wait.
Flag options are booleans.

The full annotated API is `zmq/types.lua` (EmmyLua); `tt emmylua` picks it up
for projects that depend on the rock.

| | |
|---|---|
| `zmq.context([opts])` | a context; `opts` are context options (`io_threads`, `max_sockets`, `ipv6`, ...), `linger`, the linger of its new sockets: 1 s by default, `-1` forever, and `name`: the context of that name, shared by every thread of the process (see Threads) |
| `zmq.socket(type[, opts])`, `zmq.default_context()` | a socket of the default context: the context named `default`, opened on first use in each thread |
| `ctx:socket(type[, opts])` | `'pub'`, `'sub'`, `'req'`, `'rep'`, `'push'`, `'pull'`, `'dealer'`, `'router'`, `'pair'`, `'xpub'`, `'xsub'`, `'stream'`; `opts` are socket options plus `bind`, `connect`, `subscribe` (a string or an array). A failed bind or connect closes the socket and returns `nil, err` |
| `ctx.opts.<name>`, `ctx.name` | context options; the name of a shared context |
| `ctx:term([linger])` | closes the sockets of this thread in it (with `linger` s if given) and stops the proxy threads made of them; when no other thread uses the context, waits, yielding, for the queues to drain |
| `ctx:shutdown()`, `ctx:is_closed()` | `zmq_ctx_shutdown`: waits on its sockets fail with ETERM, in every thread; a socket closed after it closes with linger 0, dropping its queue (but not one whose close took its linger before: see the notes); the name opens a new context from then on |
| `sock:bind(ep)`, `sock:connect(ep[, timeout])`, `sock:unbind(ep)`, `sock:disconnect(ep)` | `true` or `nil, err` |
| `sock:send(data[, timeout \| {timeout =, more =}])` | one frame |
| `sock:recv([timeout \| {timeout =, meta =}])` | one frame; with `meta = true` also its metadata: `Socket-Type`, `Routing-Id`, `Peer-Address`, `User-Id` |
| `sock:send_multipart(parts[, timeout])`, `sock:recv_multipart([timeout \| {timeout =, meta =}])` | every frame of a message |
| `sock.opts.<name>` | socket options by the lower-case name of the `ZMQ_` constant: `sock.opts.sndhwm = 1000`, `sock.opts.linger = 0.5`, `sock.opts.last_endpoint` |
| `sock:close([linger])`, `sock:is_closed()` | fibers waiting on the socket get ENOTSOCK; its queued messages have `linger` s (else `sock.opts.linger`) to go, taken now (see the notes), 0 if the context is shut down by then. A socket garbage-collected without `close()` drops them (linger 0) |
| `sock:monitor([events])` | a monitor of the connections of the socket: `mon:recv([timeout])` gives `{event = 'connected', value = fd, endpoint = ...}`; `mon:close()` |
| `zmq.poll(sockets[, timeout])` | waits until any of the sockets has a message to receive: the array of those that have one, empty on timeout; `nil, err` when a socket fails (ETERM: its context is shut down; ENOTSOCK: it is closed while `poll()` waits) |
| `zmq.proxy(frontend, backend[, capture])` | forwards messages both ways (copies to `capture`) in the calling fiber until a socket fails: run it in a fiber of its own |
| `zmq.proxy_thread(frontend, backend[, capture])` | the same in a native thread of its own: a `zmq.ProxyThread`. The sockets, of one context and not REQ or REP (use ROUTER and DEALER), are handed over to it: their objects are closed. `stop()` and a term close them with the linger each had then (with 0 if the context is shut down by then, when the proxy is garbage-collected, and when it ends by itself on an error) |
| `proxy:pause()`, `proxy:resume()`, `proxy:stats()`, `proxy:stop()`, `proxy:is_running()` | `pause()` takes effect between messages; `stats()`: `{frontend = {messages_in =, bytes_in =, messages_out =, bytes_out =}, backend = {...}, capture_dropped =}` (frames and bytes), also once stopped; `stop()` waits, yielding, for the thread to end, and fails with the error that ended the proxy before, if any (ETERM: the context was shut down). A proxy that is garbage-collected stops |
| `zmq.curve_keypair()`, `zmq.curve_public(secret)` | CURVE keys, Z85 |
| `zmq.z85_encode(data)`, `zmq.z85_decode(text)` | |
| `zmq._VERSION`, `zmq.libzmq_version`, `zmq.strerror(errno)`, `zmq.has(capability)` | |
| `zmq.socket_types`, `zmq.socket_options`, `zmq.context_options`, `zmq.monitor_events` | the names the module knows, from `zmq.h` |

Notes:

* Any number of fibers may use one socket. A socket belongs to the thread
  (Lua state) that made it: it cannot be passed to another thread.
* A socket keeps its context alive. The linger of a socket
  (`sock.opts.linger`, 1 s unless set; libzmq's own default, `-1`, waits
  forever for a peer that is gone) is honoured only by an explicit close:
  `sock:close()`, `ctx:term()`, and `proxy:stop()` or a term for the
  sockets of a proxy thread. Its queued messages have that long to go, and
  the last `ctx:term()` of the context waits for them. Everything else
  closes with linger 0 and drops the queue: a socket or a context that is
  garbage-collected (a context terminates in a background thread then), the
  end of a thread, a proxy thread that ends by itself on an error or is
  garbage-collected, and a close after `ctx:shutdown()`.
* The linger is taken when the close is asked for: the call gives it to
  the zmq socket, and the zmq socket keeps it until it is closed, also
  when that happens later (once the last fiber waiting on the socket has
  left it). For the sockets of a proxy thread it is taken later, when the
  native thread closes each of them after it sees the stop, not when
  `stop()` sets the flag: a shutdown in between still wins. A socket that saw the
  shutdown of its context first closes with 0; one whose close took its
  linger before the shutdown keeps that linger: neither the shutdown nor a
  later `ctx:term(0)` overrides it, and with `-1` and a peer that never
  takes the queue the last term waits without bound. (The zmq socket itself
  lingers 0 until then: a socket that saw the shutdown refuses every
  option, and a linger set before would hold the term for as long.)
* `ZMQ_RCVTIMEO`/`ZMQ_SNDTIMEO` are not used: pass timeouts to the calls.
* `bind` to a host name resolves it in the calling thread.
* A fiber cancelled while it waits gets ECANCELED; `zmq.poll()` raises
  FiberIsCancelled.
* A socket closed while fibers wait on it: they get ENOTSOCK; the zmq socket
  is closed once the last of them is out.
* A send that fails although the socket reports POLLOUT (a ROUTER with
  `router_mandatory` to a full peer: POLLOUT means any peer) is tried again
  after a backoff of 1 ms doubling to 50 ms, a sleep that other traffic of
  the socket does not cut short (a close does).
* `zmq.proxy_thread()` is a loop of the module, not `zmq_proxy_steerable`,
  which in libzmq 4.3.5 sends to the capture and forwards bursts blocking,
  not reading its control meanwhile: a capture or a peer that takes
  nothing more stalls it for good. The loop forwards a message when
  `ZMQ_EVENTS` says that its source has one and its destination takes one
  (a send refused all the same is tried again after a backoff of 1 to
  50 ms), finishes each message it starts before anything else of that
  direction, and stops before its next message whatever its sockets do
  (abandoning one it is in the middle of); paused, it
  still notices a shutdown of the context within 100 ms. REQ and REP
  sockets alternate recv and send, so it refuses them.
* The capture of a proxy thread never holds it up, and gets whole messages
  only: a message it does not take (its HWM) is dropped from it, and so is
  a message of one direction that comes while the capture is in the
  middle of a message of the other (stopped by a refused send); both are
  counted in `stats().capture_dropped`. A message taken from its source and
  not sent yet when the proxy stops is dropped.

## Known issues

* libzmq 4.3.5 loses the last messages over `ipc://` now and then when the
  sending socket is closed right after its sends, whatever its linger: a
  thread that sends 20000 messages through a PUSH connected to a PULL and
  closes it at once loses the tail in 3 to 7 runs of 100, in bare C as
  through this module. Close a sender once the peer has what it needs
  (`bench/threads.lua` does).

## Threads

Tarantool 3.8+ runs application threads (`threads.groups` in the config,
the Lua module `experimental.threads` in 3.8 and 3.9, `threads` later), each
with a Lua state, fibers and an event loop of its own. The module works in
each of them as in tx: `require('zmq')` in a thread loads it for that
thread, its sockets wait in the event loop of that thread.

Contexts are shared by name: `zmq.context({name = 'bus'})` in tx and in a
thread is one zmq context, so its `inproc://` endpoints connect them;
`zmq.socket()` uses the context named `default`, shared the same way.

```lua
-- tx
local ctx = zmq.context({ name = 'bus' })
local pull = assert(ctx:socket('pull', { bind = 'inproc://events' }))

-- an application thread (threads.eval / a module it loads)
local ctx = zmq.context({ name = 'bus' })
local push = assert(ctx:socket('push', { connect = 'inproc://events' }))
push:send('hello')
```

* Each thread has its own context object of a shared context, with its own
  sockets: `ctx:term()` closes the sockets of that thread only and lets its
  reference go; the zmq context terminates (in a background thread) when the
  last thread lets it go (or garbage-collects it), and the name opens a new
  context from then on.
* Context options are those of the zmq context, for every thread: a new
  named context gets the options given before any other thread can open
  it; options given to an existing one are set again (the last one wins).
  `linger` is of the shared context too. `io_threads` takes effect only
  before the first socket of the context.
* `ctx:shutdown()` is for every thread: their waits fail with ETERM.
* `zmq.proxy_thread()` runs in a native thread, outside of every event
  loop: a broker between threads that costs no fiber of any of them.

## Changes from 0.1

* Tarantool 3.8+, libzmq 4.3+; built only with tt v3 (`app.manifest.toml`):
  CMake, the rockspec, deb and rpm packaging are removed; rocks come from
  `tt package pack --format rock,rock-src`. luatest tests, EmmyLua
  annotations.
* The FFI module `zmq.internal` and the C module `zmq.internal_lib` are
  replaced by `zmq.lib`.
* Errors of libzmq are `nil, err` with a `ZMQError` box.error (was `nil,
  message, errno`); option errors raise (they used to be ignored).
* Options: intervals and lingers in seconds, flags as booleans; sockets
  linger 1 s by default (libzmq: forever), set by the context.
* Declarative sockets: `ctx:socket(type, {bind =, connect =, subscribe =,
  <options>})`; `zmq.socket()` on a default context.
* `recv([timeout | {timeout =, meta =}])` returns the whole frame (was
  `recv([len[, timeout]])`); `send` takes `{more = true}`;
  `send_multipart`/`recv_multipart` are new.
* New: `zmq.poll`, `zmq.proxy`, `sock:monitor`, the CURVE and Z85 helpers;
  `zmq.proxy_thread`; contexts shared by name between the threads of the
  process (the default context among them); application threads.
* `zmq.Message` (`msg_new`, `msg_send`, `msg_recv`) is removed.
* `ctx:shutdown()` is `zmq_ctx_shutdown`; `ctx:term()` frees the context.
* The linger of a socket applies to an explicit close only (`close()`,
  `term()`, `proxy:stop()`): a socket garbage-collected without `close()`,
  or closed after a shutdown of its context, drops its queued messages
  (linger 0).
* Fixed: a heap overflow in `msg_new`, `send` blocking the tx thread or
  spinning, lost wake-ups of `recv` (`ZMQ_FD` is edge-triggered), a possible
  deadlock in the finalizer of a context, `connect(ep, timeout)` always
  failing, truncated binary options, wrong `-1` handling in options, EINTR
  returned as an error, stale errno, zmq calls on a socket from a coio
  thread while other fibers use it.

## Performance

`bench/` holds the benchmarks (`bench/run.sh <impl-dir>|native`), the same
scenarios on bare libzmq (`bench/native.c`), and `bench/callcost.lua`, the
cost of one send + recv against the best raw FFI loop. `bench/smoke.sh`
runs every scenario briefly against the module of `tt package build` (CI
does).

Tarantool 3.9.0, libzmq 4.3.5, a 5-vCPU VM (AMD EPYC 7R43); medians of
3 or more runs. In-process scenarios run two fibers of one Tarantool (bare
libzmq: two threads); TCP ones two processes over loopback.

| Scenario | 0.1 (FFI) | now | bare libzmq |
|---|---|---|---|
| inproc REQ/REP round trip, 16 B | 17.4 us | 13.4 us | 25.9 us |
| inproc PUSH/PULL, 16 B | 0.86 M msg/s | 8.2 M msg/s | 2.96 M msg/s |
| inproc PUSH/PULL, 1 KB | 0.24 M msg/s | 0.82 M msg/s | 0.61 M msg/s |
| TCP REQ/REP round trip, 16 B | 130 us | 123 us | 114 us |
| TCP PUSH/PULL, 16 B | hangs (lost wake-up) | 3.2 M msg/s | 2.5 M msg/s |
| TCP PUSH/PULL, 1 KB | hangs (lost wake-up) | 0.44 M msg/s | 0.43 M msg/s |
| send + recv, 16 B, no wait (`callcost.lua`) | | ~97 ns | ~96 ns raw FFI |
| send + recv, 1 KB, no wait (`callcost.lua`) | | ~407 ns | ~434 ns raw FFI |

The in-process and `callcost.lua` rows are of the current API; the TCP
rows were measured before its rework, which left the hot path as it was.
TCP throughput varies run to run by 2x on this VM for both columns; the
round trip is bound by the event loop: each hop is one `epoll_wait`.

### Between tx and an application thread

`bench/threads.sh [RUNS [COUNT]]` starts an instance with one application
thread and measures, with 16 B messages: the rate of a PUSH in the thread
to a PULL in tx (default HWM of 1000), the round trip of a REQ in tx to a
REP in the thread, over `inproc://` of a shared context and over `ipc://`;
and `threads.call` of an echo function (in a row, and from 64 fibers at
once). Tarantool 3.9.0, libzmq 4.3.5, the same noisy 5-vCPU VM; the median
of 5 runs, the range of the runs in brackets.

| Scenario | rate | round trip |
|---|---|---|
| `inproc://`, named context | 6.7 M msg/s (3.0 - 7.6) | 30 us (27 - 32) |
| `ipc://` | 2.8 M msg/s (2.5 - 4.0) | 82 us (75 - 144) |
| `threads.call` | 0.07 M calls/s, 64 fibers (0.065 - 0.078) | 85 us (81 - 212) |

`threads.call` goes through IPROTO (net.box over a socket pair), which is
what makes it ~100 times slower per message than a socket of a shared
context.

## License

BSD-2-Clause, see LICENSE.

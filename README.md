# tarantool-zmq

## About

ZeroMQ bindings for Tarantool 3 with fiber-aware I/O: a blocking operation
waits in the event loop, not in the thread, so other fibers keep running, and
any number of fibers may use one socket.

The core (`zmq/lib.c`) owns the sockets, their waits and lifetimes; the hot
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
| `zmq.context([opts])` | a context; `opts` are context options (`io_threads`, `max_sockets`, `ipv6`, ...) and `linger`, the linger of its new sockets: 1 s by default, `-1` forever |
| `zmq.socket(type[, opts])`, `zmq.default_context()` | a socket of the default context, made on first use |
| `ctx:socket(type[, opts])` | `'pub'`, `'sub'`, `'req'`, `'rep'`, `'push'`, `'pull'`, `'dealer'`, `'router'`, `'pair'`, `'xpub'`, `'xsub'`, `'stream'`; `opts` are socket options plus `bind`, `connect`, `subscribe` (a string or an array). A failed bind or connect closes the socket and returns `nil, err` |
| `ctx.opts.<name>` | context options |
| `ctx:term([linger])` | closes the sockets (with `linger` s if given) and waits, yielding, for their queues to drain |
| `ctx:shutdown()`, `ctx:is_closed()` | `zmq_ctx_shutdown`: waits on its sockets fail with ETERM |
| `sock:bind(ep)`, `sock:connect(ep[, timeout])`, `sock:unbind(ep)`, `sock:disconnect(ep)` | `true` or `nil, err` |
| `sock:send(data[, timeout \| {timeout =, more =}])` | one frame |
| `sock:recv([timeout \| {timeout =, meta =}])` | one frame; with `meta = true` also its metadata: `Socket-Type`, `Routing-Id`, `Peer-Address`, `User-Id` |
| `sock:send_multipart(parts[, timeout])`, `sock:recv_multipart([timeout \| {timeout =, meta =}])` | every frame of a message |
| `sock.opts.<name>` | socket options by the lower-case name of the `ZMQ_` constant: `sock.opts.sndhwm = 1000`, `sock.opts.linger = 0.5`, `sock.opts.last_endpoint` |
| `sock:close([linger])`, `sock:is_closed()` | fibers waiting on the socket get ENOTSOCK |
| `sock:monitor([events])` | a monitor of the connections of the socket: `mon:recv([timeout])` gives `{event = 'connected', value = fd, endpoint = ...}`; `mon:close()` |
| `zmq.poll(sockets[, timeout])` | waits until any of the sockets has a message to receive: the array of those that have one, empty on timeout |
| `zmq.proxy(frontend, backend[, capture])` | forwards messages both ways (copies to `capture`) in the calling fiber until a socket fails: run it in a fiber of its own |
| `zmq.curve_keypair()`, `zmq.curve_public(secret)` | CURVE keys, Z85 |
| `zmq.z85_encode(data)`, `zmq.z85_decode(text)` | |
| `zmq._VERSION`, `zmq.libzmq_version`, `zmq.strerror(errno)`, `zmq.has(capability)` | |
| `zmq.socket_types`, `zmq.socket_options`, `zmq.context_options`, `zmq.monitor_events` | the names the module knows, from `zmq.h` |

Notes:

* Any number of fibers may use one socket.
* A socket keeps its context alive. A context that is garbage-collected
  closes its remaining sockets with linger 0 (dropping what they queued) and
  terminates in a background thread; call `ctx:term()` to deliver queued
  messages.
* `ZMQ_RCVTIMEO`/`ZMQ_SNDTIMEO` are not used: pass timeouts to the calls.
* `bind` to a host name resolves it in the calling thread.
* A fiber cancelled while it waits gets ECANCELED; `zmq.poll()` raises
  FiberIsCancelled.

### Values, loops and servers

On top of `send`/`recv`, which these leave as they are (`zmq/sugar.lua`,
`zmq/codec.lua`, `zmq/serve.lua`):

| | |
|---|---|
| `ctx:socket(type, {codec = ...})` | the codec of the socket's values: `'msgpack'` (the default), `'json'` or `{encode = fn, decode = fn}` (`encode` returns a string). `'msgpack'` is a serializer of the module's own: `msgpack.cfg` of the application does not change it, and a `box.error` stays one (MP_ERROR); a frame is one value with nothing after it |
| `sock:send_value(value[, timeout \| {timeout =, more =}])` | one frame, the value encoded; a value the codec cannot encode raises |
| `sock:recv_value([timeout \| {timeout =, meta =}])` | one frame, decoded; a frame the codec cannot decode fails with a `ZMQCodecError` (`err.codec` its name) and is consumed. A nil of msgpack or json is `box.NULL` |
| `sock:send_values(values[, timeout])`, `sock:recv_values([timeout \| opts])` | the frames of one message, a value each (`box.NULL` for a nil) |
| `sock:messages([{timeout =, multipart =, decode =}])` | an iterator: `for data in sock:messages() do`. Each message is a string, the array of its frames with `multipart`, values with `decode`. `timeout` bounds the wait for each message. The loop ends when the socket is closed (before or while waiting), on ETERM, ECANCELED and when the timeout passes; other failures raise, a `ZMQCodecError` among them |
| `sock:serve(handler[, opts])` | serves the messages of a `rep`, `router`, `pull`, `sub` or `dealer` socket in fibers: a `zmq.Server` |
| `server:stop()`, `server:is_running()` | waiting workers end at once, busy ones once their reply is sent; the socket stays open, the caller's again. A handler may stop its server. Closing the socket stops the server too |

`serve` options: `workers` (fibers that receive and handle, 1 by default, a
finite integer; must be 1 for `rep`), `decode` (the handler gets values of the socket's
codec, and its reply is encoded), `multipart` (the handler gets the array of
the frames and returns an array; without it a message is one frame and a
message of more frames is an error), `on_error(err, msg, envelope)`.

What the handler gets and what happens to its result, by socket type:

* `rep`: `handler(msg)`, the result is the reply; nil is an empty frame
  (with `decode`, the codec's nil).
* `router`: `handler(body, envelope)`: `envelope` is the frames up to and
  including the first empty frame (a REQ's or a DEALER's delimiter), or the
  routing id alone when there is none; the result is sent back after the
  envelope; nil sends nothing (nil only: `box.NULL` is a value, which the
  codec encodes and sends, as when a handler echoes a msgpack nil).
* `pull`, `sub`, `dealer`: `handler(msg)`, the result is ignored.

Errors do not stop a server. A handler that raises, a frame the codec cannot
decode, a message of several frames without `multipart`, a reply that cannot
be encoded or sent: `on_error(err, msg, envelope)` is called. **On `rep` and
`router`, the reply to a request that failed before its reply was sent is
what `on_error` returns**, as if the handler had returned it; after a failed
send its result is ignored (there is nothing to send it to). The default
`on_error` logs the error and returns `{error = tostring(err)}` with
`decode` (`{{error = ...}}` with `multipart` too) and nil without: an empty
frame on `rep`, no reply on `router`. Pass an `on_error` to answer errors in
a protocol of your own. If what `on_error` returns cannot be encoded either,
`rep` replies with an empty frame, past the codec (a REP socket never stays
owing a reply), and `router` sends nothing. A `rep` server whose socket
fails with EFSM all the same (another fiber used it) stops.

```lua
local rep = assert(zmq.socket('rep', { bind = 'tcp://127.0.0.1:5557', codec = 'json' }))
local server = rep:serve(function(req)
    return { sum = req.a + req.b }
end, { decode = true })
-- a REQ peer: send_value({a = 1, b = 2}) -> {sum = 3}; send_value({}) -> {error = '...'}
server:stop()
```

### RPC

`zmq.rpc` (`zmq/rpc.lua`, which documents the wire format: one msgpack body
frame per message, after the ROUTER's envelope, `[id, method, args]` and
`[id, true, results]` / `[id, false, error]`, MP_ARRAYs, errors as
Tarantool's MP_ERROR extension, ids any MP_UINT >= 1, which the server sends
back as they came; the wire type is checked on the raw frame, so an id sent
as an MP_INT or an MP_FLOAT is no id, though it decodes to the same number). Messages that are not exactly that, one body frame
holding one value with nothing after it, with arrays that are MP_ARRAYs, are
dropped; a request with a valid id but not of that shape gets an
`ER_ILLEGAL_PARAMS` error reply.

| | |
|---|---|
| `zmq.rpc.server({bind = \| connect =, methods =, workers =, context =, options =})` | a ROUTER serving `methods` (a name -> function table, read on each call); `workers` methods may run at once, 16 by default; `options` are socket options. `nil, err` when a bind or connect fails |
| `server.endpoint`, `server.socket` | the endpoint bound last (the port of `tcp://host:*`); the ROUTER |
| `server:stop()`, `server:is_running()` | stops; the socket closes once the methods running have returned, their replies queued |
| `zmq.rpc.client({connect =, timeout =, retries =, context =, options =})` | a DEALER and a reader fiber; any number of fibers call through one client. `timeout` 1 s and `retries` 0 by default |
| `client:call(method[, args[, {timeout =, retries =}]])` | the results of the method (a nil, or `box.NULL`, comes back as nil); `args` an array, `box.NULL` for a nil inside it |
| `client:close()`, `client:is_closed()`, `client.socket` | calls waiting raise `zmq: rpc client is closed`. A client dropped without `close()` is garbage-collected, and its socket closed |

`call` raises on failure, as net.box does:

* the error of the method, re-raised as a `box.error` of its type, message,
  code and fields (built-in and custom types); another error value as a
  ClientError `ER_PROC_LUA` with its `tostring()`; an unknown method as
  `ER_NO_SUCH_PROC`;
* no reply within `timeout`: a `ZMQError` with `err.code == errno.ETIMEDOUT`
  (`err.op` `"zmq_recv"`, `err.method`, `err.attempts`);
* `zmq: rpc client is closed` when the client is closed, or its context
  terminated;
* FiberIsCancelled when the calling fiber is cancelled, whether it waits
  for the reply or to send (the client goes on).

When several of these meet in one call, the cancellation of the calling
fiber comes first, always (it is checked after every send and wait, and when
the call ends); then a reply the client has accepted, which wins over a
failure of a resend and over the client closing; then that failure or the
closing; a timeout last.

A reply that comes after its call gave up is dropped. With `retries` (a
finite integer), a call that times out is sent again (Lazy Pirate) with the
same id, `retries` times at most, each attempt waiting `timeout`; a reply to
an earlier attempt that comes while a later one waits, to send (on a full
queue) or for its reply, is the call's reply. Retries are **only for
idempotent methods** — a
request may then run more than once (the first one was slow, not lost; or
the DEALER queued copies for a server that comes back). A server that is
down is waited for: the DEALER reconnects to TCP endpoints by itself, so a
call may succeed once a server is up again.

```lua
local zmq = require('zmq')
local fiber = require('fiber')

local server = assert(zmq.rpc.server({
    bind = 'tcp://127.0.0.1:*',
    methods = {
        add = function(a, b) return a + b end,
        get = function(key)
            if key ~= 'a' then
                box.error({ type = 'NotFound', reason = 'no key ' .. key })
            end
            return 1, 'one'
        end,
        slow = function() fiber.sleep(1) end,
    },
}))
local client = assert(zmq.rpc.client({
    connect = server.endpoint,          -- tcp://127.0.0.1:<the port>
    timeout = 0.5,                      -- seconds to wait for a reply
}))
print(client:call('add', { 1, 2 }))                   -- 3
print(client:call('get', { 'a' }))                    -- 1 one
local _, err = pcall(client.call, client, 'get', { 'b' })
print(err.type, err.message)                          -- NotFound no key b
_, err = pcall(client.call, client, 'slow', {}, { timeout = 0.1 })
print(err.type, err.message)                          -- ZMQError zmq_recv: Connection timed out

-- Any number of fibers may share the client.
local sums = {}
for i = 1, 10 do
    fiber.create(function() sums[i] = client:call('add', { i, i }) end)
end
fiber.sleep(0.1)
print(#sums, sums[10])                                -- 10 20

client:close()
server:stop()
```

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
  codecs (`send_value`, `recv_value`, ...), `sock:messages()`,
  `sock:serve()` and `zmq.rpc`.
* `zmq.Message` (`msg_new`, `msg_send`, `msg_recv`) is removed.
* `ctx:shutdown()` is `zmq_ctx_shutdown`; `ctx:term()` frees the context.
* Fixed: a heap overflow in `msg_new`, `send` blocking the tx thread or
  spinning, lost wake-ups of `recv` (`ZMQ_FD` is edge-triggered), a possible
  deadlock in the finalizer of a context, `connect(ep, timeout)` always
  failing, truncated binary options, wrong `-1` handling in options, EINTR
  returned as an error, stale errno, zmq calls on a socket from a coio
  thread while other fibers use it.

## Performance

`bench/` holds the benchmarks (`bench/run.sh <impl-dir>|native`), the same
scenarios on bare libzmq (`bench/native.c`), `bench/callcost.lua`, the
cost of one send + recv against the best raw FFI loop, and `bench/rpc.lua`,
calls of `zmq.rpc` by 1 and 100 fibers. `bench/smoke.sh`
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
| `zmq.rpc` call, inproc, 1 fiber (`rpc.lua`) | | 36 k calls/s, p50 21 us | |
| `zmq.rpc` calls, inproc, 100 fibers, one client | | 89 k calls/s | |
| `zmq.rpc` call, TCP, 1 fiber | | 6.3 k calls/s, p50 143 us | |
| `zmq.rpc` calls, TCP, 100 fibers, one client | | 85 k calls/s | |

The in-process, `callcost.lua` and `rpc.lua` rows are of the current API;
the other TCP rows were measured before its rework, which left the hot path
as it was.
TCP throughput varies run to run by 2x on this VM for both columns; the
round trip is bound by the event loop: each hop is one `epoll_wait`.
`rpc.lua` calls a method that returns its 16-byte argument, through one
client, with the default 16 workers of the server; the TCP rows are two
processes. One fiber's call takes about twice a bare DEALER/ROUTER round
trip of fibers (~15 us inproc): msgpack, the reader fiber, the envelope.

## License

BSD-2-Clause, see LICENSE.

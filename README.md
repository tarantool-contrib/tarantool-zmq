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

[`broker/`](broker/README.md) is another rock of this repository,
`zmq-broker`: a message broker on this module (streams, queues, push
delivery, HA), a project of its own that depends on the rock `zmq`; its
tests run there ([broker/README.md, Tests](broker/README.md#tests)).
[examples/broker](examples/broker/README.md) runs it.

## Requirements

* Tarantool 3.8 or newer (3.x)
* tt v3: the only build there is (`app.manifest.toml`)

The binary rock needs nothing else: libzmq 4.3.5, with CURVE by
libsodium 1.0.22, is linked into the module (`zmq/lib.so`), which needs the
C library alone (glibc 2.34 or newer on Linux, as the rock is built on
Ubuntu 22.04) and exports nothing but its entry point, so it does not clash
with a libzmq or a libsodium another module loads. That libzmq has no
other optional dependency (no PGM, NORM, GSSAPI, websockets, draft API).

To build, from a checkout or the source rock:

* CMake 3.15 or newer, a C and a C++ compiler, make: the default product
  builds libsodium and libzmq from the submodules `vendor/libsodium` and
  `vendor/libzmq` (`vendor/CMakeLists.txt`; libsodium by its generated
  `configure`, no autotools needed) and links them in statically, with
  the C++ library on Linux
* or, for the product `system`, libzmq 4.3 or newer of the system and its
  development package (`libzmq3-dev` on Debian/Ubuntu, `zeromq-devel` on
  Fedora/EL), found by pkg-config

## Installation

With tt v3, as a dependency of a project (`app.manifest.toml`), from
[rocks-repo](https://github.com/tarantool-contrib/rocks-repo), which has the
binary rocks of `linux-x86_64`, `linux-aarch64` and `macosx-aarch64` and the
source rock, which tt builds on the other platforms:

```toml
[dependencies]
zmq = { version = "1.0.0", registry = "https://raw.githubusercontent.com/tarantool-contrib/rocks-repo/index/" }
```

or from a checkout:

```toml
[dependencies]
zmq = { source = "path", path = "../tarantool-zmq" }
```

```console
$ tt package build
```

The GitHub release of each version has the binary rock of `linux-x86_64`,
the source rock and the rockspec too.

From a checkout of this repository, with its submodule:

```console
$ git clone --recursive https://github.com/tarantool-contrib/tarantool-zmq.git
$ cd tarantool-zmq                  # in a checkout: git submodule update --init
$ tt binary install tarantool 3     # a project-local Tarantool and its headers
$ tt package build                  # .rocks/share/tarantool/zmq, .rocks/lib/tarantool/zmq/lib.so
$ tt test                           # luatest over test/
$ tt emmylua prepare && tt emmylua check
$ tt package pack --format rock,rock-src    # the binary and the source rock
```

The product `system` builds the same module against the libzmq of the
system instead, for development and for distributions, which package
libzmq themselves:

```console
$ tt package build --product system # lib.so needs libzmq.so.5
$ .rocks/bin/luatest                # tt test builds the default product
```

The two products build into separate trees of `_build/` and install the
same files into `.rocks/`: the last build is the one installed.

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
| `sock:recv([timeout \| {timeout =, meta =}])` | one frame; with `meta = true` also its metadata: `Socket-Type`, `Routing-Id`, `Peer-Address`, `User-Id`; with `meta` an array of property names (`{'X-Tenant'}`), those properties too: the metadata of a ZAP handler (see Authentication). Anything else as `meta` (a map, a sparse array, a name that is not a ZMTP property name) raises before a frame is taken |
| `sock:send_multipart(parts[, timeout])`, `sock:recv_multipart([timeout \| {timeout =, meta =}])` | every frame of a message |
| `sock.opts.<name>` | socket options by the lower-case name of the `ZMQ_` constant: `sock.opts.sndhwm = 1000`, `sock.opts.linger = 0.5`, `sock.opts.last_endpoint` |
| `sock:close([linger])`, `sock:is_closed()` | fibers waiting on the socket get ENOTSOCK; its queued messages have `linger` s (else `sock.opts.linger`) to go, taken now (see the notes), 0 if the context is shut down by then. A socket garbage-collected without `close()` drops them (linger 0) |
| `sock:monitor([events])` | a monitor of the connections of the socket: `mon:recv([timeout])` gives `{event = 'connected', value = fd, endpoint = ...}`; `mon:close()` |
| `zmq.poll(sockets[, timeout])` | waits until any of the sockets has a message to receive: the array of those that have one, empty on timeout; `nil, err` when a socket fails (ETERM: its context is shut down; ENOTSOCK: it is closed while `poll()` waits) |
| `zmq.proxy(frontend, backend[, capture])` | forwards messages both ways (copies to `capture`) in the calling fiber until a socket fails: run it in a fiber of its own |
| `zmq.proxy_thread(frontend, backend[, capture])` | the same in a native thread of its own: a `zmq.ProxyThread`. The sockets, of one context and not REQ or REP (use ROUTER and DEALER), are handed over to it: their objects are closed. `stop()` and a term close them with the linger each had then (with 0 if the context is shut down by then, when the proxy is garbage-collected, and when it ends by itself on an error) |
| `proxy:pause()`, `proxy:resume()`, `proxy:stats()`, `proxy:stop()`, `proxy:is_running()` | `pause()` takes effect between messages; `stats()`: `{frontend = {messages_in =, bytes_in =, messages_out =, bytes_out =}, backend = {...}, capture_dropped =}` (frames and bytes), also once stopped; `stop()` waits, yielding, for the thread to end, and fails with the error that ended the proxy before, if any (ETERM: the context was shut down). A proxy that is garbage-collected stops |
| `zmq.channel(name[, opts])` | a named channel of the process, for fibers and threads: see Channels |
| `zmq.curve_keypair()`, `zmq.curve_public(secret)` | CURVE keys, Z85 |
| `zmq.auth.zap(handler[, opts])` | a ZAP handler of a context, for PLAIN and CURVE: see Authentication (ZAP) |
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
* CURVE encrypts, but a CURVE server (`curve_server = true`) authenticates
  no one by itself: without a ZAP handler in its context, libzmq 4.3.5
  accepts every client key (PLAIN without one refuses every client). To
  admit only known keys, start `zmq.auth.zap()` on the context before the
  server binds or connects (see Authentication (ZAP)). `zmq.role` warns
  about such sockets (see Role).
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
* libzmq 4.3.5 can hide the newest value of a conflating pipe
  (`ZMQ_CONFLATE`) until the next one is written: `dbuffer_t::write()` makes
  a value readable only if its `try_lock()` does not meet the reader. A
  conflating PUSH sending 20000 values to a PULL that reads meanwhile left
  the last one unreadable in 6 rounds of 200, in bare C. `latest` channels
  do not use `ZMQ_CONFLATE` for that reason (see Channels).
* libzmq 4.3.5 can leave a socket never destroyed, its fd open, when an
  `inproc://` connect to it runs in one thread while another closes it: in
  bare C, a PULL connecting while another thread closes the bound PUSH left
  about one socket in 16 behind (115 fds after 2000 rounds). Close a bound
  socket only once no thread connects to it any more; channels keep the
  two apart.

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

## Authentication (ZAP)

`zmq.auth.zap(handler[, opts])` serves ZAP, the ZeroMQ Authentication
Protocol ([RFC 27](https://rfc.zeromq.org/spec/27/)), for a context: libzmq
asks it about each handshake of a PLAIN or CURVE server socket of the
context, and of a NULL socket with a `zap_domain`. It binds a ROUTER to
`inproc://zeromq.zap.01` of the context and answers each request by
`handler`, in fibers (`zmq/auth.lua`).

```lua
local known = {}  -- Z85 public key -> {name = , tenant = }, or a space
local auth = zmq.auth.zap(function(req)
    local client = known[req.public_key]
    if client == nil then
        return false, 'unknown key'                              -- 400
    end
    return true, client.name, { ['X-Tenant'] = client.tenant }   -- 200
end, { workers = 4, timeout = 1 })

local pull = assert(zmq.socket('pull', {
    curve_server = true, curve_secretkey = server_secret,
    bind = 'tcp://0.0.0.0:5555',
}))
local data, meta = pull:recv({ meta = { 'X-Tenant' } })
-- meta['User-Id'] is client.name, meta['X-Tenant'] client.tenant
```

`opts`: `context` (the default context if not given), `workers` (the
requests handled at once, 1 by default), `timeout` (seconds a request has
from when it is received, waiting for a worker included: a finite number,
5 by default), `queue` (the requests that may wait for a worker, 1000 by
default: a request that finds the queue full gets 500 at once, without the
handler, and is logged), `domain` (serve this ZAP domain only: requests of other
domains get 400 without the handler, an empty domain among them). It
returns once the bind succeeded. A context has one handler at most: a
second `zap()` on it, in any thread, raises a `ZMQError` with `EADDRINUSE`.

`handler(req)` runs in a fiber of its own. `req`:

* `mechanism`: `'NULL'`, `'PLAIN'` or `'CURVE'`; `version`: `'1.0'`;
* `domain`: the `zap_domain` of the server socket, `''` if not set;
* `address`: the IP address of the peer;
* `identity`: the routing id of the **server** socket, not of the client:
  libzmq sends its own socket's (#21). Nothing can be authorised by it;
* `username`, `password` (PLAIN); `public_key`, the client's long-term key
  in Z85 (CURVE): the key the CURVE handshake proved the client holds.

What it returns:

| | |
|---|---|
| `true, user_id[, metadata]` | 200: admitted. `user_id` is required for PLAIN and CURVE, at most 255 bytes of printable ASCII (RFC 27; anything else is refused, not rewritten); `metadata` is a table of byte strings without NUL |
| `false[, reason]` | 400: refused. A `reason` goes into the status text as printable ASCII (`?` for any other byte), at most 255 bytes; libzmq does not pass it to the client |
| `nil[, reason]` | 300: a temporary failure (a backend is unavailable); PLAIN and CURVE disconnect the client without an ERROR command, and it reconnects |
| an error, anything else | 500: refused, logged with the mechanism, domain and address, and the type and code of a `box.error`: never the error's text, which may hold the credentials |
| nothing within `timeout` | 500 at once, logged; the handler fiber is cancelled and a late result is dropped. Its worker stays taken until the fiber ends, so no more handlers run at once than `workers`, also those that catch their cancellation. CPU-bound Lua is not interrupted, but what it returns after the deadline is a timeout all the same; a request that waits for a worker past its deadline gets 500 at its deadline, without the handler, also while every worker is taken |

A request of another version than 1.0, or a malformed one, gets 400 and is
logged by its kind ("unsupported version", "unknown mechanism", ...), not
its fields. The exception is a request of fewer than two frames after its
envelope: it has no request id to answer with, so it is dropped (and
logged). libzmq never sends one. The connection gets `user_id` and the metadata as properties of its
messages: `sock:recv({meta = {'X-Tenant'}})` returns them with `User-Id`.
libzmq hands a property to the application as a C string, so a metadata
value with a NUL in it is an error of the handler (500), not a value cut
short, and so is a `user_id` that is not printable ASCII.
Metadata names are ZMTP property names (1 to 255 of `A-Za-z0-9-_.+`); the
names libzmq sets (`User-Id`, `Socket-Type`, `Routing-Id`, `Peer-Address`,
`Identity`, and its private `__fd`) are refused in any case, so are two
names that differ in case only, and so is metadata of more than 64 KiB: an
error of the handler.

ZMTP names are case-insensitive, but libzmq looks a property up by its exact
name, and a peer can send properties of its own (`ZMQ_METADATA` of libzmq,
`X-` names) in any case. The handler's value wins over a peer's of exactly
the same name only: a peer's `x-tenant` stays next to the handler's
`X-Tenant`. So read only the exact names that the handler sets on **every**
allow, and never fold or merge names after `recv`:

```lua
-- The handler always returns { ['X-Tenant'] = ... } with its allow.
local data, meta = sock:recv({ meta = { 'X-Tenant' } })
local tenant = meta['X-Tenant']          -- the handler's: it always sets it
-- Not meta['x-tenant'], nor a name the handler sets only sometimes: a peer
-- can send those.
```

**Order.** What counts is the moment of the handshake, not when a socket is
made:

* start: `zmq.auth.zap()` first, then bind or connect the protected
  sockets (server sockets that connect included);
* stop: first stop the protected traffic (close or unbind the protected
  sockets), then `auth:stop()`.

`auth:stop([timeout])` unbinds and closes the handler's socket at once (a
new handler can start right after); requests in progress get no reply, and
their handshakes fail by the `handshake_ivl` of their sockets. It cancels
the handler fibers and waits up to `timeout` seconds (the handler's
`timeout` by default) for them to end: `true` once none is left, else
`false, n`, the number still running, which is logged. `auth:handlers()` is
the number of handler fibers that have not ended. From then on
the context has no handler, and libzmq 4.3.5 falls back: PLAIN refuses
every client, **CURVE admits every client key**, NULL with a `zap_domain`
admits every client. That is, `stop()` fails open for CURVE: it is not a
way to lock clients out (use `deny()` for that), and the protected sockets
must be closed before it. `auth:is_running()` is false once stopped or once its
socket is closed (a `ctx:term()` in its thread).

`auth:deny()` answers 400 to every new handshake without asking the
handler, to the requests waiting for a worker at once, and to a request in
progress whose handler then allows it, also if `allow()` came in between. It acts where requests are dispatched to the
handler and where its decision is taken, not at TCP accept: connections
are still accepted, and their handshakes refused. It revokes nothing:
sessions admitted before stay, and closing them is the application's job.
`auth:allow()` asks the handler again.

ZAP admits a connection; it does not authorise what the connection then
does (topics, methods, tenants): request handlers do that from the
`User-Id` and the metadata of each message. PLAIN sends the password in
clear: use it only on a trusted network. The `zap_domain` socket option
selects a policy: the handler gets it as `req.domain`.

`zmq.role` starts and stops a handler of its context in this order: see
Role, ZAP.

**Threads.** A handler serves its own context only, and belongs to the
thread (Lua state) that started it: its fibers run there. For a shared
context, start it in one thread, the tx thread as a rule, before any
thread binds or connects a protected socket; the sockets of every thread
of that context are served by it. If that thread terminates the context
or ends while sockets of other threads still listen, the context is left
without a handler, and CURVE is open.

## Flow control (zmq.credit)

`zmq.credit` (`zmq/credit.lua`) bounds, per peer, the messages a ROUTER has
sent that the peer has not finished: a slow consumer holds at most its
window, and a sender to it waits for a credit of that peer only, while the
others go on.

HWM is not enough for that: at a full HWM a ROUTER without
`router_mandatory` drops silently; with it, a send to that peer gets
EAGAIN, and POLLOUT means "some peer is ready", so a sender to the slow
peer has nothing to wait on; and neither tells a slow peer from a gone
one.

```lua
-- the server: the flow is the only reader of the ROUTER
local router = assert(zmq.socket('router', { bind = 'tcp://127.0.0.1:5560' }))
local flow = zmq.credit.router(router, {
    max_sessions = 1000, lease = 10,
    on_session_end = function(s) log.info('%s: %s', s.peer, s.reason) end,
})
fiber.create(function()
    while true do
        local peer, data = flow:recv()       -- the DATA of the dealers
        if peer == nil then break end        -- the flow is closed
        assert(flow:send(peer, 're: ' .. data, 5))
    end
end)

-- a client: grants credits as it finishes messages
local dealer = assert(zmq.socket('dealer', { connect = 'tcp://127.0.0.1:5560' }))
local inbox = assert(zmq.credit.dealer(dealer, { window = 100, batch = 10 }))
inbox:send('hello')                          -- to flow:recv(), no credit
for msg in inbox:messages() do
    handle(msg.data)
    msg:done()                               -- once: a second done() raises
end
```

| | |
|---|---|
| `zmq.credit.router(router[, opts])` | a `zmq.credit.Flow` on a ROUTER socket, which it sets `router_mandatory` and `router_handover` on and reads from then on (do not `recv()` on it). `opts`: `max_sessions` (1000 by default: a HELLO past it is refused), `lease` (seconds a session lives without a frame of its peer; none by default), `on_session_end(info)`, `queue` (DATA of the dealers kept for `recv()`, 1000 by default) |
| `flow:send(peer, data[, timeout])` | one DATA frame to the session of the routing id `peer`, waiting for a credit of that session: `true`, or `nil, err`: ENOTCONN (no session), ETIMEDOUT (no credit in time, or the HWM of that peer stayed full), ECONNRESET (the session ended meanwhile, `err.session_end` says why), EHOSTUNREACH (the peer is gone: its session ends). A cancelled fiber raises FiberIsCancelled |
| `flow:recv([timeout])` | `peer, data` of the next DATA of a dealer, or `nil, err` (ETIMEDOUT; EPIPE once the flow is closed) |
| `flow:inflight(peer)` | the DATA sent to the session and not done, as the peer last told; nil without a session |
| `flow:session(peer)` | the session of `peer`, with the fields of `flow:sessions()` (its `epoch` tells it from one before of that routing id); nil without one |
| `flow:sessions()` | an array of `{peer =, epoch =, window =, sent =, inflight =, credits =, waiters =}` |
| `flow:close()`, `flow:is_closed()` | ends every session (the peers get a BYE), stops reading; the socket stays open |
| `zmq.credit.dealer(dealer[, opts])` | a `zmq.credit.Inbox` on a DEALER socket connected to one ROUTER of a flow, which it reads from then on; `nil, err` when its monitor cannot be made. `opts`: `window` (100 by default), `batch` (`window / 10` by default; more than `window` raises), `interval` (seconds between resends, 1 by default, a third of the server's lease at most) |
| `inbox:messages([timeout])`, `inbox:recv([timeout])` | the messages, `msg.data` the payload; the iterator ends when the inbox is closed or `timeout` passes; `recv` fails with ETIMEDOUT or EPIPE (closed) |
| `msg:done()` | the message is finished; `batch` of them grant `batch` credits more. A second call raises |
| `inbox:send(data[, timeout])` | a DATA frame to the server, which `flow:recv()` gets; credit plays no part in it |
| `inbox:status()` | `{epoch =, acked =, window =, done =, limit =, connected =, bye =}`: `bye` is the reason of the last BYE of the server (`'max_sessions'`, ...) |
| `inbox:close()`, `inbox:is_closed()` | sends the server a BYE of its session, acknowledged or not, best effort (it is lost if it cannot be queued, or the connection goes); the iterators end; the socket stays open. Only `lease` guarantees that the server frees the session of a peer that is gone, and only while the lease clock runs: a lease is paused while the reader is stalled on a full `recv` queue, and so is that cleanup. Set `lease` when peers can vanish |

**Sessions.** A reconnect is invisible to the application, and the peer may
come back with the same routing id, so the server keeps its state per
session: a routing id and an epoch. The inbox starts a session with a new
epoch (8 bytes of the random source of the system, so a dealer that starts
again with the routing id it had never resumes a session of the one
before) after every successful handshake of its connection (its socket
monitor: `tcp://` and `ipc://`; `inproc://` has no handshake, so it has the
one session started when the inbox is made), with `window` credits. A HELLO
of a new epoch ends the session that routing id had (its senders get
ECONNRESET, `on_session_end` is called) and starts a fresh one, which
inherits nothing. The server uses the credits of a session only once its
acknowledgement of the HELLO is queued (the inbox resends the HELLO until
one comes), so no DATA of the session comes before it. A session also
ends when no frame comes from its peer for
`lease` seconds (the inbox resends its credit on its timer, which keeps an
idle session alive), when a send gets EHOSTUNREACH, on a BYE of the inbox,
on `flow:close()`, and when a CREDIT breaks the protocol: a limit past the
DATA sent plus the window (the peer cannot have done more than it got;
the server sends a BYE). `on_session_end(info)` gets the fields of
`flow:sessions()` and `reason`: `'reset'`, `'expired'`, `'unreachable'`,
`'bye'`, `'closed'`, `'protocol'`. It is called once the change that ended the session
is complete (a reset has its new session in place), one call at a time in
the order the sessions ended, from the fibers of the flow (its reader
among them): keep it short. It may close the flow.

**Credits.** The inbox grants cumulatively: a CREDIT tells the server how
many DATA of the session it may have sent in all, `done() + window`, after
every `batch` of `done()` and on its timer, so a CREDIT that is lost or
repeated is harmless; `batch` at most `window` keeps the two sides from
waiting for each other. Senders of one session wait in turn (FIFO), each
woken by a credit for it: FIFO is the order in which credits are granted,
not the order on the wire (a sender that got its credit and waits for room
in a full HWM can be overtaken by a later one). A fiber cancelled before
its frame goes to libzmq sends nothing, also when a credit is there at
once; a credit taken by a send that then times out, or is cancelled, is
returned. A
frame is handed over without waiting (`ZMQ_DONTWAIT`, atomic); while the
HWM of that peer is full, it is tried again after 1 ms doubling to 50 ms
until the deadline. A credit is the receiver's permission, not a slot in
the pipe: `sndhwm` and the window are separate.

**What credit does not do.** It bounds the work a receiver has not
finished; it does not deliver. The messages in a pipe are lost when their
connection goes, and a session that expired is neither disconnected nor
delivered. Also:

* A DATA carries the epoch of its session. One of another epoch than the
  inbox's current session (sent for a session before, and read after the
  new one started) is delivered, and its `done()` grants nothing.
* The bound is per session, for peers that keep the protocol: each new
  session (a reset, a reconnect, a session after an expiry) is granted a
  fresh window without the work of earlier sessions being retired, so the
  messages a peer holds across sessions are not bounded by one window. An
  expiry does not prove that the work of the expired session is finished.
* An inbox works with one connection: a DEALER connected to several
  ROUTERs sends its HELLO and credits to one of them in turn.
* The flow is the only reader of its ROUTER, so `zmq.rpc` and
  `sock:serve()` cannot share the socket with it (yet).
* While the `recv()` queue of the flow is full (the application does not
  take the DATA of the dealers), its reader is stalled: it reads nothing
  more from the ROUTER, the CREDIT of every peer included, so senders to
  fast peers wait as well: the independence of the peers does not hold
  while the reader is stalled. The leases are paused meanwhile: each
  session keeps the time it had left. A stalled
  reader still sees its socket closed or its context terminated, within
  0.1 s, and closes the flow then. An inbox whose queue is full stalls
  the same way, for its own DEALER only.
* `max_sessions` bounds the sessions; the senders waiting are the
  application's fibers, bounded by it.

**Wire format** (`zmq/credit.lua`). One frame per message (after the
routing id on the ROUTER); its first byte is the kind. Control frames are a
msgpack array after it, `epoch` an MP_STR of 8 bytes:

| Kind | Byte | Direction | Body |
|---|---|---|---|
| DATA | `0x00` | both | the epoch of the sender's session, 8 bytes (zeros for an inbox without one), then the payload as is |
| HELLO | `0x01` | dealer -> server | `[epoch, window]`: starts a session |
| HELLO | `0x01` | server -> dealer | `[epoch, lease]`: the acknowledgement (`lease` 0: none) |
| CREDIT | `0x02` | dealer -> server | `[epoch, limit]`: DATA of the session up to `limit` in all |
| BYE | `0x03` | both | `[epoch, reason]`: the session is over, or the HELLO is refused |

A HELLO of the current epoch is acknowledged again; a CREDIT of a session
the server does not have gets a BYE (`'no session'`), and the inbox starts
a new one. Frames of another epoch, and frames that are none of these, are
dropped.

## Channels

`zmq.channel(name[, opts])` is a channel between fibers and threads (Lua
states) of the process: channels of one name are one channel in tx and in
every application thread. It runs over `inproc://` of a context of its own
and a broker in a native thread of each channel; no fiber of any thread is
spent on it, and nothing blocks an event loop.

```lua
-- tx
local jobs = zmq.channel('jobs')
for _, job in ipairs(todo) do jobs:put(job) end
jobs:close()

-- an application thread, any number of fibers
local jobs = zmq.channel('jobs')
while true do
    local job, err = jobs:get()
    if job == nil then break end   -- err.code == errno.EPIPE: closed, all got
    process(job)
end
```

| | |
|---|---|
| `zmq.channel(name[, opts])` | the channel of that name; a new one if there is none, or it is closed and drained. `opts.mode`: `'queue'` (default), `'broadcast'`, `'latest'`; `opts.size`: 1000 by default, 1 to 2^30 (libzmq adds the limits of both ends of an `inproc://` pipe as an `int`); `opts.codec`: `'msgpack'` (default: any value msgpack encodes, errors included, whatever `msgpack.cfg` says) or `'raw'` (strings); `opts.prefetch` (queue): 100 by default, 1 to 2^30. Raises when an option given differs from the channel's (the ones left out are the channel's); `nil, err` when its broker or a socket cannot be made |
| `ch:put(value[, timeout])` | `true`, or `nil, err` (ETIMEDOUT, ECANCELED). Raises `zmq: channel is closed` once the channel is closed, also in a fiber waiting in `put()` then; `nil` and a value the codec cannot encode raise |
| `ch:get([timeout])` | a value, or `nil, err`: ETIMEDOUT, ECANCELED, or EPIPE once the channel is closed and everything put before is got (also for a fiber waiting in `get()` then) |
| `ch:subscribe([timeout])` | broadcast and latest: waits until the broker has the subscription of this thread; `true` at once if it has, and with queue; `nil, err` (ETIMEDOUT; EPIPE: closed and drained). The first `get()` calls it |
| `ch:close()` | closes the channel for sending, in every thread; closing it again does nothing |
| `ch:is_closed()`, `ch.name`, `ch.mode`, `ch.size`, `ch.codec` | |

Modes:

* `queue`: any number of producers and consumers in any threads; each value
  goes to one consumer. A thread takes up to `prefetch` values ahead of its
  `get()` calls (set by its first `zmq.channel()` of the name): they are its
  to get, and lost if the thread ends. `put()` waits while the channel is
  full: about `size` values per producer thread when nobody takes them. The
  values of one producer thread come in the order put.
* `broadcast`: each value goes to every thread subscribed when the broker
  forwards it; a value put before a thread's subscription may reach it or
  not. A subscriber that falls behind by about `size` values loses the
  values that come meanwhile (PUB semantics: the slowest never holds up the
  others). `put()` waits only while the broker thread is behind.
* `latest`: a thread gets the newest value it has not got yet, and waits
  for a new one otherwise; values in between are skipped. A `get()` that
  starts after a `put()` returned gets that value or a newer one, also the
  first `get()` of a thread, which does not wait for its subscription to
  take a value in the channel. A thread that subscribes gets the newest
  value at once. `put()` never waits and
  writes over the value before: the channel holds one value, whatever the
  producers do; `size` is ignored. The broker thread only wakes the
  getters (the value is not in a conflating zmq pipe: see Known issues).

Closing is Go-style. `close()` in any thread closes the channel for
sending: a `put()` that returned `true` is delivered (to a queue consumer,
the subscribers of a broadcast, as the newest value of a latest), a `put()`
that raises sent nothing. Consumers in every thread get what was put
before, then EPIPE. A channel lives until it is closed and drained, with or
without handles: an unclosed one keeps its broker thread for the life of
the process. Once drained its name is free, and `zmq.channel(name)` makes a
new one; a thread that still has values of the old one to get (taken ahead)
gets the old one from `zmq.channel(name)` until they are got.

A thread has one set of sockets of a channel, shared by its handles and
fibers and made on first use; they live as long as the channel, so a
handle that is garbage-collected loses nothing. The thread lets them go
once the channel is closed and drained and it has nothing more of it to
get: when a `get()` sees the end, or once its handles are collected. Every frame carries a kind
byte (a value, or the welcome of a subscription, or a tick of `latest`).

## Role

`zmq.role` is a Tarantool 3 application role: it opens the sockets that
`roles_cfg['zmq.role']` declares, follows the config on reload and the
mode of the instance (`box.info.ro`), and closes everything when the role
is removed or the instance stops.

```yaml
roles: [zmq.role]
roles_cfg:
  zmq.role:
    context: {name: bus, linger: 1}   # optional; zap: see ZAP below
    on_change: app.hooks.on_change    # optional, see below
    sockets:
      events:                         # on the leader only
        type: pub
        bind: 'tcp://*:5601'
        when: rw
      feed:                           # from every instance of replicaset r
        type: sub
        connect: {replicaset: r, socket: events}
        subscribe: ''
        options: {immediate: true}
      rpc:
        type: rep
        bind: 'tcp://*:5602'
        handler: app.rpc.handle       # served by sock:serve()
        decode: true
```

| Field | |
|---|---|
| `context` | `name` (a context shared by name with the application threads; private by default), `linger` (seconds, 1 by default: the linger of the sockets that set none), `zap` and `zap_options` (the ZAP handler, below), and any writable context option (`io_threads`, `max_sockets`, ...) |
| `on_change` | `'module.function'`, called `(old, new)` on a change of the mode, see below |
| `metrics` | `true` by default, see below |
| `stop_timeout` | seconds a close waits for the busy handlers of its server, 1 by default |
| `sockets.<name>.type` | `pub`, `sub`, `push`, `pull`, `req`, `rep`, `dealer`, `router`, `pair`, `xpub`, `xsub`, `stream`; required |
| `bind` | an endpoint or an array of them |
| `connect` | an endpoint, a target (below), or an array of both; a socket has `bind`, `connect` or both |
| `subscribe` | a prefix or an array of them; a `sub` socket only. A `sub` without it receives nothing |
| `options` | socket options (`zmq.socket_options`, as `ctx:socket()` takes them; `linger` in seconds, -1 refused); `subscribe` and `unsubscribe` are not set here |
| `codec` | `msgpack` (the default) or `json`: the codec of the socket |
| `when` | `any` (the default), `rw` or `ro`: the mode in which the socket is open |
| `handler` | `'module.function'`: the socket is served by `sock:serve()` with `workers`, `decode`, `multipart` and `on_error` (`'module.function'`); a `rep`, `router`, `pull`, `sub` or `dealer` socket |

`validate` checks all of it, names the path of what is wrong
(`sockets.feed.options.sndhwm: expected an integer, got string`), loads the
modules the config names, resolves the targets of `connect`, and makes each
socket once with its options in a scratch context that has the context
options of the config (a context of its own: the role's is not touched), so
that what only libzmq refuses (`router_mandatory` on a PUB, `max_sockets: 0`)
fails the config, not the apply (the socket of the ZAP handler counts in
`max_sockets` too). It does so for each mode on a scratch
context of its own: the sockets of `when: any` and `rw` at once, then those
of `any` and `ro`, as the role opens them (`max_sockets` counts them so).
Config variables work inside `roles_cfg`: keep keys out of the file with
`curve_secretkey: '{{ context.zmq_secret }}'` and a `config.context`
variable.

**Reload.** The role keeps what it opened and applies a reload as the
difference:

| What changes | What the role does |
|---|---|
| `type`, `options` (but `linger`), `codec`; an address that goes from `bind` to `connect` or back | reopens the socket |
| `bind`, `connect`, `subscribe` | binds, connects, subscribes the new ones on the open socket; only once all of them are in, unbinds, disconnects, unsubscribes the old ones |
| `linger` (of the socket or of the context) | sets it on the open socket; that of the context also becomes the linger of the new sockets of `role.context()` (in every thread, for a named one) |
| `when` | opens or closes the socket |
| `handler`, `workers`, `decode`, `multipart`, `on_error` | restarts the server on the same socket |
| `context` (but `linger`, `zap`, `zap_options`) | closes every socket, terminates the context and opens everything in a new one (logged) |
| `context.zap` | swaps the function in the ZAP handler that runs: nothing closes, no gap (see ZAP below) |
| `context.zap_options` | closes the protected sockets, restarts the ZAP handler, opens them again on the addresses they had (see ZAP below) |
| `context.zap` removed | stops the handler once the other changes are done, unless a protected socket failed to change |
| a socket removed | stops its server, closes it |

A reopen opens the new socket before it closes the old one, unless their
binds overlap: the same tcp port, inproc name or ipc file. Then the old one
is closed first (and its port waited for, up to 1 s: libzmq frees it in its
I/O thread, after the close returns), and opened again if the new one fails,
on the addresses it had bound (`tcp://127.0.0.1:*` keeps its port; no other
is taken in its place); if that fails too, the socket is failed and the
error of the reload says so. A bind that stays in the config keeps its
address across a reopen and a change of the context too, but for
`ipc://*`: libzmq makes a directory of its own for that path and removes it
on close, so a reopen (new socket first: an `ipc://*` bind overlaps
nothing), a rollback or a change of the context binds it anew, with a new
path (`role.status()` has it). Give an explicit path where peers need a
stable one. A new bind that overlaps an old one of the same socket is done the same
way: if the old bind cannot be bound again either, the error says so.
After an in-place change, whatever failed, the state follows what is in
effect: a socket with no endpoint left is closed and failed (the health
check fails); one whose endpoints or subscriptions differ from the config
stays open, and `role.status()` gives it an `error` that names each
difference, until a reload makes them match. An address that a reload
moves from `bind` to `connect` or back (the same tcp port, inproc name or
ipc file) reopens the socket, closing the old one first: libzmq 4.3.5
unbinds and disconnects by the resolved address and would end the new
endpoint with the old one. So a reopen on the same ipc path has a short gap, as on tcp: libzmq
4.3.5 would bind the path again (it replaces the file), but the old
listener could not get it back if the new socket failed. ipc paths are
compared as files: the real path of the directory as written (against
the working directory of the instance, symlinks resolved before `..`, as
the kernel does) and the name (`ipc://sock` and
`ipc://./sock` are one file); an abstract address (`ipc://@name`) by its
name. validate refuses an ipc bind whose directory does not exist. Overlaps
are found between the endpoints as bound (`tcp://127.0.0.1:*` has a port),
and a new bind that is what an old one bound (its port pinned in the
config) keeps that listener. An unbind or disconnect that libzmq refuses
keeps the endpoint and fails the reload for the socket. Unbinding an
endpoint drops the connections accepted through it.

A reload that fails for some sockets goes on with the others and raises one
error naming them (the config status is then `check_errors`); each socket
keeps what is in effect: the old socket, its old endpoints, when the change
failed. The next reload starts from that. A socket whose config did not
change is not reopened. If it is closed after a failure of an apply, the
next apply tries it again and reports it again; if it is closed after a
failure outside apply, apply does not report it: it is retried (below).

**`when` and `on_change`.** The role follows the mode on each `on_event` of
the role (`box.status`, and after every apply): on a change it closes the
sockets whose `when` no longer holds, calls the hooks `(old, new)` (`'rw'`
or `'ro'`), then opens the sockets whose `when` now holds. So on `rw -> ro`
the hooks run right after the `when: rw` sockets are closed, and on
`ro -> rw` before they are opened. The hooks are the `on_change` of the
config first, then those of `require('zmq.role').on_change(fn)`, in the
order they came; they run on transitions only (not on the first apply), may
yield, must not reload the config, and their errors are logged. If the mode
changes again while they run, the role opens nothing for the transition
they saw and follows the new one (the hooks then see it too).

**`when: rw` is not fencing.** The role learns of `rw -> ro` after the
instance is already read-only, and it closes a socket only after the busy
handlers of its server end (`stop_timeout`); messages queued on it go out
within its linger. An application that delivers or acknowledges on behalf
of the leader checks `box.info.ro` itself, right before it does. Clients of
an rw-only endpoint connect to every instance with `immediate = true`, so
nothing queues to an instance that does not listen.

A socket that fails to open outside of apply (on a change of the mode, a
port still taken) is logged, raises an alert of the config (namespace
`zmq.role`, in `config:info().alerts`) and is retried after 1 s, then after
twice as long each time, up to 30 s, until it opens or its `when` no longer
holds. Tarantool 3.9 and later also see it in the role's health check
(`health_check()` of the role fails while a socket that is to be open is
not). A retry opens the socket as the config says, not as a change that
failed left it, and on the addresses it had (`tcp://host:*` its port): a
bind error, such as a port that another listener took meanwhile, keeps
that address for the next retry, until the socket opens on it or a reload
drops that bind.

**Discovery.** A target of `connect` is resolved from the cluster config
at validate and apply (a change on the other side comes with the reload of
the config):

* `{instance = 'a', socket = 'events'}`: the `bind` of socket `events` of
  instance `a`, which must run `zmq.role`;
* `{replicaset = 'r', socket = 'events'}`: the same for every instance of
  replicaset `r` but this one;
* the target socket must have exactly one `tcp://` bind (on this instance,
  any one bind), or `index = n` picks its `n`-th bind; the port must be
  fixed (not `*`);
* a wildcard host (`*`, `0.0.0.0`, `::`) becomes the host of the iproto
  peer URI of that instance (`iproto.advertise.peer`, else
  `iproto.listen`); a unix socket or a wildcard there is an error: bind to
  an explicit host then.

**The application's API** (`local role = require('zmq.role')`):

| | |
|---|---|
| `role.socket(name)` | the socket, or nil when it is not open (its `when` says no, it failed, there is none). A reopen closes the object given before: take it anew for each use |
| `role.context()` | the context of the role's sockets, nil while the role is stopped |
| `role.mode()` | `'rw'` or `'ro'` as the role follows it; nil while stopped |
| `role.status()` | for each socket `{state = 'open' \| 'closed' \| 'failed', error =, bind = {<endpoints as bound>}, connect = {...}}`; an open socket has an `error` while its endpoints or subscriptions differ from the config (a change that failed) |
| `role.on_change(fn[, old_fn])` | adds a hook, or replaces `old_fn`; `role.on_change(nil, old_fn)` removes it |
| `role.serve(name, handler[, {workers =, decode =, multipart =, on_error =}])` | serves socket `name` of the config with a handler of the application (the role applies before `app.file` runs, so its functions cannot be named in the config); the server follows the socket across reopens and goes away with it; `role.serve(name, nil)` stops it. A socket whose config has a `handler` refuses it; a registration made before a reload gave the socket a `handler` is parked: the config's handler serves, `role.serve(name, nil)` is refused while it is there, and a reload that removes it brings the application's handler back. A reload that changes the socket into one the handler cannot serve (a `pub`, `push`, ... socket; `rep` with `workers` > 1) fails for that socket, which keeps what it has (a change of the mode or a retry opens it as it was, not as the refused change), until the application stops the handler; if the reload also changes the context, it fails as a whole before anything is closed |

**Metrics** (the built-in `metrics` module; `metrics: false` turns them
off): `tnt_zmq_messages_total{socket, direction = in | out}`, the messages
the role's servers received and the replies they sent;
`tnt_zmq_errors_total{socket}`, the failures they reported (`on_error`);
`tnt_zmq_peers{socket}`, the connections of the tcp and ipc endpoints of the
socket, from a monitor (inproc has none). Only what the role's servers do is
counted: sends and receives of the application on `role.socket(name)` are
not, and the socket itself is not slowed down. A socket that stays open while `metrics` is turned on, or
while a reload gives it its first tcp or ipc endpoint, gets its monitor then
and counts only the connections made after; turning `metrics` off stops the
monitors.

**Stop.** Removing the role (or stopping the instance) stops the servers
(waiting up to `stop_timeout` for busy handlers), closes every socket with
its linger and terminates the context, which waits for the queued messages
up to those lingers. A socket that closes on a change of `when` keeps its
linger as well.

**Threads.** The role runs in the tx thread. An application thread reaches
its `inproc://` endpoints by opening the context of the role by its name
(`context.name`): `zmq.context({name = 'bus'})`.

**ZAP.** `context.zap: 'module.function'` names a ZAP handler of the
role's context: a function of `zmq.auth.zap()` (see Authentication (ZAP)),
which validate loads as it loads `handler`. `context.zap_options` takes the
options of `zmq.auth.zap()` but `context`: `workers`, `timeout`, `queue`,
`domain`.

```yaml
context:
  name: bus
  zap: app.auth.check                 # function(req) -> true, user_id | false
  zap_options: {workers: 4, timeout: 1}
sockets:
  jobs:
    type: pull
    bind: 'tcp://*:5603'
    options: {curve_server: true, curve_secretkey: '{{ context.zmq_secret }}'}
```

The protected sockets are those libzmq asks the handler about: options
`curve_server` or `plain_server`, or a `zap_domain`. The role keeps this
order:

* start: the handler starts before any socket of the context binds or
  connects; while the config has `zap` and the handler does not run, no
  protected socket is open;
* stop: when the role is removed or the instance stops, the handler stops
  only after every socket is unbound and closed; when a reload removes
  `zap`, after the other changes of that reload, and only once every
  protected socket (in what it has or in the config) is as the config wants
  it: open, not failed, with no difference, while its `when` holds
  (protected sockets that stay then admit every client: CURVE without ZAP,
  below). Until then the handler stays, with its function, for what is in
  effect, also across reloads that repeat the failure; a reload or a retry
  after which every protected socket is as the config wants it removes it.
  A reload that removes `zap` and changes a protected socket into one the
  handler of `role.serve()` cannot serve fails as a whole, before anything
  changes: the handler stays;
* `when`: on `ro -> rw`, the `when: rw` sockets open only once the
  handler runs;
* a change of the context (but `linger`, `zap`, `zap_options`) closes
  every socket, stops the handler, and starts it in the new context before
  the sockets open.

**Changing the function** (`zap`) on reload has no gap: the role runs one
`zmq.auth.zap()` per context, whose handler calls the function of the
config through a slot, and a reload swaps the function in that slot. No
socket closes and the handler keeps its socket; a handshake whose decision
a swap overtook is decided again by the new function, so once the reload
returns the new function decides every handshake.

**Changing `zap_options`** (`workers`, `timeout`, `queue`, `domain`) restarts
the handler, and that has a gap: a context has one handler at most
(`zmq.auth.zap()` refuses a second one, `EADDRINUSE`), so the new one cannot
start next to the old one. The role closes its protected sockets, stops the
old handler, starts the new one, then opens the sockets again on the
addresses they had (`tcp://host:*` keeps its port). Between the close and
the open those endpoints do not listen: clients reconnect. The other sockets
are not touched.

**What the role guarantees, and for what.** The order above covers the
sockets the role owns. The handler serves the whole context: on a named
context (`context.name`) the sockets that the application opens, in the tx
thread or another one, are served by it too, and a restart or removal of
the handler changes their policy as well; the role does not close them.
An application that keeps protected sockets on the role's context
coordinates with the reloads itself (closes them first, or keeps them out
of that context). A close is a close of the socket object: libzmq closes the
socket, its listeners and the handshakes in progress in its I/O thread,
after `close()` returns; a handshake that the old handler was answering
when it stopped gets no reply and fails.

**A handler that fails to start** (the context has a handler already, of
the application or of another thread on a named context; too many
sockets) fails the apply (`context.zap: ...`). The protected sockets stay
closed, `failed` in `role.status()` with the error `the ZAP handler is not
running: ...`, and the health check fails (`context.zap: ...`) while the
handler does not run. It is retried as a socket that failed outside of
apply is (an alert of the config, `zmq.role: zap: ...; retrying`, after the
first retry fails); once it runs, the protected sockets open, on the
addresses they had if a restart of the handler closed them.

The connections that a handler admitted stay when it is removed or its
function swapped; when it restarts, those of the protected sockets close
with them. Authentication
(ZAP) describes what the handler returns and how a request times out.

**CURVE without ZAP.** A socket with `curve_server = true` admits every
client key unless its context has a ZAP handler (libzmq 4.3.5 accepts every
key without one): CURVE encrypts the traffic but authenticates no one. The
role logs a warning for each such socket on every apply while the config
has no `context.zap`. A `zmq.auth.zap()` that the application starts on
the role's named context (`context.name`) serves its sockets too, for the
handshakes after it starts; the warning stays, and `context.zap` then
fails to start (one handler per context).

## Changes from 0.1

* Tarantool 3.8+, libzmq 4.3+; built only with tt v3 (`app.manifest.toml`):
  CMake, the rockspec, deb and rpm packaging are removed; rocks come from
  `tt package pack --format rock,rock-src`. luatest tests, EmmyLua
  annotations.
* The binary rock has libzmq 4.3.5 and libsodium linked in (the
  submodules `vendor/libzmq` and `vendor/libsodium`) and needs neither of
  the machine; the product `system` links the libzmq of the system.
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
  process (the default context among them); application threads; codecs
  (`send_value`, `recv_value`, ...), `sock:messages()`, `sock:serve()` and
  `zmq.rpc`; `zmq.channel`, named channels between fibers and threads
  (queue, broadcast, latest) with Go-style close; the application role
  `zmq.role`; `zmq.auth.zap`, a ZAP handler for PLAIN and CURVE, and
  `recv({meta = {names}})`; `zmq.credit`, per-peer credit-based flow
  control over ROUTER/DEALER.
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

The rows are of the module against the libzmq of Ubuntu (the product
`system`); the default product, libzmq linked in, measures the same within
the noise (`callcost.lua` 16 B: ~95 ns against ~96 ns, 1 KB: ~421 against
~458 ns; inproc PUSH/PULL 16 B: 7.9 M msg/s both; medians of 7 interleaved
runs). That takes
the build of `vendor/CMakeLists.txt`: hidden visibility and, with GCC, LTO
across libzmq, as Debian and Ubuntu build it; a plain CMake build of
libzmq is 30-40% slower on these paths. The raw FFI side of `callcost.lua`
loads the `libzmq.so.5` of the system.

## License

BSD-2-Clause, see LICENSE. The module of the binary rock has libzmq
(Mozilla Public License 2.0, `vendor/libzmq/LICENSE`, with the SHA-1 of the
WIDE Project, BSD) and libsodium (ISC, `vendor/libsodium/LICENSE`) linked
in, both unmodified: see NOTICE, which has the notices of the parts with
their own. The rock carries the licenses and NOTICE in its `doc/`.

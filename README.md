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

With tt v3, as a dependency of a project (`app.manifest.toml`):

```toml
[dependencies]
zmq = { source = "path", path = "../tarantool-zmq" }
```

```console
$ tt package build
```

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
* New: `zmq.poll`, `zmq.proxy`, `sock:monitor`, the CURVE and Z85 helpers.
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

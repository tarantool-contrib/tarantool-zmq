# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.0.0] - 2026-12-04

The first version of the rewrite for Tarantool 3 and tt 3. It is not
compatible with 0.1 of
[bigbes/tarantool-zmq](https://github.com/bigbes/tarantool-zmq) (2018):
README, "Changes from 0.1", tells how to move over.

### Added

- Fiber-aware sockets on a C core, `zmq.lib`: a blocking operation waits in
  the event loop, not in the thread, and any number of fibers may use one
  socket. `send` and `recv` are FFI calls that LuaJIT compiles into the
  trace of the caller.
- Declarative sockets, `ctx:socket(type, {bind =, connect =, subscribe =,
  <options>})`, and `zmq.socket()` on a default context; socket and context
  options by name (`sock.opts.sndhwm`), intervals and lingers in seconds,
  flags as booleans.
- `send_multipart` and `recv_multipart`; `recv({meta = true})` with the
  metadata of a frame; `zmq.poll()`, `zmq.proxy()`, `sock:monitor()`, the
  CURVE and Z85 helpers.
- Contexts shared by name between the threads of the process, the default
  context among them, and support of the application threads of Tarantool
  3.8 and newer (`experimental.threads` in 3.8 and 3.9, `threads` later)
  (#2).
- `zmq.proxy_thread()`: a proxy in a native thread of its own, with
  `pause()`, `resume()`, `stats()` and `stop()`, on a loop of the module
  rather than `zmq_proxy_steerable` of libzmq 4.3.5, which can block for
  good (#2).
- Codecs (`send_value`, `recv_value`, ...), `sock:messages()`,
  `sock:serve()` and `zmq.rpc`, request-reply over DEALER and ROUTER (#4).
- The binary rock has libzmq 4.3.5 and libsodium 1.0.22 (CURVE) of the
  submodules `vendor/libzmq` and `vendor/libsodium` linked in: it needs no
  libzmq of the machine, only glibc 2.34 or newer on Linux, and exports
  nothing but its entry point. The product `system` builds the module
  against the libzmq of the system (#6).
- NOTICE, with the notices of the code the binary rock has linked in.
- EmmyLua annotations of the whole API (`zmq/types.lua`) and a luatest
  suite.
- `zmq.channel(name[, opts])`: channels between the fibers and threads of
  the process, one per name, over `inproc://` and a broker in a native
  thread of each channel. Modes `queue` (each value to one consumer),
  `broadcast` (each value to every subscribed thread) and `latest` (the
  newest value, the ones in between skipped). Closing is Go-style: `close()`
  in any thread stops `put()`, consumers get what was put before and then
  EPIPE. A channel lives until it is closed and drained, with or without
  handles (#3).
- `zmq.role`, a Tarantool 3 application role that opens the sockets of
  `roles_cfg['zmq.role']`: sockets open in the mode `when` says (`rw`,
  `ro`, `any`), `on_change` hooks on a change of the mode, a reload applied
  as the difference (endpoints added before the old ones are removed, a
  failed reopen rolled back to the addresses it had), `connect` targets
  discovered from the cluster config (`{replicaset =, socket =}`), handlers
  served by `sock:serve()`, `role.serve()`, metrics `tnt_zmq_*`, alerts and
  a health check for the sockets that fail. On every apply it logs a
  warning for each socket with `curve_server = true` while the config has
  no `context.zap`: libzmq then admits every client key (#5).
- `zmq.auth.zap(handler[, opts])`, a ZAP handler (RFC 27) for the PLAIN and
  CURVE server sockets of a context, and the NULL ones with a
  `zap_domain`: `handler(req)` runs in fibers, with `workers`, `timeout`,
  a bounded `queue` and a `domain`; it admits or refuses a handshake, and
  sets the `User-Id` and the metadata that `recv({meta = ...})` of the
  server then reads (#7).
- `context.zap` and `context.zap_options` of `zmq.role`: the role runs
  `zmq.auth.zap()` for its context, opens the protected sockets only once
  the handler runs, swaps the function on a reload with no gap, and
  restarts the handler with the protected sockets on a change of the
  options (#38).
- `zmq.credit`, credit-based flow control over ROUTER and DEALER: a slow
  peer holds at most its window of messages, and a sender to it waits for
  a credit of that peer alone, while the others go on; sessions with
  leases, and `on_session_end` with the reason a peer is gone (#9).
- The rock `zmq-broker` in `broker/`, a message broker on this module
  (streams, queues, HA on a replicaset, CURVE with authorisation by
  principal, flow control), and `examples/broker`, which runs and
  benchmarks it. It is not published with 1.0.0 (#8, #10 to #14, #42).

### Changed

- Requires Tarantool 3.8 or newer and libzmq 4.3 or newer; built with tt 3
  alone, from `app.manifest.toml`.
- Failures of libzmq return `nil, err`, `err` a `box.error` of type
  `ZMQError` (was `nil, message, errno`); usage errors and option errors
  raise (option errors used to be ignored).
- `recv([timeout | {timeout =, meta =}])` returns the whole frame (was
  `recv([len[, timeout]])`); `send` takes `{more = true}`.
- Sockets linger 1 s by default (libzmq: forever), and the linger applies
  to an explicit close only: `close()`, `term()`, `proxy:stop()`. A socket
  garbage-collected without `close()`, closed at the end of its thread or
  after a shutdown of its context drops its queued messages.
- `ctx:shutdown()` is `zmq_ctx_shutdown`; `ctx:term()` frees the context.

### Removed

- The FFI module `zmq.internal` and the C module `zmq.internal_lib`, replaced
  by `zmq.lib`.
- `zmq.Message` (`msg_new`, `msg_send`, `msg_recv`).
- The CMake build, the rockspec and the deb and rpm packaging: rocks come
  from `tt package pack --format rock,rock-src`.

### Fixed

- A heap overflow in `msg_new`.
- `send` blocking the tx thread or spinning.
- Lost wake-ups of `recv`: `ZMQ_FD` is edge-triggered.
- A possible deadlock in the finalizer of a context.
- `connect(ep, timeout)` always failing.
- Truncated binary options and the wrong handling of `-1` in options.
- EINTR returned as an error, and a stale errno.
- zmq calls on a socket from a coio thread while other fibers use it.

### Known issues

- Bugs and gaps in the documentation of libzmq 4.3.5 that this module meets
  or works around are tracked under the label
  [`upstream`](https://github.com/tarantool-contrib/tarantool-zmq/issues?q=label%3Aupstream)
  (#16 to #33, #39, #40); README, "Known issues", lists those an
  application can see.

[Unreleased]: https://github.com/tarantool-contrib/tarantool-zmq/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/tarantool-contrib/tarantool-zmq/releases/tag/v1.0.0

local t = require('luatest')
local errno = require('errno')
local fiber = require('fiber')
local clock = require('clock')

local helper = require('test.helper')
local zmq = helper.zmq

local g = t.group('socket')

g.before_each(function(cg)
    cg.ctx = zmq.context()
end)

g.after_each(function(cg)
    cg.ctx:term(0)
end)

g.test_bind_connect = function(cg)
    local pub = assert(cg.ctx:socket('pub', {
        bind = { helper.inproc('a'), helper.inproc('b'), 'tcp://127.0.0.1:*' },
    }))
    t.assert_str_matches(pub.opts.last_endpoint, '^tcp://127%.0%.0%.1:%d+$')

    local ok, err = pub:bind('bad address')
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_bind', errno.EINVAL)
    t.assert_str_contains(tostring(err), 'zmq_bind: Invalid argument')

    local sub = assert(cg.ctx:socket('sub'))
    ok, err = sub:disconnect(helper.inproc('never'))
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_disconnect', errno.ENOENT)
end

g.test_declarative_failure_closes = function(cg)
    local s, err = cg.ctx:socket('pub', { bind = 'bad address' })
    t.assert_equals(s, nil)
    helper.assert_zmq_error(err, 'zmq_bind', errno.EINVAL)
    s, err = cg.ctx:socket('sub', { connect = 'nope://x' })
    t.assert_equals(s, nil)
    helper.assert_zmq_error(err, 'zmq_connect', errno.EPROTONOSUPPORT)
end

-- bind(nil) reached zmq_bind(NULL) in a coio thread: std::terminate.
g.test_endpoint_validation = function(cg)
    local s = assert(cg.ctx:socket('pub'))
    for _, method in ipairs({ 'bind', 'connect', 'unbind', 'disconnect' }) do
        t.assert_error_msg_contains('endpoint must be a string', s[method], s, nil)
        t.assert_error_msg_contains('endpoint must be a string', s[method], s, 5)
    end
end

g.test_pub_sub = function(cg)
    local ep = helper.inproc('pubsub')
    local pub = assert(cg.ctx:socket('pub', { bind = ep }))
    local subs = {}
    for i = 1, 3 do
        subs[i] = assert(cg.ctx:socket('sub', { subscribe = '', connect = ep }))
    end
    local filtered = assert(cg.ctx:socket('sub', {
        subscribe = { 'b', 'c' }, connect = ep,
    }))
    fiber.sleep(0.05)
    for _, m in ipairs({ 'a-message', 'b-message', 'c-message' }) do
        assert(pub:send(m))
    end
    for i = 1, 3 do
        t.assert_equals(subs[i]:recv(1), 'a-message')
        t.assert_equals(subs[i]:recv(1), 'b-message')
        t.assert_equals(subs[i]:recv(1), 'c-message')
    end
    t.assert_equals(filtered:recv(1), 'b-message')
    t.assert_equals(filtered:recv(1), 'c-message')
    local ok, err = filtered:recv(0.05)
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_recv', errno.ETIMEDOUT)
end

g.test_req_rep_tcp = function(cg)
    local rep, ep = helper.tcp_bound(cg.ctx, 'rep')
    local req = assert(cg.ctx:socket('req', { connect = ep }))
    fiber.create(function()
        for _ = 1, 100 do
            local m = rep:recv()
            rep:send('re:' .. m)
        end
    end)
    for i = 1, 100 do
        assert(req:send(tostring(i), 1))
        t.assert_equals(req:recv(1), 're:' .. i)
    end
end

g.test_recv_frames = function(cg)
    local a, b = helper.pair(cg.ctx, 'pair', 'pair')
    local big = string.rep('y', 100 * 1024)
    assert(a:send(big))
    t.assert_equals(b:recv(), big)
    assert(a:send(''))
    t.assert_equals(b:recv(), '')
    assert(a:send('after big'))
    t.assert_equals(b:recv({ timeout = 1 }), 'after big')
end

g.test_meta = function(cg)
    -- Messages of inproc carry no metadata: take tcp.
    local pull, ep = helper.tcp_bound(cg.ctx, 'pull')
    local push = assert(cg.ctx:socket('push', { connect = ep }))
    assert(push:send('framed'))
    local data, meta = pull:recv({ timeout = 1, meta = true })
    t.assert_equals(data, 'framed')
    t.assert_equals(meta['Socket-Type'], 'PUSH')
    t.assert_str_matches(meta['Peer-Address'], '^127%.0%.0%.1$')
end

g.test_multipart = function(cg)
    local router, ep = helper.tcp_bound(cg.ctx, 'router')
    local dealer = assert(cg.ctx:socket('dealer', { routing_id = 'dealer-1', connect = ep }))
    assert(dealer:send_multipart({ 'hello', '', 'world' }))
    local parts, meta = router:recv_multipart({ timeout = 1, meta = true })
    t.assert_equals(parts, { 'dealer-1', 'hello', '', 'world' })
    t.assert_equals(meta['Socket-Type'], 'DEALER')
    assert(router:send_multipart({ 'dealer-1', 'back' }))
    t.assert_equals(dealer:recv_multipart(1), { 'back' })

    assert(dealer:send('one', { more = true }))
    assert(dealer:send('two'))
    t.assert_equals(router:recv(1), 'dealer-1')
    t.assert_equals(router.opts.rcvmore, true)
    t.assert_equals(router:recv(1), 'one')
    t.assert_equals(router:recv(1), 'two')
    t.assert_equals(router.opts.rcvmore, false)

    t.assert_error_msg_contains('parts must be a non-empty array',
        dealer.send_multipart, dealer, {})
    t.assert_error_msg_contains('parts[2] must be a string',
        dealer.send_multipart, dealer, { 'a', 1 })
end

-- Options: seconds for intervals, booleans for flags; errors of
-- zmq_setsockopt were lost, -1 values raised, binary options lost a byte.
g.test_options = function(cg)
    local s = assert(cg.ctx:socket('dealer'))
    t.assert_equals(s.opts.linger, 1) -- the default of the context
    t.assert_equals(s.opts.maxmsgsize, -1)
    s.opts.linger = 0.25
    t.assert_equals(s.opts.LINGER, 0.25)
    s.opts.linger = -1
    t.assert_equals(s.opts.linger, -1)
    s.opts.reconnect_ivl = 0.1
    t.assert_equals(s.opts.reconnect_ivl, 0.1)
    s.opts.sndhwm = 10
    t.assert_equals(s.opts.sndhwm, 10)
    s.opts.immediate = true
    t.assert_equals(s.opts.immediate, true)
    s.opts.affinity = 3
    t.assert_equals(s.opts.affinity, 3)

    s.opts.routing_id = 'a\0b'
    t.assert_equals(s.opts.routing_id, 'a\0b')
    t.assert_equals(s.opts.type, zmq.socket_types.dealer)

    t.assert_error_msg_contains("unknown socket option 'nope'",
        function() return s.opts.nope end)
    t.assert_error_msg_contains('is write-only',
        function() return s.opts.subscribe end)
    t.assert_error_msg_contains('is read-only',
        function() s.opts.last_endpoint = 'x' end)
    t.assert_error_msg_contains('takes seconds',
        -- The wrong type is the point of the test.
        ---@diagnostic disable-next-line: assign-type-mismatch
        function() s.opts.linger = 'x' end)
    t.assert_error_msg_contains('takes a boolean',
        ---@diagnostic disable-next-line: assign-type-mismatch
        function() s.opts.immediate = 1 end)
    t.assert_error_msg_contains('takes an integer',
        ---@diagnostic disable-next-line: assign-type-mismatch
        function() s.opts.sndhwm = 1.5 end)
    t.assert_error_msg_contains('takes a string',
        ---@diagnostic disable-next-line: assign-type-mismatch
        function() s.opts.routing_id = 5 end)

    local pub = assert(cg.ctx:socket('pub'))
    t.assert_error_msg_contains("setting socket option 'subscribe'",
        function() pub.opts.subscribe = 'x' end)
    t.assert_error_msg_contains("setting socket option 'subscribe'",
        cg.ctx.socket, cg.ctx, 'pub', { subscribe = 'x' })
end

g.test_context_linger = function()
    local ctx = zmq.context({ linger = 0 })
    local s = assert(ctx:socket('push'))
    t.assert_equals(s.opts.linger, 0)
    local s2 = assert(ctx:socket('push', { linger = 2 }))
    t.assert_equals(s2.opts.linger, 2)
    ctx:term()
end

-- connect(uri, timeout) always raised; the timeout is seconds.
g.test_connect_timeout = function(cg)
    local s = assert(cg.ctx:socket('dealer', { connect_timeout = 7 }))
    t.assert_equals(s:connect('tcp://127.0.0.1:1', 0.5), true)
    t.assert_equals(s.opts.connect_timeout, 7)
    t.assert_error_msg_contains('timeout must be a number >= 0',
        s.connect, s, 'tcp://127.0.0.1:1', -1)
end

-- send() at the high-water mark blocked the tx thread (ZMQ_NOBLOCK was nil)
-- or spun on iowait(fd, 'W'); now it waits in the event loop and times out.
g.test_send_timeout_does_not_block = function(cg)
    local s = assert(cg.ctx:socket('push', { sndhwm = 1, connect = 'tcp://127.0.0.1:1' }))
    local ticks = 0
    local ticker = fiber.create(function()
        while true do
            fiber.sleep(0.01)
            ticks = ticks + 1
        end
    end)
    local start = clock.monotonic()
    local ok, err
    for _ = 1, 10 do
        ok, err = s:send('m', 0.2)
        if not ok then break end
    end
    local elapsed = clock.monotonic() - start
    ticker:cancel()
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_send', errno.ETIMEDOUT)
    t.assert_almost_equals(elapsed, 0.2, 0.15)
    t.assert(ticks >= 5, 'other fibers ran while send() waited')

    ok, err = s:send('m', 0)
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_send', errno.ETIMEDOUT)
end

g.test_recv_timeout = function(cg)
    local a = assert(cg.ctx:socket('pull', { bind = helper.inproc('timeout') }))
    local start = clock.monotonic()
    local ok, err = a:recv(0.1)
    t.assert_equals(ok, nil)
    t.assert_equals(err.code, errno.ETIMEDOUT)
    t.assert_almost_equals(clock.monotonic() - start, 0.1, 0.08)
    t.assert_error_msg_contains('timeout must be a number >= 0', a.recv, a, -1)
    t.assert_error_msg_contains('timeout must be a number >= 0', a.recv, a, 'x')
    t.assert_error_msg_contains('timeout must be a number >= 0', a.recv, a, { timeout = 'x' })
end

-- ZMQ_FD is edge-triggered: a fiber waiting in recv() must not sleep
-- through a message when another fiber's send() on the same socket
-- consumed the edge.
g.test_two_fibers_one_socket = function(cg)
    local router, ep = helper.tcp_bound(cg.ctx, 'router')
    local dealer = assert(cg.ctx:socket('dealer', { connect = ep }))

    fiber.create(function()
        for _ = 1, 200 do
            local parts = router:recv_multipart(5)
            if not parts then return end
            router:send_multipart(parts)
        end
    end)

    local received = 0
    local reader = fiber.new(function()
        for _ = 1, 200 do
            if not dealer:recv(2) then
                return
            end
            received = received + 1
        end
    end)
    reader:set_joinable(true)
    for i = 1, 200 do
        assert(dealer:send(tostring(i)))
        if i % 7 == 0 then fiber.yield() end
    end
    reader:join()
    t.assert_equals(received, 200)
end

g.test_many_waiters = function(cg)
    local pull, push = helper.pair(cg.ctx, 'pull', 'push')
    local got = {}
    local n = 20
    local done = fiber.channel(n)
    for i = 1, n do
        fiber.create(function()
            got[i] = pull:recv(2)
            done:put(true)
        end)
    end
    fiber.yield()
    for i = 1, n do
        assert(push:send('m' .. i))
    end
    for _ = 1, n do
        done:get(3)
    end
    local count = 0
    for i = 1, n do
        if got[i] then count = count + 1 end
    end
    t.assert_equals(count, n)
end

-- close() wakes the fibers waiting on the socket.
g.test_close_wakes_waiters = function(cg)
    local s = assert(cg.ctx:socket('pull', { bind = helper.inproc('close') }))
    local result = fiber.channel(1)
    fiber.create(function()
        result:put({ s:recv() })
    end)
    fiber.yield()
    local start = clock.monotonic()
    t.assert_equals(s:close(), true)
    local r = result:get(1)
    t.assert(clock.monotonic() - start < 0.5)
    t.assert_equals(r[1], nil)
    helper.assert_zmq_error(r[2], 'zmq_recv', errno.ENOTSOCK)
    t.assert_equals(s:is_closed(), true)
    t.assert_error_msg_contains('socket is closed', s.recv, s)
    t.assert_error_msg_contains('socket is closed', s.close, s)
end

g.test_cancel_waiter = function(cg)
    local s = assert(cg.ctx:socket('pull', { bind = helper.inproc('cancel') }))
    local result = fiber.channel(1)
    local f = fiber.create(function()
        result:put({ s:recv() })
    end)
    fiber.yield()
    f:cancel()
    local r = result:get(1)
    t.assert_equals(r[1], nil)
    t.assert_equals(r[2].code, errno.ECANCELED)
end

g.test_method_validation = function(cg)
    local s = assert(cg.ctx:socket('push'))
    t.assert_error_msg_contains('data must be a string', s.send, s, 5)
    t.assert_error_msg_contains('data must be a string', s.send, s, nil)
    t.assert_error_msg_contains('timeout must be a number >= 0', s.send, s, 'x', -1)
    t.assert_error_msg_contains('timeout must be a number >= 0', s.send, s, 'x', { timeout = 'a' })
    t.assert_error_msg_contains('Usage: socket:send', s.send, {}, 'x')
    t.assert_error_msg_contains('Usage: socket:recv', s.recv, 'x')
    t.assert_error_msg_contains('Usage: socket:bind', s.bind, {}, 'inproc://x')
    t.assert_error_msg_contains('linger must be a number', s.close, s, 'x')
    -- The internals of the C core are not methods.
    for _, name in ipairs({ 'wait', 'getopt', 'setopt', 'fd', 'msg_send', 'msg_recv' }) do
        t.assert_equals(s[name], nil, name)
    end
end

local ggc = t.group('lifetime')

-- The finalizer of a context ran zmq_ctx_term in the tx thread: with a
-- socket not yet collected, or with queued messages and an infinite linger,
-- that never returned.
ggc.test_gc_with_pending_messages = function()
    local start = clock.monotonic()
    for _ = 1, 20 do
        local ctx = zmq.context({ linger = -1 })
        local s = assert(ctx:socket('push', { connect = 'tcp://127.0.0.1:1' }))
        s:send('pending', 0)
        ctx, s = nil, nil -- luacheck: ignore
        collectgarbage()
        collectgarbage()
    end
    t.assert(clock.monotonic() - start < 5)
end

-- Contexts collected with their sockets (the sockets first, as the newer
-- objects) or terminated give back their threads (libzmq's I/O thread and
-- reaper, the thread of a collected one's term) and their fds: when a
-- collected socket kept its queued messages, the term of a collected
-- context waited for them forever (linger -1), in a thread of its own.
ggc.test_contexts_free_threads = function()
    collectgarbage()
    collectgarbage()
    t.skip_if(helper.os_resources() == nil, 'no /proc')
    local function resources()
        return helper.os_resources() --[[@as {threads: integer, fds: integer}]]
    end
    local base = resources()
    local function settled()
        helper.assert_settled(base)
    end
    for _ = 1, 10 do
        local ctx = zmq.context({ linger = -1 })
        local s = assert(ctx:socket('push', { connect = 'tcp://127.0.0.1:1' }))
        assert(s:send('pending', 0))
        assert(ctx:socket('pull', { bind = helper.inproc('gc') }))
    end
    t.assert_gt(resources().threads, base.threads)
    collectgarbage()
    collectgarbage()
    settled()
    for _ = 1, 10 do
        local ctx = zmq.context({ linger = -1 })
        local s = assert(ctx:socket('push', { connect = 'tcp://127.0.0.1:1' }))
        assert(s:send('pending', 0))
        ctx:term(0)
    end
    settled()
end

-- A socket dropped while its context lives drops what it queued: its own
-- linger (-1 here) held a later term of the context, whatever its linger,
-- for close() had set it once and for all.
ggc.test_dropped_socket_drops_queue = function()
    local ctx = zmq.context({ linger = -1 })
    local s = assert(ctx:socket('push', { connect = 'tcp://127.0.0.1:1' }))
    assert(s:send('pending', 0))
    t.assert_equals(s.opts.linger, -1)
    s = nil -- luacheck: ignore
    collectgarbage()
    collectgarbage()
    local done = fiber.channel(1)
    local start = clock.monotonic()
    fiber.create(function()
        ctx:term(0)
        done:put(clock.monotonic() - start)
    end)
    local took = done:get(2)
    t.assert_not_equals(took, nil, 'term(0) still waits')
    t.assert_lt(took, 1)
end

-- The finalizers lua_close() runs: a Lua state of its own (as the state
-- of an application thread is closed) leaves a socket with a queued
-- message and linger -1 in a shared context; the term of the context in
-- tx, the last reference, stays bounded. lua_close() clears no weak table
-- before the finalizers, unlike a collection.
ggc.test_state_closed_with_queue = function()
    local ffi = require('ffi')
    for _, decl in ipairs({
        'typedef struct lua_State lua_State;',
        'lua_State *luaL_newstate(void);',
        'void luaL_openlibs(lua_State *L);',
        'int luaL_loadstring(lua_State *L, const char *s);',
        'int lua_pcall(lua_State *L, int nargs, int nresults, int errfunc);',
        'const char *lua_tolstring(lua_State *L, int idx, size_t *len);',
        'void lua_close(lua_State *L);',
    }) do
        pcall(ffi.cdef, decl)
    end
    local C = rawget(ffi --[[@as table]], 'C') --[[@as any]]
    local name = ('closed-state-%d'):format(require('zmq.lib').unique())
    local ctx = zmq.context({ name = name })
    -- Where require() of Tarantool found the module.
    local search = rawget(package --[[@as table]], 'search') --[[@as fun(name: string): string?]]
    local path = search('zmq.lib')
    t.assert_type(path, 'string')
    local L = C.luaL_newstate()
    t.assert(L ~= nil)
    C.luaL_openlibs(L)
    local code = ([[
        local lib = package.loadlib(%q, 'luaopen_zmq_lib')()
        local ffi = require('ffi')
        local send = ffi.cast('int (*)(void *, const char *, size_t, int)',
            lib.ffi.send)
        local ctx = assert(lib.context(%q, nil, nil, 1))
        -- libzmq's default linger: -1.
        local s = assert(lib.ctx_socket(ctx, lib.socket_types.push))
        assert(lib.connect(s, 'tcp://127.0.0.1:1'))
        assert(send(s, 'pending', 7, 0) == 0)
        PINNED = { ctx, s }
    ]]):format(path, name)
    local rc = C.luaL_loadstring(L, code)
    if rc == 0 then
        rc = C.lua_pcall(L, 0, 0, 0)
    end
    if rc ~= 0 then
        local err = ffi.string(C.lua_tolstring(L, -1, nil))
        C.lua_close(L)
        t.fail(err)
    end
    t.assert_equals(helper.ctx_info(ctx).refs, 2)
    C.lua_close(L)
    t.assert_equals(helper.ctx_info(ctx).refs, 1)
    -- The context works on, then its term does not wait for that queue.
    local rep, req = helper.pair(ctx, 'rep', 'req')
    assert(req:send('ping'))
    t.assert_equals(rep:recv(1), 'ping')
    local done = fiber.channel(1)
    local start = clock.monotonic()
    fiber.create(function()
        ctx:term(0)
        done:put(clock.monotonic() - start)
    end)
    local took = done:get(2)
    t.assert_not_equals(took, nil, 'term(0) still waits')
    t.assert_lt(took, 1)
end

ggc.test_socket_keeps_context = function()
    local ep = helper.inproc('keep')
    local a = assert(zmq.context():socket('pair'))
    collectgarbage()
    collectgarbage()
    assert(a:bind(ep))
    t.assert_equals(a:is_closed(), false)
    a:close()
end

-- The default linger bounds term(): a peer that is gone does not hang it.
ggc.test_term_bounded_by_linger = function()
    local ctx = zmq.context({ linger = 0.3 })
    local s = assert(ctx:socket('push', { connect = 'tcp://127.0.0.1:1' }))
    s:send('pending', 0)
    local start = clock.monotonic()
    ctx:term()
    t.assert_almost_equals(clock.monotonic() - start, 0.3, 0.25)

    ctx = zmq.context({ linger = -1 })
    s = assert(ctx:socket('push', { connect = 'tcp://127.0.0.1:1' }))
    s:send('pending', 0)
    start = clock.monotonic()
    ctx:term(0.1)
    t.assert(clock.monotonic() - start < 0.5)
end

ggc.test_term_flushes = function()
    local ctx = zmq.context()
    local pull, ep = helper.tcp_bound(ctx, 'pull')
    local ctx2 = zmq.context({ linger = 5 })
    local push = assert(ctx2:socket('push', { connect = ep }))
    for i = 1, 100 do
        assert(push:send(tostring(i)))
    end
    -- term() waits for the queue to drain, yielding: the receiver runs.
    local got = 0
    local reader = fiber.new(function()
        for _ = 1, 100 do
            if not pull:recv(2) then return end
            got = got + 1
        end
    end)
    reader:set_joinable(true)
    t.assert_equals(ctx2:term(), true)
    reader:join()
    t.assert_equals(got, 100)
    ctx:term()
end

-- The linger of a socket: the zmq socket lingers 0 from its start; the
-- user's linger is given to it by an explicit close or term only, and not
-- once its context is shut down (a socket that processed the stop refuses
-- every option, ETERM, and would keep a linger of -1 for good).
local gl = t.group('linger')

---A PUSH of `ctx` with a message queued for a peer that never comes.
---@param ctx zmq.Context
---@param linger number
---@return zmq.Socket
local function pending_push(ctx, linger)
    local s = assert(ctx:socket('push',
        { connect = 'tcp://127.0.0.1:1', linger = linger }))
    assert(s:send('pending', 0))
    return s
end

gl.test_option_is_the_users = function()
    local lib = require('zmq.lib') --[[@as zmq.lib]]
    local ctx = zmq.context({ linger = 0.7 })
    local s = assert(ctx:socket('pair'))
    local opts = s.opts
    -- Any value, as a user may give it.
    local function set(name, value) s.opts[name] = value end
    t.assert_equals(opts.linger, 0.7)
    t.assert_equals(lib.native_linger(s[1]), 0)
    set('linger', -1)
    t.assert_equals(opts.linger, -1)
    t.assert_equals(lib.native_linger(s[1]), 0)
    set('linger', 2.5)
    t.assert_equals(opts.linger, 2.5)
    t.assert_error_msg_contains("takes seconds",
        function() set('linger', 'x') end)
    local ok, code = lib.setopt(s[1], lib.socket_options.linger.id, 'ms', -5)
    t.assert_equals({ ok, code }, { nil, errno.EINVAL })
    t.assert_equals(opts.linger, 2.5)
    local s2 = assert(ctx:socket('pair', { linger = -1 }))
    t.assert_equals(s2.opts.linger, -1)
    t.assert_equals(lib.native_linger(s2[1]), 0)
    local s3 = assert(zmq.default_context():socket('pair'))
    t.assert_equals(s3.opts.linger, 1)
    s3:close()
    ctx:term(0)
end

-- The case of the review: linger -1, a queued message, a shutdown seen by
-- the socket (ETERM), then the GC takes it: the last term is prompt, the
-- threads and fds go.
gl.test_shutdown_then_collected = function()
    collectgarbage()
    collectgarbage()
    local base = helper.os_resources()
    t.skip_if(base == nil, 'no /proc')
    ---@cast base -nil
    local ctx = zmq.context({ linger = -1 })
    -- Held in a table, to let go of.
    ---@type table<integer, any>
    local held = { pending_push(ctx, -1) }
    t.assert(ctx:shutdown())
    t.assert_equals(helper.events_errno(held[1]), helper.ETERM)
    t.assert_error_msg_contains('Context was terminated',
        function() held[1].opts.sndhwm = 10 end)
    held[1] = nil
    collectgarbage()
    collectgarbage()
    local took = helper.term_took(ctx, 0)
    t.assert_not_equals(took, nil, 'term(0) still waits')
    t.assert_lt(took, 1)
    -- And a context collected with such a socket.
    local ctx2 = zmq.context({ linger = -1 })
    held[1] = ctx2
    held[2] = pending_push(ctx2, -1)
    t.assert(ctx2:shutdown())
    ctx2 = nil -- luacheck: ignore
    t.assert_equals(helper.events_errno(held[2]), helper.ETERM)
    held[1], held[2] = nil, nil
    collectgarbage()
    collectgarbage()
    helper.assert_settled(base)
end

-- After a shutdown an explicit close, or a term, closes with 0 whatever the
-- linger: a shutdown drops the queues.
gl.test_shutdown_then_closed = function()
    local ctx = zmq.context({ linger = -1 })
    local closed = pending_push(ctx, -1)
    pending_push(ctx, -1)
    local open = pending_push(ctx, -1)
    t.assert(ctx:shutdown())
    t.assert(closed:close())
    -- Not seen by the socket yet: the close finds the stop.
    t.assert(closed:is_closed())
    local took = helper.term_took(ctx)
    t.assert_not_equals(took, nil, 'term() still waits')
    t.assert_lt(took, 1)
    t.assert(open:is_closed())
end

-- An explicit close delivers within its linger to a peer that comes late;
-- for one that never comes, the term waits for the linger.
gl.test_close_delivers = function()
    local probe, ep = helper.tcp_bound(zmq.default_context(), 'pull')
    probe:close(0)
    local ctx = zmq.context({ linger = 0 })
    local push = assert(ctx:socket('push', { connect = ep, linger = 0.3 }))
    assert(push:send('late', 0))
    push:close()
    local start = clock.monotonic()
    local done = fiber.channel(1)
    fiber.create(function()
        ctx:term()
        done:put(clock.monotonic() - start)
    end)
    fiber.sleep(0.1)
    local ctx2 = zmq.context({ linger = 0 })
    local pull = assert(ctx2:socket('pull', { bind = ep }))
    t.assert_equals(pull:recv(1), 'late')
    local took = done:get(2)
    t.assert_not_equals(took, nil)
    t.assert_lt(took, 0.6)
    ctx2:term()

    ctx = zmq.context({ linger = 0 })
    push = pending_push(ctx, 0)
    push:close(0.3)
    took = helper.term_took(ctx)
    t.assert_not_equals(took, nil)
    t.assert_almost_equals(took, 0.3, 0.25)
end

-- A proxy whose sockets linger -1 with data queued, ended by a shutdown:
-- its thread closes them with 0, and the term is prompt.
gl.test_proxy_ended_by_shutdown = function()
    local ctx = zmq.context({ linger = -1 })
    local ep = helper.inproc('proxy-in')
    local front = assert(ctx:socket('pull', { bind = ep }))
    local back = assert(ctx:socket('push', { connect = 'tcp://127.0.0.1:1' }))
    local proxy = assert(zmq.proxy_thread(front, back))
    local src = assert(ctx:socket('push', { connect = ep }))
    for i = 1, 10 do
        assert(src:send('m' .. i, 1))
    end
    t.helpers.retrying({ timeout = 2 }, function()
        t.assert_equals(proxy:stats().backend.messages_out, 10)
    end)
    t.assert(ctx:shutdown())
    t.helpers.retrying({ timeout = 2 }, function()
        t.assert_not(proxy:is_running(), 'the proxy runs on')
    end)
    local ok, err = proxy:stop()
    t.assert_equals(ok, nil)
    ---@cast err -nil
    t.assert_equals(err.code, helper.ETERM)
    local took = helper.term_took(ctx)
    t.assert_not_equals(took, nil, 'term() still waits')
    t.assert_lt(took, 1)
end

-- A proxy that ends by itself on an error (EHOSTUNREACH: a ROUTER with
-- ROUTER_MANDATORY and a routing id it does not know), not by a stop or a
-- term, closes every socket with 0: the queue of the other direction,
-- stuck at a peer that never comes with linger -1, does not hold the last
-- term.
gl.test_proxy_ended_by_error = function()
    local ctx = zmq.context({ linger = -1 })
    local front_ep, peer_ep = helper.inproc('err-front'), helper.inproc('err-peer')
    local front = assert(ctx:socket('router',
        { bind = front_ep, router_mandatory = true }))
    -- The backend deals its messages round-robin to the peer and to a
    -- TCP endpoint that never answers: those queue for good.
    local peer = assert(ctx:socket('router', { bind = peer_ep }))
    local back = assert(ctx:socket('dealer',
        { connect = { peer_ep, 'tcp://127.0.0.1:1' } }))
    t.assert_equals(back.opts.linger, -1)
    local proxy = assert(zmq.proxy_thread(front, back))
    local client = assert(ctx:socket('dealer', { connect = front_ep }))
    for i = 1, 10 do
        assert(client:send('m' .. i, 1))
    end
    -- Routing id and data: two frames a message.
    t.helpers.retrying({ timeout = 2 }, function()
        t.assert_equals(proxy:stats().backend.messages_out, 20)
    end)
    local got = peer:recv_multipart(1)
    t.assert_not_equals(got, nil)
    ---@cast got -nil
    t.assert_equals(#got, 3) -- the backend, the client, the data
    -- To the frontend, a routing id it does not know (and data: alone,
    -- a ROUTER drops it silently).
    assert(peer:send_multipart({ got[1], 'nobody', 'data' }, 1))
    t.helpers.retrying({ timeout = 2 }, function()
        t.assert_not(proxy:is_running(), 'the proxy runs on')
    end)
    local ok, err = proxy:stop()
    t.assert_equals(ok, nil)
    ---@cast err -nil
    t.assert_equals(err.code, errno.EHOSTUNREACH)
    local took = helper.term_took(ctx, 0)
    t.assert_not_equals(took, nil, 'term(0) still waits')
    t.assert_lt(took, 1)
end

-- The linger of a context: -1 or finite >= 0, checked in Lua and in C
-- (NaN or an infinity would reach an int).
gl.test_context_linger_checked = function()
    local lib = require('zmq.lib') --[[@as zmq.lib]]
    for _, bad in ipairs({ 0 / 0, math.huge, -math.huge, -2, -0.5, 1e10 }) do
        t.assert_error_msg_contains('linger must be a number',
            zmq.context, { linger = bad })
        t.assert_error_msg_contains('linger must be -1 or a finite number',
            lib.context, nil, nil, bad, 1)
        t.assert_error_msg_contains('linger must be -1 or a finite number',
            lib.context, nil, nil, nil, bad)
    end
    for _, good in ipairs({ -1, 0, 2.5 }) do
        local ctx = zmq.context({ linger = good })
        local s = assert(ctx:socket('pair', { linger = 0 }))
        t.assert_equals(s.opts.linger, 0)
        t.assert_equals(assert(ctx:socket('pair')).opts.linger, good)
        ctx:term(0)
    end
    local ctx = zmq.context()
    local s = assert(ctx:socket('pair'))
    t.assert_error_msg_contains('linger must be a number', s.close, s, 0 / 0)
    t.assert_error_msg_contains('linger must be a number', ctx.term, ctx, 0 / 0)
    ctx:term(0)
end

local t = require('luatest')
local errno = require('errno')
local fiber = require('fiber')
local clock = require('clock')

local helper = require('test.helper')
local zmq = helper.zmq

local g = t.group('poll')

g.before_each(function(cg)
    cg.ctx = zmq.context({ linger = 0 })
end)

g.after_each(function(cg)
    cg.ctx:term()
end)

g.test_poll = function(cg)
    local a, a_in = helper.pair(cg.ctx, 'pull', 'push')
    local b, b_in = helper.pair(cg.ctx, 'pull', 'push')

    local start = clock.monotonic()
    t.assert_equals(zmq.poll({ a, b }, 0.1), {})
    t.assert_almost_equals(clock.monotonic() - start, 0.1, 0.08)
    t.assert_equals(zmq.poll({ a }, 0), {})

    assert(b_in:send('to b'))
    local ready = zmq.poll({ a, b }, 1)
    t.assert_equals(#ready, 1)
    t.assert_is(ready[1], b)
    t.assert_equals(b:recv(0), 'to b')

    -- A message that comes while poll() waits wakes it.
    fiber.create(function()
        fiber.sleep(0.05)
        a_in:send('to a')
    end)
    start = clock.monotonic()
    ready = zmq.poll({ a, b }, 2)
    t.assert(clock.monotonic() - start < 1)
    t.assert_is(ready[1], a)
    t.assert_equals(a:recv(0), 'to a')

    assert(a_in:send('1'))
    assert(b_in:send('2'))
    fiber.sleep(0.01)
    t.assert_equals(#zmq.poll({ a, b }, 0), 2)

    t.assert_error_msg_contains('sockets must be a non-empty array', zmq.poll, {})
    t.assert_error_msg_contains('sockets[1] must be a socket', zmq.poll, { 1 })
    t.assert_error_msg_contains('timeout must be a number >= 0', zmq.poll, { a }, -1)
end

-- The event loop may wake the waiters a little before the deadline: the
-- remaining time poll() then computes can be negative.
g.test_poll_short_timeouts = function(cg)
    local a = helper.pair(cg.ctx, 'pull', 'push')
    local b = helper.pair(cg.ctx, 'pull', 'push')
    for _ = 1, 100 do
        t.assert_equals(zmq.poll({ a, b }, 0.002), {})
    end
end

-- A fiber that runs after poll() checked the sockets and before its waiters
-- start can consume the edge of ZMQ_FD: the waiters check again.
g.test_poll_edge_consumed_before_wait = function(cg)
    local d1, peer = helper.pair(cg.ctx, 'dealer', 'dealer')
    local d2 = helper.pair(cg.ctx, 'dealer', 'dealer')
    fiber.new(function()
        peer:send('x')
        d1:send('y') -- processes the command that signalled 'x'
    end)
    local start = clock.monotonic()
    local ready = zmq.poll({ d1, d2 }, 2)
    t.assert(clock.monotonic() - start < 1)
    t.assert_equals(#ready, 1)
    t.assert_is(ready[1], d1)
end

g.test_poll_cancel = function(cg)
    local a = helper.pair(cg.ctx, 'pull', 'push')
    local b = helper.pair(cg.ctx, 'pull', 'push')
    for _, sockets in ipairs({ { a }, { a, b } }) do
        local f = fiber.new(zmq.poll, sockets)
        f:set_joinable(true)
        fiber.yield()
        f:cancel()
        local ok, err = f:join()
        t.assert_equals(ok, false)
        t.assert_equals(err.type, 'FiberIsCancelled')
    end
end

g.test_proxy = function(cg)
    local frontend, fep = helper.tcp_bound(cg.ctx, 'router')
    local backend, bep = helper.tcp_bound(cg.ctx, 'dealer')
    local capture, capture_out = helper.pair(cg.ctx, 'pull', 'push')
    local broker = fiber.create(zmq.proxy, frontend, backend, capture_out)

    -- Workers behind the broker.
    for w = 1, 2 do
        local rep = assert(cg.ctx:socket('rep', { connect = bep }))
        fiber.create(function()
            while true do
                local m = rep:recv()
                if not m then return end
                rep:send(('worker %d: %s'):format(w, m))
            end
        end)
    end

    local clients = {}
    for i = 1, 4 do
        clients[i] = assert(cg.ctx:socket('req', { connect = fep }))
    end
    for round = 1, 5 do
        for i, c in ipairs(clients) do
            assert(c:send(('req %d.%d'):format(i, round)))
        end
        for i, c in ipairs(clients) do
            t.assert_str_matches(c:recv(2), ('^worker %%d: req %d%%.%d$'):format(i, round))
        end
    end
    local captured = 0
    while capture:recv_multipart(0) do
        captured = captured + 1
    end
    t.assert_equals(captured, 4 * 5 * 2)
    broker:cancel()
end

g.test_monitor = function(cg)
    local rep, ep = helper.tcp_bound(cg.ctx, 'rep')
    local req = assert(cg.ctx:socket('req'))
    local mon = assert(req:monitor({ 'connected', 'disconnected', 'handshake_succeeded' }))
    local all = assert(rep:monitor())
    assert(req:connect(ep))

    local ev = assert(mon:recv(2))
    t.assert_equals(ev.event, 'connected')
    t.assert_equals(ev.endpoint, ep)
    t.assert_type(ev.value, 'number')
    t.assert_equals(assert(mon:recv(2)).event, 'handshake_succeeded')

    local seen = {}
    while true do
        local e = all:recv(0.3)
        if not e then break end
        seen[e.event] = true
    end
    t.assert(seen.accepted, 'the server saw the connection')

    rep:close()
    t.assert_equals(assert(mon:recv(2)).event, 'disconnected')
    t.assert_equals(mon:close(), true)
    t.assert_equals(all:close(), true)
    t.assert_error_msg_contains('socket is closed', mon.recv, mon, 0)
end

g.test_monitor_validation = function(cg)
    local s = assert(cg.ctx:socket('req'))
    t.assert_error_msg_contains("unknown monitor event 'nope'", s.monitor, s, { 'nope' })
    t.assert_error_msg_contains('events must be a non-empty array', s.monitor, s, {})
    local mon = assert(s:monitor())
    local ok, err = mon:recv(0)
    t.assert_equals(ok, nil)
    t.assert_equals(err.code, errno.ETIMEDOUT)
    mon:close()
end

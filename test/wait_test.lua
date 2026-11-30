-- Regressions of the wait model of zmq/lib/wait.c: lost wake-ups, wake-up storms,
-- spinning, and closing a socket that fibers watch.
local t = require('luatest')
local fiber = require('fiber')
local clock = require('clock') --[[@as {monotonic: fun(): number, thread: fun(): number}]]
local errno = require('errno')

local helper = require('test.helper')
local zmq = helper.zmq

local g = t.group('wait')

g.before_each(function(cg)
    cg.ctx = zmq.context({ linger = 0 })
end)

g.after_each(function(cg)
    cg.ctx:term(0)
end)

---CPU time of this thread spent in `fn`, and the wall time.
---@param fn fun()
---@return number cpu
---@return number wall
local function cpu_of(fn)
    local c0, w0 = clock.thread(), clock.monotonic()
    fn()
    return clock.thread() - c0, clock.monotonic() - w0
end

-- Two fibers polling one socket woke each other forever: each check of
-- ZMQ_EVENTS woke every waiter.
g.test_two_pollers_no_spin = function(cg)
    local pull = cg.ctx:socket('pull', { bind = helper.inproc('pollers') })
    local done = fiber.channel(2)
    local cpu, wall = cpu_of(function()
        for _ = 1, 2 do
            fiber.create(function()
                done:put(#zmq.poll({ pull }, 0.3))
            end)
        end
        t.assert_equals(done:get(2), 0)
        t.assert_equals(done:get(2), 0)
    end)
    t.assert_almost_equals(wall, 0.3, 0.2)
    t.assert_lt(cpu, 0.1, 'the pollers spin')
end

-- A send that waits at the HWM must sleep, not spin.
g.test_blocked_send_no_spin = function(cg)
    local ep = helper.inproc('hwm')
    local pull = cg.ctx:socket('pull', { bind = ep, rcvhwm = 1 })
    local push = cg.ctx:socket('push', { connect = ep, sndhwm = 1 })
    local ok, err
    for _ = 1, 100 do
        ok, err = push:send('x', 0)
        if not ok then break end
    end
    helper.assert_zmq_error(err, 'zmq_send', errno.ETIMEDOUT)
    local cpu, wall = cpu_of(function()
        ok, err = push:send('x', 0.3)
    end)
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_send', errno.ETIMEDOUT)
    t.assert_almost_equals(wall, 0.3, 0.2)
    t.assert_lt(cpu, 0.1, 'the send spins')
    pull:close()
end

-- A ROUTER with ROUTER_MANDATORY is writable when any peer is: a send to a
-- full peer must wait with a backoff, yielding, not retry at once forever.
g.test_router_mandatory_full_peer = function(cg)
    local ep = helper.inproc('mandatory')
    local router = assert(cg.ctx:socket('router',
        { router_mandatory = true, sndhwm = 2, bind = ep }))
    local a = assert(cg.ctx:socket('dealer',
        { routing_id = 'A', rcvhwm = 2, connect = ep }))
    local b = assert(cg.ctx:socket('dealer', { routing_id = 'B', connect = ep }))
    -- The router knows both peers once they have said something.
    assert(a:send('hi'))
    assert(b:send('hi'))
    for _ = 1, 2 do
        local m = assert(router:recv_multipart(1))
        t.assert_equals(m[2], 'hi')
    end
    -- Fill A: it does not read.
    local ok, err
    for _ = 1, 10000 do
        ok, err = router:send_multipart({ 'A', 'x' }, 0)
        if not ok then break end
    end
    helper.assert_zmq_error(err, 'zmq_send', errno.ETIMEDOUT)
    local ticks = 0
    local beat = fiber.create(function()
        while true do
            fiber.sleep(0.01)
            ticks = ticks + 1
        end
    end)
    local cpu, wall = cpu_of(function()
        ok, err = router:send_multipart({ 'A', 'x' }, 0.5)
    end)
    beat:cancel()
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_send', errno.ETIMEDOUT)
    t.assert_almost_equals(wall, 0.5, 0.3)
    t.assert_ge(ticks, 15, 'the heartbeat starved')
    t.assert_lt(cpu, 0.25, 'the send spins')
    -- B is not affected; once A reads, the send to A goes.
    assert(router:send_multipart({ 'B', 'y' }, 1))
    t.assert_equals(b:recv(1), 'y')
    local reader = fiber.create(function()
        while a:recv(1) do end
    end)
    t.assert(router:send_multipart({ 'A', 'z' }, 2))
    a:close()
    reader:cancel()
end

-- A failed recv by another fiber processes the mailbox: it may consume the
-- activate_write a writer sleeps for. The writer must still be woken.
g.test_failed_recv_passes_pollout_on = function(cg)
    local ep = helper.inproc('lost-pollout')
    local peer = assert(cg.ctx:socket('dealer', { bind = ep, rcvhwm = 4 }))
    local d = assert(cg.ctx:socket('dealer', { connect = ep, sndhwm = 4 }))
    local queued = 0
    while d:send('x', 0) do
        queued = queued + 1
    end
    t.assert_gt(queued, 0)
    local sent
    local writer = fiber.create(function()
        sent = d:send('last', 5)
    end)
    fiber.yield() -- the writer waits for POLLOUT now
    t.assert_equals(sent, nil)
    -- Drain the peer and fail a recv on d before the writer runs again.
    for _ = 1, queued do
        assert(peer:recv(0))
    end
    local data, err = d:recv(0)
    t.assert_equals(data, nil)
    helper.assert_zmq_error(err, 'zmq_recv', errno.ETIMEDOUT)
    local t0 = clock.monotonic()
    t.helpers.retrying({ timeout = 2, delay = 0.01 }, function()
        t.assert_equals(sent, true)
    end)
    t.assert_lt(clock.monotonic() - t0, 1, 'the writer missed its wake-up')
    t.assert_equals(peer:recv(1), 'last')
    t.assert_equals(writer:status(), 'dead')
end

-- Closing a socket that fibers wait on: they fail with ENOTSOCK, the zmq
-- socket is closed once they are out, and term() does not hang.
g.test_close_with_waiters = function()
    local ctx = zmq.context({ linger = 0 })
    local pull = assert(ctx:socket('pull', { bind = helper.inproc('close') }))
    local errors = fiber.channel(3)
    for _ = 1, 3 do
        fiber.create(function()
            local _, err = pull:recv(5)
            errors:put(err)
        end)
    end
    fiber.yield()
    pull:close()
    -- New fds while the waiters still watch the old one.
    local others = {}
    for i = 1, 5 do
        others[i] = assert(ctx:socket('pair'))
    end
    for _ = 1, 3 do
        helper.assert_zmq_error(errors:get(1), 'zmq_recv', errno.ENOTSOCK)
    end
    t.assert_error_msg_contains('socket is closed', pull.recv, pull, 0)
    local done = fiber.channel(1)
    fiber.create(function() done:put(ctx:term(0)) end)
    t.assert_equals(done:get(2), true, 'term hangs: the socket was not closed')
    for _, s in ipairs(others) do
        t.assert(s:is_closed())
    end
end

-- A cancelled waiter is out too: the deferred close happens.
g.test_close_with_cancelled_waiter = function()
    local ctx = zmq.context({ linger = 0 })
    local pull = assert(ctx:socket('pull', { bind = helper.inproc('cancel') }))
    local f = fiber.new(function() return pull:recv(5) end)
    f:set_joinable(true)
    fiber.yield()
    pull:close()
    f:cancel()
    local ok, data, err = f:join()
    t.assert_equals({ ok, data }, { true, nil })
    t.assert(err.code == errno.ENOTSOCK or err.code == errno.ECANCELED)
    local done = fiber.channel(1)
    fiber.create(function() done:put(ctx:term(0)) end)
    t.assert_equals(done:get(2), true)
end

-- Review of e1f02b8, finding 1: poll() on sockets of a shut down context
-- spun in the cord until its deadline (readable() took ETERM for "not
-- readable", the wait failed at once with ETERM and poll() went round).
-- It fails at once with the error now.
g.test_poll_after_shutdown = function()
    local ctx = zmq.context({ linger = 0 })
    local a = assert(ctx:socket('pull', { bind = helper.inproc('shut-a') }))
    local b = assert(ctx:socket('pull', { bind = helper.inproc('shut-b') }))
    ctx:shutdown()
    for _, set in ipairs({ { a }, { a, b } }) do
        local ready, err
        local cpu, wall = cpu_of(function()
            ready, err = zmq.poll(set, 0.5)
        end)
        t.assert_equals(ready, nil, 'poll ignored ETERM')
        helper.assert_zmq_error(err, 'zmq_poll', helper.ETERM)
        t.assert_lt(wall, 0.1)
        t.assert_lt(cpu, 0.1)
    end
    ctx:term(0)
end

-- The same when the context is shut down while poll() waits.
g.test_poll_shutdown_while_waiting = function()
    for _, n in ipairs({ 1, 2 }) do
        local ctx = zmq.context({ linger = 0 })
        local set = {}
        for i = 1, n do
            set[i] = assert(ctx:socket('pull', { bind = helper.inproc('shut-w') }))
        end
        local result = fiber.channel(1)
        fiber.create(function()
            result:put({ zmq.poll(set, 1) })
        end)
        fiber.yield()
        ctx:shutdown()
        local t0 = clock.monotonic()
        local r = result:get(2)
        t.assert_lt(clock.monotonic() - t0, 0.5, 'poll spun until its deadline')
        t.assert_equals(r[1], nil)
        helper.assert_zmq_error(r[2], 'zmq_poll', helper.ETERM)
        ctx:term(0)
    end
end

-- Finding 7: the backoff of a send to a full peer of a ROUTER with
-- ROUTER_MANDATORY watched ZMQ_FD, so any traffic coming to the router
-- woke it long before its 1 to 50 ms. It sleeps on a timer now.
g.test_backoff_not_woken_by_traffic = function(cg)
    local ep = helper.inproc('backoff-traffic')
    local router = assert(cg.ctx:socket('router',
        { router_mandatory = true, sndhwm = 2, rcvhwm = 100000, bind = ep }))
    local a = assert(cg.ctx:socket('dealer',
        { routing_id = 'A', rcvhwm = 2, connect = ep }))
    local b = assert(cg.ctx:socket('dealer', { routing_id = 'B', connect = ep }))
    assert(a:send('hi'))
    assert(b:send('hi'))
    for _ = 1, 2 do assert(router:recv_multipart(1)) end
    while router:send_multipart({ 'A', 'x' }, 0) do end
    -- B talks to the router all along and a fiber serves what comes: the
    -- fd of the router keeps firing.
    local talker = fiber.create(function()
        while true do
            b:send('noise', 0)
            fiber.sleep(0.001)
        end
    end)
    local server = fiber.create(function()
        while true do
            local m, rerr = router:recv_multipart(1)
            if m == nil and rerr.code ~= errno.ETIMEDOUT then break end
        end
    end)
    local lib = require('zmq.lib') --[[@as zmq.lib]]
    local ud = rawget(router, 1) --[[@as userdata]]
    local _, before = lib.waits(ud)
    local ok, err = router:send_multipart({ 'A', 'x' }, 0.5)
    local _, after = lib.waits(ud)
    local waits = after - before
    talker:cancel()
    server:cancel()
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_send', errno.ETIMEDOUT)
    -- 1 + 2 + 4 + ... + 50 ms: about 15 sleeps in 0.5 s; about one a
    -- message of B (some 400) when the traffic wakes it.
    t.assert_lt(waits, 40, 'the backoff is woken by traffic')
end

-- A close wakes a send in its backoff (a timer, no fd) at once.
g.test_close_during_backoff = function()
    local ctx = zmq.context({ linger = 0 })
    local ep = helper.inproc('backoff-close')
    local router = assert(ctx:socket('router',
        { router_mandatory = true, sndhwm = 2, bind = ep }))
    local a = assert(ctx:socket('dealer', { routing_id = 'A', rcvhwm = 2, connect = ep }))
    local b = assert(ctx:socket('dealer', { routing_id = 'B', connect = ep }))
    assert(a:send('hi'))
    assert(b:send('hi'))
    for _ = 1, 2 do assert(router:recv_multipart(1)) end
    while router:send_multipart({ 'A', 'x' }, 0) do end
    local result = fiber.channel(1)
    fiber.create(function()
        result:put({ pcall(router.send_multipart, router, { 'A', 'x' }, 5) })
    end)
    -- Past the first backoffs, into the 50 ms ones.
    fiber.sleep(0.2)
    local t0 = clock.monotonic()
    router:close()
    local r = result:get(1)
    t.assert_lt(clock.monotonic() - t0, 0.02, 'the close did not wake the backoff')
    t.assert_equals(r[1], true)
    t.assert_equals(r[2], nil)
    helper.assert_zmq_error(r[3], 'zmq_send', errno.ENOTSOCK)
    local done = fiber.channel(1)
    fiber.create(function() done:put(ctx:term(0)) end)
    t.assert_equals(done:get(2), true)
end

-- Review round 2, item 5: a socket closed while poll() waits on it gives
-- nil and ENOTSOCK, as a recv that waits does, whether poll() waits for
-- one socket or more (with one it raised); poll() of a socket closed
-- before raises.
g.test_close_during_poll = function(cg)
    for _, n in ipairs({ 1, 2 }) do
        local set = {}
        for i = 1, n do
            set[i] = assert(cg.ctx:socket('pull', { bind = helper.inproc('poll-close') }))
        end
        local result = fiber.channel(1)
        fiber.create(function()
            result:put({ pcall(zmq.poll, set, 2) })
        end)
        fiber.yield() -- poll() waits on them now
        set[n]:close()
        local r = result:get(1)
        t.assert_equals(r[1], true, ('%d socket(s): poll raised %s'):format(n, tostring(r[2])))
        t.assert_equals(r[2], nil)
        helper.assert_zmq_error(r[3], 'zmq_poll', errno.ENOTSOCK)
        t.assert_error_msg_contains('socket is closed', zmq.poll, set, 0)
    end
end

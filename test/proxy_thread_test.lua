local t = require('luatest')
local fiber = require('fiber')
local errno = require('errno')
local lib = require('zmq.lib') --[[@as zmq.lib]]

-- Frames a stop may let through: the one in flight, plus what the relaxed
-- counters of a weakly ordered CPU (arm64) show late in the snapshot that
-- stop() takes. Before the stop was checked per frame this was up to a
-- burst of 1000 messages.
local STOP_SLACK = 3

local helper = require('test.helper')
local zmq = helper.zmq

local g = t.group('proxy_thread')

g.before_each(function(cg)
    cg.ctx = zmq.context({ linger = 0 })
end)

g.after_each(function(cg)
    cg.ctx:term(0)
end)

---A PULL -> PUSH proxy thread, a producer and a consumer.
---@param ctx zmq.Context
---@param capture? zmq.Socket
---@return zmq.ProxyThread proxy
---@return zmq.Socket producer
---@return zmq.Socket consumer
---@return zmq.Socket frontend handed over
local function pipeline(ctx, capture)
    local fe, be = helper.inproc('fe'), helper.inproc('be')
    local front = assert(ctx:socket('pull', { bind = fe }))
    local back = assert(ctx:socket('push', { bind = be }))
    local proxy = assert(zmq.proxy_thread(front, back, capture))
    local producer = assert(ctx:socket('push', { connect = fe }))
    local consumer = assert(ctx:socket('pull', { connect = be }))
    return proxy, producer, consumer, front
end

g.test_forward = function(cg)
    local proxy, producer, consumer, front = pipeline(cg.ctx)
    t.assert(proxy:is_running())
    t.assert_str_contains(tostring(proxy), 'zmq.proxy')
    -- The sockets are the thread's.
    t.assert(front:is_closed())
    t.assert_error_msg_contains('socket is closed', front.recv, front, 0)
    for i = 1, 100 do
        assert(producer:send(tostring(i), 1))
    end
    for i = 1, 100 do
        t.assert_equals(consumer:recv(1), tostring(i))
    end
    assert(producer:send_multipart({ 'a', 'b', 'c' }, 1))
    t.assert_equals(consumer:recv_multipart(1), { 'a', 'b', 'c' })
    local stats = proxy:stats()
    t.assert_equals(stats.frontend.messages_in, 103)
    t.assert_equals(stats.backend.messages_out, 103)
    t.assert_equals(stats.frontend.bytes_in, 9 + 90 * 2 + 3 + 3)
    t.assert_equals(stats.backend.messages_in, 0)
    t.assert_equals(stats.frontend.messages_out, 0)
    t.assert_equals(proxy:stop(), true)
    t.assert_not(proxy:is_running())
    t.assert_str_contains(tostring(proxy), 'stopped')
    t.assert_equals(proxy:stop(), true)
    t.assert_error_msg_contains('proxy is stopped', proxy.pause, proxy)
    -- The counters stay readable.
    t.assert_equals(proxy:stats().backend.messages_out, 103)
end

g.test_pause_resume = function(cg)
    local proxy, producer, consumer = pipeline(cg.ctx)
    t.assert_equals(proxy:pause(), true)
    assert(producer:send('held', 1))
    local data, err = consumer:recv(0.2)
    t.assert_equals(data, nil)
    helper.assert_zmq_error(err, 'zmq_recv', errno.ETIMEDOUT)
    -- Commands keep working while paused, many of them.
    for _ = 1, 50 do
        proxy:pause()
        proxy:stats()
    end
    for _ = 1, 1500 do
        proxy:pause()
    end
    t.assert_equals(proxy:resume(), true)
    t.assert_equals(consumer:recv(1), 'held')
    t.assert_equals(proxy:stats().frontend.messages_in, 1)
    proxy:stop()
end

g.test_concurrent_stats = function(cg)
    local proxy, producer, consumer = pipeline(cg.ctx)
    assert(producer:send('x', 1))
    t.assert_equals(consumer:recv(1), 'x')
    local results = fiber.channel(20)
    for _ = 1, 20 do
        fiber.create(function()
            proxy:resume()
            local s = proxy:stats()
            results:put(s and s.frontend.messages_in)
        end)
    end
    for _ = 1, 20 do
        t.assert_equals(results:get(2), 1)
    end
    proxy:stop()
end

g.test_capture = function(cg)
    local cap_ep = helper.inproc('capture')
    local cap = assert(cg.ctx:socket('push', { bind = cap_ep }))
    local tap = assert(cg.ctx:socket('pull', { connect = cap_ep }))
    local proxy, producer, consumer = pipeline(cg.ctx, cap)
    t.assert(cap:is_closed())
    assert(producer:send_multipart({ 'k', 'v' }, 1))
    t.assert_equals(consumer:recv_multipart(1), { 'k', 'v' })
    t.assert_equals(tap:recv_multipart(1), { 'k', 'v' })
    proxy:stop()
end

g.test_broker = function(cg)
    local fe, be = helper.inproc('router'), helper.inproc('dealer')
    local proxy = assert(zmq.proxy_thread(
        assert(cg.ctx:socket('router', { bind = fe })),
        assert(cg.ctx:socket('dealer', { bind = be }))))
    local workers = {}
    for i = 1, 2 do
        local rep = assert(cg.ctx:socket('rep', { connect = be }))
        workers[i] = fiber.create(function()
            while true do
                local req = rep:recv()
                if req == nil then break end
                rep:send(req .. '@' .. i)
            end
        end)
    end
    local replies = fiber.channel(10)
    for c = 1, 10 do
        fiber.create(function()
            local req = assert(cg.ctx:socket('req', { connect = fe }))
            assert(req:send('q' .. c, 1))
            replies:put(req:recv(2))
            req:close()
        end)
    end
    local seen = {}
    for _ = 1, 10 do
        local r = replies:get(3)
        t.assert_str_matches(r, '^q%d+@[12]$')
        seen[r:match('^(q%d+)')] = true
    end
    for c = 1, 10 do
        t.assert(seen['q' .. c], c)
    end
    proxy:stop()
end

g.test_validation = function(cg)
    local a = assert(cg.ctx:socket('pull'))
    local b = assert(cg.ctx:socket('push'))
    local other = zmq.context()
    local c = assert(other:socket('push'))
    t.assert_error_msg_contains('Usage: zmq.proxy_thread', zmq.proxy_thread, a)
    t.assert_error_msg_contains('Usage: zmq.proxy_thread', zmq.proxy_thread,
        nil, b)
    t.assert_error_msg_contains('Usage: zmq.proxy_thread', zmq.proxy_thread,
        a, b, 'x')
    t.assert_error_msg_contains('must differ', zmq.proxy_thread, a, a)
    t.assert_error_msg_contains('must differ', zmq.proxy_thread, a, b, b)
    t.assert_error_msg_contains('of one context', zmq.proxy_thread, a, c)
    -- No socket handed over while a fiber waits on it.
    local f = fiber.create(function() a:recv(5) end)
    fiber.yield()
    t.assert_error_msg_contains('a fiber waits', zmq.proxy_thread, a, b)
    f:cancel()
    fiber.yield()
    -- The failures above handed nothing over.
    t.assert_not(a:is_closed())
    t.assert_not(c:is_closed())
    local proxy = assert(zmq.proxy_thread(a, b))
    t.assert_error_msg_contains('Usage: proxy:pause()', proxy.pause, {})
    t.assert_error_msg_contains('socket is closed', zmq.proxy_thread, a, b)
    proxy:stop()
    other:term(0)
end

-- term() of the context of the sockets stops the proxy and waits for it.
g.test_term_stops = function()
    local ctx = zmq.context({ linger = 0 })
    local proxy, producer, consumer = pipeline(ctx)
    assert(producer:send('x', 1))
    t.assert_equals(consumer:recv(1), 'x')
    t.assert_equals(helper.ctx_info(ctx).refs, 2) -- the state, the thread
    t.assert_equals(ctx:term(0), true)
    t.assert_not(proxy:is_running())
    t.assert_equals(proxy:stop(), true)
    t.assert_error_msg_contains('proxy is stopped', proxy.resume, proxy)
end

-- The finalizer stops it, without waiting.
g.test_gc_stops = function()
    local keep = zmq.context({ name = 'test-proxy-gc', linger = 0 })
    ---@type zmq.ProxyThread?
    local proxy = pipeline(keep)
    t.assert_equals(helper.ctx_info(keep).refs, 2)
    proxy = nil
    collectgarbage()
    collectgarbage()
    t.helpers.retrying({ timeout = 2 }, function()
        t.assert_equals(helper.ctx_info(keep).refs, 1)
    end)
    keep:term(0)
end

-- A shut down context ends the proxy: stop() tells why.
g.test_shutdown_ends = function()
    local ctx = zmq.context({ linger = 0 })
    local proxy = pipeline(ctx)
    ctx:shutdown()
    t.helpers.retrying({ timeout = 2 }, function()
        t.assert_not(proxy:is_running())
    end)
    local ok, err = proxy:stop()
    t.assert_equals(ok, nil)
    -- The call that failed: zmq_poll, zmq_getsockopt, zmq_msg_recv.
    ---@cast err -nil
    t.assert_equals(err.code, helper.ETERM)
    t.assert_str_matches(err.op, 'zmq_.*')
    ctx:term(0)
end

-- stop() waits in the event loop: other fibers run meanwhile.
g.test_stop_does_not_block = function(cg)
    local proxy = pipeline(cg.ctx)
    local ticks = 0
    local f = fiber.create(function()
        while true do
            ticks = ticks + 1
            fiber.yield()
        end
    end)
    proxy:stop()
    f:cancel()
    t.assert_ge(ticks, 1)
end

---Wait, yielding, up to `timeout` for `fn` to return in a fiber of its
---own: its results, or nil when it did not end in time.
---@param timeout number
---@param fn fun(): any
---@return table?
local function within(timeout, fn)
    local result = fiber.channel(1)
    fiber.create(function() result:put({ fn() }) end)
    return result:get(timeout)
end

-- Review of e1f02b8, finding 2: zmq_proxy_steerable sends to the capture
-- socket blocking, and does not read its control meanwhile: a capture that
-- takes nothing (a PUSH with no peer) stalled the proxy and made stop()
-- and term() wait forever. A capture that cannot take a message drops it
-- now, and stats() counts them.
g.test_capture_full_does_not_stall = function(cg)
    local cap = assert(cg.ctx:socket('push', { bind = helper.inproc('cap-nopeer') }))
    local proxy, producer, consumer = pipeline(cg.ctx, cap)
    for i = 1, 3 do
        assert(producer:send_multipart({ 'k' .. i, 'v' .. i }, 1))
    end
    for i = 1, 3 do
        t.assert_equals(consumer:recv_multipart(1), { 'k' .. i, 'v' .. i },
            'the proxy is stalled by its capture')
    end
    t.assert_equals(proxy:stats().capture_dropped, 3)
    t.assert_equals(within(2, function() return proxy:stop() end), { true },
        'stop() hangs')
end

-- A backend that takes nothing more (its peer does not read) holds the
-- messages in the frontend; stop() is prompt all the same, and nothing is
-- lost or split once the peer reads again.
g.test_backend_full = function(cg)
    local fe, be = helper.inproc('full-fe'), helper.inproc('full-be')
    local front = assert(cg.ctx:socket('pull', { bind = fe, rcvhwm = 10 }))
    local back = assert(cg.ctx:socket('push', { bind = be, sndhwm = 2 }))
    local proxy = assert(zmq.proxy_thread(front, back))
    local producer = assert(cg.ctx:socket('push', { connect = fe, sndhwm = 10 }))
    local consumer = assert(cg.ctx:socket('pull', { connect = be, rcvhwm = 2 }))
    local sent = 0
    while producer:send_multipart({ 'a' .. sent, 'b', 'c' }, 0.1) do
        sent = sent + 1
    end
    t.assert_gt(sent, 4)
    for i = 0, sent - 1 do
        t.assert_equals(consumer:recv_multipart(1), { 'a' .. i, 'b', 'c' })
    end
    -- Full again, then stopped.
    while producer:send('x', 0.1) do end
    t.assert_equals(within(2, function() return proxy:stop() end), { true })
end

-- Finding 3: a stop() cancelled before TERMINATE was queued made the next
-- stop() wait for a proxy that kept running. Stopping is a flag now, set
-- before anything waits.
g.test_stop_after_cancelled_stop = function(cg)
    local proxy = pipeline(cg.ctx)
    local f = fiber.new(function() return proxy:stop() end)
    f:set_joinable(true)
    f:cancel()
    local ok, res, err = f:join()
    t.assert_equals(ok, true)
    if res == nil then
        t.assert_equals(err.code, errno.ECANCELED)
    end
    t.assert_equals(within(2, function() return proxy:stop() end), { true })
    t.assert_not(proxy:is_running())
end

-- Finding 5: the last ctx:term() returned before the zmq context was
-- terminated when a proxy thread let its reference go after it said it
-- was done: the linger of the sockets of the proxy was not waited for.
g.test_term_waits_for_proxy_linger = function()
    for _ = 1, 5 do
        local ctx = zmq.context({ linger = 0.3 })
        local fe = helper.inproc('linger-fe')
        local front = assert(ctx:socket('pull', { bind = fe }))
        -- Never connects: what it is given stays queued, for its linger.
        local back = assert(ctx:socket('push', { connect = 'tcp://127.0.0.1:1' }))
        local proxy = assert(zmq.proxy_thread(front, back))
        local producer = assert(ctx:socket('push', { connect = fe, linger = 0 }))
        assert(producer:send('x', 1))
        t.helpers.retrying({ timeout = 2 }, function()
            t.assert_equals(proxy:stats().backend.messages_out, 1)
        end)
        local t0 = require('clock').monotonic()
        t.assert_equals(ctx:term(), true)
        t.assert_ge(require('clock').monotonic() - t0, 0.25,
            'term() did not wait for the linger')
    end
end

-- Review round 2, item 1: the capture is shared by both directions; a
-- direction yielded its turn in the middle of a message (a burst was 1000
-- frames), and the other one sent a message to the capture then: the tap
-- got one message of the frames of both. The boundaries of the messages
-- on the tap must be those of the messages forwarded.
g.test_capture_keeps_messages_apart = function(cg)
    local fe, be = helper.inproc('cap-fe'), helper.inproc('cap-be')
    local cap_ep = helper.inproc('cap-tap')
    local front = assert(cg.ctx:socket('pair', { bind = fe }))
    local back = assert(cg.ctx:socket('pair', { bind = be }))
    local cap = assert(cg.ctx:socket('push', { bind = cap_ep }))
    local tap = assert(cg.ctx:socket('pull', { connect = cap_ep }))
    local a = assert(cg.ctx:socket('pair', { connect = fe }))
    local b = assert(cg.ctx:socket('pair', { connect = be }))
    -- Both ways at once, queued before the proxy starts: longer than a
    -- burst one way, short ones the other.
    local long_a, long_b = {}, {}
    for i = 1, 1500 do long_a[i] = 'a' .. i end
    for i = 1, 1200 do long_b[i] = 'b' .. i end
    assert(a:send_multipart(long_a, 1))
    assert(a:send_multipart(long_a, 1))
    for i = 1, 3 do assert(b:send_multipart({ 'b' .. i, 'tail' }, 1)) end
    assert(b:send_multipart(long_b, 1))
    local proxy = assert(zmq.proxy_thread(front, back, cap))
    t.assert_equals(b:recv_multipart(2), long_a)
    t.assert_equals(b:recv_multipart(2), long_a)
    for i = 1, 3 do
        t.assert_equals(a:recv_multipart(2), { 'b' .. i, 'tail' })
    end
    t.assert_equals(a:recv_multipart(2), long_b)
    local seen = {}
    for _ = 1, 6 do
        local m = assert(tap:recv_multipart(2))
        local tag = table.concat(m, ',')
        if #m == 1500 and tag == table.concat(long_a, ',') then
            tag = 'long a'
        elseif #m == 1200 and tag == table.concat(long_b, ',') then
            tag = 'long b'
        end
        seen[#seen + 1] = tag
    end
    table.sort(seen)
    t.assert_equals(seen, { 'b1,tail', 'b2,tail', 'b3,tail', 'long a', 'long a',
        'long b' }, 'the tap got messages cut or mixed')
    t.assert_equals(proxy:stats().capture_dropped, 0)
    proxy:stop()
end

-- Item 2: a paused proxy polled its wake-up pipe only, forever: a shutdown
-- of the context went unnoticed, and stop() said true. It notices it now
-- (within 100 ms), and stop() gives ETERM.
g.test_paused_proxy_sees_shutdown = function()
    local ctx = zmq.context({ linger = 0 })
    local proxy = pipeline(ctx)
    proxy:pause()
    fiber.sleep(0.05)
    ctx:shutdown()
    t.helpers.retrying({ timeout = 1 }, function()
        t.assert_not(proxy:is_running(), 'the paused proxy runs on')
    end)
    local ok, err = proxy:stop()
    t.assert_equals(ok, nil)
    ---@cast err -nil
    t.assert_equals(err.code, helper.ETERM)
    ctx:term(0)
end

-- A stop() after a shutdown reports it, not a success.
g.test_stop_after_shutdown = function()
    local ctx = zmq.context({ linger = 0 })
    local proxy = pipeline(ctx)
    proxy:pause()
    fiber.sleep(0.05)
    ctx:shutdown()
    local ok, err = proxy:stop()
    t.assert_equals(ok, nil, 'stop() reported a success')
    ---@cast err -nil
    t.assert_equals(err.code, helper.ETERM)
    ctx:term(0)
end

-- Item 3: REQ and REP sockets cannot be proxied (a REP refuses a second
-- recv before its reply: EFSM, which ended the proxy): refused at once.
g.test_req_rep_refused = function(cg)
    for _, stype in ipairs({ 'req', 'rep' }) do
        local s = assert(cg.ctx:socket(stype))
        local d = assert(cg.ctx:socket('dealer'))
        local r = assert(cg.ctx:socket('router'))
        t.assert_error_msg_contains('REQ and REP sockets cannot be proxied',
            zmq.proxy_thread, s, d)
        t.assert_error_msg_contains('REQ and REP sockets cannot be proxied',
            zmq.proxy_thread, r, s)
        t.assert_error_msg_contains('REQ and REP sockets cannot be proxied',
            zmq.proxy_thread, r, d, s)
        t.assert_not(s:is_closed())
    end
end

-- Item 4: a term() whose fiber is cancelled meanwhile returned true before
-- the proxy ended, leaving the term and the linger to a background thread.
-- It completes the term (bounded: the stop is prompt, then the linger),
-- then raises FiberIsCancelled.
g.test_term_cancelled = function()
    local clock = require('clock')
    local ctx = zmq.context({ linger = 0.3 })
    local fe = helper.inproc('cancel-fe')
    local front = assert(ctx:socket('pull', { bind = fe }))
    local back = assert(ctx:socket('push', { connect = 'tcp://127.0.0.1:1' }))
    local proxy = assert(zmq.proxy_thread(front, back))
    local producer = assert(ctx:socket('push', { connect = fe, linger = 0 }))
    assert(producer:send('x', 1))
    t.helpers.retrying({ timeout = 2 }, function()
        t.assert_equals(proxy:stats().backend.messages_out, 1)
    end)
    local t0 = clock.monotonic()
    local f = fiber.new(function() return ctx:term() end)
    f:set_joinable(true)
    fiber.yield() -- term() waits now
    f:cancel()
    local ok, err = f:join()
    t.assert_equals(ok, false, 'term() reported a success')
    t.assert_str_contains(tostring(err), 'fiber is cancelled')
    t.assert_ge(clock.monotonic() - t0, 0.25, 'term() did not wait for the linger')
    t.assert(ctx:is_closed())
    t.assert_not(proxy:is_running())
end

-- Review round 3, item 1: the wait of term() for a proxy, in a cancelled
-- fiber, went round coio_wait, which returns at once in a cancelled fiber
-- without a yield: the cord spun until the thread was done. The thread is
-- held back 0.2 s here: another fiber must run meanwhile.
g.test_cancelled_term_yields = function()
    local clock = require('clock')

    local ctx = zmq.context({ linger = 0 })
    local proxy = pipeline(ctx)
    lib.proxy_test_delay(rawget(proxy, 1) --[[@as userdata]], 0.2)
    local ticks = 0
    local ticker = fiber.create(function()
        while true do
            fiber.sleep(0.01)
            ticks = ticks + 1
        end
    end)
    local ticks_at_end
    local f = fiber.new(function()
        local ok, err = pcall(ctx.term, ctx)
        ticks_at_end = ticks
        return ok, err
    end)
    f:set_joinable(true)
    local t0 = clock.monotonic()
    f:cancel() -- before it runs: cancelled all along its term()
    local _, ok, err = f:join()
    ticker:cancel()
    t.assert_equals(ok, false)
    t.assert_str_contains(tostring(err), 'fiber is cancelled')
    t.assert_ge(clock.monotonic() - t0, 0.15, 'term() did not wait for the thread')
    t.assert_ge(ticks_at_end, 5, 'the cord did not yield while term() waited')
    t.assert_not(proxy:is_running())
end

-- Item 2: a stop was looked at between bursts only, and a burst is up to
-- 1000 messages: after a stop request the proxy went on forwarding. It
-- looks at it before each message now.
g.test_stop_between_messages = function(cg)
    for _ = 1, 3 do
        -- Endpoints of each round: the thread closes those of the last
        -- one asynchronously.
        local fe, be = helper.inproc('stop-fe'), helper.inproc('stop-be')
        local front = assert(cg.ctx:socket('pull', { bind = fe, rcvhwm = 300000 }))
        local back = assert(cg.ctx:socket('push', { bind = be, sndhwm = 300000 }))
        local producer = assert(cg.ctx:socket('push', { connect = fe, sndhwm = 300000 }))
        local consumer = assert(cg.ctx:socket('pull', { connect = be, rcvhwm = 300000 }))
        for _ = 1, 200000 do
            assert(producer:send('x', 0))
        end
        local proxy = assert(zmq.proxy_thread(front, back))
        -- In the middle of the stream.
        t.helpers.retrying({ timeout = 2, delay = 0.001 }, function()
            t.assert_gt(proxy:stats().backend.messages_out, 10000)
        end)
        assert(proxy:stop())
        local after = proxy:stats().backend.messages_out
        -- Counted when the stop flag was set, in the stop() itself: the
        -- thread may have run on between a snapshot taken in Lua and it.
        local at_stop = select(7, lib.proxy_test_stats_at_stop(
            rawget(proxy, 1) --[[@as userdata]]))
        t.assert_lt(at_stop, 200000, 'the stream ended before the stop')
        t.assert_le(after - at_stop, STOP_SLACK,
            ('%d frames forwarded after the stop'):format(after - at_stop))
        producer:close()
        consumer:close()
    end
end

-- Review 4: a stop in the middle of a long multipart message abandons it,
-- at the next frame; the consumer never sees a part of it.
g.test_stop_in_a_message = function(cg)
    local fe, be = helper.inproc('stop-msg-fe'), helper.inproc('stop-msg-be')
    local front = assert(cg.ctx:socket('pull', { bind = fe }))
    local back = assert(cg.ctx:socket('push', { bind = be }))
    local producer = assert(cg.ctx:socket('push', { connect = fe }))
    local consumer = assert(cg.ctx:socket('pull', { connect = be }))
    local parts = {}
    for i = 1, 100000 do
        parts[i] = 'x'
    end
    assert(producer:send_multipart(parts, 0))
    local proxy = assert(zmq.proxy_thread(front, back))
    t.helpers.retrying({ timeout = 2, delay = 0.001 }, function()
        t.assert_gt(proxy:stats().backend.messages_out, 1000)
    end)
    assert(proxy:stop())
    local after = proxy:stats().backend.messages_out
    local at_stop = select(7, lib.proxy_test_stats_at_stop(
        rawget(proxy, 1) --[[@as userdata]]))
    t.assert_lt(at_stop, 100000, 'the message ended before the stop')
    t.assert_le(after - at_stop, STOP_SLACK,
        ('%d frames forwarded after the stop'):format(after - at_stop))
    local got, err = consumer:recv(0.1)
    t.assert_equals(got, nil, 'no part of the abandoned message arrives')
    t.assert_equals(err.code, errno.ETIMEDOUT)
    producer:close()
    consumer:close()
end

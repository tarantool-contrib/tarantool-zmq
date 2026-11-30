local t = require('luatest')
local fiber = require('fiber')
local errno = require('errno')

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
    local stats = assert(proxy:stats())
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
    t.assert_error_msg_contains('proxy is stopped', proxy.stats, proxy)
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
        assert(proxy:pause())
        assert(proxy:stats())
    end
    for _ = 1, 1500 do
        assert(proxy:pause())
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
    helper.assert_zmq_error(err, 'zmq_proxy_steerable', helper.ETERM)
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

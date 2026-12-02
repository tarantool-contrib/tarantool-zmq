-- The module in Tarantool application threads: an instance with
-- threads.groups, the module loaded in tx and in each thread (a Lua state
-- of its own), contexts shared between them by name.
--
-- The instance runs from a directory of luatest's; it finds the module as
-- the tests do, by package.setsearchroot() of luatest.server, which holds
-- for the threads too (the search root is the process').
local t = require('luatest')
local cbuilder = require('luatest.cbuilder')
local cluster = require('luatest.cluster')

local g = t.group('threads')

g.before_all(function(cg)
    local config = cbuilder:new()
        :use_group('g')
        :use_replicaset('r')
        :add_instance('i', {})
        :set_global_option('threads.groups', { { name = 'workers', size = 2 } })
        :config()
    -- One instance for the group: auto_cleanup would drop it after each
    -- test.
    cg.cluster = cluster:new(config, nil, { auto_cleanup = false })
    cg.cluster:start()
    cg.server = cg.cluster['i']
    -- Helpers of the instance, in tx: run Lua code in a thread.
    cg.server:exec(function()
        local ok, threads = pcall(require, 'threads')
        if not ok then
            threads = require('experimental.threads') -- 3.8, 3.9
        end
        local G = _G --[[@as table]]
        rawset(G, 'threads', threads)
        ---Run `code` (a chunk taking `...`) in thread `n` of the group: what
        ---it returns. threads.eval gives the array of the results of each
        ---target thread.
        rawset(G, 'in_thread', function(n, code, ...)
            return unpack(threads.eval('workers', code, { ... }, { target = n })[1])
        end)
    end)
end)

g.after_all(function(cg)
    cg.cluster:drop()
end)

g.after_each(function(cg)
    -- Every test leaves the default and named contexts of tx and of the
    -- threads as it found them: no reference left.
    cg.server:exec(function()
        for n = 1, 2 do
            _G.in_thread(n, [[
                for _, ctx in pairs(rawget(_G, 'test_ctx') or {}) do
                    if not ctx:is_closed() then ctx:term(0) end
                end
                rawset(_G, 'test_ctx', {})
                for _, f in pairs(rawget(_G, 'test_fibers') or {}) do
                    if f:status() ~= 'dead' then f:cancel() end
                end
                rawset(_G, 'test_fibers', {})
            ]])
        end
    end)
end)

g.test_module_in_threads = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local info = _G.in_thread(1, [[
            local zmq = require('zmq')
            local lib = require('zmq.lib')
            local ctx = zmq.context()
            rawset(_G, 'test_ctx', { ctx })
            local s = assert(ctx:socket('pair'))
            return {
                version = zmq._VERSION,
                libzmq = zmq.libzmq_version,
                socket = tostring(s),
                ctx_mt = getmetatable(ctx[1]).__name,
                group = (package.loaded['threads'] or
                    require('experimental.threads')).info().group_name,
                send = tostring(lib.ffi.send),
            }
        ]])
        t.assert_equals(info.version, zmq._VERSION)
        t.assert_equals(info.libzmq, zmq.libzmq_version)
        t.assert_str_contains(info.socket, 'zmq.socket: ')
        t.assert_equals(info.ctx_mt, 'zmq.context')
        t.assert_equals(info.group, 'workers')
        -- One library for the process: the statics (the registry) are one.
        t.assert_equals(info.send, tostring(require('zmq.lib').ffi.send))
    end)
end

-- send/recv/poll, timeouts, fibers, monitor and term (coio_call) in a
-- thread, with its own event loop.
g.test_sockets_in_thread = function(cg)
    cg.server:exec(function()
        local r = _G.in_thread(2, [[
            local zmq = require('zmq')
            local fiber = require('fiber')
            local errno = require('errno')
            local clock = require('clock')
            local ctx = zmq.context({ linger = 0 })
            local r = {}
            local rep = assert(ctx:socket('rep', { bind = 'inproc://t-rep' }))
            local req = assert(ctx:socket('req', { connect = 'inproc://t-rep' }))
            local mon = assert(req:monitor())
            fiber.create(function()
                while true do
                    local m = rep:recv()
                    if m == nil then break end
                    rep:send('re: ' .. m)
                end
            end)
            assert(req:send('ping', 1))
            r.reply = req:recv(1)
            local pull = assert(ctx:socket('pull', { bind = 'inproc://t-pull' }))
            local t0 = clock.monotonic()
            local data, err = pull:recv(0.1)
            r.timeout = data == nil and err.code == errno.ETIMEDOUT
            r.waited = clock.monotonic() - t0
            local push = assert(ctx:socket('push', { connect = 'inproc://t-pull' }))
            fiber.create(function()
                fiber.sleep(0.05)
                push:send('late')
            end)
            r.polled = #zmq.poll({ pull }, 1)
            r.late = pull:recv(0)
            mon:close()
            local term_ok = ctx:term()
            r.term = term_ok
            r.closed = req:is_closed()
            return r
        ]])
        t.assert_equals(r.reply, 're: ping')
        t.assert(r.timeout)
        -- recv(0.1) waits for its timeout rather than returning at once.
        -- The upper bound is loose on purpose: a timer overshoots on a
        -- loaded machine, by up to 0.15 s on the shared macOS runners of
        -- CI, so it only checks that the wait ends well before 1 s.
        t.assert_ge(r.waited, 0.01)
        t.assert_lt(r.waited, 0.9)
        t.assert_equals(r.polled, 1)
        t.assert_equals(r.late, 'late')
        t.assert_equals(r.term, true)
        t.assert(r.closed)
    end)
end

-- tx and a thread talk over inproc:// of a named context, both ways,
-- and both see its options; the references of both count.
g.test_named_context_across_threads = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local lib = require('zmq.lib')
        local ctx = zmq.context({ name = 'bus', linger = 0, max_sockets = 321 })
        local pull = assert(ctx:socket('pull', { bind = 'inproc://bus-tx' }))
        local rep = assert(ctx:socket('rep', { bind = 'inproc://bus-rpc' }))
        local fiber = require('fiber')
        local server = fiber.create(function()
            local m = rep:recv(5)
            if m then rep:send(m:upper()) end
        end)
        local r = _G.in_thread(1, [[
            local zmq = require('zmq')
            local ctx = zmq.context({ name = 'bus' })
            rawset(_G, 'test_ctx', { ctx })
            local r = { max_sockets = ctx.opts.max_sockets }
            local push = assert(ctx:socket('push', { connect = 'inproc://bus-tx' }))
            r.linger = push.opts.linger
            for i = 1, 100 do assert(push:send('m' .. i, 1)) end
            local req = assert(ctx:socket('req', { connect = 'inproc://bus-rpc' }))
            assert(req:send('hello', 1))
            r.reply = req:recv(2)
            ctx.opts.max_sockets = 400
            r.refs = require('zmq.lib').ctx_info(ctx[1]).refs
            return r
        ]])
        t.assert_equals(r.max_sockets, 321)
        t.assert_equals(r.linger, 0)
        t.assert_equals(r.reply, 'HELLO')
        t.assert_equals(r.refs, 2)
        for i = 1, 100 do
            t.assert_equals(pull:recv(1), 'm' .. i)
        end
        -- An option set by the thread.
        t.assert_equals(ctx.opts.max_sockets, 400)
        t.assert_equals(server:status(), 'dead')
        t.assert_equals(lib.ctx_info(ctx[1]).refs, 2)
        ctx:term(0)
    end)
end

-- zmq.socket() of tx and of a thread share inproc:// endpoints.
g.test_default_context_across_threads = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local pull = assert(zmq.socket('pull', { bind = 'inproc://default-tx' }))
        -- The thread serves on the default context, in a fiber of its own.
        _G.in_thread(2, [[
            local zmq = require('zmq')
            local fiber = require('fiber')
            local rep = assert(zmq.socket('rep', { bind = 'inproc://default-thread' }))
            rawset(_G, 'test_ctx', { zmq.default_context() })
            rawset(_G, 'test_fibers', { fiber.create(function()
                while true do
                    local m = rep:recv()
                    if m == nil then break end
                    rep:send('thread: ' .. m)
                end
            end) })
            local push = assert(zmq.socket('push', { connect = 'inproc://default-tx' }))
            assert(push:send('from thread', 1))
        ]])
        t.assert_equals(pull:recv(1), 'from thread')
        local req = assert(zmq.socket('req', { connect = 'inproc://default-thread' }))
        for i = 1, 10 do
            assert(req:send('q' .. i, 1))
            t.assert_equals(req:recv(1), 'thread: q' .. i)
        end
        req:close()
        pull:close()
    end)
end

-- term (and garbage collection) of the context in one state leaves the
-- others working; the last one frees the name.
g.test_term_in_one_state = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local lib = require('zmq.lib')
        local ctx = zmq.context({ name = 'term-bus', linger = 0 })
        local pull = assert(ctx:socket('pull', { bind = 'inproc://term-bus' }))
        -- Thread 1 opens it, sends, terminates its context.
        local term = _G.in_thread(1, [[
            local zmq = require('zmq')
            local ctx = zmq.context({ name = 'term-bus' })
            local push = assert(ctx:socket('push', { connect = 'inproc://term-bus' }))
            assert(push:send('before term', 1))
            local ok = ctx:term()
            return { ok = ok, closed = push:is_closed() }
        ]])
        t.assert_equals(term, { ok = true, closed = true })
        t.assert_equals(pull:recv(1), 'before term')
        -- Thread 2 drops its context to the garbage collector.
        _G.in_thread(2, [[
            local zmq = require('zmq')
            do
                local ctx = zmq.context({ name = 'term-bus' })
                local push = assert(ctx:socket('push', { connect = 'inproc://term-bus' }))
                assert(push:send('before gc', 1))
            end
            collectgarbage()
            collectgarbage()
        ]])
        t.assert_equals(pull:recv(1), 'before gc')
        t.helpers.retrying({ timeout = 2 }, function()
            t.assert_equals(lib.ctx_info(ctx[1]).refs, 1)
        end)
        -- tx still works in it.
        local push = assert(ctx:socket('push', { connect = 'inproc://term-bus' }))
        assert(push:send('still', 1))
        t.assert_equals(pull:recv(1), 'still')
        -- Thread 1 opens it again: the same context, while tx holds it.
        local again = _G.in_thread(1, [[
            local zmq = require('zmq')
            local ctx = zmq.context({ name = 'term-bus' })
            rawset(_G, 'test_ctx', { ctx })
            local push = assert(ctx:socket('push', { connect = 'inproc://term-bus' }))
            assert(push:send('again', 1))
            return require('zmq.lib').ctx_info(ctx[1]).refs
        ]])
        t.assert_equals(again, 2)
        t.assert_equals(pull:recv(1), 'again')
        ctx:term(0)
        -- The thread terminates the last reference: the name is free.
        local fresh = _G.in_thread(1, [[
            local zmq = require('zmq')
            rawget(_G, 'test_ctx')[1]:term(0)
            local ctx = zmq.context({ name = 'term-bus' })
            local s = assert(ctx:socket('pull', { bind = 'inproc://term-bus' }))
            s:close()
            local refs = require('zmq.lib').ctx_info(ctx[1]).refs
            ctx:term(0)
            return refs
        ]])
        t.assert_equals(fresh, 1)
    end)
end

-- A shutdown in one state reaches the waits of the others.
g.test_shutdown_across_threads = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local ctx = zmq.context({ name = 'shut-bus', linger = 0 })
        local pull = assert(ctx:socket('pull', { bind = 'inproc://shut-bus' }))
        local fiber = require('fiber')
        local result = fiber.channel(1)
        fiber.create(function()
            local _, err = pull:recv(5)
            result:put(err and err.code)
        end)
        _G.in_thread(1, [[
            local zmq = require('zmq')
            local ctx = zmq.context({ name = 'shut-bus' })
            ctx:shutdown()
            ctx:term(0)
        ]])
        t.assert_equals(result:get(2), 156384765) -- ETERM
        ctx:term(0)
    end)
end

-- A proxy thread started in an application thread links tx and it.
g.test_proxy_thread_in_thread = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local ctx = zmq.context({ name = 'proxy-bus', linger = 0 })
        local consumer = assert(ctx:socket('pull', { bind = 'inproc://proxy-out' }))
        _G.in_thread(2, [[
            local zmq = require('zmq')
            local ctx = zmq.context({ name = 'proxy-bus' })
            rawset(_G, 'test_ctx', { ctx })
            local proxy = assert(zmq.proxy_thread(
                assert(ctx:socket('pull', { bind = 'inproc://proxy-in' })),
                assert(ctx:socket('push', { connect = 'inproc://proxy-out' }))))
            rawset(_G, 'test_proxy', proxy)
        ]])
        local producer = assert(ctx:socket('push', { connect = 'inproc://proxy-in' }))
        for i = 1, 10 do
            assert(producer:send('p' .. i, 1))
        end
        for i = 1, 10 do
            t.assert_equals(consumer:recv(1), 'p' .. i)
        end
        local stats = _G.in_thread(2, [[
            local proxy = rawget(_G, 'test_proxy')
            local stats = proxy:stats()
            assert(proxy:stop())
            rawset(_G, 'test_proxy', nil)
            return stats
        ]])
        t.assert_equals(stats.frontend.messages_in, 10)
        ctx:term(0)
    end)
end

-- Review of e1f02b8, finding 1, across threads: a thread shuts down the
-- context that a poll() of tx waits on; the poll used to spin in the cord
-- of tx until its deadline (and the eval could not even return meanwhile).
g.test_poll_shutdown_from_thread = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local fiber = require('fiber')
        local clock = require('clock')
        local ctx = zmq.context({ name = 'poll-shut', linger = 0 })
        local a = assert(ctx:socket('pull', { bind = 'inproc://poll-shut-a' }))
        local b = assert(ctx:socket('pull', { bind = 'inproc://poll-shut-b' }))
        for n = 1, 2 do
            local set = n == 1 and { a } or { a, b }
            local result = fiber.channel(1)
            fiber.create(function() result:put({ zmq.poll(set, 1.5) }) end)
            fiber.yield()
            local t0 = clock.monotonic()
            _G.in_thread(1, [[
                local zmq = require('zmq')
                local ctx = zmq.context({ name = 'poll-shut' })
                ctx:shutdown()
                ctx:term(0)
            ]])
            local r = result:get(3)
            t.assert_lt(clock.monotonic() - t0, 1, 'poll spun until its deadline')
            t.assert_equals(r[1], nil)
            t.assert_equals(r[2].code, 156384765) -- ETERM
            t.assert_equals(r[2].op, 'zmq_poll')
            -- A new context of the name for the second round.
            ctx:term(0)
            ctx = zmq.context({ name = 'poll-shut', linger = 0 })
            a = assert(ctx:socket('pull', { bind = 'inproc://poll-shut-a' }))
            b = assert(ctx:socket('pull', { bind = 'inproc://poll-shut-b' }))
        end
        ctx:term(0)
    end)
end

-- Finding 4: a reader whose recv failed went to sleep without reading
-- ZMQ_EVENTS ("checked"), but notify() after that recv may have read it,
-- consuming the activate_read of a message that a producer in another
-- thread sent right then: the reader slept on it, until its timeout. It
-- needs a writer asleep on the same socket (or notify() reads nothing).
-- A race of a few hundred nanoseconds: this runs it a few thousand times.
g.test_recv_race_with_other_thread = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local fiber = require('fiber')
        local clock = require('clock')
        local ctx = zmq.context({ name = 'race', linger = 0 })
        local d = assert(ctx:socket('dealer', { sndhwm = 1, rcvhwm = 100000 }))
        local count = 5000
        -- The producer: a DEALER in thread 2 that never reads (so that the
        -- writer below stays asleep at the HWM) and sends with random gaps
        -- of 0 to 40 us, spinning: a fiber.sleep is a millisecond at least.
        _G.in_thread(2, [[
            local zmq = require('zmq')
            local fiber = require('fiber')
            local clock = require('clock')
            local ctx = zmq.context({ name = 'race' })
            rawset(_G, 'test_ctx', { ctx })
            local p = assert(ctx:socket('dealer', { bind = 'inproc://race', rcvhwm = 1 }))
            local count = ...
            rawset(_G, 'test_fibers', { fiber.create(function()
                fiber.sleep(0.1)
                for i = 1, count do
                    assert(p:send(tostring(i), 5))
                    local until_ = clock.monotonic() + math.random() * 40e-6
                    while clock.monotonic() < until_ do end
                end
            end) })
        ]], count)
        assert(d:connect('inproc://race'))
        -- Stops on its first failure: ECANCELED once cancelled.
        local writer = fiber.create(function()
            while d:send('w', 10) do end
        end)
        -- A lost wake-up costs the whole timeout of the recv: it gets the
        -- message only when its timer wakes it.
        -- No t.assert_* in the loop: each logs, which makes the reader
        -- slower than the producer, and then it never waits.
        local slow = 0
        ---@type string?
        local bad
        for i = 1, count do
            local t0 = clock.monotonic()
            local m, err = d:recv(0.25)
            -- The first one waits for the producer to start.
            if i > 1 and clock.monotonic() - t0 > 0.2 then
                slow = slow + 1
            end
            if m == nil then
                -- Timed out: the producer has not sent it yet, or the
                -- wake-up was lost; take it.
                m, err = d:recv(5)
            end
            if m ~= tostring(i) then
                bad = ('message %d: %s %s'):format(i, tostring(m), tostring(err))
                break
            end
        end
        writer:cancel()
        local waits = require('zmq.lib').waits(rawget(d, 1))
        t.assert_equals(bad, nil)
        t.assert_equals(slow, 0, ('readers slept on a message (%d waits)'):format(waits))
        ctx:term(0)
    end)
end

-- Review round 2, item 2, across threads: a proxy of tx, paused, and its
-- context shut down by a thread: the proxy ends (it went on before), and
-- stop() gives ETERM.
g.test_paused_proxy_shutdown_from_thread = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local ctx = zmq.context({ name = 'paused-proxy', linger = 0 })
        local proxy = assert(zmq.proxy_thread(
            assert(ctx:socket('pull', { bind = 'inproc://paused-in' })),
            assert(ctx:socket('push', { bind = 'inproc://paused-out' }))))
        proxy:pause()
        require('fiber').sleep(0.05)
        _G.in_thread(1, [[
            local ctx = require('zmq').context({ name = 'paused-proxy' })
            ctx:shutdown()
            ctx:term(0)
        ]])
        t.helpers.retrying({ timeout = 1 }, function()
            t.assert_not(proxy:is_running(), 'the paused proxy runs on')
        end)
        local ok, err = proxy:stop()
        t.assert_equals(ok, nil)
        ---@cast err -nil
        t.assert_equals(err.code, 156384765) -- ETERM
        ctx:term(0)
    end)
end

-- One context name in two states: a thread queues a message (linger -1)
-- for a peer that never comes and lets the GC take its socket and its
-- context. tx goes on with the context, a round trip, and its term, the
-- last reference, does not wait for that queue.
g.test_collected_in_thread_drops_queue = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local fiber = require('fiber')
        local clock = require('clock')
        local lib = require('zmq.lib')
        local ctx = zmq.context({ name = 'collected-in-thread' })
        _G.in_thread(1, [[
            local zmq = require('zmq')
            local ctx = zmq.context({ name = 'collected-in-thread' })
            local s = assert(ctx:socket('push',
                { connect = 'tcp://127.0.0.1:1', linger = -1 }))
            assert(s.opts.linger == -1)
            assert(s:send('pending', 0))
            s, ctx = nil, nil -- luacheck: ignore
            collectgarbage()
            collectgarbage()
        ]])
        t.assert_equals(lib.ctx_info(ctx[1]).refs, 1)
        local rep = assert(ctx:socket('rep', { bind = 'inproc://collected-rt' }))
        local req = assert(ctx:socket('req', { connect = 'inproc://collected-rt' }))
        assert(req:send('ping', 1))
        t.assert_equals(rep:recv(1), 'ping')
        assert(rep:send('pong', 1))
        t.assert_equals(req:recv(1), 'pong')
        local done = fiber.channel(1)
        local start = clock.monotonic()
        fiber.create(function()
            ctx:term(0)
            done:put(clock.monotonic() - start)
        end)
        local took = done:get(2)
        t.assert_not_equals(took, nil, 'term(0) still waits')
        t.assert_lt(took, 1)
    end)
end

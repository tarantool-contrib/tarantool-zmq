-- zmq.channel across tx and application threads (Lua states of their own):
-- one channel per name in the process, Go-style close seen by every state.
local t = require('luatest')
local cbuilder = require('luatest.cbuilder')
local cluster = require('luatest.cluster')

local g = t.group('channel_threads')

g.before_all(function(cg)
    local config = cbuilder:new()
        :use_group('g')
        :use_replicaset('r')
        :add_instance('i', {})
        :set_global_option('threads.groups', { { name = 'workers', size = 2 } })
        :config()
    cg.cluster = cluster:new(config, nil, { auto_cleanup = false })
    cg.cluster:start()
    cg.server = cg.cluster['i']
    cg.server:exec(function()
        local ok, threads = pcall(require, 'threads')
        if not ok then
            threads = require('experimental.threads') -- 3.8, 3.9
        end
        local G = _G --[[@as table]]
        rawset(G, 'threads', threads)
        ---Run `code` (a chunk taking `...`) in thread `n`: what it returns.
        rawset(G, 'in_thread', function(n, code, ...)
            return unpack(threads.eval('workers', code, { ... }, { target = n })[1])
        end)
        -- In every state: run fibers, and collect what they report.
        local setup = [[
            rawset(_G, 'test_fibers', {})
            rawset(_G, 'test_results', {})
            rawset(_G, 'test_spawn', function(key, fn, ...)
                local fiber = require('fiber')
                local args = { ... }
                local f = fiber.new(function()
                    local ok, res = pcall(fn, unpack(args))
                    rawget(_G, 'test_results')[key] = { ok = ok, res = res }
                end)
                table.insert(rawget(_G, 'test_fibers'), f)
            end)
            rawset(_G, 'test_result', function(key, timeout)
                local fiber = require('fiber')
                local deadline = fiber.clock() + (timeout or 10)
                while rawget(_G, 'test_results')[key] == nil do
                    if fiber.clock() > deadline then
                        return { ok = false, res = 'timed out: ' .. key }
                    end
                    fiber.sleep(0.01)
                end
                return rawget(_G, 'test_results')[key]
            end)
        ]]
        load(setup)()
        for n = 1, 2 do
            _G.in_thread(n, setup)
        end
    end)
end)

g.after_all(function(cg)
    cg.cluster:drop()
end)

g.after_each(function(cg)
    cg.server:exec(function()
        local cleanup = [[
            for _, f in ipairs(rawget(_G, 'test_fibers')) do
                if f:status() ~= 'dead' then f:cancel() end
            end
            rawset(_G, 'test_fibers', {})
            rawset(_G, 'test_results', {})
        ]]
        load(cleanup)()
        for n = 1, 2 do
            _G.in_thread(n, cleanup)
        end
    end)
end)

---A consumer loop: get until the end, the values in an array.
local CONSUME = [[
    return function(name, timeout)
        local zmq = require('zmq')
        local ch = assert(zmq.channel(name))
        local got = {}
        while true do
            local v, err = ch:get(timeout or 10)
            if v == nil then
                assert(err.code == require('errno').EPIPE, tostring(err))
                return got
            end
            table.insert(got, v)
        end
    end
]]

---A producer loop: put base + 1, base + 2, ... until the channel is
---closed (or `count` values): the values put.
local PRODUCE = [[
    return function(name, base, count)
        local zmq = require('zmq')
        local fiber = require('fiber')
        local ch = assert(zmq.channel(name))
        local sent = {}
        for i = 1, count do
            local ok, res = pcall(ch.put, ch, base + i, 10)
            if not ok then
                assert(tostring(res):find('channel is closed'), tostring(res))
                return sent
            end
            assert(res == true)
            table.insert(sent, base + i)
            if i % 100 == 0 then fiber.yield() end
        end
        return sent
    end
]]

-- MPMC across states: producers in both threads, consumers in tx and in a
-- thread, the channel closed by tx while the producers put: every value
-- whose put returned true is got once, and every getter ends with EPIPE.
g.test_queue_mpmc_close = function(cg)
    cg.server:exec(function(consume, produce)
        local zmq = require('zmq')
        local fiber = require('fiber')
        local name = 'mpmc-' .. require('zmq.lib').unique()
        assert(zmq.channel(name, { size = 50, prefetch = 20 }))
        -- Consumers: 2 fibers in thread 2 and 2 in tx.
        _G.in_thread(2, [[
            local name, consume = ...
            local fn = load(consume)()
            for i = 1, 2 do rawget(_G, 'test_spawn')('c' .. i, fn, name) end
        ]], name, consume)
        local cfn = load(consume)()
        local spawn = rawget(_G, 'test_spawn') --[[@as function]]
        local result = rawget(_G, 'test_result') --[[@as function]]
        for i = 1, 2 do
            spawn('c' .. i, cfn, name)
        end
        -- Producers: 2 fibers in each thread, unbounded counts.
        for n = 1, 2 do
            _G.in_thread(n, [[
                local name, produce, n = ...
                local fn = load(produce)()
                for i = 1, 2 do
                    rawget(_G, 'test_spawn')('p' .. i, fn, name,
                        (n * 10 + i) * 10000000, 1000000)
                end
            ]], name, produce, n)
        end
        fiber.sleep(0.3)
        zmq.channel(name):close()
        local sent, got = {}, {}
        for n = 1, 2 do
            for i = 1, 2 do
                local r = _G.in_thread(n, 'return rawget(_G, "test_result")(...)',
                    'p' .. i)
                t.assert(r.ok, r.res)
                t.assert_gt(#r.res, 0)
                for _, v in ipairs(r.res) do sent[v] = true end
            end
        end
        local function collect(r)
            t.assert(r.ok, r.res)
            for _, v in ipairs(r.res) do
                t.assert_equals(got[v], nil, 'duplicate ' .. v)
                got[v] = true
            end
        end
        for i = 1, 2 do
            collect(_G.in_thread(2, 'return rawget(_G, "test_result")(...)', 'c' .. i))
            collect(result('c' .. i))
        end
        local nsent = 0
        for v in pairs(sent) do
            t.assert(got[v], 'lost ' .. v)
            nsent = nsent + 1
        end
        for v in pairs(got) do
            t.assert(sent[v], 'got, not sent: ' .. v)
        end
        t.assert_gt(nsent, 1000)
        t.helpers.retrying({ timeout = 2 }, function()
            t.assert_equals(require('zmq.lib').chan_info(name), nil)
        end)
    end, { CONSUME, PRODUCE })
end

-- The getters and putters of another state, waiting, see the close at
-- once: EPIPE for get, a raise for put.
g.test_close_wakes_other_states = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local name = 'wake-' .. require('zmq.lib').unique()
        local full = name .. '-full'
        local ch = assert(zmq.channel(name))
        local fch = assert(zmq.channel(full, { size = 1 }))
        _G.in_thread(1, [[
            local name, full = ...
            local zmq = require('zmq')
            local spawn = rawget(_G, 'test_spawn')
            local ch = assert(zmq.channel(name))
            for i = 1, 3 do
                spawn('get' .. i, function()
                    local v, err = ch:get(30)
                    return { v, err and err.code }
                end)
            end
            local f = assert(zmq.channel(full))
            while f:put('x', 0.05) do end
            for i = 1, 3 do
                spawn('put' .. i, function() return f:put('y', 30) end)
            end
        ]], name, full)
        require('fiber').sleep(0.1)
        local clock = require('clock')
        local start = clock.monotonic()
        ch:close()
        fch:close()
        for i = 1, 3 do
            local r = _G.in_thread(1, 'return rawget(_G, "test_result")(...)', 'get' .. i)
            t.assert(r.ok, r.res)
            t.assert_equals(r.res, { nil, require('errno').EPIPE })
            r = _G.in_thread(1, 'return rawget(_G, "test_result")(...)', 'put' .. i)
            t.assert_not(r.ok)
            t.assert_str_contains(tostring(r.res), 'zmq: channel is closed')
        end
        t.assert_lt(clock.monotonic() - start, 2)
        -- What the thread put before the close is got here.
        local n = 0
        while true do
            local v, err = fch:get(1)
            if v == nil then
                t.assert_equals(err.code, require('errno').EPIPE)
                break
            end
            t.assert_equals(v, 'x')
            n = n + 1
        end
        t.assert_ge(n, 1)
    end)
end

-- A channel outlives the state that made it and its handles: a thread
-- makes it, puts, drops its handles; tx gets the values.
g.test_outlives_opener = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local lib = require('zmq.lib')
        local name = 'outlive-' .. lib.unique()
        _G.in_thread(1, [[
            local name = ...
            do
                local ch = assert(require('zmq').channel(name, { codec = 'raw' }))
                for i = 1, 100 do assert(ch:put('v' .. i)) end
            end
            collectgarbage()
            collectgarbage()
        ]], name)
        local info = lib.chan_info(name)
        t.assert_equals(info.codec, 'raw')
        t.assert_equals(info.locals, 1)
        local ch = assert(zmq.channel(name))
        t.assert_equals(ch.codec, 'raw')
        for i = 1, 100 do
            t.assert_equals(ch:get(1), 'v' .. i)
        end
        -- An option given that differs raises in any state.
        local err = _G.in_thread(2, [[
            local ok, err = pcall(require('zmq').channel, ..., { mode = 'broadcast' })
            return { ok, tostring(err) }
        ]], name)
        t.assert_equals(err[1], false)
        t.assert_str_contains(err[2], "is open with mode queue")
        ch:close()
        local _, e = ch:get(1)
        t.assert_equals(e and e.code, require('errno').EPIPE)
    end)
end

-- broadcast: every subscribed state gets every value, in order.
g.test_broadcast_states = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local name = 'bcast-' .. require('zmq.lib').unique()
        local ch = assert(zmq.channel(name, { mode = 'broadcast', size = 2000 }))
        assert(ch:subscribe(2))
        for n = 1, 2 do
            local ok = _G.in_thread(n, [[
                local name = ...
                local ch = assert(require('zmq').channel(name))
                assert(ch:subscribe(2))
                rawget(_G, 'test_spawn')('sub', function()
                    local got = {}
                    while true do
                        local v, err = ch:get(10)
                        if v == nil then
                            assert(err.code == require('errno').EPIPE, tostring(err))
                            return got
                        end
                        table.insert(got, v)
                    end
                end)
                return true
            ]], name)
            t.assert(ok)
        end
        for i = 1, 1000 do
            assert(ch:put(i))
        end
        ch:close()
        local function check(r)
            t.assert(r.ok, r.res)
            t.assert_equals(#r.res, 1000)
            for i = 1, 1000 do
                t.assert_equals(r.res[i], i)
            end
        end
        for n = 1, 2 do
            check(_G.in_thread(n, 'return rawget(_G, "test_result")("sub")'))
        end
        local got = {}
        while true do
            local v = ch:get(1)
            if v == nil then break end
            table.insert(got, v)
        end
        check({ ok = true, res = got })
    end)
end

-- latest: a thread puts fast; tx sees increasing values and the newest;
-- a thread subscribing late gets the newest at once.
g.test_latest_states = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local name = 'latest-' .. require('zmq.lib').unique()
        local ch = assert(zmq.channel(name, { mode = 'latest' }))
        assert(ch:subscribe(2))
        _G.in_thread(1, [[
            local ch = assert(require('zmq').channel(...))
            for i = 1, 10000 do assert(ch:put(i, 0)) end
        ]], name)
        local last = 0
        while last < 10000 do
            local v = ch:get(2)
            t.assert_not_equals(v, nil, 'the newest value never came')
            t.assert_gt(v, last)
            last = v
        end
        local v = _G.in_thread(2, [[
            local ch = assert(require('zmq').channel(...))
            return ch:get(2)
        ]], name)
        t.assert_equals(v, 10000)
        ch:close()
        local _, e = ch:get(1)
        t.assert_equals(e and e.code, require('errno').EPIPE)
    end)
end

-- Opening, using, closing one name in tx and a thread at once, over and
-- over: no hang, no crash, nothing left.
g.test_open_close_race = function(cg)
    cg.server:exec(function()
        local lib = require('zmq.lib')
        local base = 'race-' .. lib.unique()
        local loop = [[
            return function(base, rounds)
                local zmq = require('zmq')
                for r = 1, rounds do
                    local name = base .. '-' .. (r % 3)
                    local ch = assert(zmq.channel(name))
                    pcall(ch.put, ch, r, 0)
                    if r % 2 == 0 then ch:close() end
                    local v, err = ch:get(0.001)
                    assert(v ~= nil or err.code == require('errno').ETIMEDOUT
                        or err.code == require('errno').EPIPE, tostring(err))
                end
                return true
            end
        ]]
        _G.in_thread(1, [[
            local loop, base = ...
            rawget(_G, 'test_spawn')('race', load(loop)(), base, 300)
        ]], loop, base)
        local ok, err = pcall(load(loop)(), base, 300)
        t.assert(ok, err)
        local r = _G.in_thread(1, 'return rawget(_G, "test_result")("race", 30)')
        t.assert(r.ok, r.res)
        -- Close and drain what is left. A handle of tx may be of an older
        -- channel of the name still: one with values left for tx to get.
        local zmq = require('zmq')
        for i = 0, 2 do
            local name = base .. '-' .. i
            for _ = 1, 3 do
                if lib.chan_info(name) == nil then
                    break
                end
                local ch = assert(zmq.channel(name))
                ch:close()
                while ch:get(1) ~= nil do end
            end
            t.helpers.retrying({ timeout = 2 }, function()
                t.assert_equals(lib.chan_info(name), nil)
            end)
        end
    end)
end

-- A user's term and shutdown of their contexts never reach the channels.
g.test_private_context = function(cg)
    cg.server:exec(function()
        local zmq = require('zmq')
        local name = 'private-' .. require('zmq.lib').unique()
        local ch = assert(zmq.channel(name))
        _G.in_thread(1, [[
            local zmq = require('zmq')
            local ch = assert(zmq.channel(...))
            assert(ch:put('before'))
            local ctx = zmq.default_context()
            ctx:shutdown()
            ctx:term(0)
            assert(ch:put('after'))
        ]], name)
        t.assert_equals(ch:get(1), 'before')
        t.assert_equals(ch:get(1), 'after')
        ch:close()
        local _, e = ch:get(1)
        t.assert_equals(e and e.code, require('errno').EPIPE)
    end)
end

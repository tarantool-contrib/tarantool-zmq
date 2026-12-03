-- zmq.channel in one Lua state, with fibers. test/channel_threads_test.lua
-- runs channels across tx and application threads.
local t = require('luatest')
local fiber = require('fiber')
local errno = require('errno')
local clock = require('clock')
local lib = require('zmq.lib') --[[@as zmq.lib]]

local helper = require('test.helper')
local zmq = helper.zmq

local g = t.group('channel')

---The errno of a failure of get() or subscribe(): their second result.
---@param _ any
---@param err zmq.Error?
---@return integer?
local function code_of(_, err)
    return err ~= nil and err.code or nil
end

---A channel name of its own, remembered for the cleanup.
---@param cg table
---@param what string
---@return string
local function new_name(cg, what)
    local name = ('test-ch-%s-%d'):format(what, lib.unique())
    table.insert(cg.names, name)
    return name
end

---Close the channel of `name` and get what it has until the end: the
---values got, and the handle.
---@param name string
---@return any[]
---@return zmq.Channel
local function close_and_drain(name)
    local ch = assert(zmq.channel(name))
    ch:close()
    local got = {}
    while true do
        local v, err = ch:get(2)
        if v == nil then
            t.assert_equals(err and err.code, errno.EPIPE, tostring(err))
            break
        end
        table.insert(got, v)
    end
    return got, ch
end

---Wait until the broker of `name` is gone (the name is free).
---@param name string
local function assert_freed(name)
    t.helpers.retrying({ timeout = 2 }, function()
        t.assert_equals(lib.chan_info(name), nil)
    end)
end

g.before_each(function(cg)
    cg.names = {}
end)

-- Every channel of a test is closed and drained: an open one keeps its
-- broker thread for the life of the process.
g.after_each(function(cg)
    for _, name in ipairs(cg.names) do
        if lib.chan_info(name) ~= nil then
            close_and_drain(name)
        end
        assert_freed(name)
    end
end)

g.test_queue_put_get = function(cg)
    local ch = assert(zmq.channel(new_name(cg, 'queue')))
    t.assert_equals(ch.mode, 'queue')
    t.assert_equals(ch.size, 1000)
    t.assert_equals(ch.codec, 'msgpack')
    t.assert_str_contains(tostring(ch), '(queue)')
    t.assert_not(ch:is_closed())
    for i = 1, 100 do
        t.assert_equals(ch:put({ i = i, s = 'v' .. i }), true)
    end
    for i = 1, 100 do
        t.assert_equals(ch:get(1), { i = i, s = 'v' .. i })
    end
    local v, err = ch:get(0)
    t.assert_equals(v, nil)
    helper.assert_zmq_error(err, 'channel:get', errno.ETIMEDOUT)
    local start = clock.monotonic()
    v, err = ch:get(0.1)
    t.assert_equals(v, nil)
    helper.assert_zmq_error(err, 'channel:get', errno.ETIMEDOUT)
    t.assert_almost_equals(clock.monotonic() - start, 0.1, 0.09)
end

-- Fibers in a state share its sockets: MPMC, each value once.
g.test_queue_fibers = function(cg)
    local name = new_name(cg, 'mpmc')
    local producers, consumers, n = 4, 4, 500
    local got, gone = {}, 0
    local done = fiber.channel(producers + consumers)
    for c = 1, consumers do
        fiber.create(function()
            local ch = assert(zmq.channel(name))
            while true do
                local v, err = ch:get(5)
                if v == nil then
                    t.assert_equals(err.code, errno.EPIPE)
                    break
                end
                table.insert(got, v)
            end
            gone = gone + 1
            done:put('consumer ' .. c)
        end)
    end
    for p = 1, producers do
        fiber.create(function()
            local ch = assert(zmq.channel(name))
            for i = 1, n do
                assert(ch:put(p * 100000 + i, 5))
            end
            done:put('producer ' .. p)
        end)
    end
    for _ = 1, producers do
        t.assert_str_contains(done:get(10), 'producer')
    end
    zmq.channel(name):close()
    for _ = 1, consumers do
        t.assert_str_contains(done:get(10), 'consumer')
    end
    t.assert_equals(gone, consumers)
    t.assert_equals(#got, producers * n)
    local seen, last = {}, {}
    for _, v in ipairs(got) do
        t.assert_not(seen[v], 'duplicate ' .. v)
        seen[v] = true
    end
    for p = 1, producers do
        for i = 1, n do
            t.assert(seen[p * 100000 + i], 'lost ' .. (p * 100000 + i))
        end
    end
    -- One producer's values come in order (one consumer: the order got).
    local name2 = new_name(cg, 'order')
    local ch = assert(zmq.channel(name2))
    for i = 1, 1000 do
        assert(ch:put(i))
    end
    for i = 1, 1000 do
        last[i] = ch:get(1)
    end
    for i = 1, 1000 do
        t.assert_equals(last[i], i)
    end
end

-- A queue waits while full: the capacity is about `size` per producer
-- state when nobody takes.
g.test_queue_put_waits = function(cg)
    local ch = assert(zmq.channel(new_name(cg, 'full'), { size = 10 }))
    local n = 0
    while true do
        local ok, err = ch:put(n, 0.1)
        if not ok then
            helper.assert_zmq_error(err, 'channel:put', errno.ETIMEDOUT)
            break
        end
        n = n + 1
        t.assert_lt(n, 100, 'put never waits')
    end
    t.assert_ge(n, 10)
    t.assert_le(n, 13)
    -- A getter makes room: a waiting put goes on.
    local result = fiber.channel(1)
    fiber.create(function()
        result:put({ ch:put('late', 5) })
    end)
    fiber.sleep(0.05)
    t.assert_equals(result:get(0), nil, 'put does not wait')
    t.assert_equals(ch:get(1), 0)
    t.assert_equals(result:get(2), { true })
    for i = 1, n - 1 do
        t.assert_equals(ch:get(1), i)
    end
    t.assert_equals(ch:get(1), 'late')
end

g.test_codecs = function(cg)
    local ch = assert(zmq.channel(new_name(cg, 'msgpack')))
    local values = {
        1, -1.5, 'str', true, false, { 1, 2, { a = 'b' } }, { k = box.NULL },
        string.rep('x', 100000),
    }
    for _, v in ipairs(values) do
        assert(ch:put(v))
    end
    for _, v in ipairs(values) do
        t.assert_equals(ch:get(1), v)
    end
    -- An error is a value (MP_ERROR), whatever msgpack.cfg says.
    assert(ch:put(box.error.new({ type = 'MyError', reason = 'boom' })))
    local e = ch:get(1)
    t.assert(box.error.is(e))
    t.assert_equals(e.type, 'MyError')
    t.assert_error_msg_contains('value must not be nil', ch.put, ch, nil)
    t.assert_error_msg_contains('value must not be nil', ch.put, ch, box.NULL)
    t.assert_error(ch.put, ch, function() end)

    local raw = assert(zmq.channel(new_name(cg, 'raw'), { codec = 'raw' }))
    t.assert_equals(raw.codec, 'raw')
    assert(raw:put('bytes\0here'))
    assert(raw:put(''))
    t.assert_equals(raw:get(1), 'bytes\0here')
    t.assert_equals(raw:get(1), '')
    t.assert_error_msg_contains('a raw channel takes strings', raw.put, raw, 1)
end

g.test_options = function(cg)
    local name = new_name(cg, 'opts')
    local usage = 'Usage: zmq.channel(name[, options])'
    t.assert_error_msg_contains(usage, zmq.channel, nil)
    t.assert_error_msg_contains(usage, zmq.channel, '')
    t.assert_error_msg_contains(usage, zmq.channel, 'a\0b')
    t.assert_error_msg_contains(usage, zmq.channel, name, 1)
    t.assert_error_msg_contains("unknown channel option 'hwm'", zmq.channel,
        name, { hwm = 1 })
    t.assert_error_msg_contains('mode must be', zmq.channel, name,
        { mode = 'fanout' })
    t.assert_error_msg_contains('codec must be', zmq.channel, name,
        { codec = 'json' })
    -- The HWMs of an inproc pair are added as ints in libzmq 4.3.5: the
    -- bound is 2^30.
    for _, bad in ipairs({ 0, -1, 1.5, 'x', 2 ^ 31, 2 ^ 31 - 1, 2 ^ 30 + 1 }) do
        t.assert_error_msg_contains('size must be an integer', zmq.channel,
            name, { size = bad })
        t.assert_error_msg_contains('prefetch must be an integer', zmq.channel,
            name, { prefetch = bad })
    end
    -- Nothing was made by the failures.
    t.assert_equals(lib.chan_info(name), nil)

    local ch = assert(zmq.channel(name, { mode = 'broadcast', size = 50 }))
    t.assert_equals({ ch.mode, ch.size, ch.codec }, { 'broadcast', 50, 'msgpack' })
    -- Left out: those of the channel.
    local other = assert(zmq.channel(name))
    t.assert_equals({ other.mode, other.size, other.codec },
        { 'broadcast', 50, 'msgpack' })
    assert(zmq.channel(name, { mode = 'broadcast', size = 50, codec = 'msgpack' }))
    t.assert_error_msg_equals("zmq: channel '" .. name .. "' is open with mode broadcast",
        zmq.channel, name, { mode = 'queue' })
    t.assert_error_msg_contains('is open with size 50', zmq.channel, name,
        { size = 51 })
    t.assert_error_msg_contains('is open with codec msgpack', zmq.channel, name,
        { codec = 'raw' })
    local info = assert(lib.chan_info(name))
    t.assert_equals(info.mode, 'broadcast')
    t.assert_equals(info.locals, 1)

    -- The bound itself works, for the PUSH and the PULL of a queue.
    local big = new_name(cg, 'big')
    local bch = assert(zmq.channel(big, { size = 2 ^ 30, prefetch = 2 ^ 30 }))
    t.assert_equals(bch.size, 2 ^ 30)
    assert(bch:put('v'))
    t.assert_equals(bch:get(1), 'v')
    local bc = assert(zmq.channel(new_name(cg, 'big-bc'),
        { mode = 'broadcast', size = 2 ^ 30 }))
    assert(bc:subscribe(1))
    assert(bc:put('v'))
    t.assert_equals(bc:get(1), 'v')

    -- prefetch is of this state: set by its first open.
    local q = new_name(cg, 'prefetch')
    assert(zmq.channel(q, { prefetch = 7 }))
    assert(zmq.channel(q))
    t.assert_error_msg_contains('is open with prefetch 7 in this thread',
        zmq.channel, q, { prefetch = 8 })
end

g.test_close = function(cg)
    local name = new_name(cg, 'close')
    local ch = assert(zmq.channel(name))
    local other = assert(zmq.channel(name))
    for i = 1, 5 do
        assert(ch:put(i))
    end
    t.assert_equals(ch:close(), true)
    t.assert(ch:is_closed())
    t.assert(other:is_closed())
    t.assert_str_contains(tostring(ch), '(closed)')
    t.assert_equals(ch:close(), true)
    t.assert_error_msg_equals('zmq: channel is closed', other.put, other, 6)
    -- Raised at the caller of put(), the first one of a state too.
    local _, perr = pcall(function() other:put(6) end)
    t.assert_str_contains(tostring(perr), 'channel_test.lua')
    local first = assert(zmq.channel(new_name(cg, 'closed-first')))
    first:close()
    _, perr = pcall(function() first:put(1) end)
    t.assert_str_contains(tostring(perr), 'channel_test.lua')
    t.assert_str_contains(tostring(perr), 'zmq: channel is closed')
    -- What was put before the close, then the end.
    for i = 1, 5 do
        t.assert_equals(other:get(1), i)
    end
    local v, err = other:get(1)
    t.assert_equals(v, nil)
    helper.assert_zmq_error(err, 'channel:get', errno.EPIPE)
    t.assert_str_contains(err.message, 'channel is closed')
    v, err = ch:get(0)
    t.assert_equals(v, nil)
    helper.assert_zmq_error(err, 'channel:get', errno.EPIPE)
    -- The name is free: a new channel.
    assert_freed(name)
    local again = assert(zmq.channel(name, { mode = 'latest' }))
    t.assert_equals(again.mode, 'latest')
    t.assert_not(again:is_closed())
    -- The old handles still see the end of the old one.
    t.assert(ch:is_closed())
    t.assert_equals(code_of(ch:get(0)), errno.EPIPE)
end

-- A drained channel frees its name, but a state that still has values of
-- it to get (taken ahead) gets the old channel from zmq.channel() until
-- they are got.
g.test_reopen_with_rest = function(cg)
    local name = new_name(cg, 'reopen')
    local ch = assert(zmq.channel(name))
    for i = 1, 5 do
        assert(ch:put(i))
    end
    t.assert_equals(ch:get(1), 1)
    ch:close()
    assert_freed(name)
    -- 2 to 5 are in the socket of this state.
    local again = assert(zmq.channel(name))
    t.assert_equals(rawget(again, 1).id, rawget(ch, 1).id)
    for i = 2, 5 do
        t.assert_equals(again:get(1), i)
    end
    t.assert_equals(code_of(again:get(0)), errno.EPIPE)
    local fresh = assert(zmq.channel(name))
    t.assert_not_equals(rawget(fresh, 1).id, rawget(ch, 1).id)
    t.assert_not(fresh:is_closed())

    -- latest: the newest value this state has not got.
    local lname = new_name(cg, 'reopen-latest')
    local l = assert(zmq.channel(lname, { mode = 'latest' }))
    assert(l:subscribe(1))
    assert(l:put('last'))
    l:close()
    assert_freed(lname)
    local l2 = assert(zmq.channel(lname))
    t.assert_equals(rawget(l2, 1).id, rawget(l, 1).id)
    t.assert_equals(l2:get(1), 'last')
    t.assert_not_equals(rawget(assert(zmq.channel(lname)), 1).id,
        rawget(l, 1).id)
end

-- The first get of a state after the close: the broker may hand the last
-- value to its socket and end while the state connects it (the test hook
-- waits for the end right after the connect). The value is got, then the
-- end.
g.test_first_get_races_the_end = function(cg)
    for _, codec in ipairs({ 'raw', 'msgpack' }) do
        local name = new_name(cg, 'first-get-' .. codec)
        local ch = assert(zmq.channel(name, { codec = codec }))
        assert(ch:put('only'))
        ch:close()
        t.assert(lib.chan_test_drain_on_connect(name))
        local v, err = ch:get(1)
        t.assert_equals(v, 'only', tostring(err))
        t.assert_equals(code_of(ch:get(0)), errno.EPIPE)
    end
end

-- Opening another name lets go the drained channels a state has nothing
-- more of to get, but not what a live handle can still get: the newest
-- value of a latest channel it never subscribed to. Once the handles are
-- dropped, the channel is let go all the same.
g.test_live_handle_keeps_its_value = function(cg)
    local function drained_latest(i)
        local name = new_name(cg, 'live' .. i)
        local ch = assert(zmq.channel(name, { mode = 'latest' }))
        assert(ch:put(42))
        ch:close()
        assert_freed(name)
        return ch
    end
    local ch = drained_latest(0)
    assert(zmq.channel(new_name(cg, 'unrelated')))
    local v, err = ch:get(1)
    t.assert_equals(v, 42, tostring(err))
    t.assert_equals(code_of(ch:get(0)), errno.EPIPE)

    -- Handles dropped: the channels are let go, unrelated opens or not.
    collectgarbage()
    collectgarbage()
    fiber.sleep(0.05)
    local base = helper.os_resources()
    if base == nil then
        t.skip('no /proc')
    end
    ---@cast base {threads: integer, fds: integer}
    for i = 1, 30 do
        drained_latest(i)
        if i % 3 == 0 then
            assert(zmq.channel(new_name(cg, 'unrelated' .. i))):close()
        end
    end
    t.helpers.retrying({ timeout = 5 }, function()
        collectgarbage()
        collectgarbage()
        local now = helper.os_resources() --[[@as {threads: integer, fds: integer}]]
        t.assert_le(now.fds, base.fds + 2, 'fds')
        t.assert_le(now.threads, base.threads, 'threads')
    end)
end

-- subscribe() on a drained latest channel reports the end, but lets go
-- nothing a handle of the state can still get: the newest value it has
-- not got, which get() takes without a socket. Also with a second handle,
-- and when the channel ends while subscribe() connects.
g.test_subscribe_at_the_end_keeps_the_value = function(cg)
    local name = new_name(cg, 'sub-end')
    local ch = assert(zmq.channel(name, { mode = 'latest' }))
    assert(ch:put(42))
    ch:close()
    assert_freed(name)
    t.assert_equals(code_of(ch:subscribe(0)), errno.EPIPE)
    local v, err = ch:get(1)
    t.assert_equals(v, 42, tostring(err))
    t.assert_equals(code_of(ch:get(0)), errno.EPIPE)

    name = new_name(cg, 'sub-end-two')
    local one = assert(zmq.channel(name, { mode = 'latest' }))
    local two = assert(zmq.channel(name))
    assert(one:put(42))
    one:close()
    assert_freed(name)
    t.assert_equals(code_of(one:subscribe(0)), errno.EPIPE)
    v, err = two:get(1)
    t.assert_equals(v, 42, tostring(err))
    t.assert_equals(code_of(one:get(0)), errno.EPIPE)
    t.assert_equals(code_of(two:get(0)), errno.EPIPE)

    -- Drained while subscribe() connects its socket: EPIPE from the
    -- connect.
    name = new_name(cg, 'sub-end-connect')
    ch = assert(zmq.channel(name, { mode = 'latest' }))
    assert(ch:put(42))
    t.assert(lib.chan_test_delay(name, 0.2))
    fiber.sleep(0.01)
    ch:close()
    t.assert(lib.chan_test_drain_on_connect(name, 'before'))
    t.assert_equals(code_of(ch:subscribe(1)), errno.EPIPE)
    t.assert_equals(rawget(ch, 1).rsock, nil, 'the connect failed')
    v, err = ch:get(1)
    t.assert_equals(v, 42, tostring(err))
    t.assert_equals(code_of(ch:get(0)), errno.EPIPE)
end

-- The fibers waiting in get when the channel ends all get EPIPE; those
-- waiting in put raise; both at once, not at their timeout.
g.test_close_wakes_waiters = function(cg)
    local name = new_name(cg, 'waiters')
    local ch = assert(zmq.channel(name, { size = 1 }))
    local results = fiber.channel(10)
    for _ = 1, 3 do
        fiber.create(function()
            local v, err = ch:get(10)
            results:put({ 'get', v, err and err.code })
        end)
    end
    fiber.sleep(0.05)
    ch:close()
    local start = clock.monotonic()
    for _ = 1, 3 do
        t.assert_equals(results:get(2), { 'get', nil, errno.EPIPE })
    end
    t.assert_lt(clock.monotonic() - start, 1)

    -- Puts waiting on a full channel nobody takes from (the room a late
    -- activate_write of the broker gives is taken first).
    local full = assert(zmq.channel(new_name(cg, 'full'), { size = 1 }))
    while full:put('x', 0.05) do end
    for _ = 1, 3 do
        fiber.create(function()
            local ok, err = pcall(full.put, full, 'y', 10)
            results:put({ 'put', ok, tostring(err) })
        end)
    end
    fiber.sleep(0.05)
    t.assert_equals(results:count(), 0, 'the puts wait')
    full:close()
    start = clock.monotonic()
    for _ = 1, 3 do
        local r = results:get(2)
        t.assert_equals(r[1], 'put')
        t.assert_equals(r[2], false)
        t.assert_str_contains(r[3], 'zmq: channel is closed')
    end
    t.assert_lt(clock.monotonic() - start, 1)
    -- What was put before stays to get.
    t.assert_equals(full:get(1), 'x')
end

-- Several fibers of a state parked in get or subscribe when the channel
-- ends: the first to see the end lets the channel go in the state, and
-- every other one gets EPIPE too, in every mode.
g.test_close_wakes_every_parked_getter = function(cg)
    for _, mode in ipairs({ 'queue', 'broadcast', 'latest' }) do
        local ch = assert(zmq.channel(new_name(cg, 'parked-' .. mode),
            { mode = mode }))
        assert(ch:subscribe(1))
        local results = fiber.channel(10)
        for _ = 1, 6 do
            fiber.create(function()
                local v, err = ch:get(2)
                results:put({ v, err and err.code })
            end)
        end
        fiber.sleep(0.05)
        ch:close()
        for _ = 1, 6 do
            t.assert_equals(results:get(3), { nil, errno.EPIPE }, mode)
        end
        -- A timeout is still a timeout before the end.
        local other = assert(zmq.channel(new_name(cg, 'parked-to-' .. mode),
            { mode = mode }))
        assert(other:subscribe(1))
        t.assert_equals(code_of(other:get(0.01)), errno.ETIMEDOUT)
    end
    -- Parked in subscribe (the broker held up): subscribed or the end.
    for _, mode in ipairs({ 'broadcast', 'latest' }) do
        local name = new_name(cg, 'parked-sub-' .. mode)
        local ch = assert(zmq.channel(name, { mode = mode }))
        t.assert(lib.chan_test_delay(name, 0.2))
        fiber.sleep(0.01)
        local results = fiber.channel(10)
        for _ = 1, 4 do
            fiber.create(function()
                local ok, err = ch:subscribe(2)
                results:put({ ok, err and err.code })
            end)
        end
        fiber.sleep(0.02)
        ch:close()
        for _ = 1, 4 do
            local r = results:get(3)
            if r[1] ~= true then
                t.assert_equals(r, { nil, errno.EPIPE }, mode)
            end
        end
        t.assert_equals(code_of(ch:get(1)), errno.EPIPE)
    end
end

-- Puts racing a close: each one that returned true is got, once.
g.test_put_races_close = function(cg)
    for round = 1, 20 do
        local name = new_name(cg, 'race' .. round)
        local ch = assert(zmq.channel(name, { size = 5 }))
        local sent = {}
        local fibers = {}
        for p = 1, 4 do
            table.insert(fibers, fiber.new(function()
                local i = 0
                while true do
                    i = i + 1
                    local ok, res = pcall(ch.put, ch, p * 1000000 + i, 5)
                    if not ok then
                        t.assert_str_contains(tostring(res), 'channel is closed')
                        return
                    end
                    sent[p * 1000000 + i] = true
                end
            end))
        end
        local got = {}
        local consumer = fiber.new(function()
            while true do
                local v, err = ch:get(5)
                if v == nil then
                    t.assert_equals(err.code, errno.EPIPE)
                    return
                end
                t.assert_not(got[v], 'duplicate')
                got[v] = true
            end
        end)
        consumer:set_joinable(true)
        for _, f in ipairs(fibers) do
            f:set_joinable(true)
        end
        fiber.sleep(math.random() * 0.01)
        ch:close()
        for _, f in ipairs(fibers) do
            t.assert((f:join()))
        end
        t.assert((consumer:join()))
        for v in pairs(sent) do
            t.assert(got[v], 'lost ' .. v)
        end
        for v in pairs(got) do
            t.assert(sent[v], 'not sent ' .. v)
        end
    end
end

g.test_broadcast = function(cg)
    local name = new_name(cg, 'bcast')
    local ch = assert(zmq.channel(name, { mode = 'broadcast', size = 20 }))
    -- Put before the subscription: got or not, as the broker had it
    -- forwarded or not.
    assert(ch:put('early'))
    t.assert_equals(ch:subscribe(1), true)
    t.assert_equals(ch:subscribe(0), true)
    for i = 1, 10 do
        assert(ch:put(i))
    end
    local first = ch:get(1)
    if first == 'early' then
        first = ch:get(1)
    end
    t.assert_equals(first, 1)
    for i = 2, 10 do
        t.assert_equals(ch:get(1), i)
    end
    -- A slow subscriber: the overflow is dropped, put never waits long.
    for i = 1, 200 do
        assert(ch:put(i, 1))
    end
    fiber.sleep(0.05)
    local n, last = 0, 0
    while true do
        local v = ch:get(0.1)
        if v == nil then
            break
        end
        t.assert_gt(v, last)
        last = v
        n = n + 1
    end
    t.assert_ge(n, 20)
    t.assert_lt(n, 200)
    t.assert_equals(code_of(ch:get(0)), errno.ETIMEDOUT)
    -- The first get subscribes: a put right after it started is got.
    local name2 = new_name(cg, 'bcast-get')
    local b2 = assert(zmq.channel(name2, { mode = 'broadcast' }))
    local result = fiber.channel(1)
    fiber.create(function()
        result:put(b2:get(2))
    end)
    -- The subscription is in place once the welcome is in.
    t.helpers.retrying({ timeout = 2 }, function()
        t.assert(rawget(b2, 1).subscribed)
    end)
    assert(b2:put('after'))
    t.assert_equals(result:get(2), 'after')
    -- Close: what was put is got, then the end.
    assert(ch:put('last'))
    ch:close()
    t.assert_equals(ch:get(1), 'last')
    t.assert_equals(code_of(ch:get(1)), errno.EPIPE)
end

g.test_latest = function(cg)
    local name = new_name(cg, 'latest')
    local ch = assert(zmq.channel(name, { mode = 'latest', size = 1 }))
    -- Never waits, whatever the size.
    for i = 1, 10000 do
        assert(ch:put(i, 0))
    end
    -- The last-value cache: a new subscriber gets the newest at once.
    t.assert_equals(ch:get(1), 10000)
    t.assert_equals(code_of(ch:get(0.05)), errno.ETIMEDOUT)
    for i = 1, 100 do
        assert(ch:put(i))
    end
    -- The newest, never one before it once it is in.
    local v = ch:get(1)
    if v ~= 100 then
        t.assert_lt(v, 100)
        t.assert_equals(ch:get(1), 100)
    end
    t.assert_equals(code_of(ch:get(0.05)), errno.ETIMEDOUT)
    -- A getter waiting is woken by a new value.
    local result = fiber.channel(1)
    fiber.create(function()
        result:put(ch:get(2))
    end)
    fiber.sleep(0.02)
    assert(ch:put('woken'))
    t.assert_equals(result:get(2), 'woken')
    -- The newest put before the close is got, then the end.
    assert(ch:put('final'))
    ch:close()
    t.assert_equals(ch:get(1), 'final')
    t.assert_equals(code_of(ch:get(1)), errno.EPIPE)
end

-- The first get of a state takes a value that is in the channel at once,
-- without waiting for its subscription (the broker held up); one put
-- while it subscribes is not lost either. subscribe() still waits.
g.test_latest_first_get_takes_the_value = function(cg)
    local name = new_name(cg, 'latest-first')
    local ch = assert(zmq.channel(name, { mode = 'latest' }))
    t.assert(lib.chan_test_delay(name, 0.4))
    fiber.sleep(0.01)
    assert(ch:put('value'))
    local v, err = ch:get(0.05)
    t.assert_equals(v, 'value', tostring(err))
    t.assert_equals(code_of(ch:subscribe(0.05)), errno.ETIMEDOUT)
    t.assert(ch:subscribe(2))

    local other = new_name(cg, 'latest-first-put')
    local o = assert(zmq.channel(other, { mode = 'latest' }))
    t.assert(lib.chan_test_delay(other, 0.4))
    fiber.sleep(0.01)
    fiber.create(function()
        fiber.sleep(0.02)
        assert(o:put('late'))
    end)
    v, err = o:get(0.1)
    t.assert_equals(v, 'late', tostring(err))
end

---VmRSS of the process, KiB; nil where there is no /proc.
---@return integer?
local function rss_kib()
    local f = io.open('/proc/self/status')
    if f == nil then
        return nil
    end
    local text = f:read('*a')
    f:close()
    return tonumber(text:match('VmRSS:%s*(%d+)')) --[[@as integer?]]
end

-- latest keeps one value: a put overwrites it, so fast producers do not
-- pile up values, also while the broker is held up; puts never wait.
g.test_latest_producers_bounded = function(cg)
    local name = new_name(cg, 'latest-fast')
    local ch = assert(zmq.channel(name, { mode = 'latest', codec = 'raw' }))
    assert(ch:subscribe(2))
    local pad = string.rep('x', 4096)
    -- Not under ASan: its quarantine keeps freed memory from reuse.
    local sanitized = (os.getenv('LD_PRELOAD') or ''):find('asan', 1, true)
    local rss = rss_kib()
    -- 4 fibers x 20000 values of 4 KiB: 320 MiB put in all. Each is a
    -- string of its own, garbage once put: collected every 4000 values
    -- (16 MiB), or the GC, whose pace follows the size of the Lua heap
    -- (the suite's, before this test), may leave more than the bound of
    -- them uncollected.
    local last
    local count = 0
    local done = fiber.channel(4)
    for p = 1, 4 do
        fiber.create(function()
            for i = 1, 20000 do
                last = p .. ':' .. i .. ':'
                assert(ch:put(last .. pad, 0))
                count = count + 1
                if count % 4000 == 0 then
                    collectgarbage()
                end
                if i % 100 == 0 then
                    fiber.yield()
                end
            end
            done:put(true)
        end)
    end
    for _ = 1, 4 do
        t.assert(done:get(30))
    end
    t.assert_equals(ch:get(1), last .. pad)
    if rss ~= nil and not sanitized then
        local grown = rss_kib() - rss
        t.assert_lt(grown, 64 * 1024, 'RSS grew by ' .. grown .. ' KiB')
    end
    -- The broker held up: the puts go on, and the values put meanwhile
    -- are not kept (8000 of 4 KiB, the same string: 32 MiB if they were).
    t.assert(lib.chan_test_delay(name, 1))
    fiber.sleep(0.01)
    collectgarbage()
    rss = rss_kib()
    local start = clock.monotonic()
    for _ = 1, 8000 do
        assert(ch:put(pad, 0))
    end
    t.assert_lt(clock.monotonic() - start, 0.5, 'put waited for the broker')
    if rss ~= nil and not sanitized then
        local grown = rss_kib() - rss
        t.assert_lt(grown, 8 * 1024, 'RSS grew by ' .. grown .. ' KiB')
    end
    t.assert_equals(ch:get(2), pad)
end

-- A get that starts after a put returned gets that value or a newer one,
-- whatever the broker does meanwhile.
g.test_latest_get_sees_the_last_put = function(cg)
    local name = new_name(cg, 'latest-seen')
    local ch = assert(zmq.channel(name, { mode = 'latest' }))
    assert(ch:put('old'))
    t.assert_equals(ch:get(1), 'old')
    for i = 1, 3 do
        t.assert(lib.chan_test_delay(name, 0.5))
        fiber.sleep(0.01)
        assert(ch:put('new' .. i))
        t.assert_equals(ch:get(0), 'new' .. i)
    end
end

-- Whether a drained latest channel has a value left to get here is told
-- by its version, without copying the value out: opening another name
-- (which looks at the drained channels of the state) does not allocate
-- the unread values.
g.test_latest_rest_not_copied = function(cg)
    local chans = {}
    for i = 1, 4 do
        local name = new_name(cg, 'latest-rest' .. i)
        local ch = assert(zmq.channel(name, { mode = 'latest', codec = 'raw' }))
        assert(ch:put('first'))
        t.assert_equals(ch:get(1), 'first')
        assert(ch:put(string.rep(tostring(i), 1024 * 1024)))
        ch:close()
        assert_freed(name)
        chans[i] = ch
    end
    collectgarbage()
    collectgarbage('stop')
    local before = collectgarbage('count')
    for i = 1, 3 do
        assert(zmq.channel(new_name(cg, 'unrelated' .. i)))
    end
    local grown = collectgarbage('count') - before
    collectgarbage('restart')
    t.assert_lt(grown, 512, 'opening grew the Lua heap by ' .. grown .. ' KiB')
    -- The values are still there to get.
    for i, ch in ipairs(chans) do
        t.assert_equals(ch:get(1), string.rep(tostring(i), 1024 * 1024))
        t.assert_equals(code_of(ch:get(0)), errno.EPIPE)
    end
end

g.test_subscribe = function(cg)
    local q = assert(zmq.channel(new_name(cg, 'sub-queue')))
    t.assert_equals(q:subscribe(0), true)
    t.assert_error_msg_contains('Usage: channel:subscribe([timeout])',
        q.subscribe, q, -1)
    local b = assert(zmq.channel(new_name(cg, 'sub-bcast'), { mode = 'broadcast' }))
    t.assert_equals(b:subscribe(2), true)
    -- Subscribing again does not wait.
    t.assert_equals(b:subscribe(0), true)
    -- A value got while subscribing waits for get.
    local l = assert(zmq.channel(new_name(cg, 'sub-latest'), { mode = 'latest' }))
    assert(l:put('v'))
    t.assert_equals(l:subscribe(2), true)
    t.assert_equals(l:get(1), 'v')
    -- Closed and drained: the end.
    local name = new_name(cg, 'sub-drained')
    local d = assert(zmq.channel(name, { mode = 'broadcast' }))
    d:close()
    assert_freed(name)
    local ok, err = d:subscribe(1)
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'channel:subscribe', errno.EPIPE)
end

g.test_usage = function(cg)
    local ch = assert(zmq.channel(new_name(cg, 'usage')))
    t.assert_error_msg_contains('Usage: channel:put(value[, timeout])',
        ch.put, {}, 1)
    t.assert_error_msg_contains('timeout must be a number >= 0', ch.put, ch, 1,
        -1)
    t.assert_error_msg_contains('Usage: channel:get([timeout])', ch.get, {})
    t.assert_error_msg_contains('timeout must be a number >= 0', ch.get, ch,
        'x')
    t.assert_error_msg_contains('Usage: channel:close()', ch.close, {})
    t.assert_error_msg_contains('Usage: channel:is_closed()', ch.is_closed, 1)
end

-- A fiber cancelled in get or put ends with ECANCELED, without spinning.
g.test_cancel = function(cg)
    local ch = assert(zmq.channel(new_name(cg, 'cancel'), { size = 1 }))
    local result = fiber.channel(2)
    local getter = fiber.create(function()
        local v, err = ch:get()
        result:put({ v, err and err.code })
    end)
    local ticks = 0
    local ticker = fiber.create(function()
        while true do
            ticks = ticks + 1
            fiber.sleep(0.001)
        end
    end)
    fiber.sleep(0.02)
    getter:cancel()
    t.assert_equals(result:get(1), { nil, errno.ECANCELED })
    while ch:put(1, 0.05) do end
    local putter = fiber.create(function()
        local ok, err = ch:put(2)
        result:put({ ok, err and err.code })
    end)
    fiber.sleep(0.02)
    putter:cancel()
    t.assert_equals(result:get(1), { nil, errno.ECANCELED })
    local before = ticks
    fiber.sleep(0.05)
    t.assert_gt(ticks, before)
    ticker:cancel()
end

-- A channel nobody closed lives without handles: its values wait for a
-- getter; the sockets of the state outlive the handles (C2, C3).
g.test_lives_without_handles = function(cg)
    local name = new_name(cg, 'nohandles')
    do
        local ch = assert(zmq.channel(name))
        for i = 1, 10 do
            assert(ch:put(i))
        end
        -- A consumer socket with values taken ahead.
        t.assert_equals(ch:get(1), 1)
    end
    collectgarbage()
    collectgarbage()
    local info = assert(lib.chan_info(name))
    t.assert_equals(info.locals, 1)
    local ch = assert(zmq.channel(name))
    for i = 2, 10 do
        t.assert_equals(ch:get(1), i)
    end
end

---The broker threads of the process (named "zmq-channel"); nil where
---there is no /proc.
---@return integer?
local function brokers()
    local fio = require('fio')
    local tasks = fio.listdir('/proc/self/task')
    if tasks == nil then
        return nil
    end
    local n = 0
    for _, task in ipairs(tasks) do
        local f = io.open('/proc/self/task/' .. task .. '/comm')
        local name = f and f:read('*l')
        if f then
            f:close()
        end
        if name == 'zmq-channel' then
            n = n + 1
        end
    end
    return n
end

-- The broker of a channel ends once it is closed and drained, with its
-- sockets; the private context stays.
g.test_broker_ends = function(cg)
    -- The base: the private context made, as at the end.
    for i = 1, 2 do
        close_and_drain(new_name(cg, 'warm' .. i))
        assert_freed(cg.names[#cg.names])
    end
    collectgarbage()
    collectgarbage()
    -- A broker unlinks its channel right before its thread ends.
    fiber.sleep(0.05)
    local base = helper.os_resources()
    if base == nil then
        t.skip('no /proc')
    end
    ---@cast base {threads: integer, fds: integer}
    local base_brokers = brokers()
    -- In a function of its own: a handle left in a slot of this frame
    -- would keep the sockets of its channel in this state. Some get no
    -- value, and are drained at once.
    local function open(i)
        local name = new_name(cg, 'thread' .. i)
        local ch = assert(zmq.channel(name, { mode = i % 2 == 0 and 'broadcast' or 'queue' }))
        if i <= 3 then
            assert(ch:put(i))
        end
        return name
    end
    for _ = 1, 10 do
        local names = {}
        for i = 1, 5 do
            names[i] = open(i)
        end
        -- Counted by name (a thread of another test may end meanwhile),
        -- which a broker gives itself once it runs.
        t.helpers.retrying({ timeout = 2 }, function()
            t.assert_equals(brokers(), base_brokers + 5)
        end)
        for i = 1, 5 do
            close_and_drain(names[i])
            assert_freed(names[i])
        end
        t.helpers.retrying({ timeout = 2 }, function()
            t.assert_equals(brokers(), base_brokers)
        end)
    end
    -- 50 channels later, their sockets and pipes are gone, with no new
    -- channel opened to sweep them. A zmq socket closes once its peers
    -- have processed the end of their pipes: a few may still be ending.
    t.helpers.retrying({ timeout = 5 }, function()
        collectgarbage()
        local now = helper.os_resources() --[[@as {threads: integer, fds: integer}]]
        t.assert_le(now.threads, base.threads, 'threads')
        t.assert_le(now.fds, base.fds + 2, 'fds')
    end)
end

-- A state lets a closed and drained channel go, its sockets and its
-- reference, once it has nothing more of it to get: when a get sees the
-- end, or when the last handle is collected (also before the drain),
-- with no other channel opened.
g.test_drained_freed_without_open = function(cg)
    close_and_drain(new_name(cg, 'warm'))
    assert_freed(cg.names[#cg.names])
    collectgarbage()
    collectgarbage()
    fiber.sleep(0.05)
    local base = helper.os_resources()
    if base == nil then
        t.skip('no /proc')
    end
    ---@cast base {threads: integer, fds: integer}
    local modes = { 'queue', 'broadcast', 'latest' }
    ---@param keep boolean
    ---@return string[]
    ---@return zmq.Channel[]
    local function batch(keep)
        local names, kept = {}, {}
        for i = 1, 30 do
            local name = new_name(cg, 'free' .. i)
            local ch = assert(zmq.channel(name, { mode = modes[i % 3 + 1] }))
            assert(ch:subscribe(1))
            assert(ch:put('x'))
            t.assert_equals(ch:get(1), 'x')
            t.assert_equals(code_of(ch:get(0)), errno.ETIMEDOUT)
            ch:close()
            names[i] = name
            if keep then
                kept[i] = ch
            end
        end
        return names, kept
    end
    local function settled()
        t.helpers.retrying({ timeout = 5 }, function()
            collectgarbage()
            collectgarbage()
            local now = helper.os_resources() --[[@as {threads: integer, fds: integer}]]
            t.assert_le(now.fds, base.fds + 2, 'fds')
        end)
    end
    -- Handles dropped: collected after the drain or before it.
    local names = batch(false)
    for _, name in ipairs(names) do
        assert_freed(name)
    end
    settled()
    -- Handles kept: a get sees the end.
    local kept
    names, kept = batch(true)
    for i, ch in ipairs(kept) do
        t.assert_equals(code_of(ch:get(1)), errno.EPIPE)
        assert_freed(names[i])
    end
    settled()
    -- Released: the old handles see the end, and the name is free.
    for _, ch in ipairs(kept) do
        t.assert(ch:is_closed())
        t.assert_equals(code_of(ch:get(0)), errno.EPIPE)
        t.assert_error_msg_contains('channel is closed', ch.put, ch, 1)
    end
    local again = assert(zmq.channel(names[1]))
    t.assert_not(again:is_closed())
end

-- Channels closed before a state gets from them: their brokers end at
-- once, closing their sockets about when the state connects to them. In
-- libzmq 4.3.5 an inproc connect racing the close of the bound socket can
-- leave that socket never destroyed, its fd open (lib/channel.c keeps
-- them apart; the race itself is shown in bare C): no fd is left behind
-- by 300 of them.
g.test_no_socket_left_by_a_quick_end = function(cg)
    local function cycle(i)
        local name = new_name(cg, 'quick' .. i)
        local ch = assert(zmq.channel(name, { mode = i % 2 == 0 and 'broadcast' or 'queue' }))
        ch:close()
        while ch:get(1) ~= nil do end
        t.helpers.retrying({ timeout = 2 }, function()
            t.assert_equals(lib.chan_info(name), nil)
        end)
        return ch
    end
    for i = 1, 10 do
        cycle(i)
    end
    collectgarbage()
    collectgarbage()
    fiber.sleep(0.05)
    local base = helper.os_resources()
    if base == nil then
        t.skip('no /proc')
    end
    ---@cast base {threads: integer, fds: integer}
    local last
    for i = 1, 300 do
        last = cycle(i)
    end
    collectgarbage()
    collectgarbage()
    t.helpers.retrying({ timeout = 5 }, function()
        last:get(0)
        local now = helper.os_resources() --[[@as {threads: integer, fds: integer}]]
        t.assert_le(now.fds, base.fds + 2, 'fds')
    end)
end

-- A Lua state closed (as that of an application thread at exit) lets its
-- channels go; what it put is not lost.
g.test_state_closed = function(cg)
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
    local name = new_name(cg, 'closed-state')
    local ch = assert(zmq.channel(name, { codec = 'raw' }))
    local search = rawget(package --[[@as table]], 'search') --[[@as fun(name: string): string?]]
    local path = search('zmq.lib')
    t.assert_type(path, 'string')
    local L = C.luaL_newstate()
    C.luaL_openlibs(L)
    -- The state puts through the module's C API, as zmq/channel.lua does.
    local code = ([[
        local lib = package.loadlib(%q, 'luaopen_zmq_lib')()
        local ffi = require('ffi')
        local put = ffi.cast('int (*)(void *, void *, const char *, size_t)',
            lib.ffi.chan_put)
        local c, mode, size, codec, id = assert(lib.chan_open(%q, nil, nil,
            nil, 'queue', 1000, 'msgpack'))
        local ctx = assert(lib.chan_context())
        local s = assert(lib.ctx_socket(ctx, lib.socket_types.push))
        assert(lib.connect(s, ('inproc://tarantool-zmq.channel.%%d.in'):format(id)))
        for i = 1, 100 do
            assert(put(c, s, 'm' .. i, #('m' .. i)) == 0)
        end
        PINNED = { c, ctx, s }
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
    t.assert_equals(assert(lib.chan_info(name)).locals, 2)
    C.lua_close(L)
    t.assert_equals(assert(lib.chan_info(name)).locals, 1)
    for i = 1, 100 do
        t.assert_equals(ch:get(1), 'm' .. i)
    end
end

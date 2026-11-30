#!/usr/bin/env tarantool
-- tx <-> an application thread: message rate and round trip, 16 B, over
-- inproc:// of a shared context, over ipc://, and with threads.call.
--   bench/threads.sh [RUNS]     (writes the config this script needs)
--   tarantool --name i --config CONFIG threads.lua WORKDIR COUNT SIZE
-- The config has threads.groups = [{name = 'workers', size = 1}]. Prints one
-- line per scenario.
local here = debug.getinfo(1, 'S').source:sub(2):match('(.*/)')
local common = dofile(here .. 'common.lua')
local fiber = require('fiber')
local clock = require('clock')
local zmq = common.load_zmq()
local ok_threads, threads = pcall(require, 'threads')
if not ok_threads then
    threads = require('experimental.threads') -- 3.8, 3.9
end

local workdir, count, size = arg[1], tonumber(arg[2]), tonumber(arg[3])
local payload = string.rep('x', size)

---Run `code` in the thread, which loads the module the same way.
local function in_thread(code, ...)
    return unpack(threads.eval('workers', ([[
        local zmq = dofile(%q .. 'common.lua').load_zmq()
        local fiber = require('fiber')
    ]]):format(here) .. code, { ... }, { target = 1 })[1])
end

local ctx = zmq.context({ name = 'bench', linger = 0 })
in_thread([[ rawset(_G, 'bench_ctx', zmq.context({ name = 'bench', linger = 0 })) ]])

---The thread pushes `count` messages; tx receives them.
local function rate(endpoint)
    local pull = assert(ctx:socket('pull', { bind = endpoint }))
    -- The PUSH stays open until tx has every message: libzmq 4.3.5 loses
    -- the last ones over ipc:// now and then (some 5% of runs of 20000)
    -- when the PUSH is closed right after its sends, whatever its linger;
    -- so does bare libzmq.
    in_thread([[
        local endpoint, count, size = ...
        local push = assert(rawget(_G, 'bench_ctx'):socket('push',
            { connect = endpoint }))
        rawset(_G, 'bench_push', push)
        local payload = string.rep('x', size)
        fiber.create(function()
            for _ = 1, count do assert(push:send(payload)) end
        end)
    ]], endpoint, count, size)
    assert(pull:recv(10))
    local t0 = clock.monotonic()
    for _ = 2, count do
        assert(pull:recv(10))
    end
    local wall = clock.monotonic() - t0
    in_thread([[ rawget(_G, 'bench_push'):close() ]])
    pull:close()
    return (count - 1) / wall
end

---tx sends a request, the thread replies: the round trip.
local function rtt(endpoint)
    local n = math.floor(count / 10)
    local req = assert(ctx:socket('req', { bind = endpoint }))
    in_thread([[
        local endpoint, n = ...
        local rep = assert(rawget(_G, 'bench_ctx'):socket('rep', { connect = endpoint }))
        fiber.create(function()
            for _ = 1, n + 1 do assert(rep:send(assert(rep:recv(10)))) end
            rep:close()
        end)
    ]], endpoint, n)
    assert(req:send(payload))
    assert(req:recv(10))
    local t0 = clock.monotonic()
    for _ = 1, n do
        assert(req:send(payload))
        assert(req:recv(10))
    end
    local wall = clock.monotonic() - t0
    req:close()
    return wall / n
end

in_thread([[
    local ok, threads = pcall(require, 'threads')
    if not ok then threads = require('experimental.threads') end
    threads.export('bench_echo', function(m) return m end)
]])

local function call_rtt()
    local n = math.floor(count / 10)
    threads.call('workers', 'bench_echo', { payload }, { target = 1 })
    local t0 = clock.monotonic()
    for _ = 1, n do
        threads.call('workers', 'bench_echo', { payload }, { target = 1 })
    end
    return (clock.monotonic() - t0) / n
end

-- Many fibers calling at once: the best rate of threads.call.
local function call_rate(fibers)
    local n = math.floor(count / 10)
    local per = math.floor(n / fibers)
    local done = fiber.channel(fibers)
    local t0 = clock.monotonic()
    for _ = 1, fibers do
        fiber.create(function()
            for _ = 1, per do
                threads.call('workers', 'bench_echo', { payload }, { target = 1 })
            end
            done:put(true)
        end)
    end
    for _ = 1, fibers do done:get() end
    return per * fibers / (clock.monotonic() - t0)
end

local ipc = 'ipc://' .. workdir .. '/bench-%s.ipc'
local report = function(scenario, metric, value)
    common.report({ bench = 'threads', scenario = scenario, [metric] = value,
        size = size, count = count })
end
report('inproc-rate', 'msg_per_sec', math.floor(rate('inproc://bench-rate')))
report('ipc-rate', 'msg_per_sec', math.floor(rate(ipc:format('rate'))))
report('call-rate-64', 'msg_per_sec', math.floor(call_rate(64)))
report('inproc-rtt', 'rtt_us', rtt('inproc://bench-rtt') * 1e6)
report('ipc-rtt', 'rtt_us', rtt(ipc:format('rtt')) * 1e6)
report('call-rtt', 'rtt_us', call_rtt() * 1e6)
in_thread([[ rawget(_G, 'bench_ctx'):term(0) ]])
ctx:term(0)
os.exit(0)

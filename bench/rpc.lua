#!/usr/bin/env tarantool
-- zmq.rpc: calls per second and latency of one client, called by 1 fiber
-- and by 100 fibers at once, of a method that returns its argument.
--   rpc.lua server ENDPOINT        (until the client is done)
--   rpc.lua client ENDPOINT COUNT
--   rpc.lua inproc COUNT           (both ends in this process)
-- COUNT is the number of calls of each run (1 fiber, 100 fibers).
local common = dofile(debug.getinfo(1, 'S').source:sub(2):match('(.*/)') .. 'common.lua')
local fiber = require('fiber')
local clock = require('clock')
local zmq = common.load_zmq()

local role = arg[1]
local ctx = zmq.context()

local function server(endpoint)
    local done = fiber.cond()
    local s = assert(zmq.rpc.server({
        bind = endpoint, context = ctx,
        methods = {
            echo = function(x) return x end,
            quit = function() fiber.create(function() done:signal() end) end,
        },
    }))
    return s, done
end

---@param sorted number[]
---@param q number
local function quantile(sorted, q)
    return sorted[math.max(1, math.ceil(#sorted * q))]
end

-- COUNT calls over FIBERS fibers; the latency of each call is measured.
local function run(client, count, fibers, transport)
    local per = math.floor(count / fibers)
    local lat = {}
    local left = fibers
    local finished = fiber.cond()
    local payload = string.rep('x', 16)
    local t0, c0 = clock.monotonic(), common.cpu()
    for f = 1, fibers do
        fiber.create(function()
            for i = 1, per do
                local s = clock.monotonic()
                local r = client:call('echo', { payload })
                lat[(f - 1) * per + i] = clock.monotonic() - s
                if r ~= payload then error('bad reply') end
            end
            left = left - 1
            if left == 0 then finished:signal() end
        end)
    end
    while left > 0 do finished:wait(1) end
    local wall, cpu = clock.monotonic() - t0, common.cpu() - c0
    table.sort(lat)
    local n = per * fibers
    common.report({ bench = 'rpc', transport = transport, fibers = fibers, count = n,
        calls_per_sec = math.floor(n / wall), cpu_us_per_call = cpu / n * 1e6,
        p50_us = quantile(lat, 0.5) * 1e6, p99_us = quantile(lat, 0.99) * 1e6 })
end

local function client_runs(endpoint, count, transport)
    local client = assert(zmq.rpc.client({ connect = endpoint, context = ctx, timeout = 10 }))
    client:call('echo', { 'warm up' })
    run(client, count, 1, transport)
    run(client, count, 100, transport)
    return client
end

if role == 'server' then
    local s, done = server(arg[2])
    done:wait()
    s:stop()
elseif role == 'client' then
    local client = client_runs(arg[2], tonumber(arg[3]), 'tcp')
    client:call('quit')
    client:close()
elseif role == 'inproc' then
    local s = server('inproc://rpc-bench')
    client_runs('inproc://rpc-bench', tonumber(arg[2]), 'inproc'):close()
    s:stop()
else
    io.stderr:write('Usage: rpc.lua server ENDPOINT | client ENDPOINT COUNT | inproc COUNT\n')
    os.exit(1)
end
ctx:term(1)
os.exit(0)

#!/usr/bin/env tarantool
-- Throughput: PUSH -> PULL, one message per call.
--   thr.lua pull|push ENDPOINT COUNT SIZE
--   thr.lua inproc COUNT SIZE      (both ends in this process, two fibers)
local common = dofile(debug.getinfo(1, 'S').source:sub(2):match('(.*/)') .. 'common.lua')
local fiber = require('fiber')
local clock = require('clock')
local zmq = common.load_zmq()

local role = arg[1]

-- A socket bound to the endpoint (bind = true) or connected to it.
local function socket(ctx, stype, endpoint, bind, hwm)
    local opts = { [stype == 'pull' and 'rcvhwm' or 'sndhwm'] = hwm }
    opts[bind and 'bind' or 'connect'] = endpoint
    return assert(ctx:socket(stype, opts))
end

local function pull(ctx, endpoint, count, size, bind)
    local s = socket(ctx, 'pull', endpoint, bind, 100000)
    return s, function()
        assert(s:recv(10))
        local t0, c0 = clock.monotonic(), common.cpu()
        for _ = 2, count do
            local m = s:recv(10)
            if m == nil or #m ~= size then error('bad recv') end
        end
        return clock.monotonic() - t0, common.cpu() - c0
    end
end

local function push(ctx, endpoint, count, size, bind)
    local s = socket(ctx, 'push', endpoint, bind, 100000)
    local payload = string.rep('x', size)
    return s, function()
        local t0, c0 = clock.monotonic(), common.cpu()
        for _ = 1, count do
            assert(s:send(payload))
        end
        return clock.monotonic() - t0, common.cpu() - c0
    end
end

local ctx = zmq.context()
if role == 'pull' or role == 'push' then
    local endpoint, count, size = arg[2], tonumber(arg[3]), tonumber(arg[4])
    local f = role == 'pull' and pull or push
    local s, run = f(ctx, endpoint, count, size, role == 'pull')
    if role == 'push' then fiber.sleep(0.3) end
    local wall, cpu = run()
    if role == 'pull' then
        common.report({ bench = 'thr', role = role, size = size, count = count,
            msg_per_sec = math.floor((count - 1) / wall),
            cpu_ns_per_msg = cpu / (count - 1) * 1e9 })
    else
        common.report({ bench = 'thr', role = role, size = size, count = count,
            cpu_ns_per_msg = cpu / count * 1e9 })
        -- Queued messages are lost on exit: the runner kills the sender
        -- once the receiver has reported.
        pcall(fiber.sleep, 120)
    end
    s:close(1)
elseif role == 'inproc' then
    local count, size = tonumber(arg[2]), tonumber(arg[3])
    local ps, prun = pull(ctx, 'inproc://thr', count, size, true)
    local ss, srun = push(ctx, 'inproc://thr', count, size, false)
    local done = fiber.channel(1)
    local t0, c0 = clock.monotonic(), common.cpu()
    fiber.create(function() prun(); done:put(true) end)
    fiber.create(function() srun() end)
    done:get()
    local wall, cpu = clock.monotonic() - t0, common.cpu() - c0
    common.report({ bench = 'thr', role = 'inproc', size = size, count = count,
        msg_per_sec = math.floor(count / wall), cpu_ns_per_msg = cpu / count * 1e9 })
    ps:close(); ss:close()
end
os.exit(0)

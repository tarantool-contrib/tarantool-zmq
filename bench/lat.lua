#!/usr/bin/env tarantool
-- Latency: REQ/REP ping-pong.
--   lat.lua rep|req ENDPOINT COUNT SIZE
--   lat.lua inproc COUNT SIZE      (both ends in this process, two fibers)
local common = dofile(debug.getinfo(1, 'S').source:sub(2):match('(.*/)') .. 'common.lua')
local fiber = require('fiber')
local clock = require('clock')
local zmq = common.load_zmq()

local role = arg[1]
local ctx = zmq.context()

local function rep(s, count, size)
    for _ = 1, count do
        local m = assert(s:recv(10))
        assert(s:send(m))
    end
end

local function req(s, count, size)
    local payload = string.rep('x', size)
    local t0, c0 = clock.monotonic(), common.cpu()
    for _ = 1, count do
        assert(s:send(payload))
        local m = assert(s:recv(10))
        if #m ~= size then error('bad recv') end
    end
    return clock.monotonic() - t0, common.cpu() - c0
end

if role == 'rep' or role == 'req' then
    local endpoint, count, size = arg[2], tonumber(arg[3]), tonumber(arg[4])
    local s = assert(ctx:socket(role, role == 'rep' and { bind = endpoint }
        or { connect = endpoint }))
    if role == 'rep' then
        rep(s, count, size)
        fiber.sleep(0.2)
    else
        local wall, cpu = req(s, count, size)
        common.report({ bench = 'lat', role = role, size = size, count = count,
            rtt_us = wall / count * 1e6, cpu_ns_per_rtt = cpu / count * 1e9 })
    end
    s:close()
elseif role == 'inproc' then
    local count, size = tonumber(arg[2]), tonumber(arg[3])
    local r = assert(ctx:socket('rep', { bind = 'inproc://lat' }))
    local q = assert(ctx:socket('req', { connect = 'inproc://lat' }))
    fiber.create(function() rep(r, count, size) end)
    local wall, cpu = req(q, count, size)
    common.report({ bench = 'lat', role = 'inproc', size = size, count = count,
        rtt_us = wall / count * 1e6, cpu_ns_per_rtt = cpu / count * 1e9 })
    r:close(); q:close()
end
os.exit(0)

-- Shared helpers of the benchmarks: load the module from a given directory
-- (ZMQ_IMPL_DIR, so the same script measures any implementation) and report.
local M = {}

function M.load_zmq()
    local dir = os.getenv('ZMQ_IMPL_DIR')
    if dir then
        package.path = dir .. '/?.lua;' .. dir .. '/?/init.lua;' .. package.path
        package.cpath = dir .. '/?.so;' .. package.cpath
    end
    local zmq = require('zmq')
    if os.getenv('BENCH_DEBUG') then io.stderr:write(package.searchpath('zmq', package.path), '\n') end
    return zmq
end

function M.cpu()
    return os.clock()
end

function M.report(t)
    local keys = {}
    for k in pairs(t) do table.insert(keys, k) end
    table.sort(keys)
    local parts = {}
    for _, k in ipairs(keys) do
        local v = t[k]
        if type(v) == 'number' and v ~= math.floor(v) then
            v = ('%.3f'):format(v)
        end
        table.insert(parts, ('%s=%s'):format(k, tostring(v)))
    end
    io.stdout:write(table.concat(parts, ' '), '\n')
    io.stdout:flush()
end

return M

local t = require('luatest')
local zmq = require('zmq')

---@class test.helper
---@field ETERM integer ETERM of libzmq (ZMQ_HAUSNUMERO + 53): not an errno of the system
local helper = {
    zmq = zmq,
    ETERM = 156384765,
}

---What the threads of the process share of a context (zmq.lib, internal).
---@param ctx zmq.Context
---@return {name: string?, refs: integer, shut_down: boolean}
function helper.ctx_info(ctx)
    local lib = require('zmq.lib') --[[@as zmq.lib]]
    return assert(lib.ctx_info(rawget(ctx, 1) --[[@as userdata]]))
end

local seq = 0

---A unique inproc endpoint.
---@param name? string
---@return string
function helper.inproc(name)
    seq = seq + 1
    return ('inproc://%s-%d'):format(name or 'test', seq)
end

---A socket of `ctx` bound to an ephemeral TCP port, and its endpoint.
---@param ctx zmq.Context
---@param stype zmq.SocketType
---@param opts? zmq.SocketOpts
---@return zmq.Socket, string
function helper.tcp_bound(ctx, stype, opts)
    opts = opts or {}
    opts.bind = 'tcp://127.0.0.1:*'
    local s = assert(ctx:socket(stype, opts))
    return s, s.opts.last_endpoint
end

---A bound socket `a` and a socket `b` connected to it.
---@param ctx zmq.Context
---@param atype zmq.SocketType
---@param btype zmq.SocketType
---@return zmq.Socket, zmq.Socket
function helper.pair(ctx, atype, btype)
    local endpoint = helper.inproc(atype .. '-' .. btype)
    local a = assert(ctx:socket(atype, { bind = endpoint }))
    local b = assert(ctx:socket(btype, { connect = endpoint }))
    return a, b
end

---The threads of the process but the coio pool of Tarantool (it grows on
---demand), and its open fds; nil where there is no /proc (macOS).
---@return {threads: integer, fds: integer}?
function helper.os_resources()
    local fio = require('fio')
    local tasks = fio.listdir('/proc/self/task')
    if tasks == nil then
        return nil
    end
    local threads = 0
    for _, task in ipairs(tasks) do
        local f = io.open('/proc/self/task/' .. task .. '/comm')
        local name = f and f:read('*l')
        if f then f:close() end
        if name ~= nil and name ~= 'coio' then
            threads = threads + 1
        end
    end
    return { threads = threads, fds = #fio.listdir('/proc/self/fd') }
end

---Assert `err` is a ZMQError of `op` with errno `code`.
---@param err any
---@param op string
---@param code integer
function helper.assert_zmq_error(err, op, code)
    t.assert(box.error.is(err), 'a box.error')
    t.assert_equals(err.type, 'ZMQError')
    t.assert_equals(err.op, op)
    t.assert_equals(err.code, code)
    t.assert_str_contains(err.message, op .. ': ')
end

return helper

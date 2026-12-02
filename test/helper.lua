local t = require('luatest')
local zmq = require('zmq')

-- luatest requires this module before any test, and forks the instances
-- of luatest.server and luatest.cluster, which inherit its stdin. An
-- instance started with --config and no script then reads its stdin in the
-- tx thread: a stdin that is open and silent (a pipe of the caller of
-- `tt test`) blocks it for good before it is ready (#34). So the stdin of
-- the test process, and of every instance it starts, is /dev/null.
do
    local ffi = require('ffi')
    pcall(ffi.cdef, 'int open(const char *pathname, int flags, ...);')
    pcall(ffi.cdef, 'int dup2(int oldfd, int newfd);')
    pcall(ffi.cdef, 'int close(int fd);')
    local C = rawget(ffi, 'C') --[[@as any]]
    local fd = C.open('/dev/null', 0) -- O_RDONLY
    if fd >= 0 then
        C.dup2(fd, 0)
        C.close(fd)
    end
end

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

---Wait (5 s at most) until the threads and fds of the process are back to
---`base` of os_resources(), or below (the threads of a term before it);
---assert it.
---@param base {threads: integer, fds: integer}
function helper.assert_settled(base)
    local fiber = require('fiber')
    local clock = require('clock')
    local deadline = clock.monotonic() + 5
    local now = helper.os_resources() --[[@as {threads: integer, fds: integer}]]
    while (now.threads > base.threads or now.fds > base.fds) and
            clock.monotonic() < deadline do
        fiber.sleep(0.01)
        now = helper.os_resources() --[[@as {threads: integer, fds: integer}]]
    end
    t.assert_le(now.threads, base.threads, 'threads')
    t.assert_le(now.fds, base.fds, 'fds')
end

---Run `ctx:term(linger)` in a fiber: the seconds it took, or nil if it
---still waits after `timeout` seconds (2 by default).
---@param ctx zmq.Context
---@param linger? number
---@param timeout? number
---@return number?
function helper.term_took(ctx, linger, timeout)
    local fiber = require('fiber')
    local clock = require('clock')
    local done = fiber.channel(1)
    local start = clock.monotonic()
    fiber.create(function()
        ctx:term(linger)
        done:put(clock.monotonic() - start)
    end)
    return done:get(timeout or 2)
end

---The errno of ZMQ_EVENTS of `s` read now, nil if it reads (ETERM once
---it processed the stop of a shutdown of its context).
---@param s zmq.Socket
---@return integer?
function helper.events_errno(s)
    local lib = require('zmq.lib') --[[@as zmq.lib]]
    local value, code = lib.getopt(rawget(s, 1) --[[@as userdata]],
        lib.socket_options.events.id, 'int')
    if value ~= nil then
        return nil
    end
    return code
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

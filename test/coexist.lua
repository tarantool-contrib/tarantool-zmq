-- The module beside another libzmq and libsodium in one process, those of
-- the system, which the FFI loads: each is used through its own, the
-- module with a CURVE round trip over TCP, the system libzmq with an
-- inproc PAIR and the system libsodium with a key pair. Used by
-- test/coexist_test.lua in the process of the tests (the module first) and
-- in processes of their own (the system libraries first, loaded local, as
-- ffi.load does by default, or global, RTLD_GLOBAL, their symbols visible
-- to what is loaded next).
--
-- M.libs([global]) is nil, why when the system has no libzmq or libsodium;
-- M.run() raises on a failure.
local errno = require('errno')
local ffi = require('ffi')
local fiber = require('fiber')

local M = {}

local ZMQ_NAMES = { 'libzmq.so.5', 'libzmq.5.dylib' }
local SODIUM_NAMES = { 'libsodium.so.23', 'libsodium.so.26', 'libsodium.23.dylib',
    'libsodium.26.dylib' }

pcall(ffi.cdef, [[
    void *zmq_ctx_new(void);
    int zmq_ctx_term(void *ctx);
    void *zmq_socket(void *ctx, int type);
    int zmq_close(void *s);
    int zmq_bind(void *s, const char *endpoint);
    int zmq_connect(void *s, const char *endpoint);
    int zmq_send(void *s, const void *buf, size_t len, int flags);
    int zmq_recv(void *s, void *buf, size_t len, int flags);
    int zmq_setsockopt(void *s, int option, const void *value, size_t len);
    void zmq_version(int *major, int *minor, int *patch);
    int sodium_init(void);
    int crypto_box_keypair(unsigned char *pk, unsigned char *sk);
    const char *sodium_version_string(void);
]])

local function load_any(names, global)
    for _, name in ipairs(names) do
        local ok, lib = pcall(ffi.load, name, global)
        if ok then return lib, name end
    end
end

---@type table?
local libs

---The libzmq and the libsodium of the system, loaded by the FFI, with
---`global` RTLD_GLOBAL; the first load of the process decides.
---@param global? boolean
---@return table?, string?
function M.libs(global)
    if libs then return libs end
    local zmq_lib, zmq_name = load_any(ZMQ_NAMES, global)
    if not zmq_lib then return nil, 'no libzmq of the system' end
    local sodium_lib, sodium_name = load_any(SODIUM_NAMES, global)
    if not sodium_lib then return nil, 'no libsodium of the system' end
    libs = { zmq = zmq_lib, zmq_name = zmq_name, sodium = sodium_lib,
        sodium_name = sodium_name, global = global or false }
    return libs
end

-- The names of the errno values, as `EINTR (4)`, for the messages. The
-- module of Tarantool keeps them in the __index of its metatable.
local ERRNO_NAMES = {}
local mt = getmetatable(errno)
for _, names in ipairs({ errno, type(mt) == 'table' and mt.__index or {} }) do
    for name, value in pairs(names) do
        if type(value) == 'number' and name:match('^E%u') and
                (ERRNO_NAMES[value] == nil or name < ERRNO_NAMES[value]) then
            ERRNO_NAMES[value] = name
        end
    end
end

local function errno_str(e)
    return ('errno %s (%d)'):format(ERRNO_NAMES[e] or '?', e)
end

-- A call of the system libzmq, restarted while a signal interrupts it
-- (EINTR): zmq_ctx_term(3) and zmq_recv(3) say to restart it, and
-- zmq_bind, zmq_connect and zmq_send fail the same way when a signal
-- stops the processing of the commands that each starts with. Returns
-- the result of the last call and its errno.
local function restart(f, ...)
    local rc = f(...)
    local e = ffi.errno()
    while rc < 0 and e == errno.EINTR do
        rc = f(...)
        e = ffi.errno()
    end
    return rc, e
end

-- The system libzmq: a message over an inproc PAIR of a context of its own.
local function system_inproc(Z)
    local ctx = Z.zmq_ctx_new()
    assert(ctx ~= nil, 'zmq_ctx_new of the system libzmq')
    local a, b = Z.zmq_socket(ctx, 0), Z.zmq_socket(ctx, 0) -- ZMQ_PAIR
    local rc, e = restart(Z.zmq_bind, a, 'inproc://coexist')
    assert(rc == 0, 'zmq_bind of the system libzmq: ' .. errno_str(e))
    rc, e = restart(Z.zmq_connect, b, 'inproc://coexist')
    assert(rc == 0, 'zmq_connect of the system libzmq: ' .. errno_str(e))
    rc, e = restart(Z.zmq_send, b, 'theirs', 6, 0)
    assert(rc == 6, 'zmq_send of the system libzmq: ' .. errno_str(e))
    local buf = ffi.new('char[16]')
    local n
    n, e = restart(Z.zmq_recv, a, buf, 16, 0)
    assert(n >= 0, 'zmq_recv of the system libzmq: ' .. errno_str(e))
    assert(n == 6 and ffi.string(buf, n) == 'theirs', 'inproc of the system libzmq')
    local zero = ffi.new('int[1]', 0)
    Z.zmq_setsockopt(a, 17, zero, 4) -- ZMQ_LINGER
    Z.zmq_setsockopt(b, 17, zero, 4)
    Z.zmq_close(a)
    Z.zmq_close(b)
    -- EINTR: a signal stopped the wait for the I/O thread.
    rc, e = restart(Z.zmq_ctx_term, ctx)
    assert(rc == 0, 'zmq_ctx_term of the system libzmq: ' .. errno_str(e))
end

-- The system libsodium: a key pair.
local function system_sodium(S)
    assert(S.sodium_init() >= 0, 'sodium_init of the system libsodium')
    local pk, sk = ffi.new('unsigned char[32]'), ffi.new('unsigned char[32]')
    assert(S.crypto_box_keypair(pk, sk) == 0)
    return ffi.string(S.sodium_version_string())
end

-- The module: a CURVE REQ/REP round trip over TCP.
local function module_curve(zmq)
    assert(zmq.has('curve'), 'the module has no CURVE')
    local ctx = zmq.context()
    local spub, ssec = zmq.curve_keypair()
    local cpub, csec = zmq.curve_keypair()
    assert(zmq.curve_public(ssec) == spub)
    local rep = assert(ctx:socket('rep', {
        bind = 'tcp://127.0.0.1:*', curve_server = true, curve_secretkey = ssec,
    }))
    local req = assert(ctx:socket('req', {
        connect = rep.opts.last_endpoint, curve_serverkey = spub,
        curve_publickey = cpub, curve_secretkey = csec,
    }))
    local replier = fiber.create(function()
        local m = assert(rep:recv(5))
        assert(rep:send('re: ' .. m, 5))
    end)
    replier:set_joinable(true)
    assert(req:send('ours', 5))
    assert(req:recv(5) == 're: ours', 'CURVE round trip of the module')
    assert(req.opts.mechanism == 2) -- ZMQ_CURVE
    assert(replier:join())
    ctx:term(0)
end

---Use the module and the system libraries in turn. `order` says which is
---loaded first: 'module', 'system' (loaded local) or 'system-global'
---(RTLD_GLOBAL: the symbols of the system libzmq and libsodium are then
---those of the process, which the module is loaded after). A report on
---success.
---@param order 'module'|'system'|'system-global'
---@return string
function M.run(order)
    local zmq
    local global = order == 'system-global'
    local l = assert(M.libs(global))
    assert(l.global == global, 'the system libraries were loaded otherwise before')
    if order == 'module' then
        zmq = require('zmq')
        module_curve(zmq)
    else
        system_sodium(l.sodium)
        system_inproc(l.zmq)
        if global then
            -- The case is real: the process resolves them by name.
            ---@diagnostic disable-next-line: undefined-field
            local C = ffi.C
            assert(pcall(function() return C.zmq_ctx_new end),
                'the system libzmq is not global')
            assert(pcall(function() return C.sodium_init end),
                'the system libsodium is not global')
        end
        zmq = require('zmq')
    end
    local sodium_version = system_sodium(l.sodium)
    system_inproc(l.zmq)
    module_curve(zmq)
    system_inproc(l.zmq)
    local major, minor, patch = ffi.new('int[1]'), ffi.new('int[1]'), ffi.new('int[1]')
    l.zmq.zmq_version(major, minor, patch)
    return ('module libzmq %s with CURVE; system %s %d.%d.%d, %s %s%s'):format(
        zmq.libzmq_version, l.zmq_name, major[0], minor[0], patch[0],
        l.sodium_name, sodium_version, global and ', global' or '')
end

return M

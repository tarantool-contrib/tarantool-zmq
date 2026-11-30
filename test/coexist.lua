-- The module beside another libzmq and libsodium in one process, those of
-- the system, which the FFI loads: each is used through its own, the
-- module with a CURVE round trip over TCP, the system libzmq with an
-- inproc PAIR and the system libsodium with a key pair. Used by
-- test/coexist_test.lua in its own process (the system libraries loaded
-- first) and in that of the tests (the module first).
--
-- M.libs() is nil, why when the system has no libzmq or libsodium; M.run()
-- raises on a failure.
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

local function load_any(names)
    for _, name in ipairs(names) do
        local ok, lib = pcall(ffi.load, name)
        if ok then return lib, name end
    end
end

---@type table?
local libs

---The libzmq and the libsodium of the system, loaded by the FFI.
---@return table?, string?
function M.libs()
    if libs then return libs end
    local zmq_lib, zmq_name = load_any(ZMQ_NAMES)
    if not zmq_lib then return nil, 'no libzmq of the system' end
    local sodium_lib, sodium_name = load_any(SODIUM_NAMES)
    if not sodium_lib then return nil, 'no libsodium of the system' end
    libs = { zmq = zmq_lib, zmq_name = zmq_name, sodium = sodium_lib,
        sodium_name = sodium_name }
    return libs
end

-- The system libzmq: a message over an inproc PAIR of a context of its own.
local function system_inproc(Z)
    local ctx = Z.zmq_ctx_new()
    assert(ctx ~= nil, 'zmq_ctx_new of the system libzmq')
    local a, b = Z.zmq_socket(ctx, 0), Z.zmq_socket(ctx, 0) -- ZMQ_PAIR
    assert(Z.zmq_bind(a, 'inproc://coexist') == 0)
    assert(Z.zmq_connect(b, 'inproc://coexist') == 0)
    assert(Z.zmq_send(b, 'theirs', 6, 0) == 6)
    local buf = ffi.new('char[16]')
    local n = Z.zmq_recv(a, buf, 16, 0)
    assert(n == 6 and ffi.string(buf, n) == 'theirs', 'inproc of the system libzmq')
    local zero = ffi.new('int[1]', 0)
    Z.zmq_setsockopt(a, 17, zero, 4) -- ZMQ_LINGER
    Z.zmq_setsockopt(b, 17, zero, 4)
    Z.zmq_close(a)
    Z.zmq_close(b)
    assert(Z.zmq_ctx_term(ctx) == 0)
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

---Use the module and the system libraries in turn, `system_first` saying
---which is loaded first. A report on success.
---@param system_first boolean
---@return string
function M.run(system_first)
    local zmq
    local l = assert(M.libs())
    if system_first then
        system_sodium(l.sodium)
        system_inproc(l.zmq)
        zmq = require('zmq')
    else
        zmq = require('zmq')
        module_curve(zmq)
    end
    local sodium_version = system_sodium(l.sodium)
    system_inproc(l.zmq)
    module_curve(zmq)
    system_inproc(l.zmq)
    local major, minor, patch = ffi.new('int[1]'), ffi.new('int[1]'), ffi.new('int[1]')
    l.zmq.zmq_version(major, minor, patch)
    return ('module libzmq %s with CURVE; system %s %d.%d.%d, %s %s'):format(
        zmq.libzmq_version, l.zmq_name, major[0], minor[0], patch[0],
        l.sodium_name, sodium_version)
end

return M

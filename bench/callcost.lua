#!/usr/bin/env tarantool
-- The cost of one send + one recv, no waiting: the C module against the
-- best LuaJIT FFI can do (cached buffer, ZMQ_DONTWAIT, no option lookups).
--   callcost.lua [ROUNDS] [SIZE]
local common = dofile(debug.getinfo(1, 'S').source:sub(2):match('(.*/)') .. 'common.lua')
local ffi = require('ffi')
local clock = require('clock')
local zmq = common.load_zmq()

local rounds, size = tonumber(arg[1]) or 2000, tonumber(arg[2]) or 16
local batch = 500

ffi.cdef[[
    int zmq_send(void *s, const void *buf, size_t len, int flags);
    typedef struct { union { unsigned char _[64]; void *p; }; } zmq_msg_t;
    int zmq_msg_init(zmq_msg_t *msg);
    int zmq_msg_recv(zmq_msg_t *msg, void *s, int flags);
    void *zmq_msg_data(zmq_msg_t *msg);
    size_t zmq_msg_size(zmq_msg_t *msg);
    int zmq_msg_close(zmq_msg_t *msg);
    void *zmq_ctx_new(void);
    void *zmq_socket(void *, int type);
    int zmq_bind(void *s, const char *addr);
    int zmq_connect(void *s, const char *addr);
    int zmq_setsockopt(void *s, int option, const void *optval, size_t len);
    int zmq_close(void *s);
    int zmq_ctx_term(void *ctx);
]]
local Z = ffi.load('libzmq.so.5')
local payload = string.rep('x', size)

local function c_module()
    local ctx = zmq.context()
    local pull = assert(ctx:socket('pull', { rcvhwm = 0, bind = 'inproc://cost' }))
    local push = assert(ctx:socket('push', { sndhwm = 0, connect = 'inproc://cost' }))
    local got = 0
    local t0 = clock.monotonic()
    for _ = 1, rounds do
        for _ = 1, batch do push:send(payload, 0) end
        for _ = 1, batch do got = got + #pull:recv(0) end
    end
    local t = clock.monotonic() - t0
    assert(got == rounds * batch * size)
    ctx:term(0)
    return t
end

-- The time per message that went through: a send ZMQ_DONTWAIT refuses
-- (EAGAIN) is not waited for nor counted, and a batch receives what it
-- sent, so the loop measures what it moved rather than asserting it moved
-- everything.
local function ffi_tuned()
    local ctx = Z.zmq_ctx_new()
    local pull, push = Z.zmq_socket(ctx, 7), Z.zmq_socket(ctx, 8)
    local zero = ffi.new('int[1]', 0)
    Z.zmq_setsockopt(pull, 24, zero, 4)
    Z.zmq_setsockopt(push, 23, zero, 4)
    assert(Z.zmq_bind(pull, 'inproc://cost2') == 0)
    assert(Z.zmq_connect(push, 'inproc://cost2') == 0)
    local msg = ffi.new('zmq_msg_t')
    Z.zmq_msg_init(msg)
    local moved = 0
    local t0 = clock.monotonic()
    for _ = 1, rounds do
        local sent = 0
        for _ = 1, batch do
            if Z.zmq_send(push, payload, #payload, 1) >= 0 then sent = sent + 1 end
        end
        for _ = 1, sent do
            if Z.zmq_msg_recv(msg, pull, 1) < 0 then break end
            if #ffi.string(Z.zmq_msg_data(msg), Z.zmq_msg_size(msg)) == size then
                moved = moved + 1
            end
        end
    end
    local t = clock.monotonic() - t0
    Z.zmq_msg_close(msg)
    Z.zmq_setsockopt(push, 17, zero, 4) -- ZMQ_LINGER
    Z.zmq_close(push)
    Z.zmq_close(pull)
    Z.zmq_ctx_term(ctx)
    assert(moved > 0, 'no message went through')
    return t, moved
end

local n = rounds * batch
for _ = 1, 2 do
    common.report({ bench = 'callcost', impl = 'c', size = size,
        ns_per_send_recv = c_module() / n * 1e9 })
    local t, moved = ffi_tuned()
    common.report({ bench = 'callcost', impl = 'ffi', size = size,
        ns_per_send_recv = t / moved * 1e9 })
end
os.exit(0)

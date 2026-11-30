local t = require('luatest')
local errno = require('errno')

local helper = require('test.helper')
local zmq = helper.zmq

local g = t.group('basic')

g.test_versions = function()
    t.assert_str_matches(zmq.libzmq_version, '^4%.%d+%.%d+$')
    t.assert_equals(zmq._VERSION, '1.0.0')
end

g.test_strerror_has = function()
    t.assert_equals(zmq.strerror(errno.EINVAL), errno.strerror(errno.EINVAL))
    t.assert_type(zmq.has('ipc'), 'boolean')
end

g.test_tables = function()
    t.assert_equals(zmq.socket_types.pub, 1)
    t.assert_equals(zmq.socket_options.linger.type, 'ms')
    t.assert_equals(zmq.socket_options.immediate.type, 'bool')
    t.assert_equals(zmq.socket_options.routing_id.type, 'binary')
    t.assert_equals(zmq.socket_options.last_endpoint.writable, false)
    t.assert_equals(zmq.socket_options.rcvtimeo, nil)
    t.assert_equals(zmq.context_options.io_threads.readable, true)
    t.assert_type(zmq.monitor_events.connected, 'number')
end

g.test_z85 = function()
    local data = '\134\79\210\111\181\89\247\91'
    local text = zmq.z85_encode(data)
    t.assert_equals(text, 'HelloWorld')
    t.assert_equals(zmq.z85_decode(text), data)
    t.assert_error_msg_contains('multiple of 4', zmq.z85_encode, 'abc')
    t.assert_error_msg_contains('multiple of 5', zmq.z85_decode, 'abcd')
    t.assert_error_msg_contains('data must be a string', zmq.z85_encode, 1)
    local ok, err = zmq.z85_decode('\1\1\1\1\1')
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_z85_decode', errno.EINVAL)
end

---zmq.curve_keypair(), raising on failure.
---@return string public
---@return string secret
local function keypair()
    local public, secret = zmq.curve_keypair()
    assert(public, secret)
    return public, secret --[[@as string]]
end

g.test_curve = function()
    t.skip_if(not zmq.has('curve'), 'libzmq without CURVE')
    local public, secret = keypair()
    t.assert_equals(#public, 40)
    t.assert_equals(#secret, 40)
    t.assert_equals(zmq.curve_public(secret), public)
    local ok, err = zmq.curve_public('short')
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_curve_public', errno.EINVAL)
end

g.test_curve_connection = function()
    t.skip_if(not zmq.has('curve'), 'libzmq without CURVE')
    local ctx = zmq.context()
    local server_public, server_secret = keypair()
    local client_public, client_secret = keypair()
    local rep, ep = helper.tcp_bound(ctx, 'rep', {
        curve_server = true, curve_secretkey = server_secret,
    })
    local req = assert(ctx:socket('req', {
        curve_serverkey = server_public, curve_publickey = client_public,
        curve_secretkey = client_secret, connect = ep,
    }))
    assert(req:send('secret'))
    t.assert_equals(rep:recv(2), 'secret')
    t.assert_equals(rep.opts.curve_server, true)
    t.assert_equals(rep.opts.mechanism, 2) -- ZMQ_CURVE
    ctx:term(0)
end

local gc = t.group('context')

gc.test_options = function()
    local ctx = zmq.context({ io_threads = 2, ipv6 = true })
    t.assert_equals(ctx.opts.io_threads, 2)
    t.assert_equals(ctx.opts.ipv6, true)
    ctx.opts.IO_Threads = 3
    t.assert_equals(ctx.opts.io_threads, 3)
    t.assert(ctx.opts.max_sockets > 0)

    t.assert_error_msg_contains("unknown context option 'bad_option'",
        function() return ctx.opts.bad_option end)
    t.assert_error_msg_contains("unknown context option 'bad_option'",
        function() ctx.opts.bad_option = 1 end)
    t.assert_error_msg_contains('takes an integer',
        function() ctx.opts.io_threads = 'babab' end)
    t.assert_error_msg_contains('takes a boolean',
        function() ctx.opts.ipv6 = 1 end)
    t.assert_error_msg_contains('is read-only',
        function() ctx.opts.socket_limit = 1 end)
    t.assert_error_msg_contains('options must be a table', zmq.context, 1)
    t.assert_error_msg_contains('linger must be a number', zmq.context, { linger = 'x' })
    ctx:term()
end

gc.test_term = function()
    local ctx = zmq.context()
    local s = assert(ctx:socket('pub'))
    t.assert_equals(ctx:is_closed(), false)
    t.assert_equals(ctx:term(), true)
    t.assert_equals(ctx:is_closed(), true)
    t.assert_equals(s:is_closed(), true)
    t.assert_error_msg_contains('context is terminated', ctx.term, ctx)
    t.assert_error_msg_contains('context is terminated', ctx.socket, ctx, 'pub')
    t.assert_error_msg_contains('socket is closed', s.send, s, 'x')
end

gc.test_shutdown = function()
    local ctx = zmq.context()
    local pull = helper.pair(ctx, 'pull', 'push')
    t.assert_equals(ctx:shutdown(), true)
    local ok, err = pull:recv(1)
    t.assert_equals(ok, nil)
    helper.assert_zmq_error(err, 'zmq_recv', 156384765) -- ETERM
    ctx:term()
end

gc.test_default_context = function()
    local ctx = zmq.default_context()
    t.assert_is(zmq.default_context(), ctx)
    local s = assert(zmq.socket('pub', { bind = helper.inproc('default') }))
    t.assert_equals(s:is_closed(), false)
    ctx:term(0)
    t.assert_equals(s:is_closed(), true)
    t.assert_not_equals(zmq.default_context(), ctx)
    t.assert_equals(zmq.default_context():is_closed(), false)
end

gc.test_socket_validation = function()
    local ctx = zmq.context()
    t.assert_error_msg_contains("unknown socket type 'nope'", ctx.socket, ctx, 'nope')
    t.assert_error_msg_contains('type must be a string', ctx.socket, ctx, 1)
    t.assert_error_msg_contains('options must be a table', ctx.socket, ctx, 'pub', 1)
    t.assert_error_msg_contains('Usage: context:socket', ctx.socket, {}, 'pub')
    t.assert_error_msg_contains("unknown socket option 'nope'",
        ctx.socket, ctx, 'pub', { nope = 1 })
    t.assert_error_msg_contains('bind must be a string or an array',
        ctx.socket, ctx, 'pub', { bind = 1 })
    t.assert_error_msg_contains('connect[2] must be a string',
        ctx.socket, ctx, 'sub', { connect = { 'inproc://a', 2 } })
    ctx:term()
end

local t = require('luatest')
local errno = require('errno')
local fiber = require('fiber')
local msgpack = require('msgpack')

local helper = require('test.helper')
local zmq = helper.zmq

local g = t.group('sugar')

g.before_each(function(cg)
    cg.ctx = zmq.context()
end)

g.after_each(function(cg)
    cg.ctx:term(0)
end)

---A bound socket `a` and a socket `b` connected to it, with options.
---@param ctx zmq.Context
---@param atype zmq.SocketType
---@param btype zmq.SocketType
---@param aopts? zmq.SocketOpts
---@param bopts? zmq.SocketOpts
---@return zmq.Socket, zmq.Socket
local function pair(ctx, atype, btype, aopts, bopts)
    local endpoint = helper.inproc(atype .. '-' .. btype)
    aopts = aopts or {}
    aopts.bind = endpoint
    bopts = bopts or {}
    bopts.connect = endpoint
    local a = assert(ctx:socket(atype, aopts))
    local b = assert(ctx:socket(btype, bopts))
    return a, b
end

---Run `fn` in a joinable fiber; returns the fiber.
---@param fn function
---@return any
local function spawn(fn)
    local f = fiber.new(fn)
    f:set_joinable(true)
    return f
end

---Wait until `cond()` is true, at most `timeout` seconds.
---@param cond fun(): boolean
---@param timeout? number
local function wait_for(cond, timeout)
    local deadline = fiber.clock() + (timeout or 5)
    while not cond() do
        if fiber.clock() > deadline then
            error('condition not met in time', 2)
        end
        fiber.sleep(0.005)
    end
end

-- {{{ Codecs

g.test_codec_msgpack_default = function(cg)
    local a, b = pair(cg.ctx, 'pair', 'pair')
    local value = { 1, 'two', { three = 3 }, true }
    assert(a:send_value(value, 1))
    t.assert_equals(b:recv_value(1), value)
    -- The frame is msgpack.
    assert(a:send_value({ k = 'v' }))
    t.assert_equals(msgpack.decode(b:recv(1)), { k = 'v' })
    -- A nil is box.NULL.
    assert(a:send_value(nil))
    local v = b:recv_value(1)
    t.assert_equals(type(v), 'cdata')
    t.assert(v == box.NULL)
    -- One result without meta, the metadata with it.
    assert(a:send_value(42))
    t.assert_equals(select('#', b:recv_value(1)), 1)
    assert(a:send_value(43))
    local got, meta = b:recv_value({ timeout = 1, meta = true })
    t.assert_equals(got, 43)
    t.assert_type(meta, 'table')
end

g.test_codec_json_and_custom = function(cg)
    local a, b = pair(cg.ctx, 'pair', 'pair', { codec = 'json' }, { codec = 'json' })
    assert(a:send_value({ x = { 1, 2 } }))
    t.assert_equals(b:recv(1), '{"x":[1,2]}')
    assert(b:send('{"y":true}'))
    t.assert_equals(a:recv_value(1), { y = true })

    local upper = {
        encode = function(s) return s:upper() end,
        decode = function(s) return s:lower() end,
    }
    local c, d = pair(cg.ctx, 'pair', 'pair', { codec = upper }, { codec = upper })
    assert(c:send_value('hello'))
    t.assert_equals(d:recv_value(1), 'hello')
    assert(c:send('RAW'))
    t.assert_equals(d:recv(1), 'RAW')
    -- An encode that does not make a string raises.
    local bad = assert(cg.ctx:socket('pair', {
        codec = { encode = function() return 1 end, decode = tostring },
    }))
    t.assert_error_msg_contains('not a string', bad.send_value, bad, 'x')
end

g.test_codec_option = function(cg)
    for _, codec in ipairs({ 'yaml', 1, {}, { encode = tostring } }) do
        t.assert_error_msg_contains("codec must be 'msgpack', 'json' or",
            cg.ctx.socket, cg.ctx, 'pair', { codec = codec })
    end
    -- The other options still go to libzmq, and still raise when wrong.
    local s = assert(cg.ctx:socket('pair', { codec = 'json', sndhwm = 7 }))
    t.assert_equals(s.opts.sndhwm, 7)
    t.assert_error_msg_contains("unknown socket option 'nope'",
        cg.ctx.socket, cg.ctx, 'pair', { codec = 'json', nope = 1 })
    -- The caller's table is left as it was.
    local opts = { codec = 'json' }
    assert(cg.ctx:socket('pair', opts))
    t.assert_equals(opts, { codec = 'json' })
    -- Bind failures are as before.
    local none, err = cg.ctx:socket('pair', { codec = 'json', bind = 'bad' })
    t.assert_equals(none, nil)
    helper.assert_zmq_error(err, 'zmq_bind', errno.EINVAL)
    -- zmq.socket() takes it too.
    local ds = assert(zmq.socket('pair', { codec = 'json' }))
    ds:close(0)
end

g.test_codec_failures = function(cg)
    local a, b = pair(cg.ctx, 'pair', 'pair', nil, { codec = 'json' })
    assert(a:send('{not json'))
    local v, err = b:recv_value(1)
    t.assert_equals(v, nil)
    t.assert(box.error.is(err))
    t.assert_equals(err.type, 'ZMQCodecError')
    t.assert_equals(err.codec, 'json')
    t.assert_str_contains(err.message, 'json decode: ')
    -- The bad frame is consumed: the next one comes.
    assert(a:send('[1]'))
    t.assert_equals(b:recv_value(1), { 1 })

    -- msgpack: a frame is one value and nothing after it.
    local c, d = pair(cg.ctx, 'pair', 'pair')
    assert(c:send(msgpack.encode(1) .. 'junk'))
    v, err = d:recv_value(1)
    ---@cast err -nil
    t.assert_equals(v, nil)
    t.assert_equals(err.type, 'ZMQCodecError')
    t.assert_str_contains(err.message, 'msgpack decode: 4 bytes after the value')
    assert(c:send(''))
    v, err = d:recv_value(1)
    ---@cast err -nil
    t.assert_equals(err.type, 'ZMQCodecError')

    -- Encoding what the codec cannot raises.
    t.assert_error_msg_contains("unsupported Lua type 'function'",
        c.send_value, c, function() end)
    -- A timeout is the ZMQError of recv.
    v, err = d:recv_value(0.01)
    t.assert_equals(v, nil)
    helper.assert_zmq_error(err, 'zmq_recv', errno.ETIMEDOUT)
    -- Usage.
    t.assert_error_msg_contains('Usage: socket:send_value(', c.send_value, {}, 1)
    t.assert_error_msg_contains('Usage: socket:recv_value(', c.recv_value, 'x')
    t.assert_error_msg_contains('timeout must be a number', d.recv_value, d, -1)
    t.assert_error_msg_contains('values must be a non-empty array', c.send_values, c, {})
end

g.test_codec_multipart = function(cg)
    local a, b = pair(cg.ctx, 'push', 'pull', { codec = 'json' }, { codec = 'json' })
    assert(a:send_values({ 'topic', { n = 1 }, box.NULL }, 1))
    t.assert_equals(b:recv_values(1), { 'topic', { n = 1 }, box.NULL })
    assert(a:send_multipart({ '1', 'oops' }))
    local v, err = b:recv_values(1)
    t.assert_equals(v, nil)
    t.assert_equals(err.type, 'ZMQCodecError')
    v, err = b:recv_values(0.01)
    helper.assert_zmq_error(err, 'zmq_recv', errno.ETIMEDOUT)
    t.assert_equals(v, nil)
end

-- }}}

-- {{{ messages()

g.test_messages = function(cg)
    local a, b = pair(cg.ctx, 'push', 'pull')
    for i = 1, 3 do
        assert(a:send('m' .. i))
    end
    local got = {}
    for data in b:messages({ timeout = 0.05 }) do
        got[#got + 1] = data
    end
    t.assert_equals(got, { 'm1', 'm2', 'm3' })

    assert(a:send_multipart({ 'x', 'y' }))
    assert(a:send_values({ 1, box.NULL }))
    got = {}
    for parts in b:messages({ timeout = 0.05, multipart = true }) do
        got[#got + 1] = parts
    end
    t.assert_equals(got, { { 'x', 'y' }, { msgpack.encode(1), msgpack.encode(box.NULL) } })

    -- decode: a nil value does not end the loop.
    assert(a:send_value(nil))
    assert(a:send_value({ 2 }))
    got = {}
    for v in b:messages({ timeout = 0.05, decode = true }) do
        got[#got + 1] = v
    end
    t.assert_equals(#got, 2)
    t.assert(got[1] == box.NULL)
    t.assert_equals(got[2], { 2 })

    assert(a:send_values({ 1, 2 }))
    got = {}
    for v in b:messages({ timeout = 0.05, decode = true, multipart = true }) do
        got[#got + 1] = v
    end
    t.assert_equals(got, { { 1, 2 } })
end

g.test_messages_end_on_close = function(cg)
    local a, b = pair(cg.ctx, 'push', 'pull')
    local got = {}
    local f = spawn(function()
        for data in b:messages() do
            got[#got + 1] = data
        end
        return 'ended'
    end)
    assert(a:send('one'))
    wait_for(function() return #got == 1 end)
    b:close()
    local ok, res = f:join(5)
    t.assert(ok, res)
    t.assert_equals(res, 'ended')
    t.assert_equals(got, { 'one' })
    -- A socket closed before: no messages.
    local n = 0
    for _ in b:messages() do
        n = n + 1
    end
    t.assert_equals(n, 0)
end

g.test_messages_end_on_term_and_cancel = function(cg)
    local ctx = zmq.context()
    local s = assert(ctx:socket('pull', { bind = helper.inproc('term') }))
    local f = spawn(function()
        for _ in s:messages() do -- luacheck: ignore
        end
        return 'ended'
    end)
    fiber.sleep(0.01)
    assert(ctx:shutdown())
    local ok, res = f:join(5)
    t.assert(ok, res)
    t.assert_equals(res, 'ended')
    ctx:term(0)

    local _, b = pair(cg.ctx, 'push', 'pull')
    f = spawn(function()
        for _ in b:messages() do -- luacheck: ignore
        end
        return 'ended'
    end)
    fiber.sleep(0.01)
    f:cancel()
    -- The loop ends; the fiber, cancelled, then fails at its next yield or
    -- returns: either way it is gone.
    f:join(5)
    t.assert_equals(f:status(), 'dead')
end

g.test_messages_raise = function(cg)
    local a, b = pair(cg.ctx, 'push', 'pull')
    assert(a:send('\xc1'))
    t.assert_error_covers({ type = 'ZMQCodecError' }, function()
        for _ in b:messages({ decode = true, timeout = 1 }) do -- luacheck: ignore
        end
    end)
    -- A failure other than the ends: EFSM of a REQ that receives first.
    local req = assert(cg.ctx:socket('req', { connect = helper.inproc('nobody') }))
    t.assert_error_covers({ type = 'ZMQError', op = 'zmq_recv' }, function()
        for _ in req:messages() do -- luacheck: ignore
        end
    end)
    t.assert_error_msg_contains('timeout must be a number', b.messages, b, { timeout = 'x' })
    t.assert_error_msg_contains('multipart must be a boolean', b.messages, b, { multipart = 1 })
    t.assert_error_msg_contains('options must be a table', b.messages, b, 1)
    t.assert_error_msg_contains('Usage: socket:messages(', b.messages, nil)
end

-- }}}

-- {{{ serve()

g.test_serve_rep = function(cg)
    local rep, req = pair(cg.ctx, 'rep', 'req')
    local server = rep:serve(function(msg)
        if msg == 'nil' then
            return nil
        elseif msg == 'fail' then
            error('handler failed')
        end
        return 're: ' .. msg
    end)
    t.assert(server:is_running())
    t.assert_equals(tostring(server), 'zmq.server')
    assert(req:send('a'))
    t.assert_equals(req:recv(1), 're: a')
    -- nil: an empty frame.
    assert(req:send('nil'))
    t.assert_equals(req:recv(1), '')
    -- An error: the reply of on_error, by default an empty frame without
    -- decode; the server goes on.
    assert(req:send('fail'))
    t.assert_equals(req:recv(1), '')
    assert(req:send('b'))
    t.assert_equals(req:recv(1), 're: b')
    server:stop()
    t.assert_not(server:is_running())
    -- Stopped: the socket is the caller's again.
    assert(req:send('c'))
    t.assert_equals(rep:recv(1), 'c')
    assert(rep:send('by hand'))
    t.assert_equals(req:recv(1), 'by hand')
end

g.test_serve_rep_decode = function(cg)
    local rep, req = pair(cg.ctx, 'rep', 'req', { codec = 'json' }, { codec = 'json' })
    local errors = {}
    local server = rep:serve(function(v)
        if v.fail then
            box.error({ type = 'MyError', reason = 'no' })
        end
        return { sum = v.a + v.b }
    end, { decode = true })
    assert(req:send_value({ a = 1, b = 2 }))
    t.assert_equals(req:recv_value(1), { sum = 3 })
    -- The default error reply with decode.
    assert(req:send_value({ fail = true }))
    t.assert_equals(req:recv_value(1), { error = 'no' })
    -- A frame the codec cannot decode is an error too.
    assert(req:send('not json'))
    local reply = req:recv_value(1)
    t.assert_str_contains(reply.error, 'json decode')
    server:stop()

    -- on_error: its result is the reply.
    server = rep:serve(function() error('x') end, {
        decode = true,
        on_error = function(err, msg)
            errors[#errors + 1] = { tostring(err), msg }
            return { failed = msg }
        end,
    })
    assert(req:send_value('q'))
    t.assert_equals(req:recv_value(1), { failed = 'q' })
    t.assert_equals(#errors, 1)
    t.assert_str_contains(errors[1][1], 'x')
    -- An on_error that fails: the empty reply (the codec's nil).
    server:stop()
    server = rep:serve(function() error('x') end, {
        decode = true,
        on_error = function() error('worse') end,
    })
    assert(req:send_value('q'))
    t.assert(req:recv_value(1) == box.NULL)
    server:stop()
end

g.test_serve_router = function(cg)
    local router = assert(cg.ctx:socket('router', { bind = helper.inproc('router') }))
    local ep = router.opts.last_endpoint
    local envelopes = {}
    local server = router:serve(function(body, envelope)
        envelopes[#envelopes + 1] = envelope
        if body == 'quiet' then
            return nil -- no reply
        end
        fiber.sleep(0.01) -- handlers overlap with workers
        return 're: ' .. body
    end, { workers = 4 })
    -- A REQ: routing id and the empty delimiter.
    local req = assert(cg.ctx:socket('req', { connect = ep, routing_id = 'R' }))
    assert(req:send('a'))
    t.assert_equals(req:recv(1), 're: a')
    t.assert_equals(envelopes[1], { 'R', '' })
    -- A DEALER without a delimiter: the routing id alone.
    local dealer = assert(cg.ctx:socket('dealer', { connect = ep, routing_id = 'D' }))
    assert(dealer:send('b'))
    t.assert_equals(dealer:recv(1), 're: b')
    t.assert_equals(envelopes[2], { 'D' })
    -- No reply for nil.
    assert(dealer:send('quiet'))
    local none, err = dealer:recv(0.05)
    t.assert_equals(none, nil)
    helper.assert_zmq_error(err, 'zmq_recv', errno.ETIMEDOUT)
    -- Several in flight at once over 4 workers, each answered.
    for i = 1, 8 do
        assert(dealer:send('m' .. i))
    end
    local got = {}
    for _ = 1, 8 do
        got[assert(dealer:recv(2))] = true
    end
    for i = 1, 8 do
        t.assert(got['re: m' .. i], i)
    end
    -- More than one body frame without multipart: an error, and no reply.
    assert(dealer:send_multipart({ 'x', 'y' }))
    none = dealer:recv(0.05)
    t.assert_equals(none, nil)
    server:stop()
    t.assert_not(server:is_running())
end

g.test_serve_router_multipart = function(cg)
    local router, dealer = pair(cg.ctx, 'router', 'dealer', nil, { routing_id = 'D' })
    local server = router:serve(function(body, envelope)
        t.assert_equals(envelope, { 'D', '' })
        return { 'n', tostring(#body), body[#body] }
    end, { multipart = true })
    assert(dealer:send_multipart({ '', 'a', 'b', 'c' }))
    t.assert_equals(dealer:recv_multipart(1), { '', 'n', '3', 'c' })
    server:stop()

    -- decode + multipart, and a handler error with the default on_error.
    server = router:serve(function(body)
        if body[1] == 'fail' then
            error('boom')
        end
        return { body[1] * 2, 'ok' }
    end, { multipart = true, decode = true })
    assert(dealer:send_values({ 21 }))
    t.assert_equals(dealer:recv_values(1), { 42, 'ok' })
    assert(dealer:send_values({ 'fail' }))
    local reply = dealer:recv_values(1)
    t.assert_str_contains(reply[1].error, 'boom')
    server:stop()
end

g.test_serve_one_way = function(cg)
    for _, types in ipairs({ { 'push', 'pull' }, { 'pub', 'sub' }, { 'router', 'dealer' } }) do
        local ep = helper.inproc(types[2])
        local sender = assert(cg.ctx:socket(types[1], { bind = ep }))
        local opts = { connect = ep, routing_id = 'peer' }
        if types[2] == 'sub' then
            opts.subscribe = ''
        end
        local receiver = assert(cg.ctx:socket(types[2], opts))
        local got = {}
        local server = receiver:serve(function(msg)
            got[#got + 1] = msg
            return 'ignored'
        end, { decode = true })
        fiber.sleep(0.02) -- the subscription, the connection
        for i = 1, 3 do
            if types[1] == 'router' then
                assert(sender:send_multipart({ 'peer', msgpack.encode(i) }))
            else
                assert(sender:send_value(i))
            end
        end
        wait_for(function() return #got == 3 end)
        t.assert_equals(got, { 1, 2, 3 }, types[2])
        -- Nothing was sent back.
        if types[1] ~= 'pub' and types[1] ~= 'push' then
            t.assert_equals(sender:recv(0.02), nil)
        end
        server:stop()
        receiver:close()
        sender:close()
    end
end

g.test_serve_stop = function(cg)
    local pull, push = pair(cg.ctx, 'pull', 'push')
    local got = {}
    local server
    server = pull:serve(function(msg)
        got[#got + 1] = msg
        if msg == 'stop' then
            server:stop() -- from a handler
        end
    end, { workers = 3 })
    assert(push:send('one'))
    assert(push:send('stop'))
    wait_for(function() return not server:is_running() end)
    fiber.sleep(0.01) -- the cancelled workers end
    assert(push:send('after'))
    t.assert_equals(pull:recv(1), 'after')
    t.assert_equals(got, { 'one', 'stop' })
    t.assert(server:stop()) -- again: nothing to do

    -- A handler in flight finishes and its reply goes, after stop().
    local router, dealer = pair(cg.ctx, 'router', 'dealer')
    local started = fiber.cond()
    server = router:serve(function(body)
        started:signal()
        fiber.sleep(0.05)
        return 'late ' .. body
    end, { workers = 2 })
    assert(dealer:send('x'))
    started:wait(1)
    server:stop()
    t.assert_not(server:is_running())
    t.assert_equals(dealer:recv(1), 'late x')

    -- Closing the socket ends the server.
    server = pull:serve(function() end, { workers = 2 })
    t.assert(server:is_running())
    pull:close()
    t.assert_not(server:is_running())
end

g.test_serve_usage = function(cg)
    local rep = assert(cg.ctx:socket('rep'))
    t.assert_error_msg_contains('workers must be 1 for a rep socket',
        rep.serve, rep, function() end, { workers = 2 })
    t.assert_error_msg_contains('handler must be a function', rep.serve, rep, nil)
    t.assert_error_msg_contains('workers must be an integer >= 1',
        rep.serve, rep, function() end, { workers = 0 })
    t.assert_error_msg_contains('decode must be a boolean',
        rep.serve, rep, function() end, { decode = 'yes' })
    t.assert_error_msg_contains('on_error must be a function',
        rep.serve, rep, function() end, { on_error = 1 })
    local pub = assert(cg.ctx:socket('pub'))
    t.assert_error_msg_contains('a rep, router, pull, sub or dealer socket, not pub',
        pub.serve, pub, function() end)
    t.assert_error_msg_contains('Usage: socket:serve(', rep.serve, {}, function() end)
    -- Callable tables are handlers.
    local s = rep:serve(setmetatable({}, { __call = function() end }))
    t.assert_error_msg_contains('Usage: server:stop()', s.stop, {})
    t.assert_error_msg_contains('Usage: server:is_running()', s.is_running, {})
    s:stop()
end

-- }}}

-- {{{ Regressions of the review of 8970a74

-- Review 2: a codec that cannot encode nil, nor the default error reply,
-- does not leave REP owing a reply: the last resort is an empty frame.
g.test_serve_rep_codec_without_nil = function(cg)
    local strings_only = {
        encode = function(v)
            if type(v) ~= 'string' then
                error('strings only')
            end
            return v
        end,
        decode = function(s) return s end,
    }
    local rep, req = pair(cg.ctx, 'rep', 'req', { codec = strings_only })
    local server = rep:serve(function(msg)
        if msg == 'nil' then
            return nil
        end
        return 're: ' .. msg
    end, { decode = true })
    assert(req:send('nil'))
    t.assert_equals(req:recv(1), '')
    assert(req:send('b'))
    t.assert_equals(req:recv(1), 're: b')
    server:stop()
end

-- Found with review 2: a REP that owes a reply it does not know (taken by
-- hand) fails with EFSM in the server, which stops, instead of retrying
-- with fiber.yield() and starving the event loop.
g.test_serve_rep_efsm_stops = function(cg)
    local rep, req = pair(cg.ctx, 'rep', 'req')
    assert(req:send('taken by hand'))
    t.assert_equals(rep:recv(1), 'taken by hand')
    local server = rep:serve(function(msg) return msg end)
    wait_for(function() return not server:is_running() end, 2)
    -- The socket is the caller's again, and still owes its reply.
    assert(rep:send('by hand'))
    t.assert_equals(req:recv(1), 'by hand')
end

-- Review 5: on ROUTER with decode, box.NULL is a value to reply with; only
-- nil sends nothing.
g.test_serve_router_null_reply = function(cg)
    local router, dealer = pair(cg.ctx, 'router', 'dealer')
    local server = router:serve(function(v)
        if v == 'fail' then
            error('x')
        end
        return v -- an MP_NIL comes in as box.NULL
    end, { decode = true, on_error = function() return box.NULL end })
    assert(dealer:send_value(box.NULL))
    local v, err = dealer:recv_value(1)
    t.assert_equals(err, nil)
    t.assert(v == box.NULL and type(v) == 'cdata', 'a box.NULL reply')
    assert(dealer:send_value('fail'))
    v, err = dealer:recv_value(1)
    t.assert_equals(err, nil)
    t.assert(v == box.NULL and type(v) == 'cdata', 'the box.NULL of on_error')
    server:stop()
end

-- Review 7: workers must be finite.
g.test_serve_infinite_workers = function(cg)
    local pull = assert(cg.ctx:socket('pull'))
    t.assert_error_msg_contains('workers must be an integer >= 1',
        pull.serve, pull, function() end, { workers = math.huge })
    t.assert_error_msg_contains('workers must be an integer >= 1',
        pull.serve, pull, function() end, { workers = 0 / 0 })
end

-- Review: the msgpack codec does not depend on msgpack.cfg of the
-- application: a box.error stays one.
g.test_codec_msgpack_cfg = function(cg)
    local a, b = pair(cg.ctx, 'pair', 'pair')
    local old = msgpack.cfg.encode_error_as_ext
    msgpack.cfg({ encode_error_as_ext = false })
    local ok, err = pcall(function()
        assert(a:send_value(box.error.new({ type = 'MyError', reason = 'kept' })))
        local v = b:recv_value(1)
        t.assert(box.error.is(v), 'a box.error')
        t.assert_equals(v.type, 'MyError')
        t.assert_equals(v.message, 'kept')
    end)
    msgpack.cfg({ encode_error_as_ext = old })
    if not ok then
        error(err, 0)
    end
end

-- }}}

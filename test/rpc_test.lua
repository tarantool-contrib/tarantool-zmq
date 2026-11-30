local t = require('luatest')
local errno = require('errno')
local fiber = require('fiber')
local msgpack = require('msgpack')
local ffi = require('ffi')

-- The metatable that makes msgpack encode a table as an MP_MAP.
local AS_MAP = { __serialize = 'map' } ---@type table

local helper = require('test.helper')
local zmq = helper.zmq
local rpc = zmq.rpc

local g = t.group('rpc')

g.before_each(function(cg)
    cg.ctx = zmq.context()
    cg.calls = {}
    cg.recorded = 0
    cg.methods = {
        add = function(a, b) return a + b end,
        echo = function(...) return ... end,
        sleep = function(s, v)
            fiber.sleep(s)
            return v
        end,
        record = function(...)
            cg.recorded = cg.recorded + 1
            return ...
        end,
        count = function(name)
            cg.calls[name] = (cg.calls[name] or 0) + 1
            return cg.calls[name]
        end,
        fail_box = function()
            box.error({ type = 'MyError', reason = 'it failed', code = 42, detail = 'x' })
        end,
        fail_client = function()
            box.error(box.error.ILLEGAL_PARAMS, 'bad params')
        end,
        fail_lua = function() error('plain error', 0) end,
        fail_table = function() error({ 'a table' }) end,
        bad_result = function() return function() end end,
    }
end)

g.after_each(function(cg)
    cg.ctx:term(0)
end)

---The error `fn(...)` raises.
---@param fn function
---@param ... any
---@return any
local function error_of(fn, ...)
    local ok, err = pcall(fn, ...)
    t.assert_not(ok, 'it raised')
    return err
end

---A server on a new inproc endpoint and a client of it.
---@param cg table
---@param sopts? table
---@param copts? table
---@return zmq.rpc.Server, zmq.rpc.Client, string
local function setup(cg, sopts, copts)
    local ep = helper.inproc('rpc')
    sopts = sopts or {}
    sopts.bind = sopts.bind or ep
    sopts.methods = sopts.methods or cg.methods
    sopts.context = cg.ctx
    local server = assert(rpc.server(sopts))
    copts = copts or {}
    copts.connect = copts.connect or server.endpoint
    copts.context = cg.ctx
    local client = assert(rpc.client(copts))
    return server, client, ep
end

g.test_call = function(cg)
    local server, client = setup(cg)
    t.assert(server:is_running())
    t.assert_equals(tostring(server), 'zmq.rpc.server')
    t.assert_equals(tostring(client), 'zmq.rpc.client')
    t.assert_equals(client:call('add', { 1, 2 }), 3)
    -- Every result, nils among them, comes back as nil.
    t.assert_equals({ client:call('echo', { 1, 'two', { 3 } }) }, { 1, 'two', { 3 } })
    t.assert_equals(select('#', client:call('echo', { box.NULL, 2, box.NULL })), 3)
    local a, b, c = client:call('echo', { box.NULL, 2, box.NULL })
    t.assert_equals(rawequal(a, nil), true)
    t.assert_equals(b, 2)
    t.assert_equals(rawequal(c, nil), true)
    t.assert_equals(select('#', client:call('echo')), 0)
    t.assert_equals(select('#', client:call('echo', {})), 0)
    -- A method added to the table later is served.
    cg.methods.later = function() return 'later' end
    t.assert_equals(client:call('later'), 'later')
    client:close()
    t.assert(client:is_closed())
    server:stop()
    t.assert_not(server:is_running())
end

g.test_tcp = function(cg)
    local server = assert(rpc.server({
        bind = 'tcp://127.0.0.1:*', methods = cg.methods, context = cg.ctx,
    }))
    t.assert_str_matches(server.endpoint, '^tcp://127%.0%.0%.1:%d+$')
    local client = assert(rpc.client({
        connect = server.endpoint, context = cg.ctx, timeout = 5,
    }))
    t.assert_equals(client:call('add', { 20, 22 }), 42)
    -- A server may connect, to a bound peer: then it has no endpoint.
    local peer = assert(cg.ctx:socket('dealer', { bind = 'tcp://127.0.0.1:*' }))
    local s2 = assert(rpc.server({
        connect = peer.opts.last_endpoint, methods = cg.methods, context = cg.ctx,
    }))
    t.assert_equals(s2.endpoint, nil)
    s2:stop()
    client:close()
    server:stop()
end

g.test_concurrency = function(cg)
    local _, client = setup(cg, { workers = 16 }, { timeout = 10 })
    local n, per = 100, 20
    local results = {}
    local done = fiber.channel(n)
    for f = 1, n do
        fiber.create(function()
            local mine = {}
            for i = 1, per do
                -- Methods that yield, so that replies come out of order.
                local v = f * 1000 + i
                mine[i] = client:call('sleep', { math.random() * 0.002, v }) == v
            end
            results[f] = mine
            done:put(true)
        end)
    end
    for _ = 1, n do
        t.assert(done:get(15), 'a fiber did not finish')
    end
    for f = 1, n do
        for i = 1, per do
            t.assert(results[f][i], ('fiber %d call %d got another reply'):format(f, i))
        end
    end
    ---@diagnostic disable-next-line: access-invisible
    t.assert_equals(next(client.state.waiters), nil, 'no call left waiting')
end

g.test_timeout = function(cg)
    local _, client = setup(cg, nil, { timeout = 0.05 })
    t.assert_error_covers({
        type = 'ZMQError', code = errno.ETIMEDOUT, op = 'zmq_recv',
        method = 'sleep', attempts = 1,
    }, client.call, client, 'sleep', { 0.2, 'late' })
    -- The late reply of the call is dropped: the next call gets its own.
    t.assert_equals(client:call('sleep', { 0.2, 'own' }, { timeout = 2 }), 'own')
    t.assert_equals(client:call('echo', { 'next' }), 'next')
    -- A timeout of the call.
    local err = error_of(client.call, client, 'sleep', { 0.2 }, { timeout = 0.01 })
    t.assert_equals(err.code, errno.ETIMEDOUT)
    t.assert_str_contains(err.message, 'zmq_recv: ')
    -- No server at all.
    local lonely = assert(rpc.client({
        connect = helper.inproc('nobody'), context = cg.ctx, timeout = 0.01,
    }))
    t.assert_error_covers({ type = 'ZMQError', code = errno.ETIMEDOUT },
        lonely.call, lonely, 'add', { 1, 2 })
    lonely:close()
end

g.test_remote_errors = function(cg)
    local _, client = setup(cg)
    -- A box.error keeps its type, message and fields.
    local err = error_of(client.call, client, 'fail_box')
    t.assert(box.error.is(err))
    t.assert_equals(err.type, 'MyError')
    t.assert_equals(err.message, 'it failed')
    t.assert_equals(err.code, 42)
    t.assert_equals(err.detail, 'x')
    err = error_of(client.call, client, 'fail_client')
    -- The type of a built-in error is that of this Tarantool's.
    t.assert_equals(err.type, box.error.new(box.error.ILLEGAL_PARAMS, 'x').type)
    t.assert_equals(err.code, box.error.ILLEGAL_PARAMS)
    t.assert_equals(err.message, 'bad params')
    -- Other errors: ClientError ER_PROC_LUA, as net.box gives them.
    err = error_of(client.call, client, 'fail_lua')
    t.assert(box.error.is(err))
    t.assert_equals(err.type, box.error.new(box.error.PROC_LUA, 'x').type)
    t.assert_equals(err.code, box.error.PROC_LUA)
    t.assert_equals(err.message, 'plain error')
    err = error_of(client.call, client, 'fail_table')
    t.assert_equals(err.code, box.error.PROC_LUA)
    -- Unknown method.
    t.assert_error_covers({
        code = box.error.NO_SUCH_PROC,
        message = "Procedure 'nope' is not defined",
    }, client.call, client, 'nope')
    -- A result msgpack cannot encode.
    t.assert_error_covers({ code = box.error.PROC_LUA },
        client.call, client, 'bad_result')
    -- And the client goes on.
    t.assert_equals(client:call('add', { 1, 1 }), 2)
end

-- A server that drops the first request of each id and answers the
-- second, by the wire format of zmq/rpc.lua.
---@param cg table
---@return string endpoint
---@return table seen requests by id
local function dropping_server(cg)
    local ep = helper.inproc('dropping')
    local router = assert(cg.ctx:socket('router', { bind = ep }))
    local seen = {}
    router:serve(function(frame)
        local req = msgpack.decode(frame)
        local id, method, args = req[1], req[2], req[3]
        seen[id] = (seen[id] or 0) + 1
        if seen[id] == 1 then
            return nil -- dropped: no reply
        end
        return msgpack.encode({ id, true, { method, args[1], seen[id] } })
    end)
    return ep, seen
end

g.test_retries = function(cg)
    local ep, seen = dropping_server(cg)
    local client = assert(rpc.client({
        connect = ep, context = cg.ctx, timeout = 0.05, retries = 1,
    }))
    local method, arg, attempt = client:call('m', { 'x' })
    t.assert_equals({ method, arg, attempt }, { 'm', 'x', 2 })
    t.assert_equals(seen[1], 2)
    -- Without retries the first attempt is all: a timeout.
    t.assert_error_covers({ code = errno.ETIMEDOUT, attempts = 1 },
        client.call, client, 'm', { 'y' }, { retries = 0 })
    -- With more than needed, the second attempt answers.
    t.assert_equals(select(3, client:call('m', { 'z' }, { retries = 3 })), 2)
    client:close()
end

g.test_server_stop = function(cg)
    -- TCP: a DEALER reconnects to a new server, over inproc it does not.
    local server, client = setup(cg, { bind = 'tcp://127.0.0.1:*' }, { timeout = 0.1 })
    t.assert_equals(client:call('add', { 1, 2 }), 3)
    -- A call in flight when the server stops gets its reply.
    local f = fiber.new(function() return client:call('sleep', { 0.05, 'in flight' }, { timeout = 2 }) end)
    f:set_joinable(true)
    fiber.sleep(0.01)
    server:stop()
    t.assert_not(server:is_running())
    local ok, res = f:join(5)
    t.assert(ok, res)
    t.assert_equals(res, 'in flight')
    -- Afterwards the calls time out, and the socket is closed.
    t.assert_error_covers({ code = errno.ETIMEDOUT }, client.call, client, 'add', { 1, 2 })
    fiber.sleep(0.01)
    t.assert(server.socket:is_closed())
    -- A new server on the endpoint serves the client again.
    local s2, err ---@type zmq.rpc.Server?, any
    for _ = 1, 100 do -- the listener of the old one closes in an I/O thread
        s2, err = rpc.server({ bind = server.endpoint, methods = cg.methods, context = cg.ctx })
        if s2 ~= nil then
            break
        end
        fiber.sleep(0.01)
    end
    t.assert(s2, err)
    ---@cast s2 -nil
    t.assert_equals(client:call('add', { 2, 2 }, { timeout = 2 }), 4)
    s2:stop()
    t.assert(server:stop())
end

g.test_client_close = function(cg)
    local _, client = setup(cg, nil, { timeout = 5 })
    local f = fiber.new(function() return client:call('sleep', { 1 }) end)
    f:set_joinable(true)
    fiber.sleep(0.01)
    client:close()
    local ok, err = f:join(2)
    t.assert_not(ok)
    t.assert_str_contains(tostring(err), 'zmq: rpc client is closed')
    t.assert_error_msg_contains('zmq: rpc client is closed', client.call, client, 'add', { 1, 2 })
    t.assert(client:close())
    t.assert(client.socket:is_closed())
    -- Terminating the context closes a client too.
    local ctx = zmq.context()
    local c2 = assert(rpc.client({ connect = helper.inproc('x'), context = ctx }))
    ctx:term(0)
    fiber.sleep(0.01)
    t.assert(c2:is_closed())
    t.assert_error_msg_contains('zmq: rpc client is closed', c2.call, c2, 'add')
end

g.test_cancel_call = function(cg)
    local _, client = setup(cg, nil, { timeout = 5 })
    local f = fiber.new(function() return client:call('sleep', { 0.05, 1 }) end)
    f:set_joinable(true)
    fiber.sleep(0.01)
    f:cancel()
    local ok, err = f:join(2)
    t.assert_not(ok)
    t.assert_equals(err.type, 'FiberIsCancelled')
    ---@diagnostic disable-next-line: access-invisible
    t.assert_equals(next(client.state.waiters), nil, 'no call left waiting')
    -- The late reply is dropped.
    t.assert_equals(client:call('echo', { 'mine' }), 'mine')
end

g.test_garbage = function(cg)
    local server, client = setup(cg, nil, { timeout = 0.05 })
    -- Frames that are no request are dropped; the server goes on.
    local dealer = assert(cg.ctx:socket('dealer', { connect = server.endpoint }))
    assert(dealer:send('\xc1'))
    assert(dealer:send(msgpack.encode({ 'no id' })))
    assert(dealer:send(msgpack.encode({ 7, 1, {} })))
    local reply = msgpack.decode(dealer:recv(1))
    t.assert_equals(reply[1], 7)
    t.assert_equals(reply[2], false)
    t.assert_equals(reply[3].code, box.error.ILLEGAL_PARAMS)
    t.assert_equals(dealer:recv(0.02), nil)
    t.assert_equals(client:call('add', { 1, 2 }), 3)
end

g.test_usage = function(cg)
    t.assert_error_msg_contains('Usage: zmq.rpc.server(', rpc.server)
    t.assert_error_msg_contains('bind or connect is required', rpc.server, { methods = {} })
    t.assert_error_msg_contains('methods must be a table', rpc.server, { bind = 'inproc://u' })
    t.assert_error_msg_contains('workers must be an integer', rpc.server,
        { bind = 'inproc://u', methods = {}, workers = 0 })
    t.assert_error_msg_contains('context must be a zmq context', rpc.server,
        { bind = 'inproc://u', methods = {}, context = 1 })
    local none, err = rpc.server({ bind = 'bad', methods = {}, context = cg.ctx })
    t.assert_equals(none, nil)
    helper.assert_zmq_error(err, 'zmq_bind', errno.EINVAL)

    t.assert_error_msg_contains('Usage: zmq.rpc.client(', rpc.client, 1)
    t.assert_error_msg_contains('connect is required', rpc.client, {})
    t.assert_error_msg_contains('timeout must be a number >= 0', rpc.client,
        { connect = 'inproc://u', timeout = -1 })
    t.assert_error_msg_contains('retries must be an integer >= 0', rpc.client,
        { connect = 'inproc://u', retries = 0.5 })
    t.assert_error_msg_contains('connect[1] must be a string', rpc.client, { connect = { 1 } })

    local _, client = setup(cg)
    t.assert_error_msg_contains('method must be a string', client.call, client, 1)
    t.assert_error_msg_contains('args must be an array', client.call, client, 'add', 1)
    t.assert_error_msg_contains('options must be a table', client.call, client, 'add', {}, 1)
    t.assert_error_msg_contains('retries must be an integer', client.call, client, 'add', {},
        { retries = -1 })
    t.assert_error_msg_contains('Usage: client:call(', client.call, {}, 'add')
    t.assert_error_msg_contains('Usage: client:close()', client.close, {})
    -- Socket options pass through.
    local c2 = assert(rpc.client({
        connect = 'inproc://u', context = cg.ctx, options = { sndhwm = 5 },
    }))
    t.assert_equals(c2.socket.opts.sndhwm, 5)
    t.assert_equals(c2.socket.opts.linger, 0)
    c2:close()
end

-- {{{ Regressions of the review of 8970a74

---Run `fn` in a joinable fiber.
---@param fn function
---@return any
local function spawn(fn)
    local f = fiber.new(fn)
    f:set_joinable(true)
    return f
end

---A ROUTER the test answers by hand, and a client of it whose sends block
---once a couple of requests are queued (sndhwm 1, rcvhwm 1).
---@param cg table
---@param copts table
---@return zmq.Socket router
---@return zmq.rpc.Client client
local function hwm_pair(cg, copts)
    local ep = helper.inproc('hwm')
    local router = assert(cg.ctx:socket('router', { bind = ep, rcvhwm = 1 }))
    copts.connect = ep
    copts.context = cg.ctx
    copts.options = { sndhwm = 1, routing_id = 'client' }
    return router, assert(rpc.client(copts))
end

---Fill the queue of the client with calls nobody answers.
---@param client zmq.rpc.Client
local function fill(client)
    for _ = 1, 10 do
        fiber.create(function()
            pcall(client.call, client, 'fill', {}, { timeout = 30 })
        end)
    end
    fiber.sleep(0.02)
end

-- Review 1: the reply to the first attempt comes while the send of the
-- retry is blocked on the high-water mark.
g.test_reply_during_blocked_retry = function(cg)
    local router, client = hwm_pair(cg, { timeout = 0.2, retries = 1 })
    -- The router reads nothing: the queue of the client stays full.
    local f = spawn(function() return client:call('m') end)
    -- The call goes first, before the fillers: its id is 1.
    ---@diagnostic disable-next-line: access-invisible
    while client.seq < 1 do
        fiber.sleep(0.001)
    end
    fill(client)
    -- The first attempt times out at 0.2 s; its retry blocks until 0.4 s.
    fiber.sleep(0.3)
    assert(router:send_multipart({ 'client', msgpack.encode({ 1, true, { 'good' } }) }))
    local ok, res = f:join(2)
    t.assert(ok, res)
    t.assert_equals(res, 'good')
end

-- Found with review 1: a send that fails on the full queue may take the
-- wake-up of the reader for a reply that came in (libzmq processes its
-- commands then, the ZMQ_FD edge is gone, and the core wakes the other
-- fibers on a successful try only). A blocked call wakes the reader.
g.test_reply_edge_taken_by_failed_send = function(cg)
    local router, client = hwm_pair(cg, { timeout = 0.5 })
    local f = spawn(function() return client:call('m') end)
    local start = fiber.clock() + 2
    ---@diagnostic disable-next-line: access-invisible
    while client.seq < 1 and f:status() ~= 'dead' and fiber.clock() < start do
        fiber.sleep(0.001)
    end
    ---@diagnostic disable-next-line: access-invisible
    t.assert(client.seq >= 1, 'the call got an id')
    fill(client)
    fiber.sleep(0.05)
    assert(router:send_multipart({ 'client', msgpack.encode({ 1, true, { 'good' } }) }))
    -- Before the event loop sees the edge: a send that fails takes it.
    t.assert_equals(client.socket:send('x', 0), nil)
    local ok, res = f:join(2)
    t.assert(ok, res)
    t.assert_equals(res, 'good')
end

-- Review 3: cancelling a call blocked in its send is a cancellation, not
-- the client closing.
g.test_cancel_blocked_send = function(cg)
    local _, client = hwm_pair(cg, { timeout = 5 })
    fill(client)
    local f = spawn(function() return client:call('blocked') end)
    fiber.sleep(0.02)
    f:cancel()
    local ok, err = f:join(2)
    t.assert_not(ok)
    t.assert(box.error.is(err), tostring(err))
    t.assert_equals(err.type, 'FiberIsCancelled')
    t.assert_not(client:is_closed())
end

-- Review 4: replies that are not one frame of [id, boolean, results or
-- error] with nothing after it are dropped, and leave the waiter alone.
g.test_bad_replies = function(cg)
    local ep = helper.inproc('bad-replies')
    local router = assert(cg.ctx:socket('router', { bind = ep }))
    local client = assert(rpc.client({ connect = ep, context = cg.ctx, timeout = 2 }))
    local f = spawn(function() return client:call('m') end)
    local req = router:recv_multipart(1)
    t.assert(req)
    ---@cast req string[]
    local rid, id = req[1], msgpack.decode(req[2])[1]
    t.assert_equals(id, 1) -- the frames by hand below are for id 1
    for _, bad in ipairs({
        { rid, msgpack.encode({ id, true, { 'trailing' } }) .. 'junk' },
        { rid, msgpack.encode({ id, true, { 'part 1' } }), msgpack.encode({ id, true, { 'part 2' } }) },
        { rid, msgpack.encode({ id, true, 42 }) },
        { rid, msgpack.encode({ id, 'yes', { 'not a boolean' } }) },
        { rid, msgpack.encode({ id }) },
        { rid, msgpack.encode({ id, true, { 'long' }, 'extra' }) },
        -- Wire types: results that are a map, an error that is none, an
        -- envelope that is a map, an id that is no id of this client.
        { rid, msgpack.encode({ id, true, { key = 'x' } }) },
        { rid, msgpack.encode({ id, false, 17 }) },
        { rid, msgpack.encode({ id, false, 'a string' }) },
        { rid, msgpack.encode(setmetatable({ id, true, { 'map' } }, AS_MAP)) },
        { rid, msgpack.encode({ ffi.cast('uint64_t', -1), true, { 'big id' } }) },
        -- Ids that decode as 1 but are no MP_UINT: an MP_FLOAT, an MP_INT.
        { rid, '\x93\xca\x3f\x80\x00\x00\xc3' .. msgpack.encode({ 'float id' }) },
        { rid, '\x93\xd0\x01\xc3' .. msgpack.encode({ 'int id' }) },
    }) do
        assert(router:send_multipart(bad))
    end
    assert(router:send_multipart({ rid, msgpack.encode({ id, true, { 'good' } }) }))
    local ok, res = f:join(3)
    t.assert(ok, res)
    t.assert_equals(res, 'good')
end

-- Review 4: requests that are not one frame of [id, method, args] with
-- nothing after it do not run.
g.test_bad_requests = function(cg)
    local server = setup(cg)
    local dealer = assert(cg.ctx:socket('dealer', { connect = server.endpoint }))
    assert(dealer:send(msgpack.encode({ 1, 'count', { 'trailing' } }) .. 'junk'))
    assert(dealer:send_multipart({ msgpack.encode({ 2, 'count', { 'multipart' } }), 'x' }))
    assert(dealer:send(msgpack.encode({ 'id', 'count', { 'id' } })))
    assert(dealer:send(msgpack.encode({ 0, 'count', { 'zero' } })))
    t.assert_equals(dealer:recv(0.05), nil)
    -- An id, but not [id, method, args]: an error reply to that id, and the
    -- method does not run.
    assert(dealer:send(msgpack.encode({ 3, 'count', { 'long' }, 'extra' })))
    assert(dealer:send(msgpack.encode({ 4, 'count' })))
    assert(dealer:send(msgpack.encode({ 5, 'count', 'not an array' })))
    for id = 3, 5 do
        local reply = msgpack.decode(dealer:recv(1))
        t.assert_equals(reply[1], id)
        t.assert_equals(reply[2], false)
        t.assert_equals(reply[3].code, box.error.ILLEGAL_PARAMS)
    end
    t.assert_equals(cg.calls, {})
    -- Wire types: args that are a map (an error reply), an envelope that is
    -- a map, a negative id (dropped). None runs the method.
    assert(dealer:send(msgpack.encode({ 6, 'record', { foo = 'bar' } })))
    local reply = msgpack.decode(dealer:recv(1))
    t.assert_equals(reply[1], 6)
    t.assert_equals(reply[2], false)
    t.assert_equals(reply[3].code, box.error.ILLEGAL_PARAMS)
    assert(dealer:send(msgpack.encode(setmetatable({ 7, 'record', {} }, AS_MAP))))
    assert(dealer:send(msgpack.encode({ ffi.cast('int64_t', -7), 'record', {} })))
    t.assert_equals(dealer:recv(0.05), nil)
    t.assert_equals(cg.recorded, 0, 'no bad request ran')
end

-- Re-check 2: any MP_UINT id >= 1, up to UINT64_MAX, is served and echoed.
g.test_big_request_ids = function(cg)
    local server = setup(cg)
    local dealer = assert(cg.ctx:socket('dealer', { connect = server.endpoint }))
    local max = ffi.cast('uint64_t', -1)
    for _, id in ipairs({ max, 2 ^ 53, 2 ^ 50 + 1 }) do
        assert(dealer:send(msgpack.encode({ id, 'record', { 'big' } })))
        local frame = dealer:recv(1)
        t.assert(frame, 'a reply')
        local reply = msgpack.decode(frame)
        t.assert(reply[1] == ffi.cast('uint64_t', id), tostring(reply[1]))
        t.assert_equals(reply[2], true)
        t.assert_equals(reply[3], { 'big' })
    end
    t.assert_equals(cg.recorded, 3)
end

-- Re-check 3: a reply the reader accepted wins over a failure of the
-- resend that comes after it (here: the context terminates while the
-- resend waits for room in the queue).
---One run of the case: the reader takes the reply while the resend waits
---for room, then the context terminates. Whether the run hit the case (the
---call had not completed, its resend was not out at the close), and the
---result of the call.
---@return boolean exercised
---@return boolean ok
---@return any res
local function reply_then_close()
    local ctx = zmq.context()
    local ep = helper.inproc('reply-wins')
    local router = assert(ctx:socket('router', { bind = ep, rcvhwm = 1 }))
    local client = assert(rpc.client({
        connect = ep, context = ctx, timeout = 0.2, retries = 1,
        options = { sndhwm = 1, routing_id = 'client' },
    }))
    local f = spawn(function() return client:call('m') end)
    local start = fiber.clock() + 2
    ---@diagnostic disable-next-line: access-invisible
    while client.seq < 1 and f:status() ~= 'dead' and fiber.clock() < start do
        fiber.sleep(0.001)
    end
    ---@diagnostic disable-next-line: access-invisible
    t.assert(client.seq >= 1, 'the call got an id')
    fill(client)
    fiber.sleep(0.25) -- the retry waits for room now
    assert(router:send_multipart({ 'client', msgpack.encode({ 1, true, { 'good' } }) }))
    ---@diagnostic disable-next-line: access-invisible
    local waiters = client.state.waiters
    local w = waiters[1]
    if w == nil then
        -- The window was missed (the runner was late and the call ended
        -- before the reply was sent): finish the run and say so; the caller
        -- still checks how the call ended.
        ctx:term(0)
        local ok, res = f:join(2)
        return false, ok, res
    end
    local deadline = fiber.clock() + 2
    while w.reply == nil and fiber.clock() < deadline do
        fiber.yield()
    end
    t.assert(w.reply ~= nil, 'the reader took the reply')
    -- The call has not completed, and its resend is not out: the queue is
    -- still full. Nothing yields from here to the close.
    local exercised = waiters[1] == w and f:status() ~= 'dead' and
        client.socket:send('probe', 0) == nil
    ctx:term(0)
    local ok, res = f:join(2)
    return exercised, ok, res
end

g.test_reply_wins_over_send_error = function()
    -- The resend sees the reply by itself at the end of its 10 ms slice; a
    -- run where that happens right before the close does not show the case:
    -- run it again.
    for _ = 1, 3 do
        local exercised, ok, res = reply_then_close()
        if exercised then
            t.assert(ok, res)
            t.assert_equals(res, 'good')
            return
        end
        -- A missed window may end the call by its own timeout, or by the
        -- reply: anything else is a real failure, not a miss.
        if ok then
            t.assert_equals(res, 'good')
        else
            t.assert(box.error.is(res), tostring(res))
            t.assert_equals(res.code, errno.ETIMEDOUT, tostring(res))
        end
    end
    t.fail('the call completed before the close each time: the case was not run')
end

-- Re-check 3, 1: the cancellation of the calling fiber comes first, also
-- when the socket closes in the same tick (the core then reports ENOTSOCK,
-- not ECANCELED, to the blocked send).
g.test_cancel_wins_over_close = function(cg)
    for _, cancel_first in ipairs({ true, false }) do
        local _, client = hwm_pair(cg, { timeout = 5 })
        fill(client)
        local f = spawn(function() return client:call('blocked') end)
        fiber.sleep(0.02)
        if cancel_first then
            f:cancel()
            client:close()
        else
            client:close()
            f:cancel()
        end
        local ok, err = f:join(2)
        t.assert_not(ok)
        t.assert(box.error.is(err), tostring(err))
        t.assert_equals(err.type, 'FiberIsCancelled')
    end
end

-- Re-check 3, 2: the id is an MP_UINT on the wire, whatever it decodes to.
g.test_request_id_types = function(cg)
    local server = setup(cg)
    local dealer = assert(cg.ctx:socket('dealer', { connect = server.endpoint }))
    local tail = msgpack.encode('record') .. msgpack.encode({ 'x' })
    local zeros = ('\0'):rep(7)
    for _, id in ipairs({
        '\xca\x3f\x80\x00\x00', -- MP_FLOAT 1.0
        '\xcb\x3f\xf0' .. ('\0'):rep(6), -- MP_DOUBLE 1.0
        '\xd0\x01', '\xd1\x00\x01', '\xd2\x00\x00\x00\x01', '\xd3' .. zeros .. '\x01', -- MP_INT 1
        '\xff', '\xd0\xff', -- MP_INT -1
    }) do
        assert(dealer:send('\x93' .. id .. tail))
    end
    t.assert_equals(dealer:recv(0.05), nil)
    t.assert_equals(cg.recorded, 0, 'no request with an id of another type ran')
    -- MP_UINT of every width, in an array of every header.
    for _, frame in ipairs({
        '\x93\x01' .. tail, '\x93\xcc\x01' .. tail, '\x93\xcd\x00\x01' .. tail,
        '\x93\xce\x00\x00\x00\x01' .. tail, '\x93\xcf' .. zeros .. '\x01' .. tail,
        '\xdc\x00\x03\x01' .. tail, '\xdd\x00\x00\x00\x03\x01' .. tail,
    }) do
        assert(dealer:send(frame))
        local reply = msgpack.decode(dealer:recv(1))
        t.assert(reply[1] == 1)
        t.assert_equals(reply[2], true)
        t.assert_equals(reply[3], { 'x' })
    end
    t.assert_equals(cg.recorded, 7)
end

-- Review 6: a client dropped without close() is collected, and its socket
-- closed, while messages keep coming faster than the tick of the reader.
g.test_collected_under_traffic = function(cg)
    local ep = helper.inproc('gc')
    local router = assert(cg.ctx:socket('router', { bind = ep }))
    ---@return zmq.Socket
    local function abandoned_client_socket()
        local client = assert(rpc.client({
            connect = ep, context = cg.ctx, options = { routing_id = 'gone' },
        }))
        return client.socket
    end
    local sock = abandoned_client_socket()
    local sender = fiber.create(function()
        while true do
            router:send_multipart({ 'gone', 'noise' })
            fiber.sleep(0.01)
        end
    end)
    collectgarbage()
    collectgarbage()
    local deadline = fiber.clock() + 0.5
    while not sock:is_closed() and fiber.clock() < deadline do
        fiber.sleep(0.01)
    end
    sender:cancel()
    t.assert(sock:is_closed(), 'the socket of the collected client is closed')
end

-- Review 7: workers and retries must be finite.
g.test_infinite_counts = function(cg)
    t.assert_error_msg_contains('workers must be an integer >= 1', rpc.server,
        { bind = helper.inproc('inf'), methods = {}, context = cg.ctx, workers = math.huge })
    t.assert_error_msg_contains('retries must be an integer >= 0', rpc.client,
        { connect = helper.inproc('inf'), context = cg.ctx, retries = math.huge })
    local _, client = setup(cg)
    t.assert_error_msg_contains('retries must be an integer >= 0', client.call, client,
        'add', { 1, 2 }, { retries = math.huge })
end

-- }}}

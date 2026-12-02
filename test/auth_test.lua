-- zmq.auth.zap: a ZAP handler for PLAIN, CURVE and NULL with a domain.
--
-- A handshake is watched on the server's monitor: handshake_succeeded, or
-- handshake_failed_auth with the ZAP status code as its value. Clients do
-- not reconnect (reconnect_ivl = -1), so that each attempt is one request.
local t = require('luatest')
local fiber = require('fiber')
local clock = require('clock')
local digest = require('digest')
local errno = require('errno')
local log = require('log')
local cbuilder = require('luatest.cbuilder')
local cluster = require('luatest.cluster')

local helper = require('test.helper')
local zmq = helper.zmq

local g = t.group('auth')

-- Ports of 20000-29000 from a random base.
local next_port
do
    local b = digest.urandom(2)
    next_port = 20000 + (b:byte(1) * 256 + b:byte(2)) % 8000
end

---Bind `sock` to a free TCP port of 127.0.0.1: its endpoint.
---@param sock zmq.Socket
---@return string
local function bind_tcp(sock)
    for _ = 1, 200 do
        local ep = ('tcp://127.0.0.1:%d'):format(next_port)
        next_port = next_port + 1
        if next_port > 29000 then
            next_port = 20000
        end
        if sock:bind(ep) then
            return ep
        end
    end
    error('no free port')
end

local HANDSHAKE_EVENTS = {
    'handshake_succeeded', 'handshake_failed_auth',
    'handshake_failed_no_detail', 'handshake_failed_protocol',
}

---@param opts table
---@param more table
---@return table
local function merge(opts, more)
    local r = {}
    for k, v in pairs(opts) do r[k] = v end
    for k, v in pairs(more) do r[k] = v end
    return r
end

---A PULL server of `ctx` with `opts`, bound to TCP, and the monitor of its
---handshakes.
---@param ctx zmq.Context
---@param opts table
---@return zmq.Socket, string, zmq.Monitor
local function server(ctx, opts)
    local srv = assert(ctx:socket('pull', opts))
    local ep = bind_tcp(srv)
    local mon = assert(srv:monitor(HANDSHAKE_EVENTS))
    return srv, ep, mon
end

---A PUSH client of `ctx` with `opts`, connected to `ep`, that does not
---reconnect.
---@param ctx zmq.Context
---@param ep string
---@param opts? table
---@return zmq.Socket
local function client(ctx, ep, opts)
    return assert(ctx:socket('push', merge(opts or {}, {
        connect = ep, linger = 0, reconnect_ivl = -1,
    })))
end

---The next handshake event of `mon`: "ok", or the name of the failure and
---its value (the ZAP status code for handshake_failed_auth).
---@param mon zmq.Monitor
---@param timeout? number
---@return string, integer?
local function handshake(mon, timeout)
    local ev = assert(mon:recv(timeout or 3))
    if ev.event == 'handshake_succeeded' then
        return 'ok'
    end
    return ev.event --[[@as string]], ev.value
end

---@return string public, string secret
local function keypair()
    local public, secret = zmq.curve_keypair()
    assert(public, secret)
    return public --[[@as string]], secret --[[@as string]]
end

-- The logger of zmq/auth.lua: require('log') of a module is the logger
-- of its name.
local log_new = rawget(log --[[@as table]], 'new') --[[@as fun(name: string): table]]
local auth_log = log_new('zmq.auth')

---Capture the errors and warnings zmq/auth.lua logs while `fn` runs: the
---lines.
---@param fn function
---@return string[]
local function errors_logged(fn)
    local lines = {}
    local orig = {}
    for _, level in ipairs({ 'error', 'warn' }) do
        orig[level] = auth_log[level]
        rawset(auth_log, level, function(fmt, ...)
            lines[#lines + 1] = select('#', ...) > 0 and fmt:format(...) or tostring(fmt)
            return orig[level](fmt, ...)
        end)
    end
    local ok, err = pcall(fn)
    for level, fn0 in pairs(orig) do
        rawset(auth_log, level, fn0)
    end
    if not ok then
        error(err, 0)
    end
    return lines
end

g.before_each(function(cg)
    cg.ctx = zmq.context({ linger = 0 })
    cg.zaps = {}
end)

g.after_each(function(cg)
    for _, z in ipairs(cg.zaps) do
        z:stop()
    end
    cg.ctx:term(0)
end)

---Start a handler on the test's context.
---@param cg table
---@param handler function
---@param opts? table
---@return zmq.Zap
local function start(cg, handler, opts)
    local z = zmq.auth.zap(handler, merge(opts or {}, { context = cg.ctx }))
    cg.zaps[#cg.zaps + 1] = z
    return z
end

---A function that sends a ZAP request (its frames after the delimiter) to
---the handler of `ctx` as libzmq would, and returns the reply's frames.
---@param ctx zmq.Context
---@return fun(frames: string[]): string[]
local function asker(ctx)
    local d = assert(ctx:socket('dealer', { connect = zmq.auth.ENDPOINT, linger = 0 }))
    return function(frames)
        local parts = { '' }
        for _, f in ipairs(frames) do parts[#parts + 1] = f end
        assert(d:send_multipart(parts, 1))
        local r = assert(d:recv_multipart(2))
        t.assert_equals(r[1], '')
        table.remove(r, 1)
        return r
    end
end

local USERS = { alice = 'secret-pw' }

---A PLAIN handler of USERS; the requests it got go to `seen`.
---@param seen? table
---@return function
local function plain_handler(seen)
    return function(req)
        if seen then seen[#seen + 1] = req end
        if req.mechanism ~= 'PLAIN' then
            return false, 'PLAIN only'
        end
        if USERS[req.username] ~= nil and USERS[req.username] == req.password then
            return true, req.username
        end
        return false, 'wrong password'
    end
end

g.test_plain_allowed_and_refused = function(cg)
    local seen = {}
    start(cg, plain_handler(seen))
    local srv, ep, mon = server(cg.ctx, { plain_server = true })
    local good = client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'secret-pw' })
    t.assert_equals(handshake(mon), 'ok')
    assert(good:send('hello', 1))
    local data, meta = srv:recv({ timeout = 2, meta = true })
    t.assert_equals(data, 'hello')
    t.assert_equals(meta['User-Id'], 'alice')
    t.assert_equals(seen[1].mechanism, 'PLAIN')
    t.assert_equals(seen[1].version, '1.0')
    t.assert_equals(seen[1].address, '127.0.0.1')
    t.assert_equals(seen[1].domain, '')
    -- The routing id of the server socket, which sets none (issue #21).
    t.assert_equals(seen[1].identity, '')
    t.assert_equals(seen[1].public_key, nil)

    local bad = client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'nope' })
    t.assert_equals({ handshake(mon) }, { 'handshake_failed_auth', 400 })
    bad:send('intruder', 0)
    t.assert_equals(srv:recv(0.2), nil)
    t.assert_equals(seen[2].password, 'nope')
end

g.test_curve_by_public_key = function(cg)
    t.skip_if(not zmq.has('curve'), 'libzmq without CURVE')
    local spub, ssec = keypair()
    local cpub, csec = keypair()
    local opub, osec = keypair()
    local seen = {}
    start(cg, function(req)
        seen[#seen + 1] = req
        if req.public_key == cpub then
            return true, 'client-1'
        end
        return false, 'unknown key'
    end)
    local srv, ep, mon = server(cg.ctx, { curve_server = true, curve_secretkey = ssec })
    local good = client(cg.ctx, ep, {
        curve_serverkey = spub, curve_publickey = cpub, curve_secretkey = csec,
    })
    t.assert_equals(handshake(mon), 'ok')
    assert(good:send('hello', 1))
    local data, meta = srv:recv({ timeout = 2, meta = true })
    t.assert_equals(data, 'hello')
    t.assert_equals(meta['User-Id'], 'client-1')
    t.assert_equals(seen[1].mechanism, 'CURVE')
    t.assert_equals(seen[1].public_key, cpub)
    t.assert_equals(seen[1].username, nil)

    local other = client(cg.ctx, ep, {
        curve_serverkey = spub, curve_publickey = opub, curve_secretkey = osec,
    })
    t.assert_equals({ handshake(mon) }, { 'handshake_failed_auth', 400 })
    other:send('intruder', 0)
    t.assert_equals(srv:recv(0.2), nil)
    t.assert_equals(seen[2].public_key, opub)
end

g.test_null_with_domain = function(cg)
    local seen = {}
    start(cg, function(req)
        seen[#seen + 1] = req
        return req.address == '127.0.0.1', 'anonymous'
    end)
    local srv, ep, mon = server(cg.ctx, { zap_domain = 'global' })
    local c = client(cg.ctx, ep)
    t.assert_equals(handshake(mon), 'ok')
    assert(c:send('hello', 1))
    local data, meta = srv:recv({ timeout = 2, meta = true })
    t.assert_equals(data, 'hello')
    t.assert_equals(meta['User-Id'], 'anonymous')
    t.assert_equals(seen[1].mechanism, 'NULL')
    t.assert_equals(seen[1].domain, 'global')
    t.assert_equals(seen[1].username, nil)
    t.assert_equals(seen[1].public_key, nil)

    -- NULL without a domain does not ask ZAP.
    local srv2, ep2, mon2 = server(cg.ctx, {})
    local c2 = client(cg.ctx, ep2)
    t.assert_equals(handshake(mon2), 'ok')
    assert(c2:send('hi', 1))
    t.assert_equals(srv2:recv(2), 'hi')
    t.assert_equals(#seen, 1)
end

-- With `domain`, requests of another domain are refused without the
-- handler, an empty one (a PLAIN socket without zap_domain) among them.
g.test_domain_option = function(cg)
    local seen = {}
    start(cg, function(req)
        seen[#seen + 1] = req.domain
        return true, 'u'
    end, { domain = 'internal' })
    local _, ep, mon = server(cg.ctx, { zap_domain = 'internal' })
    client(cg.ctx, ep)
    t.assert_equals(handshake(mon), 'ok')
    local _, ep2, mon2 = server(cg.ctx, { zap_domain = 'public' })
    client(cg.ctx, ep2)
    t.assert_equals({ handshake(mon2) }, { 'handshake_failed_auth', 400 })
    local _, ep3, mon3 = server(cg.ctx, { plain_server = true })
    client(cg.ctx, ep3, { plain_username = 'alice', plain_password = 'secret-pw' })
    t.assert_equals({ handshake(mon3) }, { 'handshake_failed_auth', 400 })
    t.assert_equals(seen, { 'internal' })
end

g.test_metadata = function(cg)
    start(cg, function(req)
        if req.username == 'alice' then
            return true, 'alice', { ['X-Tenant'] = 't1', Region = 'eu-1', Empty = '' }
        end
        return true, 'bob'
    end)
    local srv, ep, mon = server(cg.ctx, { plain_server = true })
    local c = client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'x' })
    t.assert_equals(handshake(mon), 'ok')
    assert(c:send('one', 1))
    assert(c:send('two', { more = true, timeout = 1 }))
    assert(c:send('three', 1))
    local data, meta = srv:recv({ timeout = 2, meta = { 'X-Tenant', 'Region', 'Empty', 'Nope' } })
    t.assert_equals(data, 'one')
    t.assert_equals(meta['User-Id'], 'alice')
    t.assert_equals(meta['X-Tenant'], 't1')
    t.assert_equals(meta['Region'], 'eu-1')
    t.assert_equals(meta['Empty'], '')
    t.assert_equals(meta['Nope'], nil)
    t.assert_equals(meta['Peer-Address'], '127.0.0.1')
    local parts, mmeta = srv:recv_multipart({ timeout = 2, meta = { 'X-Tenant' } })
    t.assert_equals(parts, { 'two', 'three' })
    t.assert_equals(mmeta['X-Tenant'], 't1')
    -- meta = true: the fixed list only.
    local c2 = client(cg.ctx, ep, { plain_username = 'bob', plain_password = 'x' })
    t.assert_equals(handshake(mon), 'ok')
    assert(c2:send('four', 1))
    local _, bmeta = srv:recv({ timeout = 2, meta = { 'X-Tenant' } })
    t.assert_equals(bmeta['User-Id'], 'bob')
    t.assert_equals(bmeta['X-Tenant'], nil)

    -- A wrong meta raises before a frame is taken.
    assert(c2:send('five', 1))
    local bad_metas = {
        { 1 },
        { 'X\0Y' },
        { '' },
        { 'a b' },
        { string.rep('n', 256) },
        { [1] = 'X-Tenant', [3] = 'Region' }, -- sparse
        { 'X-Tenant', extra = 'Region' },     -- not only an array
        { name = 'X-Tenant' },
    }
    for i, bad in ipairs(bad_metas) do
        local ok, err = pcall(srv.recv, srv, { timeout = 1, meta = bad })
        t.assert_not(ok, 'case ' .. i)
        t.assert_str_contains(tostring(err), 'meta must be true or an array of property names',
            false, 'case ' .. i)
        ok, err = pcall(srv.recv_multipart, srv, { timeout = 1, meta = bad })
        t.assert_not(ok, 'case ' .. i)
        t.assert_str_contains(tostring(err), 'meta must be true or an array of property names',
            false, 'case ' .. i)
    end
    t.assert_error_msg_contains('meta must be true or an array of property names',
        srv.recv, srv, { timeout = 0, meta = 'X-Tenant' })
    t.assert_equals(srv:recv({ timeout = 2, meta = {} }), 'five')
end

-- Results that are no reply: an error of the handler, 500.
g.test_bad_results = function(cg)
    local result
    start(cg, function()
        return unpack(result, 1, result.n or #result)
    end)
    local _, ep, mon = server(cg.ctx, { plain_server = true })
    local cases = {
        { true, 'u', { ['User-Id'] = 'root' } },     -- reserved
        { true, 'u', { ['routing-id'] = 'x' } },     -- reserved, any case
        { true, 'u', { __fd = '3' } },               -- private to libzmq
        { true, 'u', { ['X-Tenant'] = 'a', ['x-tenant'] = 'b' } }, -- one name twice
        { true, 'u', { ['a b'] = 'x' } },            -- not a property name
        { true, 'u', { [string.rep('n', 256)] = 'x' } },
        { true, 'u', { X = 1 } },                    -- not a string
        { true, 'u', 'X-Tenant' },                   -- not a table
        { true },                                    -- PLAIN without a user id
        { true, '' },
        { true, 42 },
        { 'yes' },
        { false, {} },
    }
    for i, case in ipairs(cases) do
        result = case
        client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'x' })
        t.assert_equals({ handshake(mon) }, { 'handshake_failed_auth', 500 },
            'case ' .. i)
    end
    -- nil: a temporary failure, 300.
    result = { n = 2, nil, 'backend down' }
    client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'x' })
    t.assert_equals({ handshake(mon) }, { 'handshake_failed_auth', 300 })
    -- The longest name.
    result = { true, 'u', { [string.rep('n', 255)] = 'x' } }
    client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'x' })
    t.assert_equals(handshake(mon), 'ok')
end

-- What the application reads is what the handler returned, whole: libzmq
-- gives properties as C strings, so a NUL would cut them short.
g.test_nul_and_lengths = function(cg)
    local result
    start(cg, function()
        return unpack(result, 1, result.n or #result)
    end)
    local srv, ep, mon = server(cg.ctx, { plain_server = true })
    local function try(r)
        result = r
        client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'x' })
        return handshake(mon)
    end
    t.assert_equals({ try({ true, 'alice\0admin' }) }, { 'handshake_failed_auth', 500 })
    t.assert_equals({ try({ true, 'alice', { ['X-Tenant'] = 't1\0t2' } }) },
        { 'handshake_failed_auth', 500 })
    t.assert_equals({ try({ true, string.rep('u', 256) }) },
        { 'handshake_failed_auth', 500 })
    -- A user id is printable ASCII (RFC 27).
    t.assert_equals({ try({ true, 'alic\195\169' }) }, { 'handshake_failed_auth', 500 })
    t.assert_equals({ try({ true, 'tab\tname' }) }, { 'handshake_failed_auth', 500 })
    t.assert_equals({ try({ true, 'del\127' }) }, { 'handshake_failed_auth', 500 })
    t.assert_equals(try({ true, ' ~printable~ ' }), 'ok')
    -- The longest user id and a long value come whole.
    local user, value = string.rep('u', 255), string.rep('v', 1000) .. '\1\255'
    result = { true, user, { ['X-Tenant'] = value } }
    local c = client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'x' })
    t.assert_equals(handshake(mon), 'ok')
    assert(c:send('m', 1))
    local data, meta = srv:recv({ timeout = 2, meta = { 'X-Tenant' } })
    t.assert_equals(data, 'm')
    t.assert_equals(meta['User-Id'], user)
    t.assert_equals(meta['X-Tenant'], value)

    -- The status text: printable ASCII, 255 bytes at most.
    local ask = asker(cg.ctx)
    result = { false, 'no\0pe\n\200' .. string.rep('x', 300) }
    local r = ask({ '1.0', '1', 'd', '', '', 'NULL' })
    t.assert_equals(r[3], '400')
    t.assert_equals(r[4], 'no?pe??' .. string.rep('x', 248))
end

-- The log of a handler error has the safe fields of the request and of the
-- error, never the error's text: it may hold the credentials.
g.test_handler_error = function(cg)
    local calls = 0
    local raise
    start(cg, function(req)
        calls = calls + 1
        raise(req)
    end)
    local srv, ep, mon = server(cg.ctx, { plain_server = true })
    local lines = errors_logged(function()
        raise = function(req)
            error('cannot log in to db://' .. req.username .. ':' .. req.password)
        end
        local c = client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'secret-pw' })
        t.assert_equals({ handshake(mon) }, { 'handshake_failed_auth', 500 })
        c:send('hello', 0)
        t.assert_equals(srv:recv(0.2), nil)
        raise = function(req)
            box.error({ type = 'BackendError', reason = 'password ' .. req.password })
        end
        client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'secret-pw' })
        t.assert_equals({ handshake(mon) }, { 'handshake_failed_auth', 500 })
    end)
    t.assert_equals(calls, 2)
    t.assert_equals(#lines, 2)
    t.assert_str_contains(lines[1], 'the handler failed')
    t.assert_str_contains(lines[1], 'PLAIN from "127.0.0.1"')
    t.assert_str_contains(lines[2], 'BackendError')
    local text = table.concat(lines, '\n')
    t.assert_not_str_contains(text, 'secret-pw')
    t.assert_not_str_contains(text, 'alice')
    t.assert_not_str_contains(text, 'db://')
end

g.test_timeout = function(cg)
    local cancelled = fiber.channel(1)
    start(cg, function()
        local ok = pcall(fiber.sleep, 5)
        cancelled:put(not ok, 0)
        return true, 'late' -- dropped
    end, { timeout = 0.2 })
    local srv, ep, mon = server(cg.ctx, { plain_server = true })
    local lines = errors_logged(function()
        local t0 = clock.monotonic()
        local c = client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'secret-pw' })
        t.assert_equals({ handshake(mon) }, { 'handshake_failed_auth', 500 })
        t.assert_ge(clock.monotonic() - t0, 0.15)
        t.assert_lt(clock.monotonic() - t0, 2)
        -- The handler fiber is cancelled, and its allow comes to nothing.
        t.assert_equals(cancelled:get(2), true)
        -- The pipe of the refused connection may be gone: no assert.
        c:send('hello', 0)
        t.assert_equals(srv:recv(0.2), nil)
        t.assert_equals(mon:recv(0.1), nil)
    end)
    t.assert_str_contains(table.concat(lines, '\n'), 'took longer than 0.2 s')
end

-- A result that comes after the deadline is a timeout, also when the
-- handler never yielded, so the worker could not see the deadline pass.
g.test_timeout_of_cpu_bound_handler = function(cg)
    start(cg, function()
        local t0 = clock.monotonic()
        while clock.monotonic() - t0 < 0.03 do end -- no yield
        return true, 'late'
    end, { timeout = 0.005 })
    local ask = asker(cg.ctx)
    local lines = errors_logged(function()
        t.assert_equals(ask({ '1.0', '1', 'd', '', '', 'NULL' }),
            { '1.0', '1', '500', 'Internal error', '', '' })
    end)
    t.assert_str_contains(table.concat(lines, '\n'), 'took longer than 0.005 s')
end

-- The deadline runs from when the request is received, also while it
-- waits for a worker: one that waited past it gets 500 without the handler.
g.test_timeout_in_queue = function(cg)
    local calls = 0
    start(cg, function()
        calls = calls + 1
        local t0 = clock.monotonic()
        while clock.monotonic() - t0 < 0.3 do end -- no yield
        return true, 'u'
    end, { timeout = 0.2 })
    local d = assert(cg.ctx:socket('dealer', { connect = zmq.auth.ENDPOINT, linger = 0 }))
    -- Both wait in the queue before the first is handled.
    assert(d:send_multipart({ '', '1.0', '1', 'd', '', '', 'NULL' }, 1))
    assert(d:send_multipart({ '', '1.0', '2', 'd', '', '', 'NULL' }, 1))
    local codes = {}
    errors_logged(function()
        for _ = 1, 2 do
            local r = assert(d:recv_multipart(2))
            codes[r[3]] = r[4]
        end
    end)
    t.assert_equals(codes, { ['1'] = '500', ['2'] = '500' })
    t.assert_equals(calls, 1)
end

-- A handler that ignores its cancellation keeps its worker until it ends:
-- no more handlers run at once than `workers`, and the timeout reply goes
-- out at once all the same. stop() waits for such a handler, and says so.
g.test_handler_keeps_its_worker = function(cg)
    local live, max_live, calls = 0, 0, 0
    local z = start(cg, function()
        calls = calls + 1
        live = live + 1
        max_live = math.max(max_live, live)
        local t0 = clock.monotonic()
        while clock.monotonic() - t0 < 0.4 do
            pcall(fiber.sleep, 0.01) -- a cancellation is caught
        end
        live = live - 1
        return true, 'u'
    end, { workers = 1, timeout = 0.1 })
    local d = assert(cg.ctx:socket('dealer', { connect = zmq.auth.ENDPOINT, linger = 0 }))
    local t0 = clock.monotonic()
    errors_logged(function()
        assert(d:send_multipart({ '', '1.0', '1', 'd', '', '', 'NULL' }, 1))
        local r = assert(d:recv_multipart(2))
        t.assert_equals({ r[3], r[4] }, { '1', '500' })
        t.assert_lt(clock.monotonic() - t0, 0.3)
        t.assert_equals(z:handlers(), 1)
        -- The worker is still taken: this one waits past its deadline.
        assert(d:send_multipart({ '', '1.0', '2', 'd', '', '', 'NULL' }, 1))
        r = assert(d:recv_multipart(2))
        t.assert_equals({ r[3], r[4] }, { '2', '500' })
    end)
    -- The first handler ends, and frees the worker, by itself.
    t.helpers.retrying({ timeout = 2 }, function()
        t.assert_equals(z:handlers(), 0)
    end)
    t.assert_equals(calls, 1)
    t.assert_equals(max_live, 1)

    -- stop() cancels a handler and waits for it to end, up to its timeout.
    assert(d:send_multipart({ '', '1.0', '3', 'd', '', '', 'NULL' }, 1))
    fiber.sleep(0.02)
    t.assert_equals(z:handlers(), 1)
    local lines = errors_logged(function()
        t.assert_equals({ z:stop(0.05) }, { false, 1 })
    end)
    t.assert_str_contains(table.concat(lines, '\n'), '1 handler fiber')
    t.assert_equals(z:handlers(), 1)
    t.assert_equals(z:stop(1), true)
    t.assert_equals(z:handlers(), 0)
    t.assert_equals(max_live, 1)
end

-- A handler that yields holds up only its own handshake.
g.test_slow_handler_does_not_serialise = function(cg)
    start(cg, function(req)
        if req.username == 'slow' then
            fiber.sleep(1)
        end
        return true, req.username
    end, { workers = 2 })
    local _, ep1, mon1 = server(cg.ctx, { plain_server = true })
    local _, ep2, mon2 = server(cg.ctx, { plain_server = true })
    client(cg.ctx, ep1, { plain_username = 'slow', plain_password = 'x' })
    fiber.sleep(0.05)
    local t0 = clock.monotonic()
    client(cg.ctx, ep2, { plain_username = 'fast', plain_password = 'x' })
    t.assert_equals(handshake(mon2), 'ok')
    t.assert_lt(clock.monotonic() - t0, 0.8)
    t.assert_equals(handshake(mon1), 'ok')
end

g.test_deny = function(cg)
    local release = fiber.cond()
    local z = start(cg, function(req)
        if req.username == 'slow' then
            release:wait(5)
        end
        return true, req.username
    end, { workers = 2 })
    local srv, ep, mon = server(cg.ctx, { plain_server = true })
    local a = client(cg.ctx, ep, { plain_username = 'a', plain_password = 'x' })
    t.assert_equals(handshake(mon), 'ok')
    assert(a:send('before', 1))
    t.assert_equals(srv:recv(2), 'before')

    -- An allow computed by a request that started before deny().
    client(cg.ctx, ep, { plain_username = 'slow', plain_password = 'x' })
    fiber.sleep(0.1)
    z:deny()
    release:broadcast()
    t.assert_equals({ handshake(mon) }, { 'handshake_failed_auth', 400 })

    -- A new handshake.
    local b = client(cg.ctx, ep, { plain_username = 'b', plain_password = 'x' })
    t.assert_equals({ handshake(mon) }, { 'handshake_failed_auth', 400 })
    b:send('denied', 0)
    -- The connection admitted before stays.
    assert(a:send('after', 1))
    t.assert_equals(srv:recv(2), 'after')
    t.assert(z:is_running())

    -- A request that starts after deny() and ends after allow() is not
    -- told apart from one that starts after allow(): both are asked.
    z:allow()
    local c = client(cg.ctx, ep, { plain_username = 'c', plain_password = 'x' })
    t.assert_equals(handshake(mon), 'ok')
    assert(c:send('allowed', 1))
    t.assert_equals(srv:recv(2), 'allowed')
end

-- A queued request gets its 500 by its deadline also while every worker is
-- held by a handler that outlives its cancellation, and only that reply.
g.test_queued_deadline_without_worker = function(cg)
    local calls = 0
    local z = start(cg, function()
        calls = calls + 1
        local t0 = clock.monotonic()
        while clock.monotonic() - t0 < 0.8 do
            pcall(fiber.sleep, 0.01) -- a cancellation is caught
        end
        return true, 'u'
    end, { workers = 1, timeout = 0.2 })
    local d = assert(cg.ctx:socket('dealer', { connect = zmq.auth.ENDPOINT, linger = 0 }))
    errors_logged(function()
        assert(d:send_multipart({ '', '1.0', '1', 'd', '', '', 'NULL' }, 1))
        local r = assert(d:recv_multipart(2))
        t.assert_equals({ r[3], r[4] }, { '1', '500' })
        -- The first handler still holds the worker.
        local t0 = clock.monotonic()
        assert(d:send_multipart({ '', '1.0', '2', 'd', '', '', 'NULL' }, 1))
        r = assert(d:recv_multipart(2))
        t.assert_equals({ r[3], r[4] }, { '2', '500' })
        t.assert_lt(clock.monotonic() - t0, 0.45)
        t.assert_equals(z:handlers(), 1)
        -- Once the worker is free, nothing more comes for it.
        t.assert_equals(d:recv_multipart(0.8), nil)
    end)
    t.assert_equals(z:handlers(), 0)
    t.assert_equals(calls, 1)
end

-- A request that finds the queue full gets 500 at once, without the
-- handler.
g.test_queue_full = function(cg)
    local release = fiber.cond()
    local calls = {}
    start(cg, function(req)
        calls[#calls + 1] = req.domain
        if req.domain == 'one' then
            release:wait(2)
        end
        return true, 'u'
    end, { workers = 1, queue = 1, timeout = 2 })
    local d = assert(cg.ctx:socket('dealer', { connect = zmq.auth.ENDPOINT, linger = 0 }))
    assert(d:send_multipart({ '', '1.0', '1', 'one', '', '', 'NULL' }, 1))
    fiber.sleep(0.05) -- the first runs
    assert(d:send_multipart({ '', '1.0', '2', 'two', '', '', 'NULL' }, 1)) -- queued
    local lines = errors_logged(function()
        assert(d:send_multipart({ '', '1.0', '3', 'three', '', '', 'NULL' }, 1))
        local r = assert(d:recv_multipart(1))
        t.assert_equals({ r[3], r[4] }, { '3', '500' })
    end)
    t.assert_str_contains(table.concat(lines, '\n'), 'queue is full')
    release:broadcast()
    local codes = {}
    for _ = 1, 2 do
        local r = assert(d:recv_multipart(2))
        codes[r[3]] = r[4]
    end
    t.assert_equals(codes, { ['1'] = '200', ['2'] = '200' })
    t.assert_equals(calls, { 'one', 'two' })
end

-- A request that waits in the queue when deny() comes is refused without
-- the handler, also if allow() comes before a worker takes it.
g.test_deny_queued = function(cg)
    for _, then_allow in ipairs({ false, true }) do
        local release = fiber.cond()
        local calls = {}
        local z = start(cg, function(req)
            calls[#calls + 1] = req.domain
            if req.domain == 'first' then
                release:wait(2)
            end
            return true, 'u'
        end, { workers = 1, timeout = 2 })
        local d = assert(cg.ctx:socket('dealer', { connect = zmq.auth.ENDPOINT, linger = 0 }))
        assert(d:send_multipart({ '', '1.0', '1', 'first', '', '', 'NULL' }, 1))
        fiber.sleep(0.05) -- the first runs, the second waits for the worker
        assert(d:send_multipart({ '', '1.0', '2', 'second', '', '', 'NULL' }, 1))
        fiber.sleep(0.05)
        z:deny()
        if then_allow then
            z:allow()
        end
        release:broadcast()
        local codes = {}
        for _ = 1, 2 do
            local r = assert(d:recv_multipart(2))
            codes[r[3]] = r[4]
        end
        t.assert_equals(codes, { ['1'] = '400', ['2'] = '400' }, tostring(then_allow))
        t.assert_equals(calls, { 'first' }, tostring(then_allow))
        if then_allow then
            -- New requests are asked again.
            assert(d:send_multipart({ '', '1.0', '3', 'third', '', '', 'NULL' }, 1))
            local r = assert(d:recv_multipart(2))
            t.assert_equals({ r[3], r[4] }, { '3', '200' })
        end
        z:stop()
        d:close()
    end
end

-- After stop() the context has no handler: what libzmq 4.3.5 does then.
g.test_stop = function(cg)
    local calls = 0
    local z = start(cg, function()
        calls = calls + 1
        return false, 'nobody'
    end)
    t.assert(z:is_running())
    t.assert_equals(z:stop(), true)
    t.assert_not(z:is_running())
    t.assert_equals(z:stop(), true)

    -- PLAIN refuses every client: the handshake fails for want of a handler.
    local _, ep, mon = server(cg.ctx, { plain_server = true })
    client(cg.ctx, ep, { plain_username = 'alice', plain_password = 'secret-pw' })
    t.assert_equals(handshake(mon), 'handshake_failed_no_detail')

    -- NULL with a domain admits every client.
    local srv2, ep2, mon2 = server(cg.ctx, { zap_domain = 'global' })
    local c2 = client(cg.ctx, ep2)
    t.assert_equals(handshake(mon2), 'ok')
    assert(c2:send('null', 1))
    t.assert_equals(srv2:recv(2), 'null')

    if zmq.has('curve') then
        -- CURVE admits every client key.
        local spub, ssec = keypair()
        local cpub, csec = keypair()
        local srv3, ep3, mon3 = server(cg.ctx, {
            curve_server = true, curve_secretkey = ssec, zap_domain = 'global',
        })
        local c3 = client(cg.ctx, ep3, {
            curve_serverkey = spub, curve_publickey = cpub, curve_secretkey = csec,
        })
        t.assert_equals(handshake(mon3), 'ok')
        assert(c3:send('curve', 1))
        t.assert_equals(srv3:recv(2), 'curve')
    end
    t.assert_equals(calls, 0)

    -- The context takes a new handler at once.
    start(cg, plain_handler())
    local _, ep4, mon4 = server(cg.ctx, { plain_server = true })
    client(cg.ctx, ep4, { plain_username = 'alice', plain_password = 'secret-pw' })
    t.assert_equals(handshake(mon4), 'ok')
end

-- A term of the context in this thread closes the handler's socket.
g.test_term_stops = function()
    local ctx = zmq.context()
    local z = zmq.auth.zap(plain_handler(), { context = ctx })
    t.assert(z:is_running())
    ctx:term(0)
    t.assert_not(z:is_running())
    z:stop()
end

g.test_one_handler_per_context = function(cg)
    start(cg, plain_handler())
    local ok, err = pcall(zmq.auth.zap, plain_handler(), { context = cg.ctx })
    t.assert_not(ok)
    helper.assert_zmq_error(err, 'zmq_bind', errno.EADDRINUSE)
    -- Another context takes one of its own.
    local ctx2 = zmq.context()
    local z2 = zmq.auth.zap(plain_handler(), { context = ctx2 })
    t.assert(z2:is_running())
    z2:stop()
    ctx2:term(0)
end

-- The default context when none is given.
g.test_default_context = function()
    local z = zmq.auth.zap(plain_handler())
    local ok, err = pcall(zmq.auth.zap, plain_handler(),
        { context = zmq.default_context() })
    t.assert_not(ok)
    helper.assert_zmq_error(err, 'zmq_bind', errno.EADDRINUSE)
    z:stop()
end

-- The protocol as a peer of the handler's socket sees it.
g.test_protocol = function(cg)
    local seen = 0
    start(cg, function()
        seen = seen + 1
        return true, 'u'
    end)
    local ask = asker(cg.ctx)
    t.assert_equals(ask({ '1.0', '7', 'd', '10.0.0.1', '', 'NULL' }),
        { '1.0', '7', '200', 'OK', 'u', '' })
    local lines = errors_logged(function()
        -- Another version.
        t.assert_equals(ask({ '2.0', '8', 'd', '10.0.0.1', '', 'NULL' }),
            { '1.0', '8', '400', 'Access denied', '', '' })
        -- Malformed requests.
        t.assert_equals(ask({ '1.0', '9', 'd', '', '', 'PLAIN', 'u' }),
            { '1.0', '9', '400', 'Access denied', '', '' })
        t.assert_equals(ask({ '1.0', '10', 'd', '', '', 'CURVE', 'short' }),
            { '1.0', '10', '400', 'Access denied', '', '' })
        t.assert_equals(ask({ '1.0', '11', 'd', '', '', 'GSSAPI', 'x' }),
            { '1.0', '11', '400', 'Access denied', '', '' })
        t.assert_equals(ask({ '1.0', '12', 'd' }),
            { '1.0', '12', '400', 'Access denied', '', '' })
    end)
    t.assert_equals(seen, 1)
    local text = table.concat(lines, '\n')
    t.assert_str_contains(text, 'unsupported version')
    t.assert_str_contains(text, 'unknown mechanism')
    -- Classified, not the fields themselves.
    t.assert_not_str_contains(text, '2.0')
    t.assert_not_str_contains(text, 'GSSAPI')
end

g.test_usage = function(cg)
    t.assert_error_msg_contains('handler must be a function',
        function() zmq.auth.zap('x') end)
    t.assert_error_msg_contains('options must be a table',
        function() zmq.auth.zap(plain_handler(), 1) end)
    t.assert_error_msg_contains("unknown option 'worker'",
        function() zmq.auth.zap(plain_handler(), { worker = 2 }) end)
    t.assert_error_msg_contains('context must be a zmq context',
        function() zmq.auth.zap(plain_handler(), { context = 1 }) end)
    t.assert_error_msg_contains('workers must be an integer',
        function() zmq.auth.zap(plain_handler(), { context = cg.ctx, workers = 0 }) end)
    for _, bad in ipairs({ 0, 1.5, math.huge, '1' }) do
        t.assert_error_msg_contains('queue must be an integer >= 1',
            zmq.auth.zap, plain_handler(), { context = cg.ctx, queue = bad })
    end
    for _, bad in ipairs({ 0, -1, math.huge, 0 / 0, '1' }) do
        t.assert_error_msg_contains('timeout must be a finite number > 0',
            zmq.auth.zap, plain_handler(), { context = cg.ctx, timeout = bad })
    end
    t.assert_error_msg_contains('domain must be a string',
        function() zmq.auth.zap(plain_handler(), { context = cg.ctx, domain = 1 }) end)
    local z = start(cg, plain_handler())
    t.assert_error_msg_contains('Usage: zap:deny()', function() z.deny({}) end)
    t.assert_equals(tostring(z), 'zmq.auth.zap')
end

-- A handler of tx on a named context serves the sockets of an application
-- thread.
local gt = t.group('auth_threads')

gt.before_all(function(cg)
    local config = cbuilder:new()
        :use_group('g')
        :use_replicaset('r')
        :add_instance('i', {})
        :set_global_option('threads.groups', { { name = 'workers', size = 1 } })
        :config()
    cg.cluster = cluster:new(config, nil, { auto_cleanup = false })
    cg.cluster:start()
    cg.server = cg.cluster['i']
end)

gt.after_all(function(cg)
    cg.cluster:drop()
end)

gt.test_named_context_from_thread = function(cg)
    t.skip_if(not zmq.has('curve'), 'libzmq without CURVE')
    local spub, ssec = keypair()
    local cpub, csec = keypair()
    local opub, osec = keypair()
    local keys = { spub, ssec, cpub, csec, opub, osec, next_port }
    next_port = next_port + 100
    local r = cg.server:exec(function(k)
        local z85 = k[3]
        local tzmq = require('zmq')
        local ok, threads = pcall(require, 'threads')
        if not ok then
            threads = require('experimental.threads') -- 3.8, 3.9
        end
        local ctx = tzmq.context({ name = 'auth-bus' })
        local z = tzmq.auth.zap(function(req)
            if req.public_key == z85 then
                return true, 'thread-client', { ['X-Tenant'] = 't7' }
            end
            return false
        end, { context = ctx })
        local res = threads.eval('workers', [[
            local zmq = require('zmq')
            local spub, ssec, cpub, csec, opub, osec, port = ...
            local ctx = zmq.context({ name = 'auth-bus', linger = 0 })
            local srv = assert(ctx:socket('pull', {
                curve_server = true, curve_secretkey = ssec,
            }))
            local ep
            for p = port, port + 99 do
                ep = ('tcp://127.0.0.1:%d'):format(p)
                if srv:bind(ep) then break end
            end
            local bad = assert(ctx:socket('push', {
                curve_serverkey = spub, curve_publickey = opub,
                curve_secretkey = osec, connect = ep, linger = 0,
                reconnect_ivl = -1,
            }))
            bad:send('bad', 0)
            local good = assert(ctx:socket('push', {
                curve_serverkey = spub, curve_publickey = cpub,
                curve_secretkey = csec, connect = ep, linger = 0,
            }))
            assert(good:send('good', 1))
            local r = {}
            local data, meta = srv:recv({ timeout = 3, meta = { 'X-Tenant' } })
            r.data = data
            r.user = meta and meta['User-Id']
            r.tenant = meta and meta['X-Tenant']
            r.more = srv:recv(0.3)
            ctx:term(0)
            return r
        ]], k, { target = 1 })[1][1]
        z:stop()
        ctx:term(0)
        return res
    end, { keys })
    t.assert_equals(r, { data = 'good', user = 'thread-client', tenant = 't7' })
end

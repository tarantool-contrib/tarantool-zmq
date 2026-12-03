local t = require('luatest')
local errno = require('errno')
local fiber = require('fiber')
local clock = require('clock')
local msgpack = require('msgpack')

local helper = require('test.helper')
local zmq = helper.zmq
local credit = zmq.credit

local g = t.group('credit')

-- Ports of the tests: from a random base in 20000-29000, below the
-- ephemeral range of Linux, the next one free.
local next_port = 20000 + (function()
    local r = require('digest').urandom(2)
    return (r:byte(1) * 256 + r:byte(2)) % 9000
end)()

---A ROUTER of `ctx` bound to a free port, and its endpoint.
---@param ctx zmq.Context
---@return zmq.Socket, string
local function bound_router(ctx)
    for _ = 1, 100 do
        next_port = next_port + 1
        if next_port >= 29000 then
            next_port = 20000
        end
        local ep = 'tcp://127.0.0.1:' .. next_port
        local s = ctx:socket('router', { bind = ep, linger = 0 })
        if s ~= nil then
            return s, ep
        end
    end
    error('no free port')
end

---Wait (up to `timeout`, 5 s by default) until `fn()` is true; assert it.
---@param fn fun(): any
---@param msg string
---@param timeout? number
local function wait_for(fn, msg, timeout)
    local deadline = clock.monotonic() + (timeout or 5)
    while not fn() do
        if clock.monotonic() > deadline then
            t.fail('timed out waiting: ' .. msg)
        end
        fiber.sleep(0.005)
    end
end

---The session of `peer`, nil if it has none.
---@param flow zmq.credit.Flow
---@param peer string
---@return zmq.credit.SessionInfo?
local function find_session(flow, peer)
    for _, s in ipairs(flow:sessions()) do
        if s.peer == peer then
            return s
        end
    end
    return nil
end

---The session of `peer`, which it must have.
---@param flow zmq.credit.Flow
---@param peer string
---@return zmq.credit.SessionInfo
local function session_of(flow, peer)
    local s = find_session(flow, peer)
    t.assert(s, 'a session of ' .. peer)
    return s --[[@as zmq.credit.SessionInfo]]
end

---The error of a call that failed.
---@param ok any
---@param err any
---@return zmq.credit.Error
local function failure(ok, err)
    t.assert_equals(ok, nil, 'it failed')
    t.assert(box.error.is(err), 'a box.error')
    return err
end

g.before_each(function(cg)
    cg.ctx = zmq.context()
    cg.closers = {}
    cg.ended = {}
end)

g.after_each(function(cg)
    for i = #cg.closers, 1, -1 do
        pcall(cg.closers[i])
    end
    cg.ctx:term(0)
end)

---A flow on a new bound ROUTER.
---@param cg table
---@param opts? zmq.credit.RouterOpts
---@return zmq.credit.Flow flow
---@return string ep
local function new_flow(cg, opts)
    local r, ep = bound_router(cg.ctx)
    ---@type zmq.credit.RouterOpts
    local o = { on_session_end = function(s) table.insert(cg.ended, s) end }
    for k, v in pairs(opts or {}) do
        o[k] = v
    end
    local flow = credit.router(r, o)
    table.insert(cg.closers, function() flow:close() end)
    return flow, ep
end

---An inbox on a new DEALER connected to `ep`, its session started.
---
---The dealer starts a session at creation and one after each handshake
---its monitor sees, unless the HELLO of creation is not acknowledged yet:
---when the acknowledgement is taken first, a second session resets the
---first. The DEALER connects once the monitor is on, which then sees the
---handshake, and the inbox is returned once it has: no more sessions of
---this connection follow, and the reset of creation, if any, is not one
---of the ends the tests look at.
---@param cg table
---@param flow zmq.credit.Flow
---@param ep string
---@param id string the routing id
---@param opts? zmq.credit.DealerOpts
---@return zmq.credit.Inbox
local function new_inbox(cg, flow, ep, id, opts)
    local d = assert(cg.ctx:socket('dealer', { routing_id = id, linger = 0 }))
    local inbox = assert(credit.dealer(d, opts))
    table.insert(cg.closers, function() inbox:close() end)
    assert(d:connect(ep))
    local epoch
    wait_for(function()
        local s = find_session(flow, id)
        local status = inbox:status()
        epoch = status.epoch
        return status.connected and s ~= nil and s.epoch == epoch and status.acked
    end, 'the session of ' .. id)
    for i = #cg.ended, 1, -1 do
        local e = cg.ended[i]
        if e.peer == id and e.reason == 'reset' and e.epoch ~= epoch then
            table.remove(cg.ended, i)
        end
    end
    return inbox
end

---A DEALER that speaks the protocol by hand.
---@param cg table
---@param ep string
---@param id string
---@return zmq.Socket
local function raw_dealer(cg, ep, id)
    return assert(cg.ctx:socket('dealer', { connect = ep, routing_id = id, linger = 0 }))
end

---@param kind string
---@param a any
---@param b any
---@return string
local function control(kind, a, b)
    return kind .. msgpack.encode({ a, b })
end

---The next control frame on a raw dealer: kind byte, fields.
---@param d zmq.Socket
---@return integer, any, any
local function recv_control(d)
    local frame = assert(d:recv(5))
    local v = msgpack.decode(frame:sub(2))
    return frame:byte(1), v[1], v[2]
end

g.test_usage = function(cg)
    local r = assert(cg.ctx:socket('router'))
    local d = assert(cg.ctx:socket('dealer'))
    t.assert_error_msg_contains('a router socket is required', credit.router, d)
    t.assert_error_msg_contains('a dealer socket is required', credit.dealer, r)
    t.assert_error_msg_contains('batch must not exceed window', credit.dealer, d,
        { window = 2, batch = 3 })
    t.assert_error_msg_contains('window must be', credit.dealer, d, { window = 0 })
    t.assert_error_msg_contains('lease must be', credit.router, r, { lease = 0 })
    t.assert_error_msg_contains('max_sessions must be', credit.router, r, { max_sessions = 0 })
    r:close(0)
    d:close(0)
end

-- A slow consumer holds `window` messages and no more; a fast one, served
-- by the same ROUTER at the same time, gets all of its messages.
g.test_slow_peer_does_not_stall_fast = function(cg)
    local flow, ep = new_flow(cg)
    local slow = new_inbox(cg, flow, ep, 'slow', { window = 5, batch = 1 })
    local fast = new_inbox(cg, flow, ep, 'fast', { window = 5, batch = 1 })
    local N = 300
    local got = 0
    fiber.create(function()
        for msg in fast:messages() do
            got = got + 1
            msg:done()
        end
    end)
    local slow_sent = 0
    local slow_sender = fiber.create(function()
        for i = 1, N do
            if not flow:send('slow', 's' .. i, 5) then
                break
            end
            slow_sent = slow_sent + 1
        end
    end)
    local start = clock.monotonic()
    for i = 1, N do
        assert(flow:send('fast', 'f' .. i, 5))
    end
    wait_for(function() return got == N end, 'the fast messages')
    t.assert_lt(clock.monotonic() - start, 4, 'the fast peer kept its pace')
    t.assert_equals(slow_sent, 5, 'the slow peer has its window')
    t.assert_equals(flow:inflight('slow'), 5)
    t.assert_equals(session_of(flow, 'slow').waiters, 1)
    t.assert_equals(flow:inflight('fast'), 0)
    t.assert_equals(flow:session('slow'), session_of(flow, 'slow'))
    t.assert_equals(flow:session('nobody'), nil)
    -- The slow one holds 5 messages, none more came.
    local held = 0
    while slow:recv(0) do held = held + 1 end
    t.assert_equals(held, 5)
    slow_sender:cancel()
end

---The entries in the queue of the waiters of the session of `peer`
---(internal).
---@param flow zmq.credit.Flow
---@param peer string
---@return integer
local function queued(flow, peer)
    local s = (rawget(flow, 'state') --[[@as table]]).sessions[peer]
    local n = 0
    local w = s.first
    while w ~= nil do
        n = n + 1
        w = w.next
    end
    return n
end

-- Waiters that time out leave the queue: one that waits on, and many
-- that gave up, leave one entry.
g.test_timed_out_waiters_leave_the_queue = function(cg)
    local flow, ep = new_flow(cg)
    new_inbox(cg, flow, ep, 'q', { window = 1 })
    t.assert(flow:send('q', 'x', 0))
    local long = fiber.create(function() flow:send('q', 'long', 30) end)
    for _ = 1, 100 do
        t.assert_equals(failure(flow:send('q', 'short', 0.001)).code, errno.ETIMEDOUT)
    end
    t.assert_equals(session_of(flow, 'q').waiters, 1)
    t.assert_equals(queued(flow, 'q'), 1)
    long:cancel()
    fiber.yield()
    t.assert_equals(queued(flow, 'q'), 0)
end

g.test_send_waits_and_times_out = function(cg)
    local flow, ep = new_flow(cg)
    local inbox = new_inbox(cg, flow, ep, 'a', { window = 2, batch = 2 })
    t.assert(flow:send('a', '1', 0))
    t.assert(flow:send('a', '2', 0))
    local start = clock.monotonic()
    local err = failure(flow:send('a', '3', 0.1))
    t.assert_equals(err.code, errno.ETIMEDOUT)
    t.assert_ge(clock.monotonic() - start, 0.09)
    -- No session: at once.
    err = failure(flow:send('nobody', 'x', 1))
    t.assert_equals(err.code, errno.ENOTCONN)

    -- A cancelled waiter returns nothing it did not take; one that waits
    -- gets the credit once two are done.
    local cancelled = fiber.create(function() flow:send('a', 'never', 10) end)
    local result = fiber.channel(1)
    fiber.create(function() result:put({ flow:send('a', '3', 5) }) end)
    fiber.yield()
    t.assert_equals(session_of(flow, 'a').waiters, 2)
    cancelled:cancel()
    fiber.yield()
    t.assert_equals(session_of(flow, 'a').waiters, 1)
    assert(inbox:recv(1)):done()
    fiber.sleep(0.05)
    t.assert_equals(result:count(), 0, 'one done is not a batch')
    assert(inbox:recv(1)):done()
    local r = result:get(2)
    t.assert_equals(r, { true })
    t.assert_equals(assert(inbox:recv(1)).data, '3')
    t.assert_equals(session_of(flow, 'a').credits, 1)
    t.assert_equals(flow:inflight('a'), 1)
end

-- A reconnect with the same routing id: a new session with no inherited
-- limit; the senders of the old one get ECONNRESET.
g.test_reconnect_starts_new_session = function(cg)
    local flow, ep = new_flow(cg)
    local inbox = new_inbox(cg, flow, ep, 'r', { window = 2, batch = 1 })
    local old_epoch = inbox:status().epoch
    t.assert(flow:send('r', '1', 0))
    t.assert(flow:send('r', '2', 0))
    local result = fiber.channel(1)
    fiber.create(function() result:put({ flow:send('r', 'late', 10) }) end)
    fiber.yield()
    -- The old messages are in, not done; the connection goes and comes
    -- back.
    local old = { assert(inbox:recv(1)), assert(inbox:recv(1)) }
    assert(inbox.socket:disconnect(ep))
    assert(inbox.socket:connect(ep))
    local r = result:get(5)
    t.assert_not_equals(r, nil, 'the waiter woke')
    local err = failure(r[1], r[2])
    t.assert_equals(err.code, errno.ECONNRESET)
    t.assert_equals(err.session_end, 'reset')
    wait_for(function()
        local s = find_session(flow, 'r')
        return s ~= nil and s.epoch ~= old_epoch and inbox:status().acked
    end, 'the new session')
    t.assert_equals(#cg.ended, 1)
    t.assert_equals(cg.ended[1].reason, 'reset')
    t.assert_equals(cg.ended[1].epoch, old_epoch)
    local s = session_of(flow, 'r')
    t.assert_equals(s.epoch, inbox:status().epoch)
    t.assert_equals(s.credits, 2, 'nothing inherited')
    t.assert_equals(s.inflight, 0)

    -- A CREDIT of the old epoch is ignored.
    assert(inbox.socket:send(control('\2', old_epoch, 100)))
    t.assert(flow:send('r', 'n1', 1))
    t.assert(flow:send('r', 'n2', 1))
    t.assert_equals(session_of(flow, 'r').credits, 0)
    -- The new session flows: the old messages grant nothing when done.
    local seen = { old[1].data, old[2].data }
    old[1]:done()
    old[2]:done()
    fiber.sleep(0.05)
    t.assert_equals(session_of(flow, 'r').credits, 0, 'old messages granted nothing')
    for _ = 1, 2 do
        local msg = assert(inbox:recv(1))
        seen[#seen + 1] = msg.data
        msg:done()
    end
    t.assert_equals(seen, { '1', '2', 'n1', 'n2' })
    wait_for(function() return session_of(flow, 'r').credits == 2 end, 'the grant')
end

g.test_lease_expires_idle_session = function(cg)
    local flow, ep = new_flow(cg, { lease = 0.3 }) ---@type zmq.credit.Flow, string
    local d = raw_dealer(cg, ep, 'idle')
    fiber.sleep(0.1)
    assert(d:send(control('\1', 'epoch--7', 1)))
    local kind, epoch, lease = recv_control(d)
    t.assert_equals({ kind, epoch, lease }, { 1, 'epoch--7', 0.3 })
    t.assert(flow:send('idle', 'x', 1))
    local result = fiber.channel(1)
    local start = clock.monotonic()
    fiber.create(function() result:put({ flow:send('idle', 'y', 10) }) end)
    local r = result:get(5)
    t.assert_not_equals(r, nil)
    local err = failure(r[1], r[2])
    t.assert_equals(err.code, errno.ECONNRESET)
    t.assert_equals(err.session_end, 'expired')
    t.assert_ge(clock.monotonic() - start, 0.2)
    t.assert_equals(find_session(flow, 'idle'), nil)
    t.assert_equals(cg.ended[1].reason, 'expired')
    -- The DATA, then a BYE.
    t.assert_equals(d:recv(1), '\0epoch--7x')
    kind, epoch = recv_control(d)
    t.assert_equals({ kind, epoch }, { 3, 'epoch--7' })

    -- An inbox keeps its session alive past the lease: it resends its
    -- CREDIT every third of the lease.
    local inbox = new_inbox(cg, flow, ep, 'alive', { window = 2 })
    local alive = session_of(flow, 'alive').epoch
    fiber.sleep(1)
    t.assert_equals(session_of(flow, 'alive').epoch, alive)
    t.assert_equals(inbox:status().epoch, alive)
end

g.test_max_sessions_refuses_hello = function(cg)
    local flow, ep = new_flow(cg, { max_sessions = 1 }) ---@type zmq.credit.Flow, string
    local first = new_inbox(cg, flow, ep, 'first')
    local d = raw_dealer(cg, ep, 'second')
    fiber.sleep(0.1)
    assert(d:send(control('\1', 'epoch--1', 10)))
    local kind, epoch, reason = recv_control(d)
    t.assert_equals({ kind, epoch, reason }, { 3, 'epoch--1', 'max_sessions' })
    t.assert_equals(#flow:sessions(), 1)
    -- An inbox refused retries on its interval and gets in once there is
    -- room.
    local d2 = assert(cg.ctx:socket('dealer', { connect = ep, routing_id = 'third', linger = 0 }))
    local inbox = assert(credit.dealer(d2, { interval = 0.05 }))
    table.insert(cg.closers, function() inbox:close() end)
    wait_for(function() return inbox:status().bye == 'max_sessions' end, 'the refusal')
    t.assert_equals(find_session(flow, 'third'), nil)
    -- The first one leaves: its BYE ends its session.
    first:close()
    wait_for(function()
        return find_session(flow, 'third') ~= nil and inbox:status().acked
    end, 'the session of the third')
end

g.test_done_grants_batches = function(cg)
    local flow, ep = new_flow(cg)
    local inbox = new_inbox(cg, flow, ep, 'b', { window = 4, batch = 2 })
    for i = 1, 4 do
        t.assert(flow:send('b', tostring(i), 0))
    end
    t.assert_equals(session_of(flow, 'b').credits, 0)
    local msgs = {}
    for i = 1, 4 do
        msgs[i] = assert(inbox:recv(1))
    end
    msgs[1]:done()
    fiber.sleep(0.05)
    t.assert_equals(session_of(flow, 'b').credits, 0, 'one done is not a batch')
    msgs[2]:done()
    wait_for(function() return session_of(flow, 'b').credits == 2 end, 'a batch')
    t.assert_equals(flow:inflight('b'), 2)
    msgs[3]:done()
    msgs[4]:done()
    wait_for(function() return session_of(flow, 'b').credits == 4 end, 'a second batch')
    t.assert_equals(flow:inflight('b'), 0)
    t.assert_error_msg_contains('done() called twice', msgs[4].done, msgs[4])
    t.assert_equals(inbox:status().done, 4)
    t.assert_equals(inbox:status().limit, 8)
end

g.test_two_dealers_different_windows = function(cg)
    local flow, ep = new_flow(cg)
    local small = new_inbox(cg, flow, ep, 'small', { window = 3 })
    local big = new_inbox(cg, flow, ep, 'big', { window = 7 })
    local sent = { small = 0, big = 0 }
    local fibers = {}
    for peer in pairs(sent) do
        fibers[#fibers + 1] = fiber.create(function()
            while flow:send(peer, 'x', 0.2) do
                sent[peer] = sent[peer] + 1
            end
        end)
    end
    wait_for(function()
        return session_of(flow, 'small').waiters == 0 and session_of(flow, 'big').waiters == 0
            and sent.small == 3 and sent.big == 7
    end, 'both windows used')
    fiber.sleep(0.3)
    t.assert_equals(sent, { small = 3, big = 7 })
    t.assert_equals(flow:inflight('small'), 3)
    t.assert_equals(flow:inflight('big'), 7)
    -- Done one each: big (batch 1 by default for 7) gets one more, small too.
    assert(small:recv(1)):done()
    assert(big:recv(1)):done()
    wait_for(function()
        return session_of(flow, 'small').credits == 1 and session_of(flow, 'big').credits == 1
    end, 'a credit each')
end

-- The flow is the only reader of the ROUTER: control frames and DATA of
-- many peers, many fibers sending to each, no wake-up lost.
g.test_single_reader_under_load = function(cg)
    local flow, ep = new_flow(cg)
    local PEERS, SENDERS, N = 4, 4, 300
    local inboxes = {}
    local got = {}
    for p = 1, PEERS do
        local id = 'p' .. p
        local inbox = new_inbox(cg, flow, ep, id, { window = 3, batch = 2 })
        inboxes[p] = inbox
        got[id] = 0
        fiber.create(function()
            for msg in inbox:messages() do
                got[id] = got[id] + 1
                if got[id] % 7 == 0 then
                    fiber.sleep(0.001)
                end
                msg:done()
            end
        end)
        -- Upstream DATA at the same time.
        fiber.create(function()
            for i = 1, N do
                inbox:send(('%s:%d'):format(id, i), 5)
                if i % 10 == 0 then
                    fiber.yield()
                end
            end
        end)
    end
    local up = 0
    fiber.create(function()
        while up < PEERS * N do
            local peer = flow:recv(5)
            if peer == nil then
                break
            end
            up = up + 1
        end
    end)
    local failures = {}
    local running = PEERS * SENDERS
    for p = 1, PEERS do
        for s = 1, SENDERS do
            fiber.create(function()
                for i = 1, N do
                    local ok, err = flow:send('p' .. p, ('%d:%d'):format(s, i), 5)
                    if not ok then
                        failures[#failures + 1] = tostring(err)
                        break
                    end
                end
                running = running - 1
            end)
        end
    end
    wait_for(function() return running == 0 end, 'the senders', 20)
    t.assert_equals(failures, {})
    wait_for(function()
        for p = 1, PEERS do
            if got['p' .. p] ~= SENDERS * N then
                return false
            end
        end
        return up == PEERS * N
    end, 'every message', 10)
    for p = 1, PEERS do
        t.assert_le(flow:inflight('p' .. p), 3)
    end
end

-- A peer that is gone: EHOSTUNREACH (router_mandatory) ends its session.
g.test_unreachable_ends_session = function(cg)
    local flow, ep = new_flow(cg)
    local inbox = new_inbox(cg, flow, ep, 'gone', { window = 1000 })
    local epoch = inbox:status().epoch
    -- Closed under the inbox: no BYE goes.
    inbox.socket:close(0)
    local result
    wait_for(function()
        result = { flow:send('gone', 'x', 1) }
        return not result[1]
    end, 'a failed send')
    t.assert_equals(failure(result[1], result[2]).code, errno.EHOSTUNREACH)
    t.assert_equals(find_session(flow, 'gone'), nil)
    t.assert_equals(#cg.ended, 1)
    t.assert_equals(cg.ended[1].reason, 'unreachable')
    t.assert_equals(cg.ended[1].epoch, epoch)
    t.assert_equals(failure(flow:send('gone', 'x', 1)).code, errno.ENOTCONN)
end

-- The acknowledgements of a HELLO are lost for a while (a failed control
-- send of the server): the session does not run out of credit for good.
---Whether the reader of the flow waits for room in its recv() queue
---(internal).
---@param flow zmq.credit.Flow
---@return boolean
local function stalled(flow)
    return (rawget(flow, 'state') --[[@as table]]).stalled
end

-- The ROUTER is closed while the reader of the flow waits for room in its
-- queue: the flow closes all the same, and wakes its senders.
g.test_socket_closed_while_stalled = function(cg)
    local flow, ep = new_flow(cg, { queue = 1 }) ---@type zmq.credit.Flow, string
    local inbox = new_inbox(cg, flow, ep, 's', { window = 1 })
    t.assert(flow:send('s', '1', 0))
    local result = fiber.channel(1)
    fiber.create(function() result:put({ flow:send('s', 'waits') }) end)
    assert(inbox:send('a'))
    assert(inbox:send('b'))
    wait_for(function() return stalled(flow) end, 'the stall')
    flow.socket:close(0)
    wait_for(function() return flow:is_closed() end, 'the close')
    t.assert_equals(flow:sessions(), {})
    local r = result:get(5)
    t.assert_not_equals(r, nil, 'the sender woke')
    local err = failure(r[1], r[2])
    t.assert_equals(err.code, errno.ECONNRESET)
    t.assert_equals(err.session_end, 'closed')
end

-- A CREDIT past what the server sent plus the window breaks the protocol:
-- the session ends.
-- An inbox closed before it saw the acknowledgement of its HELLO still
-- ends its session on the server: no lease would.
g.test_close_before_ack_ends_session = function(cg)
    local flow, ep = new_flow(cg, { max_sessions = 1 }) ---@type zmq.credit.Flow, string
    local inproc = helper.inproc('credit')
    assert(flow.socket:bind(inproc))
    local d = assert(cg.ctx:socket('dealer', { connect = inproc, routing_id = 'brief', linger = 0 }))
    local inbox = assert(credit.dealer(d))
    inbox:close() -- before its reader ran
    t.assert_equals(inbox:status().acked, false)
    fiber.sleep(0.2)
    t.assert_equals(find_session(flow, 'brief'), nil)
    new_inbox(cg, flow, ep, 'next')
end

g.test_credit_out_of_range_ends_session = function(cg)
    local flow, ep = new_flow(cg)
    local d = raw_dealer(cg, ep, 'liar')
    fiber.sleep(0.1)
    assert(d:send(control('\1', 'epoch--1', 1)))
    t.assert_equals(recv_control(d), 1)
    t.assert(flow:send('liar', 'x', 1))
    local result = fiber.channel(1)
    fiber.create(function() result:put({ flow:send('liar', 'y') }) end)
    -- Sent 1, window 1: 2 at most.
    assert(d:send(control('\2', 'epoch--1', 5)))
    local r = result:get(5)
    t.assert_not_equals(r, nil, 'the sender woke')
    local err = failure(r[1], r[2])
    t.assert_equals(err.code, errno.ECONNRESET)
    t.assert_equals(err.session_end, 'protocol')
    t.assert_equals(find_session(flow, 'liar'), nil)
    t.assert_equals(cg.ended[1].reason, 'protocol')
    t.assert_equals(d:recv(1), '\0epoch--1x')
    local kind, epoch, reason = recv_control(d)
    t.assert_equals({ kind, epoch, reason }, { 3, 'epoch--1', 'protocol' })
end

-- A stall of the reader pauses the leases: a session keeps the time it
-- had left, no more, no less.
g.test_stall_pauses_lease = function(cg)
    local flow, ep = new_flow(cg, { lease = 1, queue = 1 }) ---@type zmq.credit.Flow, string
    local idle = raw_dealer(cg, ep, 'idle')
    local staller = raw_dealer(cg, ep, 'staller')
    fiber.sleep(0.1)
    assert(idle:send(control('\1', 'epoch--1', 1)))
    t.assert_equals(recv_control(idle), 1)
    fiber.sleep(0.6) -- 0.4 s of the lease left
    local nobody = string.rep('\0', 8)
    assert(staller:send('\0' .. nobody .. 'a'))
    assert(staller:send('\0' .. nobody .. 'b'))
    wait_for(function() return stalled(flow) end, 'the stall')
    fiber.sleep(0.8) -- past the lease, had it run on
    t.assert_not_equals(find_session(flow, 'idle'), nil, 'no expiry in a stall')
    t.assert_equals(flow:recv(1), 'staller')
    t.assert_equals(flow:recv(1), 'staller')
    local resumed = clock.monotonic()
    wait_for(function() return find_session(flow, 'idle') == nil end, 'the expiry')
    local took = clock.monotonic() - resumed
    t.assert_ge(took, 0.2, 'the time left, not none')
    t.assert_lt(took, 0.85, 'the time left, not a whole lease')
end

-- A fiber cancelled before send() sends nothing, though a credit is there.
g.test_cancelled_fiber_does_not_send = function(cg)
    local flow, ep = new_flow(cg)
    local inbox = new_inbox(cg, flow, ep, 'c', { window = 2 })
    local result ---@type any[]?
    fiber.create(function()
        pcall(fiber.self().cancel, fiber.self()) -- raises, the flag stays
        result = { pcall(flow.send, flow, 'c', 'x', 1) }
    end)
    wait_for(function() return result ~= nil end, 'the send')
    ---@cast result any[]
    t.assert_equals(result[1], false)
    t.assert_str_contains(tostring(result[2]), 'cancel')
    t.assert_equals(inbox:recv(0.1), nil)
    t.assert_equals(session_of(flow, 'c').credits, 2)
    t.assert_equals(session_of(flow, 'c').sent, 0)
end

-- on_session_end that closes the flow, on a reset: the new session is not
-- installed after it.
g.test_callback_closes_flow = function(cg)
    local holder = {} ---@type {flow: zmq.credit.Flow}
    local flow, ep = new_flow(cg, {
        on_session_end = function() holder.flow:close() end,
    }) ---@type zmq.credit.Flow, string
    holder.flow = flow
    local d = raw_dealer(cg, ep, 'cb')
    fiber.sleep(0.1)
    assert(d:send(control('\1', 'epoch--1', 1)))
    t.assert_equals(recv_control(d), 1)
    assert(d:send(control('\1', 'epoch--2', 1)))
    wait_for(function() return flow:is_closed() end, 'the close')
    fiber.sleep(0.05)
    t.assert_equals(flow:is_closed(), true)
    t.assert_equals(flow:sessions(), {})
end

g.test_lost_ack_does_not_exhaust_session = function(cg)
    local flow, ep = new_flow(cg)
    local router = flow.socket
    local send_multipart = router.send_multipart
    local dropping, dropped = true, 0
    rawset(router, 'send_multipart', function(self, parts, timeout)
        if dropping and parts[2]:byte(1) == 1 then
            dropped = dropped + 1
            return nil, box.error.new({ type = 'ZMQError', code = errno.ETIMEDOUT,
                op = 'zmq_send', reason = 'zmq_send: dropped by the test' })
        end
        return send_multipart(self, parts, timeout)
    end)
    local d = assert(cg.ctx:socket('dealer', { connect = ep, routing_id = 'lost', linger = 0 }))
    local inbox = assert(credit.dealer(d, { window = 1, batch = 1, interval = 0.05 }))
    table.insert(cg.closers, function() inbox:close() end)
    wait_for(function() return find_session(flow, 'lost') ~= nil end, 'the session')
    local first = fiber.channel(1)
    fiber.create(function() first:put({ flow:send('lost', '1', 5) }) end)
    fiber.sleep(0.2)
    dropping = false
    t.assert_equals(first:get(5), { true })
    t.assert_ge(dropped, 1)
    local msg = assert(inbox:recv(2))
    t.assert_equals(msg.data, '1')
    msg:done()
    for i = 2, 4 do
        t.assert_equals({ flow:send('lost', tostring(i), 2) }, { true }, 'send ' .. i)
        msg = assert(inbox:recv(2))
        t.assert_equals(msg.data, tostring(i))
        msg:done()
    end
end

---The epoch of the first session of an inbox made in a new Tarantool
---process, in hex.
---@return string
local function epoch_of_new_process()
    local popen = require('popen')
    local script = [[
        local zmq = require('zmq')
        local d = zmq.socket('dealer', { linger = 0 })
        local inbox = zmq.credit.dealer(d)
        local e = tostring(inbox:status().epoch)
        io.write((e:gsub('.', function(c) return ('%02x'):format(c:byte()) end)))
        os.exit(0)
    ]]
    local ph = assert(popen.new({ arg[-1], '-e', script }, {
        stdin = popen.opts.DEVNULL,
        stdout = popen.opts.PIPE,
        stderr = popen.opts.DEVNULL,
    }))
    local out = ph:read({ timeout = 10 }) or ''
    ph:wait()
    ph:close()
    return out
end

-- An epoch does not repeat when a process starts again: a dealer that
-- comes back with its routing id starts a new session.
g.test_epochs_differ_across_processes = function()
    local a, b = epoch_of_new_process(), epoch_of_new_process()
    t.assert_equals(#a, 16, 'an epoch of 8 bytes: ' .. a)
    t.assert_not_equals(a, b)
end

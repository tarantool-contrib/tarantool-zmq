-- The queues of the broker (stage 2, authorised as in stage 4) on one
-- instance of luatest's: the roles roles.zmq-broker, roles.zmq-broker-queue
-- and zmq.role of the example's config, the clients of
-- zmq_broker.queue_client in the test process, over CURVE as a principal of every right (ADMIN) or of
-- the rights a test gives. Each test has queues, producers and principals
-- of its own, so the tests run in any order and any number of times on
-- one instance.
local t = require('luatest')
local cbuilder = require('luatest.cbuilder')
local cluster = require('luatest.cluster')
local fiber = require('fiber')
local fio = require('fio')
local zmq = require('zmq')

-- broker/ of the checkout, whose .rocks/ the tests run with, and the
-- benches of examples/broker.
local root = fio.dirname(fio.dirname(fio.abspath(debug.getinfo(1, 'S').source:sub(2))))
local example = fio.pathjoin(fio.dirname(root), 'examples', 'broker')
local queue_client = require('zmq_broker.queue_client')

local g = t.group('broker_queue')

local seq = 0

---A name no other test (nor repeat of a test) uses.
---@param prefix string
---@return string
local function unique(prefix)
    seq = seq + 1
    return ('%s-%s-%d'):format(prefix, tostring(fiber.time64()), seq)
end

---A free tcp port of 127.0.0.1 from 20000 to 28999, from a random base.
---@return number
local function free_port()
    local ctx = zmq.context()
    local r = require('digest').urandom(2)
    local port = 20000 + (r:byte(1) * 256 + r:byte(2)) % 9000
    while true do
        local s = ctx:socket('pull', { bind = 'tcp://127.0.0.1:' .. port, linger = 0 })
        if s ~= nil then
            s:close(0)
            break
        end
        port = 20000 + (port - 20000 + 1) % 9000
    end
    ctx:term(0)
    return port
end

---A CURVE keypair, Z85.
---@return string public
---@return string secret
local function keypair()
    local public, secret = zmq.curve_keypair()
    assert(public, secret)
    return public --[[@as string]], secret --[[@as string]]
end

-- The principal of the tests of stage 2: every right.
local ADMIN = 'stage2'

---A client over CURVE of the principal of `opts.keys` ({public, secret}),
---ADMIN's by default.
---@param cg table
---@param opts? {timeout?: number, retries?: integer, keys?: string[]}
---@return queue.Client
local function new_client(cg, opts)
    opts = opts or {}
    local keys = opts.keys or cg.admin_keys
    local c = assert(queue_client.new({ connect = cg.endpoint, context = cg.ctx,
        timeout = opts.timeout, retries = opts.retries,
        server_key = cg.server_public, public_key = keys[1], secret_key = keys[2] }))
    table.insert(cg.clients, c)
    return c
end

---Add a principal of new keys with `rights`: its keys {public, secret}.
---@param cg table
---@param rights table
---@return string[]
local function new_principal(cg, rights)
    local public, secret = keypair()
    cg.server:exec(function(n, k, r)
        require('zmq_broker.authz').put(n, k, r)
    end, { unique('principal'), public, rights })
    return { public, secret }
end

local BASE_CFG = { expiry_interval = 0.05 }

---Set the policy of `queues` (names to policies) on the server, and the
---interval of the expiry fiber (BASE_CFG's by default).
---@param cg table
---@param queues table<string, table>
---@param interval? number
local function set_policies(cg, queues, interval)
    cg.server:exec(function(cfg, q, i)
        cfg.queues = q
        cfg.expiry_interval = i or cfg.expiry_interval
        require('zmq_broker.queue').apply(cfg)
    end, { BASE_CFG, queues, interval })
end

---The state, token and `at` of a message on the server.
---@param cg table
---@param msg_id integer
---@return {state: string, token: string?, at: number, now: number}
local function row(cg, msg_id)
    return cg.server:exec(function(id)
        local tuple = box.space.broker_queue:get(id)
        return { state = tuple.state, token = tuple.token, at = tuple.at,
            now = require('fiber').time() }
    end, { msg_id })
end

g.before_all(function(cg)
    cg.endpoint = 'tcp://127.0.0.1:' .. free_port()
    cg.server_public, cg.server_secret = keypair()
    cg.admin_keys = { keypair() }
    local config = cbuilder:new()
        :set_global_option('database.use_mvcc_engine', true)
        :set_global_option('roles', { 'roles.zmq-broker', 'roles.zmq-broker-queue', 'zmq.role' })
        :set_global_option('roles_cfg', {
            ['roles.zmq-broker'] = { retention = { interval = 0.05 }, workers = 32 },
            ['roles.zmq-broker-queue'] = BASE_CFG,
            ['zmq.role'] = {
                context = { name = 'broker' },
                sockets = { broker = { type = 'router', bind = cg.endpoint, options = {
                    curve_server = true, curve_secretkey = cg.server_secret,
                } } },
            },
        })
        :use_group('g')
        :use_replicaset('r')
        :add_instance('broker', {})
        :config()
    cg.cluster = cluster:new(config, {}, { auto_cleanup = false })
    cg.cluster:start()
    cg.server = cg.cluster.broker
    cg.server:exec(function(name, k)
        require('zmq_broker.authz').put(name, k, { produce = true, consume = true, groups = true,
            queues = { produce = true, consume = true } })
    end, { ADMIN, cg.admin_keys[1] })
end)

g.after_all(function(cg)
    cg.cluster:drop()
end)

g.before_each(function(cg)
    cg.ctx = zmq.context({ linger = 0 })
    cg.clients = {}
end)

g.after_each(function(cg)
    for _, c in ipairs(cg.clients) do
        c:close()
    end
    cg.ctx:term(0)
    cg.server:exec(function(cfg)
        local queue = require('zmq_broker.queue')
        queue.test_hooks.drop_reply = nil
        queue.test_hooks.before_commit = nil
        queue.apply(cfg)
    end, { BASE_CFG })
end)

-- ACK, NACK, NACK with a delay, and the redelivery after a NACK.
g.test_ack_nack_redelivery = function(cg)
    local c = new_client(cg)
    local q, p = unique('q'), unique('p')
    local id1 = c:put(q, p, 1, 'a')
    local id2 = c:put(q, p, 2, 'b')
    t.assert_not_equals(id1, id2)

    local m = assert(c:take(q))
    t.assert_covers(m, { msg_id = id1, payload = 'a', attempt = 1 })
    t.assert_equals({ c:ack(m.token) }, { true, false })
    -- A retry of the ACK, its reply lost: done already.
    t.assert_equals({ c:ack(m.token) }, { true, true })
    local _, err = c:nack(m.token)
    t.assert_covers(err, { code = 'STALE_TOKEN' })

    local m2 = assert(c:take(q))
    t.assert_covers(m2, { msg_id = id2, payload = 'b', attempt = 1 })
    t.assert_equals({ c:take(q) }, {})
    t.assert_equals({ c:nack(m2.token) }, { true, false })
    -- Redelivered, with a new token.
    local m3 = assert(c:take(q))
    t.assert_covers(m3, { msg_id = id2, payload = 'b', attempt = 2 })
    t.assert_not_equals(m3.token, m2.token)
    _, err = c:ack(m2.token)
    t.assert_covers(err, { code = 'STALE_TOKEN' })

    -- NACK with a delay: not ready before it.
    t.assert_equals({ c:nack(m3.token, 0.3) }, { true, false })
    local t0 = fiber.clock()
    t.assert_equals({ c:take(q) }, {})
    local m4
    t.helpers.retrying({ timeout = 5, delay = 0.02 }, function()
        m4 = c:take(q)
        t.assert(m4)
    end)
    t.assert_ge(fiber.clock() - t0, 0.25)
    t.assert_covers(m4, { msg_id = id2, attempt = 3 })
    t.assert_equals({ c:ack(m4.token) }, { true, false })
    t.assert_equals({ c:take(q) }, {})

    -- An unknown token, and tokens that are not tokens.
    _, err = c:ack(string.rep('0', 32))
    t.assert_covers(err, { code = 'STALE_TOKEN' })
    _, err = c:ack('nope')
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    _, err = c:nack(m4.token, 1 / 0)
    t.assert_covers(err, { code = 'BAD_REQUEST', message = 'NACK: delay must be a finite number of seconds >= 0' })
    _, err = c:nack(m4.token, -1)
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    local _, rerr = c.client:request('TAKE', q, 'extra')
    t.assert_covers(rerr, { code = 'BAD_REQUEST' })
    _, rerr = c.client:request('PUT', q, p, 2 ^ 53, 'x')
    t.assert_covers(rerr, { code = 'BAD_REQUEST' })
    _, rerr = c.client:request('PUT', string.rep('x', 252), p, 1, 'x')
    t.assert_covers(rerr, { code = 'BAD_REQUEST' })

    -- The streams of stage 1 share the endpoint.
    t.assert_equals({ c.client:publish(unique('t'), 0, p, 1, 'x') }, { 0, false })
end

-- A late ACK, after the visibility timeout and a redelivery, is refused;
-- so is one after the timeout and before the redelivery.
g.test_late_ack_refused = function(cg)
    local q, p = unique('q'), unique('p')
    set_policies(cg, { [q] = { visibility_timeout = 0.2 } })
    local c = new_client(cg)
    local id = c:put(q, p, 1, 'a')
    local first = assert(c:take(q))
    t.assert_covers(first, { msg_id = id, attempt = 1 })
    -- The expiry fiber made it ready again: not acknowledged by the old
    -- token, though no one holds it.
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.server:exec(function(msg_id)
            return box.space.broker_queue:get(msg_id).state
        end, { id }), 'ready')
    end)
    local _, err = c:ack(first.token)
    t.assert_covers(err, { code = 'STALE_TOKEN' })
    local second = assert(c:take(q))
    t.assert_covers(second, { msg_id = id, attempt = 2 })
    _, err = c:ack(first.token)
    t.assert_covers(err, { code = 'STALE_TOKEN' })
    _, err = c:nack(first.token)
    t.assert_covers(err, { code = 'STALE_TOKEN' })
    t.assert_equals({ c:ack(second.token) }, { true, false })
    -- Acknowledged: not delivered again, after its timeout too.
    fiber.sleep(0.3)
    t.assert_equals({ c:take(q) }, {})
end

-- The visibility timeout ends a delivery at its deadline, not at the next
-- pass of the expiry fiber: past the deadline, ACK and NACK are refused
-- while the row is still taken. An ACK done in time is still answered as
-- done when it is sent again after the deadline.
g.test_ack_nack_past_deadline = function(cg)
    local q, p = unique('q'), unique('p')
    set_policies(cg, { [q] = { visibility_timeout = 0.1 } }, 60)
    local c = new_client(cg)
    local id1 = assert(c:put(q, p, 1, 'a'))
    local id2 = assert(c:put(q, p, 2, 'b'))
    local id3 = assert(c:put(q, p, 3, 'c'))
    local m1 = assert(c:take(q))
    local m2 = assert(c:take(q))
    local m3 = assert(c:take(q))
    t.assert_equals({ m1.msg_id, m2.msg_id, m3.msg_id }, { id1, id2, id3 })
    t.assert_equals({ c:ack(m3.token) }, { true, false })
    fiber.sleep(0.2)
    -- No pass of the expiry fiber since: the rows are still taken.
    t.assert_covers(row(cg, id1), { state = 'taken', token = m1.token })
    local _, err = c:ack(m1.token)
    t.assert_covers(err, { code = 'STALE_TOKEN' })
    _, err = c:nack(m2.token)
    t.assert_covers(err, { code = 'STALE_TOKEN' })
    t.assert_equals({ c:ack(m3.token) }, { true, true })
    -- The refusals changed nothing; the expiry fiber makes the rows ready.
    t.assert_covers(row(cg, id1), { state = 'taken', token = m1.token })
    t.assert_covers(row(cg, id2), { state = 'taken', token = m2.token })
    set_policies(cg, { [q] = { visibility_timeout = 0.1 } })
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(row(cg, id2).state, 'ready')
    end)
    t.assert_covers(assert(c:take(q)), { msg_id = id1, attempt = 2 })
    t.assert_covers(assert(c:take(q)), { msg_id = id2, attempt = 2 })
end

-- The expiry of a delivery races an ACK, then a NACK, of it: both read the
-- row taken and change it, and each waits at a barrier before its commit
-- until the other has come. One of them commits; the other is aborted by
-- the conflict, runs again and finds the row changed. There is one outcome:
-- the row is in the state of the one that won, under the token of the
-- delivery, and the reply says which.
g.test_expiry_races_ack_nack = function(cg)
    for _, op in ipairs({ 'ACK', 'NACK' }) do
        local q, p = unique('q'), unique('p')
        set_policies(cg, { [q] = { visibility_timeout = 0.3 } })
        local c = new_client(cg, { timeout = 10, retries = 0 })
        local id = assert(c:put(q, p, 1, 'a'))
        cg.server:exec(function(msg_id, name)
            local queue = require('zmq_broker.queue')
            ---@type {arrived: integer, cond: any, conflicts: integer}
            local race = { arrived = 0, cond = require('fiber').cond(),
                conflicts = queue.conflicts }
            package.loaded['test.queue_race'] = race
            queue.test_hooks.before_commit = function(o, reply)
                if reply.msg_id ~= msg_id or (o ~= name and o ~= 'EXPIRE') or
                    race.arrived >= 2 then
                    return
                end
                local arrived = race.arrived + 1 ---@type integer
                race.arrived = arrived
                if arrived >= 2 then
                    race.cond:broadcast()
                else
                    race.cond:wait(5)
                end
            end
        end, { id, op })
        local m = assert(c:take(q))
        local ok, res
        if op == 'ACK' then
            ok, res = c:ack(m.token)
        else
            ok, res = c:nack(m.token, 10)
        end
        local race = cg.server:exec(function()
            ---@type {arrived: integer, conflicts: integer}
            local r = package.loaded['test.queue_race']
            package.loaded['test.queue_race'] = nil
            require('zmq_broker.queue').test_hooks.before_commit = nil
            return { arrived = r.arrived, conflicts = require('zmq_broker.queue').conflicts - r.conflicts }
        end)
        t.assert_equals(race.arrived, 2, op .. ': both came to the barrier')
        t.assert_ge(race.conflicts, 1, op .. ': the loser conflicted')
        local r = row(cg, id)
        t.assert_equals(r.token, m.token, op)
        if ok then
            -- The ACK or NACK won; the expiry, run again, left the row.
            if op == 'ACK' then
                t.assert_equals(r.state, 'acked')
            else
                t.assert_equals(r.state, 'ready')
                t.assert_gt(r.at, r.now + 5, 'NACK: ready after its delay')
            end
        else
            -- The expiry won: the row is ready now, the ACK or NACK refused.
            t.assert_covers(res, { code = 'STALE_TOKEN' }, op)
            t.assert_equals(r.state, 'ready', op)
            t.assert_le(r.at, r.now, op .. ': ready since the expiry')
        end
    end
end

-- After max_attempts deliveries, by NACK or by the visibility timeout, the
-- message moves to <queue>.dlq, with its msg_id and payload; a DLQ keeps
-- its messages for good.
g.test_dlq = function(cg)
    local q, p = unique('q'), unique('p')
    local dlq = q .. '.dlq'
    set_policies(cg, {
        [q] = { visibility_timeout = 0.1, max_attempts = 3 },
        [dlq] = { visibility_timeout = 0.1, max_attempts = 1 },
    })
    local c = new_client(cg)
    local by_nack = c:put(q, p, 1, 'nacked')
    for attempt = 1, 3 do
        local m = assert(c:take(q))
        t.assert_covers(m, { msg_id = by_nack, attempt = attempt })
        t.assert_equals({ c:nack(m.token) }, { true, attempt == 3 })
    end
    t.assert_equals({ c:take(q) }, {})
    local d = assert(c:take(dlq))
    t.assert_covers(d, { msg_id = by_nack, payload = 'nacked', attempt = 1 })
    t.assert_equals({ c:ack(d.token) }, { true, false })

    -- By the timeout: the consumer takes it and never answers.
    local by_timeout = c:put(q, p, 2, 'expired')
    local attempts = 0
    t.helpers.retrying({ timeout = 10, delay = 0.02 }, function()
        local m = c:take(q)
        if m ~= nil then
            attempts = attempts + 1
            t.assert_covers(m, { msg_id = by_timeout, attempt = attempts })
        end
        t.assert_equals(attempts, 3)
    end)
    local m
    t.helpers.retrying({ timeout = 5, delay = 0.02 }, function()
        m = c:take(dlq)
        t.assert(m)
    end)
    t.assert_covers(m, { msg_id = by_timeout, payload = 'expired', attempt = 1 })
    t.assert_equals({ c:take(q) }, {})
    -- In the DLQ, max_attempts = 1 does not move it on: it is redelivered.
    t.assert_equals({ c:nack(m.token) }, { true, false })
    t.assert_covers(c:take(dlq), { msg_id = by_timeout, attempt = 2 })
    -- A retry of the PUT finds it in the DLQ: the same msg_id.
    t.assert_equals({ c:put(q, p, 2, 'expired') }, { by_timeout, true })
end

-- The longest base name, 251 bytes, has a DLQ of 255 bytes: its messages
-- move there and are taken and acknowledged from there. Longer names are a
-- DLQ's or nothing.
g.test_dlq_longest_name = function(cg)
    local p = unique('p')
    local q = unique('q')
    q = q .. ('x'):rep(251 - #q)
    local dlq = q .. '.dlq'
    t.assert_equals({ #q, #dlq }, { 251, 255 })
    set_policies(cg, { [q] = { max_attempts = 1 } })
    local c = new_client(cg)
    local id = assert(c:put(q, p, 1, 'a'))
    local m = assert(c:take(q))
    t.assert_equals({ c:nack(m.token) }, { true, true })
    local d, err = c:take(dlq)
    t.assert_equals(err, nil)
    t.assert_covers(d, { msg_id = id, payload = 'a', attempt = 1 })
    t.assert_equals({ c:ack(assert(d).token) }, { true, false })
    -- Deduplication by the PUT's queue, after the move.
    t.assert_equals({ c:put(q, p, 1, 'a') }, { id, true })
    local _
    _, err = c:put(dlq, p, 1, 'a')
    t.assert_covers(err, { code = 'SEQ_CONFLICT', seq = 1 })
    -- A DLQ's name may be put to directly, up to 255 bytes; any other name
    -- is 251 bytes at most.
    t.assert_equals({ c:take(dlq) }, {})
    _, err = c:put(q .. 'y', p, 2, 'a')
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    _, err = c:take(q .. 'y')
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    _, err = c:take(dlq .. 'y')
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    _, err = c:take(('x'):rep(252) .. '.dlq')
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    t.assert(c:put(('z'):rep(251) .. '.dlq', p, 3, 'a'))
end

-- A consumer dies holding messages: they come back after the visibility
-- timeout, to another consumer, and the dead one's tokens are stale.
g.test_consumer_dies = function(cg)
    local q, p = unique('q'), unique('p')
    set_policies(cg, { [q] = { visibility_timeout = 0.5 } })
    local producer = new_client(cg)
    local ids = {}
    for i = 1, 3 do
        ids[i] = producer:put(q, p, i, 'm' .. i)
    end
    local dead = new_client(cg)
    local tokens = {}
    local t0 = fiber.clock()
    for i = 1, 3 do
        local m = assert(dead:take(q))
        t.assert_covers(m, { msg_id = ids[i], attempt = 1 })
        tokens[i] = m.token
    end
    dead:close()
    local other = new_client(cg)
    t.assert_equals({ other:take(q) }, {})
    local got = {}
    t.helpers.retrying({ timeout = 10, delay = 0.02 }, function()
        local m = other:take(q)
        if m ~= nil then
            t.assert_equals(m.attempt, 2)
            got[#got + 1] = m
        end
        t.assert_equals(#got, 3)
    end)
    t.assert_ge(fiber.clock() - t0, 0.45)
    table.sort(got, function(a, b) return a.msg_id < b.msg_id end)
    for i = 1, 3 do
        t.assert_equals(got[i].msg_id, ids[i])
        t.assert_equals(got[i].payload, 'm' .. i)
        local _, err = other:ack(tokens[i])
        t.assert_covers(err, { code = 'STALE_TOKEN' })
        t.assert_equals({ other:ack(got[i].token) }, { true, false })
    end
    t.assert_equals({ other:take(q) }, {})
end

-- Several clients, several fibers each, take and ACK from one queue while
-- every transaction yields before its commit, so that takes overlap: no
-- message is delivered twice, every one is delivered.
g.test_concurrent_consumers = function(cg)
    local q, p = unique('q'), unique('p')
    local TOTAL = 150
    local c = new_client(cg)
    for i = 1, TOTAL do
        assert(c:put(q, p, i, 'm' .. i))
    end
    local conflicts = cg.server:exec(function()
        local queue = require('zmq_broker.queue')
        queue.test_hooks.before_commit = function(op)
            if op == 'TAKE' then
                package.loaded.fiber.sleep(math.random() * 0.002)
            end
        end
        return queue.conflicts
    end)
    local CLIENTS, FIBERS = 3, 4
    local seen, failures, done = {}, {}, 0
    for _ = 1, CLIENTS do
        local consumer = new_client(cg, { timeout = 5 })
        for _ = 1, FIBERS do
            fiber.create(function()
                while #failures == 0 do
                    local m, err = consumer:take(q)
                    if m == nil and err == nil then
                        break
                    elseif m == nil then
                        -- CONFLICT: MAX_TRIES conflicts in a row, nothing
                        -- taken; any other error fails the test.
                        if err ~= nil and err.code ~= 'CONFLICT' then
                            table.insert(failures, err)
                        end
                    else
                        table.insert(seen, m.msg_id)
                        local ok, aerr = consumer:ack(m.token)
                        if not ok then
                            table.insert(failures, aerr)
                        end
                    end
                end
                done = done + 1
            end)
        end
    end
    t.helpers.retrying({ timeout = 30 }, function()
        t.assert_equals(done, CLIENTS * FIBERS)
    end)
    t.assert_equals(failures, {})
    t.assert_equals(#seen, TOTAL)
    local once = {}
    for _, id in ipairs(seen) do
        t.assert_equals(once[id], nil, 'delivered twice: ' .. id)
        once[id] = true
    end
    t.assert_equals({ c:take(q) }, {})
    -- Takes did overlap: some of them read the same message and MVCC
    -- aborted all but one.
    local after = cg.server:exec(function()
        return require('zmq_broker.queue').conflicts
    end)
    t.assert_gt(after, conflicts)
end

-- The PUT is committed, its reply lost: the retry of the client, with the
-- same (producer_id, seq), gets the same msg_id, and the message is queued
-- once.
g.test_put_reply_lost = function(cg)
    local q, p = unique('q'), unique('p')
    cg.server:exec(function(id)
        local queue = require('zmq_broker.queue')
        local dropped = 0
        queue.test_hooks.drop_reply = function(request, reply)
            if request[2] == 'PUT' and request[4] == id and reply.ok and dropped < 2 then
                dropped = dropped + 1
                return true
            end
            return false
        end
    end, { p })
    local c = new_client(cg, { timeout = 0.2, retries = 3 })
    local other = c:put(q, unique('p'), 1, 'x')
    -- The first attempt is committed and its reply lost, so is that of
    -- the second; the third gets the msg_id of the first.
    local id, duplicate = c:put(q, p, 7, 'payload')
    t.assert_equals(duplicate, true)
    t.assert_covers(c:take(q), { msg_id = other })
    t.assert_covers(c:take(q), { msg_id = id, payload = 'payload' })
    t.assert_equals({ c:take(q) }, {})
    -- With no retries, the outcome is unknown; a later PUT tells it.
    cg.server:exec(function()
        require('zmq_broker.queue').test_hooks.drop_reply = function() return true end
    end)
    local c0 = new_client(cg, { timeout = 0.1, retries = 0 })
    local id8, err = c0:put(q, p, 8, 'next')
    t.assert_equals(id8, nil)
    -- The request was sent, so its outcome is unknown (stage 1's client).
    t.assert_equals(err, { code = 'TIMEOUT', unknown = true })
    cg.server:exec(function()
        require('zmq_broker.queue').test_hooks.drop_reply = nil
    end)
    id8 = c0:put(q, p, 8, 'next')
    t.assert_equals({ c0:put(q, p, 8, 'next') }, { id8, true })
    -- The same seq with another payload or queue is refused.
    local _
    _, err = c:put(q, p, 7, 'other')
    t.assert_covers(err, { code = 'SEQ_CONFLICT', seq = 7 })
    _, err = c:put(unique('q'), p, 7, 'payload')
    t.assert_covers(err, { code = 'SEQ_CONFLICT', seq = 7 })
end

-- A delivery keeps the policy of its TAKE: a change of the policy while it
-- is out applies from the next TAKE on, to max_attempts and
-- acked_retention as to visibility_timeout.
g.test_policy_snapshot = function(cg)
    local q, p = unique('q'), unique('p')
    set_policies(cg, { [q] = { max_attempts = 5, acked_retention = 60 } })
    local c = new_client(cg)
    local id1 = assert(c:put(q, p, 1, 'a'))
    local id2 = assert(c:put(q, p, 2, 'b'))
    local m1 = assert(c:take(q))
    local m2 = assert(c:take(q))
    t.assert_equals({ m1.msg_id, m2.msg_id }, { id1, id2 })
    set_policies(cg, { [q] = { max_attempts = 1, acked_retention = 0.1 } })
    -- Attempt 1 of 5, as when it was taken: not to the DLQ.
    t.assert_equals({ c:nack(m1.token) }, { true, false })
    -- Kept 60 s, as when it was taken.
    t.assert_equals({ c:ack(m2.token) }, { true, false })
    local r = row(cg, id2)
    t.assert_equals(r.state, 'acked')
    t.assert_gt(r.at, r.now + 30)
    fiber.sleep(0.3)
    t.assert_equals(row(cg, id2).state, 'acked')
    -- Taken again: the new policy, attempt 2 of 1.
    local again = assert(c:take(q))
    t.assert_covers(again, { msg_id = id1, attempt = 2 })
    t.assert_equals({ c:nack(again.token) }, { true, true })
end

-- Acknowledged messages are kept for acked_retention: until then a retry
-- of the PUT or of the ACK finds them; after it, they are gone.
g.test_acked_retention = function(cg)
    local q, p = unique('q'), unique('p')
    set_policies(cg, { [q] = { acked_retention = 0.3 } })
    local c = new_client(cg)
    local id = c:put(q, p, 1, 'a')
    local m = assert(c:take(q))
    t.assert_equals({ c:ack(m.token) }, { true, false })
    t.assert_equals({ c:put(q, p, 1, 'a') }, { id, true })
    t.assert_equals({ c:take(q) }, {})
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.server:exec(function(msg_id)
            return box.space.broker_queue:get(msg_id)
        end, { id }), nil)
    end)
    local _, err = c:ack(m.token)
    t.assert_covers(err, { code = 'STALE_TOKEN' })
    -- Deduplication is gone with the message: a new one.
    local again = c:put(q, p, 1, 'a')
    t.assert_not_equals(again, id)
end

-- The config is checked as a whole before any policy changes; integers
-- come as msgpack uint64 cdata too.
g.test_config_and_integers = function(cg)
    local q = unique('q')
    set_policies(cg, { [q] = { visibility_timeout = 7 } })
    cg.server:exec(function(base, name, admin, producer)
        local queue = require('zmq_broker.queue')
        local bad = {
            { expiry_interval = 0 },
            { expiry_interval = 0 / 0 },
            { expiry_interval = 1 / 0 },
            { default = { visibility_timeout = -1 } },
            { default = { acked_retention = 1 / 0 } },
            { default = { max_attempts = 1.5 } },
            { default = { visibility_timeout = 0 / 0 } },
            { default = { nope = 1 } },
            { queues = { [name] = { max_attempts = 0 } } },
            { queues = { [''] = {} } },
            { nope = true },
            -- A valid policy, then an invalid one: neither is taken.
            { queues = { [name] = { visibility_timeout = 1 }, other = { max_attempts = -1 } } },
        }
        for _, cfg in ipairs(bad) do
            t.assert_error(function() queue.validate(cfg) end)
            t.assert_error(function() queue.apply(cfg) end)
        end
        queue.validate({ default = { max_attempts = 3ULL }, expiry_interval = 0.5 })
        admin = require('zmq_broker.authz').metadata(admin)
        -- The policy set before is still in force.
        local reply = assert(queue.handle({ 1, 'PUT', name, producer, 1ULL, 'x' }, admin))
        t.assert_covers(reply, { id = 1, ok = true, duplicate = false })
        reply = assert(queue.handle({ 2, 'TAKE', name }, admin))
        t.assert_covers(reply, { ok = true, msg_id = reply.msg_id })
        local tuple = box.space.broker_queue:get(reply.msg_id)
        t.assert_almost_equals(tuple.at - require('fiber').time(), 7, 1)
        reply = assert(queue.handle({ 3, 'NACK', reply.token, 0ULL }, admin))
        t.assert_covers(reply, { ok = true, dlq = false })
        t.assert_covers(queue.handle({ 4, 'PUT', name, producer, 1ULL, 'x' }, admin),
            { ok = true, duplicate = true })
        t.assert_covers(queue.handle({ 5, 'PUT', name, producer, 2ULL ^ 53, 'x' }, admin),
            { ok = false, code = 'BAD_REQUEST' })
        t.assert_covers(queue.handle({ 6, 'PUT', name, producer, -1LL, 'x' }, admin),
            { ok = false, code = 'BAD_REQUEST' })
        queue.apply(base)
    end, { BASE_CFG, q, ADMIN, unique('p') })
end

-- Stage 4: the right to a queue. PUT needs produce on the queue, TAKE
-- consume; a right to a topic of the same name is none to the queue.
g.test_queue_forbidden = function(cg)
    local q, other = unique('q'), unique('q')
    local c = new_client(cg, { keys = new_principal(cg, {
        produce = { q }, consume = { q }, queues = { produce = { q } },
    }) })
    t.assert_not_equals(c:put(q, unique('p'), 1, 'a'), nil)
    local _, err = c:put(other, unique('p'), 1, 'b')
    t.assert_covers(err, { code = 'FORBIDDEN' })
    -- produce is not consume.
    err = select(2, c:take(q))
    t.assert_covers(err, { code = 'FORBIDDEN' })
    -- The topic rights of the same name give nothing on the queue.
    local topics = new_client(cg, { keys = new_principal(cg, {
        produce = { other }, consume = { other },
    }) })
    err = select(2, topics:put(other, unique('p'), 1, 'b'))
    t.assert_covers(err, { code = 'FORBIDDEN' })
    err = select(2, topics:take(q))
    t.assert_covers(err, { code = 'FORBIDDEN' })
    -- Nothing was put to `other`; `q` holds the message of c.
    local admin = new_client(cg)
    t.assert_equals({ admin:take(other) }, {})
    t.assert_covers(admin:take(q) or {}, { payload = 'a' })
end

-- The dedup key of a PUT is (principal, producer_id, seq): two principals
-- with the same producer id and seq put two messages, and each retry gets
-- its own msg_id back.
g.test_queue_producer_ids_per_principal = function(cg)
    local q = unique('q')
    local rights = { queues = { produce = { q } } }
    local a = new_client(cg, { keys = new_principal(cg, rights) })
    local b = new_client(cg, { keys = new_principal(cg, rights) })
    local ida = assert(a:put(q, 'p', 1, 'from a'))
    local idb = assert(b:put(q, 'p', 1, 'from b'))
    t.assert_not_equals(ida, idb)
    t.assert_equals({ a:put(q, 'p', 1, 'from a') }, { ida, true })
    t.assert_equals({ b:put(q, 'p', 1, 'from b') }, { idb, true })
    local admin = new_client(cg)
    local m1, m2 = assert(admin:take(q)), assert(admin:take(q))
    t.assert_items_equals({ m1.payload, m2.payload }, { 'from a', 'from b' })
end

-- ACK and NACK by a principal other than the one that took the message:
-- refused without consume on the queue (and the delivery goes on), done
-- with it. A token is a bearer capability within the right.
g.test_token_of_another_principal = function(cg)
    local q = unique('q')
    assert(new_client(cg):put(q, unique('p'), 1, 'a'))
    local taker = new_client(cg, { keys = new_principal(cg, { queues = { consume = { q } } }) })
    local m = assert(taker:take(q))
    local stranger = new_client(cg, { keys = new_principal(cg, {
        consume = true, queues = { produce = { q }, consume = { unique('q') } },
    }) })
    local _, err = stranger:ack(m.token)
    t.assert_covers(err, { code = 'FORBIDDEN' })
    _, err = stranger:nack(m.token)
    t.assert_covers(err, { code = 'FORBIDDEN' })
    t.assert_equals(row(cg, m.msg_id).state, 'taken')
    -- A token of no message is STALE_TOKEN, whatever the rights.
    _, err = stranger:ack(('0'):rep(32))
    t.assert_covers(err, { code = 'STALE_TOKEN' })
    local peer = new_client(cg, { keys = new_principal(cg, { queues = { consume = { q } } }) })
    t.assert_equals({ peer:ack(m.token) }, { true, false })
    t.assert_equals(row(cg, m.msg_id).state, 'acked')
    -- The taker's retry of the ACK finds it done.
    t.assert_equals({ taker:ack(m.token) }, { true, true })
end

-- The bench of the queues, run as a user would: a process of its own,
-- with a relative DIR. No broker of luatest's is needed.
local gb = t.group('broker_queue_bench')

---The tarantool this process runs, to run another: arg[-1], looked up in
---PATH when it is a bare name; /proc/self/exe of Linux else.
---@return string?
local function tarantool()
    local exe = arg[-1]
    if exe ~= nil and not exe:find('/') then
        for dir in (os.getenv('PATH') or ''):gmatch('[^:]+') do
            local path = fio.pathjoin(dir, exe)
            if fio.path.is_file(path) then
                exe = path
                break
            end
        end
    end
    if exe ~= nil and exe:find('/') and fio.path.is_file(exe) then
        return fio.abspath(exe)
    end
    return fio.readlink('/proc/self/exe')
end

-- DIR relative to the current directory, which holds other files: the
-- bench runs, makes its directory in DIR and removes that one alone.
gb.test_relative_dir = function()
    local popen = require('popen')
    local clock = require('clock')
    local cwd = assert(fio.tempdir())
    local parent = fio.pathjoin(cwd, 'parent')
    assert(fio.mkdir(parent))
    local marker = fio.pathjoin(parent, 'marker')
    local f = assert(fio.open(marker, { 'O_CREAT', 'O_WRONLY' }, tonumber('644', 8)))
    f:write('keep')
    f:close()
    local exe = assert(tarantool(), 'no tarantool to run')
    -- The modules of .rocks/ of broker/ (zmq and zmq_broker), for the bench
    -- to find from another directory.
    -- The rest of the environment is this process's: LD_PRELOAD and
    -- ASAN_OPTIONS of a sanitized run among it, without which the
    -- instrumented module fails to load in the bench.
    ---@diagnostic disable-next-line: need-check-nil
    local env = os.environ()
    env.LUA_PATH = ('%s/.rocks/share/tarantool/?.lua;%s/.rocks/share/tarantool/?/init.lua;;')
        :format(root, root)
    -- lib.dylib on macOS.
    env.LUA_CPATH = ('%s/.rocks/lib/tarantool/?.so;%s/.rocks/lib/tarantool/?.dylib;;')
        :format(root, root)
    -- popen has no option for stderr into the pipe of stdout: the shell
    -- joins them, for a failure to show what the bench wrote there.
    local ph = assert(popen.new({ '/bin/sh', '-c', 'cd "$1" && exec "$2" "$3" "$4" "$5" 2>&1',
        'sh', cwd, exe, fio.pathjoin(example, 'queue_bench.lua'), 'parent', '0.05' }, {
        stdin = popen.opts.DEVNULL, stdout = popen.opts.PIPE,
        env = env,
    }))
    local deadline = clock.monotonic() + 120
    local out = {}
    while clock.monotonic() < deadline do
        local chunk = ph:read({ timeout = deadline - clock.monotonic() })
        if chunk == nil or chunk == '' then
            break
        end
        out[#out + 1] = chunk
    end
    local status = ph:wait({ timeout = math.max(0.1, deadline - clock.monotonic()) })
    if status == nil then
        ph:signal(popen.signal.SIGKILL)
        ph:wait()
    end
    ph:close()
    local output = table.concat(out)
    local left = fio.listdir(parent)
    fio.rmtree(cwd)
    local code ---@type integer?
    if status ~= nil then
        code = status.exit_code
    end
    t.fail_if(code ~= 0, 'the bench failed:\n' .. output)
    t.assert_str_contains(output, 'wal.mode = fsync')
    -- What each number measures is in its label; the WAL writes are
    -- counted where /proc tells them.
    t.assert_str_contains(output, 'end to end, PUT to TAKE reply')
    if fio.path.is_dir('/proc/self/task') then
        t.assert_str_contains(output, 'msg/WAL-thread write syscall')
    end
    t.assert_equals(left, { 'marker' }, output)
end

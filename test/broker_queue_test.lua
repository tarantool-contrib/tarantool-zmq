-- The queues of examples/broker (stage 2) on one instance of luatest's:
-- the roles broker, queue and zmq.role of the example's config, the
-- clients of examples/broker/queue_client.lua in the test process. Each
-- test has queues and producers of its own, so the tests run in any order
-- and any number of times on one instance.
local t = require('luatest')
local cbuilder = require('luatest.cbuilder')
local cluster = require('luatest.cluster')
local fiber = require('fiber')
local fio = require('fio')
local zmq = require('zmq')

local root = fio.dirname(fio.dirname(fio.abspath(debug.getinfo(1, 'S').source:sub(2))))
local example = fio.pathjoin(root, 'examples', 'broker')
---@diagnostic disable-next-line: inject-field
package.path = example .. '/?.lua;' .. package.path
local queue_client = require('queue_client')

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

---@param cg table
---@param opts? {timeout?: number, retries?: integer}
---@return queue.Client
local function new_client(cg, opts)
    opts = opts or {}
    local c = assert(queue_client.new({ connect = cg.endpoint, context = cg.ctx,
        timeout = opts.timeout, retries = opts.retries }))
    table.insert(cg.clients, c)
    return c
end

local BASE_CFG = { expiry_interval = 0.05 }

---Set the policy of `queues` (names to policies) on the server.
---@param cg table
---@param queues table<string, table>
local function set_policies(cg, queues)
    cg.server:exec(function(cfg, q)
        cfg.queues = q
        require('queue').apply(cfg)
    end, { BASE_CFG, queues })
end

g.before_all(function(cg)
    cg.endpoint = 'tcp://127.0.0.1:' .. free_port()
    local config = cbuilder:new()
        :set_global_option('database.use_mvcc_engine', true)
        :set_global_option('roles', { 'broker', 'queue', 'zmq.role' })
        :set_global_option('roles_cfg', {
            broker = { retention = { interval = 0.05 } },
            queue = BASE_CFG,
            ['zmq.role'] = { sockets = { broker = {
                type = 'router', bind = cg.endpoint, handler = 'queue.handle',
                on_error = 'queue.on_error', decode = true, workers = 32,
            } } },
        })
        :use_group('g')
        :use_replicaset('r')
        :add_instance('broker', {})
        :config()
    local lua_path = example .. '/?.lua;' .. (os.getenv('LUA_PATH') or ';')
    cg.cluster = cluster:new(config, { env = { LUA_PATH = lua_path } },
        { auto_cleanup = false })
    cg.cluster:start()
    cg.server = cg.cluster.broker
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
        local queue = require('queue')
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
        local queue = require('queue')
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
        return require('queue').conflicts
    end)
    t.assert_gt(after, conflicts)
end

-- The PUT is committed, its reply lost: the retry of the client, with the
-- same (producer_id, seq), gets the same msg_id, and the message is queued
-- once.
g.test_put_reply_lost = function(cg)
    local q, p = unique('q'), unique('p')
    cg.server:exec(function(id)
        local queue = require('queue')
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
        require('queue').test_hooks.drop_reply = function() return true end
    end)
    local c0 = new_client(cg, { timeout = 0.1, retries = 0 })
    local id8, err = c0:put(q, p, 8, 'next')
    t.assert_equals(id8, nil)
    -- The request was sent, so its outcome is unknown (stage 1's client).
    t.assert_equals(err, { code = 'TIMEOUT', unknown = true })
    cg.server:exec(function()
        require('queue').test_hooks.drop_reply = nil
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
    cg.server:exec(function(base, name)
        local queue = require('queue')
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
        -- The policy set before is still in force.
        local reply = assert(queue.handle({ 1, 'PUT', name, 'p', 1ULL, 'x' }))
        t.assert_covers(reply, { id = 1, ok = true, duplicate = false })
        reply = assert(queue.handle({ 2, 'TAKE', name }))
        t.assert_covers(reply, { ok = true, msg_id = reply.msg_id })
        local tuple = box.space.broker_queue:get(reply.msg_id)
        t.assert_almost_equals(tuple.at - require('fiber').time(), 7, 1)
        reply = assert(queue.handle({ 3, 'NACK', reply.token, 0ULL }))
        t.assert_covers(reply, { ok = true, dlq = false })
        t.assert_covers(queue.handle({ 4, 'PUT', name, 'p', 1ULL, 'x' }),
            { ok = true, duplicate = true })
        t.assert_covers(queue.handle({ 5, 'PUT', name, 'p', 2ULL ^ 53, 'x' }),
            { ok = false, code = 'BAD_REQUEST' })
        t.assert_covers(queue.handle({ 6, 'PUT', name, 'p', -1LL, 'x' }),
            { ok = false, code = 'BAD_REQUEST' })
        queue.apply(base)
    end, { BASE_CFG, q })
end

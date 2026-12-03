-- Flow control of the broker (stage 5) on one instance of luatest's: the
-- roles roles.zmq-broker, roles.zmq-broker-queue and zmq.role, with the
-- flow socket of push delivery; the clients of client.lua and the
-- consumers of consumer.lua in the test process, over CURVE as a principal of every
-- right (ADMIN) or of the rights a test gives. Each test has topics,
-- groups, queues and principals of its own, so the tests run in any order
-- and any number of times on one instance.
local t = require('luatest')
local cbuilder = require('luatest.cbuilder')
local cluster = require('luatest.cluster')
local clock = require('clock')
local fiber = require('fiber')
local fio = require('fio')
local zmq = require('zmq')

-- broker/ of the checkout, whose .rocks/ the tests run with, and the
-- benches of examples/broker.
local root = fio.dirname(fio.dirname(fio.abspath(debug.getinfo(1, 'S').source:sub(2))))
local example = fio.pathjoin(fio.dirname(root), 'examples', 'broker')
local client = require('zmq_broker.client')
local consumer = require('zmq_broker.consumer')

local g = t.group('broker_flow')

local ADMIN = 'stage5'

local seq = 0

---A name no other test (nor repeat of a test) uses.
---@param prefix string
---@return string
local function unique(prefix)
    seq = seq + 1
    return ('%s-%s-%d'):format(prefix, tostring(fiber.time64()), seq)
end

---A free tcp port of 127.0.0.1 below the ephemeral range of Linux.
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
        port = port + 1
    end
    ctx:term(0)
    return port
end

---@return string[] {public, secret}
local function keypair()
    local public, secret = zmq.curve_keypair()
    assert(public, secret)
    return { public --[[@as string]], secret --[[@as string]] }
end

-- The config of the role roles.zmq-broker, which after_each applies again: a short
-- lease, so that a consumer gone is seen soon.
local FLOW_CFG = { socket = 'flow', lease = 1, poll = 0.05 }
local BROKER_CFG = { retention = { interval = 0.05 }, workers = 32, flow = FLOW_CFG }
local QUEUE_CFG = { expiry_interval = 0.05 }

---BROKER_CFG with the flow options `opts` over FLOW_CFG.
---@param opts table
---@return table
local function broker_cfg(opts)
    local f = {}
    for k, v in pairs(FLOW_CFG) do
        f[k] = v
    end
    for k, v in pairs(opts) do
        f[k] = v
    end
    return { retention = BROKER_CFG.retention, workers = BROKER_CFG.workers, flow = f }
end

---@param cg table
---@param opts? {keys?: string[], timeout?: number, retries?: integer, retry_later_timeout?: number}
---@return broker.Client
local function new_client(cg, opts)
    opts = opts or {}
    local keys = opts.keys or cg.admin_keys
    local c = assert(client.new({ connect = cg.endpoint, context = cg.ctx,
        timeout = opts.timeout, retries = opts.retries,
        retry_later_timeout = opts.retry_later_timeout,
        server_key = cg.server_public, public_key = keys[1], secret_key = keys[2] }))
    table.insert(cg.clients, c)
    return c
end

---A consumer of the principal of `opts.keys`, with a client of its own.
---@param cg table
---@param opts? {keys?: string[], window?: integer, batch?: integer}
---@return broker.Consumer
local function new_consumer(cg, opts)
    opts = opts or {}
    local keys = opts.keys or cg.admin_keys
    local cons = assert(consumer.new({
        client = new_client(cg, { keys = keys, timeout = 2 }), connect = cg.flow_endpoint,
        context = cg.ctx, window = opts.window, batch = opts.batch,
        server_key = cg.server_public, public_key = keys[1], secret_key = keys[2],
    }))
    table.insert(cg.consumers, cons)
    return cons
end

---Add a principal of new keys with `rights`: its name and keys.
---@param cg table
---@param rights table
---@return string
---@return string[]
local function new_principal(cg, rights)
    local name, keys = unique('principal'), keypair()
    cg.server:exec(function(n, k, r)
        require('zmq_broker.authz').put(n, k, r)
    end, { name, keys[1], rights })
    return name, keys
end

---Receive `n` messages within `timeout` seconds, acknowledging each.
---@param cons broker.Consumer
---@param n integer
---@param timeout number
---@return broker.Pushed[]
local function receive(cons, n, timeout)
    local got = {}
    local deadline = clock.monotonic() + timeout
    while #got < n do
        local left = deadline - clock.monotonic()
        t.fail_if(left <= 0, ('%d messages of %d in %s s'):format(#got, n, timeout))
        local m, err = cons:recv(left)
        if m ~= nil then
            got[#got + 1] = m
            local _, aerr = cons:ack(m)
            t.assert_equals(aerr, nil)
        else
            ---@cast err -nil
            t.assert_equals(err.code, 'TIMEOUT', err)
        end
    end
    return got
end

---The subscriptions on the server.
---@param cg table
---@return table[]
local function subscriptions(cg)
    return cg.server:exec(function() return require('zmq_broker.flow').stats().subscriptions end)
end

---@param cg table
---@param id integer
---@return table?
local function subscription(cg, id)
    for _, s in ipairs(subscriptions(cg)) do
        if s.id == id then
            return s
        end
    end
    return nil
end

g.before_all(function(cg)
    cg.endpoint = 'tcp://127.0.0.1:' .. free_port()
    cg.flow_endpoint = 'tcp://127.0.0.1:' .. free_port()
    local server = keypair()
    cg.server_public, cg.server_secret = server[1], server[2]
    cg.admin_keys = keypair()
    local curve = { curve_server = true, curve_secretkey = cg.server_secret }
    cg.role_cfg = {
        context = { name = 'broker' },
        sockets = {
            broker = { type = 'router', bind = cg.endpoint, options = curve },
            flow = { type = 'router', bind = cg.flow_endpoint, options = curve },
        },
    }
    local config = cbuilder:new()
        :set_global_option('database.use_mvcc_engine', true)
        :set_global_option('roles', { 'roles.zmq-broker', 'roles.zmq-broker-queue', 'zmq.role' })
        :set_global_option('roles_cfg', {
            ['roles.zmq-broker'] = BROKER_CFG, ['roles.zmq-broker-queue'] = QUEUE_CFG,
            ['zmq.role'] = cg.role_cfg,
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
    cg.consumers = {}
end)

g.after_each(function(cg)
    for _, cons in ipairs(cg.consumers) do
        cons:close()
    end
    for _, c in ipairs(cg.clients) do
        c:close()
    end
    cg.ctx:term(0)
    cg.server:exec(function(bcfg, qcfg)
        local broker, queue = require('zmq_broker.broker'), require('zmq_broker.queue')
        broker.test_hooks.before_commit = nil
        queue.test_hooks.before_commit = nil
        local sock = require('zmq.role').socket('flow')
        if sock ~= nil then
            rawset(sock, 'send_multipart', nil)
        end
        rawset(_G --[[@as table]], 'flow_fail', nil)
        rawset(_G --[[@as table]], 'flow_hold', false)
        rawset(_G --[[@as table]], 'flow_serves', nil)
        broker.fence = nil
        broker.apply(bcfg)
        queue.apply(qcfg)
    end, { BROKER_CFG, QUEUE_CFG })
end)

---Make the DATA frames of the flow socket fail as a full HWM does
---(ETIMEDOUT of a send that does not wait) while `_G.flow_fail` is set
---on the server; `_G.flow_failed` counts them.
---@param cg table
local function fail_handoffs(cg)
    cg.server:exec(function()
        local sock = assert(require('zmq.role').socket('flow'))
        local real = sock.send_multipart
        rawset(_G --[[@as table]], 'flow_fail', true)
        rawset(_G --[[@as table]], 'flow_failed', 0)
        rawset(sock, 'send_multipart', function(self, parts, timeout)
            if rawget(_G --[[@as table]], 'flow_fail') and parts[2]:byte(1) == 0 then
                rawset(_G --[[@as table]], 'flow_failed', rawget(_G --[[@as table]], 'flow_failed') + 1)
                return nil, box.error.new({ type = 'ZMQError', reason = 'injected',
                    code = require('errno').ETIMEDOUT })
            end
            return real(self, parts, timeout)
        end)
    end)
end

---How many DATA frames failed so far.
---@param cg table
---@return integer
local function failed_handoffs(cg)
    return cg.server:exec(function() return rawget(_G --[[@as table]], 'flow_failed') end)
end

-- One slow and one fast consumer of one queue: the slow one holds its
-- window and gets no more, the fast one takes every other message at its
-- own pace, and no message goes to both.
g.test_slow_and_fast_queue = function(cg)
    local q, p = unique('q'), unique('p')
    local N = 100
    local producer = new_client(cg)
    for i = 1, N do
        assert(producer:request('PUT', q, p, i, 'm' .. i))
    end
    local slow = new_consumer(cg, { window = 5 })
    assert(slow:consume(q))
    local held = {}
    for _ = 1, 5 do
        local m = assert(slow:recv(5))
        held[#held + 1] = m.msg_id
    end
    local fast = new_consumer(cg, { window = 10 })
    assert(fast:consume(q))
    local got = receive(fast, N - 5, 20)
    local _, err = slow:recv(0.3)
    t.assert_equals(err, { code = 'TIMEOUT' }, 'the slow one is stuck at its window')
    local seen = {}
    for _, id in ipairs(held) do
        seen[id] = true
    end
    for _, m in ipairs(got) do
        t.assert_equals(seen[m.msg_id], nil, 'delivered twice: ' .. m.msg_id)
        t.assert_equals(m.attempt, 1)
        seen[m.msg_id] = true
    end
    local n = 0
    for _ in pairs(seen) do
        n = n + 1
    end
    t.assert_equals(n, N)
    _, err = fast:recv(0.2)
    t.assert_equals(err, { code = 'TIMEOUT' })
end

-- One slow and one fast group on one partition: the fast one gets every
-- message, in order, while the slow one is stuck at its window.
g.test_slow_and_fast_stream = function(cg)
    local topic = unique('t')
    local N = 200
    local c = new_client(cg)
    local payloads = {}
    for i = 1, N do
        payloads[i] = 'm' .. i
    end
    assert(c:publish_batch(topic, 0, unique('p'), 0, payloads))
    local slow = new_consumer(cg, { window = 5 })
    t.assert_covers(assert(slow:subscribe(unique('slow'), topic, 0)), { cursor = 0 })
    local fast = new_consumer(cg, { window = 20 })
    local group = unique('fast')
    assert(fast:subscribe(group, topic, 0))
    local got = receive(fast, N, 20)
    for i, m in ipairs(got) do
        t.assert_equals({ m.offset, m.payload }, { i - 1, 'm' .. i })
    end
    t.assert_equals(c:cursor(group, topic, 0), N)
    local held = {}
    while true do
        local m = slow:recv(0.3)
        if m == nil then
            break
        end
        held[#held + 1] = m.offset
    end
    t.assert_equals(held, { 0, 1, 2, 3, 4 })
    -- New messages are pushed as they are published.
    assert(c:publish(topic, 0, unique('p'), 0, 'late'))
    t.assert_covers(receive(fast, 1, 5)[1], { offset = N, payload = 'late' })
end

-- Under the fence of the role roles.zmq-broker-ha, an instance that is not the serving
-- leader pushes nothing: a stream and a queue subscription stop when it
-- is demoted, and go on when it serves again. The fence here is a stub
-- of the one of ha.lua, which serves while `_G.flow_serves` is not false.
g.test_demoted_stops_pushing = function(cg)
    local topic, queue = unique('t'), unique('q')
    local c = new_client(cg)
    local stream = new_consumer(cg)
    assert(stream:subscribe(unique('g'), topic, 0))
    local q = new_consumer(cg)
    assert(q:consume(queue))
    cg.server:exec(function()
        rawset(_G --[[@as table]], 'flow_serves', true)
        require('zmq_broker.broker').fence = {
            admit = function() return nil end,
            release = function(_, reply) return reply end,
            serves = function() return rawget(_G --[[@as table]], 'flow_serves') end,
        }
    end)
    assert(c:publish(topic, 0, unique('p'), 0, 'a'))
    assert(c:request('PUT', queue, unique('p'), 0, 'x'))
    t.assert_covers(receive(stream, 1, 5)[1], { payload = 'a' })
    t.assert_covers(receive(q, 1, 5)[1], { payload = 'x' })
    -- Demoted: nothing is pushed, nothing is claimed.
    cg.server:exec(function() rawset(_G --[[@as table]], 'flow_serves', false) end)
    assert(c:publish(topic, 0, unique('p'), 0, 'b'))
    assert(c:request('PUT', queue, unique('p'), 0, 'y'))
    local m, err = stream:recv(0.5)
    t.assert_equals(m, nil, 'a demoted instance pushed')
    t.assert_covers(err, { code = 'TIMEOUT' })
    m, err = q:recv(0.1)
    t.assert_equals(m, nil, 'a demoted instance pushed')
    t.assert_covers(err, { code = 'TIMEOUT' })
    t.assert_equals(cg.server:exec(function(name)
        return box.space.broker_queue.index.take:count({ name, 'ready' })
    end, { queue }), 1, 'a demoted instance claimed')
    -- Serving again: the pushes go on.
    cg.server:exec(function() rawset(_G --[[@as table]], 'flow_serves', true) end)
    t.assert_covers(receive(stream, 1, 5)[1], { payload = 'b' })
    t.assert_covers(receive(q, 1, 5)[1], { payload = 'y' })
end

-- A slow WAL: with the bound of a producer at K, its K+1-th concurrent
-- publish gets RETRY_LATER at once, nothing written; with backoff, every
-- publish succeeds, each once.
g.test_producer_backs_off = function(cg)
    local K = 3
    cg.server:exec(function(cfg)
        local broker = require('zmq_broker.broker')
        broker.apply(cfg)
        broker.test_hooks.before_commit = function() package.loaded.fiber.sleep(0.1) end
    end, { broker_cfg({ producer_inflight = K }) })
    local topic, producer = unique('t'), unique('p')
    local c = new_client(cg, { retry_later_timeout = 0, timeout = 5 })
    local results, left = {}, K + 1
    for i = 1, K + 1 do
        fiber.create(function()
            results[i] = { c:publish(topic, 0, producer, i, 'm' .. i) }
            left = left - 1
        end)
    end
    t.helpers.retrying({ timeout = 10 }, function() t.assert_equals(left, 0) end)
    local refused = {}
    for i, r in ipairs(results) do
        if r[1] == nil then
            t.assert_covers(r[2], { code = 'RETRY_LATER', unknown = false })
            t.assert_gt(r[2].retry_after, 0)
            refused[#refused + 1] = i
        end
    end
    t.assert_equals(refused, { K + 1 })
    t.assert_equals(#c:fetch(topic, 0, 0, 100), K, 'the refused one wrote nothing')

    -- With backoff: twice the bound at once, all of them succeed, once.
    local before = cg.server:exec(function() return require('zmq_broker.flow').stats().retry_later end)
    local b = new_client(cg, { retry_later_timeout = 20, timeout = 5 })
    local M = 2 * K + 1
    local offsets, failures = {}, {}
    left = M
    for i = 1, M do
        fiber.create(function()
            local s = i == 1 and K + 1 or 100 + i
            local offset, err = b:publish(topic, 0, producer, s, 'm' .. s)
            if offset == nil then
                table.insert(failures, err)
            else
                offsets[s] = offset
            end
            left = left - 1
        end)
    end
    t.helpers.retrying({ timeout = 30 }, function() t.assert_equals(left, 0) end)
    t.assert_equals(failures, {})
    local after = cg.server:exec(function() return require('zmq_broker.flow').stats().retry_later end)
    t.assert_gt(after, before, 'some were refused and backed off')
    local messages = assert(c:fetch(topic, 0, 0, 100))
    t.assert_equals(#messages, K + M)
    local once = {}
    for _, m in ipairs(messages) do
        t.assert_equals(once[m[2]], nil, 'published twice: ' .. m[2])
        once[m[2]] = true
    end
    for s, offset in pairs(offsets) do
        t.assert_equals(assert(messages[offset + 1])[2], 'm' .. s)
    end
    t.assert_equals(cg.server:exec(function() return require('zmq_broker.flow').stats().unconfirmed end), 0)
end

-- The total bound counts the publishes of every producer, the PUTs of the
-- queues too: past it, RETRY_LATER for any producer.
g.test_total_bound = function(cg)
    cg.server:exec(function(cfg)
        local broker, queue = require('zmq_broker.broker'), require('zmq_broker.queue')
        broker.apply(cfg)
        local function slow() package.loaded.fiber.sleep(0.1) end
        broker.test_hooks.before_commit = slow
        queue.test_hooks.before_commit = function(op) if op == 'PUT' then slow() end end
    end, { broker_cfg({ producer_inflight = 2, total_inflight = 3 }) })
    local topic, q = unique('t'), unique('q')
    local c = new_client(cg, { retry_later_timeout = 0, timeout = 5 })
    local calls = {
        function() return c:publish(topic, 0, unique('p'), 1, 'a') end,
        function() return c:request('PUT', q, unique('p'), 1, 'b') end,
        function() return c:publish(topic, 1, unique('p'), 1, 'c') end,
        function() return c:publish(topic, 2, unique('p'), 1, 'd') end,
    }
    local results, left = {}, #calls
    for i, call in ipairs(calls) do
        fiber.create(function()
            results[i] = { call() }
            left = left - 1
        end)
    end
    t.helpers.retrying({ timeout = 10 }, function() t.assert_equals(left, 0) end)
    for i = 1, 3 do
        t.assert_not_equals(results[i][1], nil, results[i][2])
    end
    t.assert_equals(results[4][1], nil)
    t.assert_covers(results[4][2], { code = 'RETRY_LATER', unknown = false })
    t.assert_str_contains(results[4][2].message, 'in all')
    t.assert_equals(c:fetch(topic, 2, 0, 10), {})
    -- With backoff, all of them get through.
    local b = new_client(cg, { retry_later_timeout = 20, timeout = 5 })
    local failures = {}
    left = 6
    for i = 1, 6 do
        fiber.create(function()
            local offset, err = b:publish(topic, 3, unique('p'), 1, 'x' .. i)
            if offset == nil then
                table.insert(failures, err)
            end
            left = left - 1
        end)
    end
    t.helpers.retrying({ timeout = 30 }, function() t.assert_equals(left, 0) end)
    t.assert_equals(failures, {})
    t.assert_equals(#c:fetch(topic, 3, 0, 10), 6)
end

-- A consumer gone mid-window, with no BYE: its subscription ends (by the
-- lease, as nothing is sent to it), and its queue deliveries come back
-- after their visibility timeout, to another consumer.
g.test_consumer_gone = function(cg)
    local q, p = unique('q'), unique('p')
    cg.server:exec(function(name, cfg)
        cfg.queues = { [name] = { visibility_timeout = 1 } }
        require('zmq_broker.queue').apply(cfg)
    end, { q, QUEUE_CFG })
    local producer = new_client(cg)
    for i = 1, 10 do
        assert(producer:request('PUT', q, p, i, 'm' .. i))
    end
    local gone = new_consumer(cg, { window = 4 })
    local sub = assert(gone:consume(q)).sub
    local held = {}
    for _ = 1, 4 do
        held[assert(gone:recv(5)).msg_id] = true
    end
    local t0 = clock.monotonic()
    t.assert_covers(subscription(cg, sub), { pushed = 4, window = 4 })
    -- Gone without a word: the socket closes under the inbox.
    gone.socket:close(0)
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(subscription(cg, sub), nil)
    end)
    local other = new_consumer(cg, { window = 10 })
    assert(other:consume(q))
    local got = receive(other, 10, 10)
    local back = 0
    for _, m in ipairs(got) do
        if held[m.msg_id] then
            t.assert_equals(m.attempt, 2)
            back = back + 1
        else
            t.assert_equals(m.attempt, 1)
        end
    end
    t.assert_equals(back, 4)
    t.assert_ge(clock.monotonic() - t0, 0.9, 'not before the visibility timeout')
end

-- A stream consumer gone mid-window: its subscription ends; the group's
-- next subscription starts again at the cursor, so what was pushed and not
-- committed comes again (at least once).
g.test_stream_consumer_gone = function(cg)
    local topic, group = unique('t'), unique('g')
    local c = new_client(cg)
    assert(c:publish_batch(topic, 0, unique('p'), 0, { 'a', 'b', 'c', 'd', 'e' }))
    local gone = new_consumer(cg, { window = 3 })
    local sub = assert(gone:subscribe(group, topic, 0)).sub
    local first = assert(gone:recv(5))
    t.assert_equals(first.offset, 0)
    assert(gone:ack(first))
    for _ = 1, 3 do
        assert(gone:recv(5))
    end
    gone.socket:close(0)
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(subscription(cg, sub), nil)
    end)
    local other = new_consumer(cg, { window = 10 })
    t.assert_covers(assert(other:subscribe(group, topic, 0)), { cursor = 1 })
    local offsets = {}
    for _, m in ipairs(receive(other, 4, 5)) do
        offsets[#offsets + 1] = m.offset
    end
    t.assert_equals(offsets, { 1, 2, 3, 4 })
end

-- A right taken away mid-subscription stops the pushes: the next one is an
-- END with FORBIDDEN, and no message published after it is pushed.
g.test_right_revoked = function(cg)
    local topic, group = unique('t'), unique('g')
    local rights = { consume = { topic }, groups = { group } }
    local name, keys = new_principal(cg, rights)
    local c = new_client(cg)
    assert(c:publish_batch(topic, 0, unique('p'), 0, { 'a', 'b', 'c' }))
    local cons = new_consumer(cg, { keys = keys, window = 10 })
    local sub = assert(cons:subscribe(group, topic, 0)).sub
    t.assert_equals(#receive(cons, 3, 5), 3)
    cg.server:exec(function(n, k)
        require('zmq_broker.authz').put(n, k, { groups = true })
    end, { name, keys[1] })
    assert(c:publish_batch(topic, 0, unique('p'), 0, { 'd', 'e' }))
    local m, err = cons:recv(5)
    t.assert_equals(m, nil)
    t.assert_covers(err, { code = 'FORBIDDEN', ended = true, sub = sub })
    t.assert_equals(subscription(cg, sub), nil)
    -- The same for a queue: its right goes, so do the pushes.
    local q = unique('q')
    cg.server:exec(function(n, k, qn)
        require('zmq_broker.authz').put(n, k, { queues = { consume = { qn } } })
    end, { name, keys[1], q })
    assert(c:request('PUT', q, unique('p'), 1, 'x'))
    local qcons = new_consumer(cg, { keys = keys, window = 10 })
    local qsub = assert(qcons:consume(q)).sub
    t.assert_equals(#receive(qcons, 1, 5), 1)
    cg.server:exec(function(n, k)
        require('zmq_broker.authz').put(n, k, {})
    end, { name, keys[1] })
    assert(c:request('PUT', q, unique('p'), 2, 'y'))
    m, err = qcons:recv(5)
    t.assert_equals(m, nil)
    t.assert_covers(err, { code = 'FORBIDDEN', ended = true, sub = qsub })
    -- The message was not taken for it: another consumer gets it at once.
    local other = new_consumer(cg, { window = 10 })
    assert(other:consume(q))
    t.assert_covers(receive(other, 1, 5)[1], { payload = 'y', attempt = 1 })
end

-- A right taken away while a push waits for room in the HWM of its peer:
-- the push is authorised again before every hand-over, so the consumer
-- gets END with FORBIDDEN, not the message.
g.test_revoked_while_handoff_waits = function(cg)
    local topic, group = unique('t'), unique('g')
    local name, keys = new_principal(cg, { consume = { topic }, groups = { group } })
    local c = new_client(cg)
    local cons = new_consumer(cg, { keys = keys, window = 10 })
    local sub = assert(cons:subscribe(group, topic, 0)).sub
    fail_handoffs(cg)
    assert(c:publish(topic, 0, unique('p'), 1, 'secret'))
    t.helpers.retrying({ timeout = 5 }, function() t.assert_ge(failed_handoffs(cg), 1) end)
    cg.server:exec(function(n, k)
        require('zmq_broker.authz').put(n, k, { groups = true })
        rawset(_G --[[@as table]], 'flow_fail', false)
    end, { name, keys[1] })
    local m, err = cons:recv(5)
    t.assert_equals(m, nil, 'the message was pushed after its right was taken away')
    t.assert_covers(err, { code = 'FORBIDDEN', ended = true, sub = sub })
end

-- A credit session of the flow socket, made by hand: its inbox and epoch.
---@param cg table
---@param window integer
---@return zmq.credit.Inbox
---@return string epoch
local function session(cg, window)
    local sock = assert(cg.ctx:socket('dealer', {
        connect = cg.flow_endpoint, linger = 0, curve_serverkey = cg.server_public,
        curve_publickey = cg.admin_keys[1], curve_secretkey = cg.admin_keys[2],
    }))
    local inbox = assert(zmq.credit.dealer(sock, { window = window }))
    t.helpers.retrying({ timeout = 5 }, function() t.assert(inbox:status().acked) end)
    return inbox, assert(inbox:status().epoch)
end

-- The refusals of SUBSCRIBE, CONSUME and UNSUBSCRIBE, and a retry of
-- SUBSCRIBE.
g.test_subscribe_requests = function(cg)
    local topic, group = unique('t'), unique('g')
    local c = new_client(cg)
    local _, err = c:request('SUBSCRIBE', group, topic, 0, 'short')
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    _, err = c:request('SUBSCRIBE', group, topic, -1, '12345678')
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    _, err = c:request('SUBSCRIBE', group, topic, 0, '12345678')
    t.assert_covers(err, { code = 'NO_SESSION' })
    local _name, keys = new_principal(cg, { consume = { topic } })
    local inbox, epoch = session(cg, 10)
    _, err = new_client(cg, { keys = keys }):request('SUBSCRIBE', group, topic, 0, epoch)
    t.assert_covers(err, { code = 'FORBIDDEN' })
    local reply = assert(c:request('SUBSCRIBE', group, topic, 0, epoch))
    t.assert_covers(reply, { duplicate = false, cursor = 0 })
    -- A retry of it gets it back; another source on the session is BUSY.
    t.assert_covers(assert(c:request('SUBSCRIBE', group, topic, 0, epoch)),
        { sub = reply.sub, duplicate = true })
    _, err = c:request('CONSUME', unique('q'), epoch)
    t.assert_covers(err, { code = 'BUSY' })
    -- Pushes, then none after UNSUBSCRIBE.
    assert(c:publish(topic, 0, unique('p'), 1, 'a'))
    local msg = assert(inbox:recv(5))
    msg:done()
    t.assert_covers(require('msgpack').decode(msg.data), { sub = reply.sub, offset = 0 })
    t.assert_covers(assert(c:request('UNSUBSCRIBE', epoch)), { sub = reply.sub })
    t.assert_equals(subscription(cg, reply.sub), nil)
    assert(c:publish(topic, 0, unique('p'), 2, 'b'))
    t.assert_equals(inbox:recv(0.3), nil)
    inbox:close()
    -- A window above max_window is refused.
    local big = session(cg, 2000)
    _, err = c:request('CONSUME', unique('q'), big:status().epoch)
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    big:close()
end

---Hold every TAKE that claims a message at its before_commit on the
---server, while `_G.flow_hold` is set; `_G.flow_held` counts them.
---@param cg table
local function hold_takes(cg)
    cg.server:exec(function()
        rawset(_G --[[@as table]], 'flow_hold', true)
        rawset(_G --[[@as table]], 'flow_held', 0)
        require('zmq_broker.queue').test_hooks.before_commit = function(op, reply)
            if op == 'TAKE' and reply.msg_id ~= nil and rawget(_G --[[@as table]], 'flow_hold') then
                rawset(_G --[[@as table]], 'flow_held', rawget(_G --[[@as table]], 'flow_held') + 1)
                while rawget(_G --[[@as table]], 'flow_hold') do
                    package.loaded.fiber.sleep(0.01)
                end
            end
        end
    end)
end

---@param cg table
local function release_takes(cg)
    cg.server:exec(function() rawset(_G --[[@as table]], 'flow_hold', false) end)
end

---Wait until a TAKE is held.
---@param cg table
local function wait_held(cg)
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.server:exec(function()
            return rawget(_G --[[@as table]], 'flow_held')
        end), 1)
    end)
end

---The state and attempt of the message `msg_id` of the queue.
---@param cg table
---@param msg_id integer
---@return {state: string, attempt: integer}
local function queue_row(cg, msg_id)
    return cg.server:exec(function(id)
        local row = box.space.broker_queue:get(id)
        return { state = row.state, attempt = row.attempt }
    end, { msg_id })
end

-- UNSUBSCRIBE while the TAKE of a push waits for its commit: nothing is
-- pushed, and the message is ready again at once, not after its
-- visibility timeout.
g.test_unsubscribe_during_take = function(cg)
    local q = unique('q')
    local c = new_client(cg)
    local inbox, epoch = session(cg, 10)
    assert(c:request('CONSUME', q, epoch))
    hold_takes(cg)
    local msg_id = assert(c:request('PUT', q, unique('p'), 1, 'stale')).msg_id
    wait_held(cg)
    assert(c:request('UNSUBSCRIBE', epoch))
    release_takes(cg)
    t.assert_equals(inbox:recv(0.5), nil, 'pushed after UNSUBSCRIBE')
    t.assert_equals(queue_row(cg, msg_id), { state = 'ready', attempt = 0 })
    inbox:close()
end

-- The session of a subscription replaced (a new HELLO of its routing id)
-- while its TAKE waits for its commit: the new session gets neither the
-- message nor a debit of its credits, and the message is ready again.
g.test_session_replaced_during_take = function(cg)
    local q = unique('q')
    local c = new_client(cg)
    local inbox, epoch = session(cg, 10)
    local sock = inbox.socket
    assert(c:request('CONSUME', q, epoch))
    hold_takes(cg)
    local msg_id = assert(c:request('PUT', q, unique('p'), 1, 'stale')).msg_id
    wait_held(cg)
    inbox:close()
    local again = assert(zmq.credit.dealer(sock, { window = 10 }))
    t.helpers.retrying({ timeout = 5 }, function() t.assert(again:status().acked) end)
    local new_epoch = again:status().epoch
    t.assert_not_equals(new_epoch, epoch)
    release_takes(cg)
    t.assert_equals(again:recv(0.5), nil, 'the new session got the stale push')
    local sessions = cg.server:exec(function() return require('zmq_broker.flow').stats().sessions end)
    local found
    for _, s in ipairs(sessions) do
        if s.epoch == new_epoch then
            found = s
        end
    end
    t.assert_covers(found, { sent = 0 })
    t.assert_equals(queue_row(cg, msg_id), { state = 'ready', attempt = 0 })
    again:close()
end

-- A claim that its visibility timeout has passed by the time it could be
-- pushed (its TAKE held at the commit longer than that) is not pushed: its
-- token is no longer the delivery. The message comes again, as a new
-- delivery whose ACK holds.
g.test_expired_claim_not_pushed = function(cg)
    local q = unique('q')
    cg.server:exec(function(name, cfg)
        cfg.queues = { [name] = { visibility_timeout = 0.2 } }
        require('zmq_broker.queue').apply(cfg)
        rawset(_G --[[@as table]], 'flow_slow_take', 1)
        require('zmq_broker.queue').test_hooks.before_commit = function(op, reply)
            if op == 'TAKE' and reply.msg_id ~= nil and
                rawget(_G --[[@as table]], 'flow_slow_take') > 0 then
                rawset(_G --[[@as table]], 'flow_slow_take', 0)
                package.loaded.fiber.sleep(0.3)
            end
        end
    end, { q, QUEUE_CFG })
    local c = new_client(cg)
    assert(c:request('PUT', q, unique('p'), 1, 'late'))
    local cons = new_consumer(cg, { window = 10 })
    assert(cons:consume(q))
    local m = assert(cons:recv(5))
    t.assert_equals(m.attempt, 2, 'the claim past its deadline was pushed')
    t.assert_equals({ cons:ack(m) }, { true })
end

-- While the hand-over of a claim keeps failing (a full HWM), the
-- subscription keeps that one claim and claims nothing more; once the
-- hand-over goes, every message comes, each at its first attempt.
g.test_one_pending_claim = function(cg)
    local q, p = unique('q'), unique('p')
    local c = new_client(cg)
    for i = 1, 5 do
        assert(c:request('PUT', q, p, i, 'm' .. i))
    end
    fail_handoffs(cg)
    local cons = new_consumer(cg, { window = 10 })
    assert(cons:consume(q))
    t.helpers.retrying({ timeout = 5 }, function() t.assert_ge(failed_handoffs(cg), 5) end)
    local taken = cg.server:exec(function(name)
        local n = 0
        for _, row in box.space.broker_queue.index.take:pairs({ name, 'taken' }, { iterator = 'EQ' }) do
            n = n + 1
            assert(row)
        end
        return n
    end, { q })
    t.assert_equals(taken, 1)
    cg.server:exec(function() rawset(_G --[[@as table]], 'flow_fail', false) end)
    for _, m in ipairs(receive(cons, 5, 5)) do
        t.assert_equals(m.attempt, 1)
    end
end

---A ROUTER of the test process that answers the requests it gets with
---`script(n, request)`: the replies (maps, `id` set here) to send, each
---after its `delay` field, seconds, if it has one. Its frames, in order.
---@param cg table
---@param script fun(n: integer, request: table): table[]
---@return string endpoint
---@return table[] requests
local function scripted_broker(cg, script)
    local msgpack = require('msgpack')
    local router = assert(cg.ctx:socket('router', { bind = 'tcp://127.0.0.1:*', linger = 0 }))
    local requests = {}
    fiber.create(function()
        while not router:is_closed() do
            local parts = router:recv_multipart(0.1)
            if parts ~= nil then
                local request = msgpack.decode(parts[#parts])
                requests[#requests + 1] = request
                for _, reply in ipairs(script(#requests, request)) do
                    local delay = reply.delay
                    reply.delay, reply.id = nil, request[1]
                    fiber.create(function()
                        if delay ~= nil then
                            fiber.sleep(delay)
                        end
                        if not router:is_closed() then
                            router:send_multipart({ parts[1], msgpack.encode(reply) }, 0)
                        end
                    end)
                end
            end
        end
    end)
    return router.opts.last_endpoint, requests
end

-- The OK of an attempt that timed out, coming while the call backs off
-- after a RETRY_LATER to a later attempt, is the reply of the call: it is
-- taken, and nothing is sent again.
g.test_client_late_ok_during_backoff = function(cg)
    local endpoint, requests = scripted_broker(cg, function(n)
        if n == 1 then
            -- The first attempt: its OK comes late, during the backoff.
            return { { ok = true, offset = 7, duplicate = false, delay = 0.4 } }
        elseif n == 2 then
            return { { ok = false, code = 'RETRY_LATER', retry_after = 0.5, unknown = false } }
        end
        return {}
    end)
    local c = assert(client.new({ connect = endpoint, context = cg.ctx, timeout = 0.3,
        retries = 3, retry_later_timeout = 5 }))
    table.insert(cg.clients, c)
    t.assert_equals({ c:publish('t', 0, 'p', 1, 'x') }, { 7, false })
    fiber.sleep(0.5)
    t.assert_equals(#requests, 2, 'sent again after the reply came')
end

-- A final refusal that does not account for every attempt sent says the
-- outcome is unknown: the attempt that got no reply may have been done.
g.test_client_final_refusal_unknown = function(cg)
    local endpoint = scripted_broker(cg, function(n)
        if n == 2 then
            return { { ok = false, code = 'RETRY_LATER', retry_after = 0.01, unknown = false } }
        elseif n == 3 then
            return { { ok = false, code = 'SEQ_CONFLICT', seq = 1 } }
        end
        return {}
    end)
    local c = assert(client.new({ connect = endpoint, context = cg.ctx, timeout = 0.2,
        retries = 3, retry_later_timeout = 5 }))
    table.insert(cg.clients, c)
    local _, err = c:publish('t', 0, 'p', 1, 'x')
    t.assert_covers(err, { code = 'SEQ_CONFLICT', unknown = true })
end

-- The consumer takes an END only for its current session and
-- subscription: an END of a session before (buffered, or of a broker that
-- restarted and numbers subscriptions from 1 again) does not end the
-- subscription of a new session; one that comes before the reply of its
-- SUBSCRIBE ends it once the reply comes.
g.test_consumer_end_identity = function(cg)
    local msgpack = require('msgpack')
    local hold_reply = false
    local endpoint, requests = scripted_broker(cg, function(_, request)
        if request[2] == 'SUBSCRIBE' then
            return { { ok = true, sub = 1, cursor = 0, duplicate = false,
                delay = hold_reply and 0.6 or nil } }
        end
        return {}
    end)
    local router = assert(cg.ctx:socket('router', { bind = 'tcp://127.0.0.1:*', linger = 0 }))
    local flow = zmq.credit.router(router)
    local c = assert(client.new({ connect = endpoint, context = cg.ctx, timeout = 2 }))
    table.insert(cg.clients, c)
    local cons = assert(consumer.new({ client = c, connect = router.opts.last_endpoint,
        context = cg.ctx, window = 10 }))
    table.insert(cg.consumers, cons)
    assert(cons:subscribe('g', 't', 0))
    local first = assert(cons:status().epoch)
    ---Push `value` to the one session of the flow.
    local function push(value)
        local peer = assert(flow:sessions()[1]).peer
        assert(flow:send(peer, msgpack.encode(value), 1))
    end
    -- A new session: the flow ends the old one (a BYE), a new flow on the
    -- socket gets the new HELLO, the consumer subscribes again, as sub 1
    -- again (a broker that restarted).
    flow:close()
    flow = zmq.credit.router(router)
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_not_equals(cons:status().epoch, nil)
        t.assert_not_equals(cons:status().epoch, first)
    end)
    local second = cons:status().epoch
    t.assert_equals(#requests, 2)
    push({ sub = 1, ended = true, code = 'FORBIDDEN', epoch = first })
    push({ sub = 1, topic = 't', partition = 0, offset = 0, payload = 'a' })
    local m, err = cons:recv(2)
    t.assert_equals(err, nil, 'an END of the session before ended the subscription')
    t.assert_covers(m, { payload = 'a' })
    cons:done(m --[[@as broker.Pushed]])
    -- Of this session: it ends.
    push({ sub = 1, ended = true, code = 'FORBIDDEN', epoch = second })
    local _, last = cons:recv(2)
    t.assert_covers(last, { code = 'FORBIDDEN', ended = true })

    -- An END that comes before the reply of its SUBSCRIBE.
    hold_reply = true
    local early = assert(consumer.new({ client = c, connect = router.opts.last_endpoint,
        context = cg.ctx, window = 10 }))
    table.insert(cg.consumers, early)
    local got
    fiber.create(function() early:subscribe('g', 't', 0) end)
    fiber.create(function()
        local _, e = early:recv(3)
        got = e
    end)
    t.helpers.retrying({ timeout = 5 }, function() t.assert_equals(#requests, 3) end)
    local epoch = assert(assert(requests[3])[6])
    local peer
    for _, s in ipairs(flow:sessions()) do
        if s.epoch == epoch then
            peer = s.peer
        end
    end
    assert(flow:send(assert(peer), msgpack.encode({ sub = 1, ended = true,
        code = 'FORBIDDEN', epoch = epoch }), 1))
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_covers(got, { code = 'FORBIDDEN', ended = true })
    end)
    flow:close()
end

-- An END of the session before that is read while the SUBSCRIBE of the
-- new session waits for its reply is dropped: the consumer's subscription
-- is still the old session's then, but the END is not of the inbox's
-- session. Once the reply comes, the new subscription delivers.
g.test_consumer_old_end_during_resubscribe = function(cg)
    local msgpack = require('msgpack')
    local hold_reply = false
    local endpoint, requests = scripted_broker(cg, function(_, request)
        if request[2] == 'SUBSCRIBE' then
            return { { ok = true, sub = 1, cursor = 0, duplicate = false,
                delay = hold_reply and 1 or nil } }
        end
        return {}
    end)
    local router = assert(cg.ctx:socket('router', { bind = 'tcp://127.0.0.1:*', linger = 0 }))
    local flow = zmq.credit.router(router)
    local c = assert(client.new({ connect = endpoint, context = cg.ctx, timeout = 3 }))
    table.insert(cg.clients, c)
    local cons = assert(consumer.new({ client = c, connect = router.opts.last_endpoint,
        context = cg.ctx, window = 10 }))
    table.insert(cg.consumers, cons)
    assert(cons:subscribe('g', 't', 0))
    local first = assert(cons:status().epoch)
    -- A real END of the first session, buffered: not read yet.
    local peer = assert(flow:sessions()[1]).peer
    assert(flow:send(peer, msgpack.encode({ sub = 1, ended = true,
        code = 'FORBIDDEN', epoch = first }), 1))
    fiber.sleep(0.2)
    -- A new session, acknowledged, whose SUBSCRIBE reply is held.
    hold_reply = true
    flow:close()
    flow = zmq.credit.router(router)
    t.helpers.retrying({ timeout = 5 }, function() t.assert_equals(#requests, 2) end)
    local second = assert(assert(requests[2])[6])
    t.assert_not_equals(second, first)
    t.assert_equals(cons:status().epoch, first, 'the reply came too soon')
    local m, err = cons:recv(0.3)
    t.assert_equals(m, nil)
    t.assert_covers(err, { code = 'TIMEOUT' })
    -- The reply comes: the new subscription delivers.
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cons:status().epoch, second)
    end)
    for _, s in ipairs(flow:sessions()) do
        if s.epoch == second then
            peer = s.peer
        end
    end
    assert(flow:send(peer, msgpack.encode({ sub = 1, topic = 't', partition = 0,
        offset = 0, payload = 'b' }), 1))
    m, err = cons:recv(2)
    t.assert_equals(err, nil)
    t.assert_covers(m, { payload = 'b', sub = 1 })
    cons:done(m --[[@as broker.Pushed]])
    t.assert_equals(cons:status().ended, nil)
    flow:close()
end

-- The fibers survive a reopen of the flow socket: the consumer's session
-- ends with the old socket, and it subscribes again on its new one.
g.test_socket_reopen = function(cg)
    local topic, group = unique('t'), unique('g')
    local c = new_client(cg)
    assert(c:publish_batch(topic, 0, unique('p'), 0, { 'a', 'b' }))
    local cons = new_consumer(cg, { window = 10 })
    local first = assert(cons:subscribe(group, topic, 0)).sub
    t.assert_equals(#receive(cons, 2, 5), 2)
    local role_cfg = { context = cg.role_cfg.context, sockets = {
        broker = cg.role_cfg.sockets.broker,
        flow = { type = 'router', bind = cg.flow_endpoint, options = {
            curve_server = true, curve_secretkey = cg.server_secret, sndhwm = 999,
        } },
    } }
    local ok, res = pcall(function()
        cg.server:exec(function(rc)
            local zrole = require('zmq.role')
            local sock = assert(zrole.socket('flow'))
            zrole.apply(rc)
            assert(sock:is_closed() and zrole.socket('flow') ~= sock, 'reopened')
        end, { role_cfg })
        assert(c:publish_batch(topic, 0, unique('p'), 0, { 'c', 'd' }))
        local got = receive(cons, 2, 10)
        t.assert_equals({ assert(got[1]).offset, assert(got[2]).offset }, { 2, 3 })
        t.assert_not_equals(cons:status().sub, first)
    end)
    cg.server:exec(function(rc) require('zmq.role').apply(rc) end, { cg.role_cfg })
    if not ok then
        error(res, 0)
    end
end

-- The limits of the config are positive and finite.
g.test_config = function(cg)
    local errs = cg.server:exec(function()
        local broker = require('zmq_broker.broker')
        local out = {}
        for _, f in ipairs({
            { producer_inflight = 0 }, { total_inflight = math.huge }, { lease = 0 / 0 },
            { max_window = 1.5 }, { poll = -1 }, { max_sessions = 2 ^ 31 }, { socket = '' },
            { nope = 1 }, { max_window = 2 ^ 31 - 1, lease = 1e308 },
        }) do
            local ok, e = pcall(broker.validate, { flow = f })
            table.insert(out, ok and 'ok' or tostring(e))
        end
        return out
    end)
    for i = 1, 8 do
        t.assert_str_contains(errs[i], 'broker: ', false, errs[i])
    end
    t.assert_equals(errs[9], 'ok')
    -- The backoff of the client is bounded too.
    for _, v in ipairs({ -1, math.huge, 0 / 0, '1' }) do
        local ok, e = pcall(client.new,
            { connect = cg.endpoint, context = cg.ctx, retry_later_timeout = v })
        t.assert_not(ok)
        t.assert_str_contains(tostring(e), 'retry_later_timeout')
    end
end

-- The bench, run as a user would: a process of its own, with a relative
-- DIR. No broker of luatest's is needed.
local gb = t.group('broker_flow_bench')

---The tarantool this process runs, to run another.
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
    local cwd = assert(fio.tempdir())
    local parent = fio.pathjoin(cwd, 'parent')
    assert(fio.mkdir(parent))
    local marker = fio.pathjoin(parent, 'marker')
    local f = assert(fio.open(marker, { 'O_CREAT', 'O_WRONLY' }, tonumber('644', 8)))
    f:write('keep')
    f:close()
    local exe = assert(tarantool(), 'no tarantool to run')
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
        'sh', cwd, exe, fio.pathjoin(example, 'flow_bench.lua'), 'parent', '0.1' }, {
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
    t.assert_str_contains(output, 'stream, pull: FETCH')
    t.assert_str_contains(output, 'stream, push')
    t.assert_str_contains(output, 'queue, pull: TAKE + ACK')
    t.assert_str_contains(output, 'queue, push')
    t.assert_equals(left, { 'marker' }, output)
end

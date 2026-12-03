-- The broker on a replicaset (stage 3, README-ha.md): three instances a,
-- b and c of luatest's, with leader election in manual mode (a test
-- chooses the leader with box.ctl.promote()), synchronous replication
-- with a quorum of 2, and the roles roles.zmq-broker,
-- roles.zmq-broker-queue, roles.zmq-broker-ha and zmq.role, whose ROUTER
-- the broker serves over CURVE. The clients of zmq_broker.client in the
-- test process speak CURVE as a principal of every right, as the other
-- broker tests do, and connect to the three endpoints
-- with `immediate = true`, or to one of them.
--
-- The ROUTERs listen on every instance (`when: any`), not on the leader
-- only as in config-ha.yaml: the broker serves them, so zmq.role closes a
-- `when: rw` one at once on a demotion, and the replies of the requests in
-- progress on it are lost (README-ha.md); the tests read those replies,
-- the NOT_LEADER of the old leader's fencing.
--
-- Every test has a cluster of its own: they change the leader and the
-- replication of the instances.
local t = require('luatest')
local cbuilder = require('luatest.cbuilder')
local cluster = require('luatest.cluster')
local fiber = require('fiber')
local zmq = require('zmq')

local client = require('zmq_broker.client')
local consumer = require('zmq_broker.consumer')
local queue_client = require('zmq_broker.queue_client')

local g = t.group('broker_ha')

local NAMES = { 'a', 'b', 'c' }

local seq = 0

---A name no other test (nor repeat of a test) uses.
---@param prefix string
---@return string
local function unique(prefix)
    seq = seq + 1
    return ('%s-%s-%d'):format(prefix, tostring(fiber.time64()), seq)
end

---Free tcp ports of 127.0.0.1 from 20000 to 28999, from a random base.
---@param n integer
---@return integer[]
local function free_ports(n)
    local ctx = zmq.context()
    local r = require('digest').urandom(2)
    local port = 20000 + (r:byte(1) * 256 + r:byte(2)) % 9000
    local ports = {}
    while #ports < n do
        port = 20000 + (port - 20000 + 1) % 9000
        local s = ctx:socket('pull', { bind = 'tcp://127.0.0.1:' .. port, linger = 0 })
        if s ~= nil then
            s:close(0)
            ports[#ports + 1] = port
        end
    end
    ctx:term(0)
    return ports
end

---The config: a replicaset of a, b and c, each with the ROUTER of the
---broker on its own endpoint, and the ROUTER of its pushes (flow.lua,
---stage 5) on another, CURVE with the secret key `server_secret`.
---@param endpoints table<string, string>
---@param flows table<string, string> the endpoints of the pushes
---@param server_secret string
---@param no_ha? boolean without the role roles.zmq-broker-ha: the broker of stages 1, 2, 4 and 5 on the replicaset
---@return table
local function make_config(endpoints, flows, server_secret, no_ha)
    local b = cbuilder:new()
        :set_global_option('database.use_mvcc_engine', true)
        :set_global_option('database.txn_synchro_timeout', 365 * 86400)
        :set_global_option('compat.replication_synchro_timeout', 'new')
        :set_global_option('replication.failover', 'election')
        :set_global_option('replication.election_mode', 'manual')
        :set_global_option('replication.election_fencing_mode', 'strict')
        :set_global_option('replication.synchro_quorum', 2)
        :set_global_option('replication.timeout', 0.5)
        :set_global_option('replication.election_timeout', 1)
        :set_global_option('roles', no_ha
            and { 'roles.zmq-broker', 'roles.zmq-broker-queue', 'zmq.role' }
            or { 'roles.zmq-broker', 'roles.zmq-broker-queue', 'roles.zmq-broker-ha', 'zmq.role' })
        :set_global_option('roles_cfg', {
            ['roles.zmq-broker'] = { retention = { interval = 0.05 }, context = 'broker',
                sockets = { 'broker' }, workers = 32,
                flow = { socket = 'flow', lease = 1, poll = 0.05 } },
            ['roles.zmq-broker-queue'] = { expiry_interval = 0.05,
                default = { visibility_timeout = 1 } },
        })
        :use_group('g')
        :use_replicaset('r')
    for _, name in ipairs(NAMES) do
        b:add_instance(name, { roles_cfg = { ['zmq.role'] = {
            context = { name = 'broker' },
            on_change = not no_ha and 'zmq_broker.ha.on_change' or nil,
            sockets = {
                broker = {
                    type = 'router', bind = endpoints[name], when = 'any',
                    options = { curve_server = true, curve_secretkey = server_secret },
                },
                flow = {
                    type = 'router', bind = flows[name], when = 'any',
                    options = { curve_server = true, curve_secretkey = server_secret },
                },
            },
        } } })
    end
    return b:config()
end

---Whether `name` is the leader that serves: writable, the owner of the
---synchronous queue, `ha` serving and its listener open.
---@param cg table
---@param name string
---@return boolean
local function serves(cg, name)
    return cg.cluster[name]:exec(function()
        local status = require('zmq.role').status().broker
        return require('zmq_broker.ha').serving() and require('zmq_broker.ha').is_leader() and
            status ~= nil and status.state == 'open' and box.space.broker_queue ~= nil
    end)
end

---Make `name` the leader, and wait until it serves. An election that
---fails is tried again: one started before the instances are connected,
---or by an instance whose vclock is behind that of a voter (it catches up
---once the old leader, which saw the new term, stops writing).
---@param cg table
---@param name string
local function promote(cg, name)
    t.helpers.retrying({ timeout = 30 }, function()
        cg.cluster[name]:exec(function()
            box.ctl.promote()
        end)
    end)
    t.helpers.retrying({ timeout = 15 }, function()
        t.assert(serves(cg, name), name .. ' serves')
    end)
end

---Wait until `name` is read-only.
---@param cg table
---@param name string
local function wait_ro(cg, name)
    t.helpers.retrying({ timeout = 15 }, function()
        t.assert(cg.cluster[name]:exec(function()
            return box.info.ro
        end), name .. ' is read-only')
    end)
end

---Hold on `name`, in the fencing of ha, every request with an argument equal to
---`key`, after the operation and before the last check of the leader,
---until release(): `_G.ha_held` counts them.
---@param cg table
---@param name string
---@param key string
local function hold(cg, name, key)
    cg.cluster[name]:exec(function(k)
        local f = package.loaded.fiber
        rawset(_G --[[@as table]], 'ha_held', 0)
        rawset(_G --[[@as table]], 'ha_release', false)
        require('zmq_broker.ha').test_hooks.before_reply = function(request)
            for i = 3, #request do
                if request[i] == k then
                    rawset(_G --[[@as table]], 'ha_held', rawget(_G --[[@as table]], 'ha_held') + 1)
                    while not rawget(_G --[[@as table]], 'ha_release') do
                        f.sleep(0.01)
                    end
                    return
                end
            end
        end
    end, { key })
end

---@param cg table
---@param name string
---@param n integer
local function wait_held(cg, name, n)
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert_equals(cg.cluster[name]:exec(function()
            return rawget(_G --[[@as table]], 'ha_held')
        end), n)
    end)
end

---@param cg table
---@param name string
local function release(cg, name)
    cg.cluster[name]:exec(function()
        rawset(_G --[[@as table]], 'ha_release', true)
    end)
end

---The options of a client of the replicaset: the three endpoints,
---`immediate = true`, and retries enough for a failover; with `name`, of
---that instance alone: one attempt, a long timeout, and no `immediate`,
---whose connection drops the replies not read yet when it ends. CURVE,
---as the principal of every right.
---@param cg table
---@param name? string
---@return broker.ClientOpts
local function client_opts(cg, name)
    local opts
    if name ~= nil then
        opts = { connect = cg.endpoints[name], context = cg.ctx, timeout = 20, retries = 0 }
    else
        opts = { connect = cg.all, context = cg.ctx, options = { immediate = true },
            timeout = 0.5, retries = 40, backoff = 0.05 }
    end
    opts.server_key, opts.public_key, opts.secret_key =
        cg.server_public, cg.admin_keys[1], cg.admin_keys[2]
    return opts
end

---@param cg table
---@param name? string
---@return broker.Client
local function new_client(cg, name)
    local c = assert(client.new(client_opts(cg, name)))
    table.insert(cg.clients, c)
    return c
end

---@param cg table
---@param name? string
---@return queue.Client
local function new_queue_client(cg, name)
    local q = assert(queue_client.new(client_opts(cg, name)))
    table.insert(cg.clients, q.client)
    return q
end

---A push consumer of `name` (flow.lua) with a client of its own; closed
---with the clients.
---@param cg table
---@param name string
---@param window integer
---@return broker.Consumer
local function new_consumer(cg, name, window)
    local opts = client_opts(cg, name)
    local cons = assert(consumer.new({ client = new_client(cg, name), connect = cg.flows[name],
        context = cg.ctx, window = window, server_key = opts.server_key,
        public_key = opts.public_key, secret_key = opts.secret_key }))
    table.insert(cg.consumers, cons)
    return cons
end

---Run fn(...) in a fiber: a channel that gets the table of its results.
---@param fn function
---@return table
local function go(fn, ...)
    local ch = fiber.channel(1)
    local args = { n = select('#', ...), ... }
    fiber.create(function()
        ch:put({ fn(unpack(args, 1, args.n)) })
    end)
    return ch
end

---The results of a fiber of go(), waited for 10 s at most.
---@param ch table
---@return table
local function result(ch)
    local res = ch:get(10)
    t.assert(res, 'the call returned')
    return res
end

---The quorum of a goes: b and c stop replicating from a, which stays the
---leader (no election fencing on it: without, it would resign and refuse
---the writes, which is not what is tested). reconnect() brings it back.
---@param cg table
local function cut_off(cg)
    local a_id = cg.cluster.a:exec(function()
        box.cfg({ election_fencing_mode = 'off' })
        return box.info.id
    end)
    local a_uri = cg.cluster.a:exec(function()
        return box.cfg.listen[1].uri
    end)
    for _, name in ipairs({ 'b', 'c' }) do
        cg.cluster[name]:exec(function(uri, id)
            local others = {}
            for _, peer in ipairs(box.cfg.replication) do
                if peer.uri ~= uri then
                    others[#others + 1] = peer
                end
            end
            box.cfg({ replication = others })
            for _ = 1, 1000 do
                if box.info.replication[id].upstream == nil then
                    return
                end
                package.loaded.fiber.sleep(0.01)
            end
            error('still replicating from a')
        end, { a_uri, a_id })
    end
end

---b and c replicate from a again, after cut_off(): the writes of a that
---wait for the quorum are confirmed.
---@param cg table
local function reconnect(cg)
    local all = cg.cluster.a:exec(function()
        return box.cfg.replication
    end)
    for _, name in ipairs({ 'b', 'c' }) do
        cg.cluster[name]:exec(function(replication)
            box.cfg({ replication = replication })
        end, { all })
    end
    t.helpers.retrying({ timeout = 15 }, function()
        t.assert_equals(cg.cluster.a:exec(function()
            return box.info.synchro.queue.len
        end), 0)
    end)
end

g.before_each(function(cg)
    local ports = free_ports(2 * #NAMES)
    cg.endpoints, cg.flows, cg.all = {}, {}, {}
    for i, name in ipairs(NAMES) do
        cg.endpoints[name] = 'tcp://127.0.0.1:' .. ports[i]
        cg.flows[name] = 'tcp://127.0.0.1:' .. ports[#NAMES + i]
        cg.all[i] = cg.endpoints[name]
    end
    cg.server_public, cg.server_secret = zmq.curve_keypair()
    cg.admin_keys = { zmq.curve_keypair() }
    cg.cluster = cluster:new(make_config(cg.endpoints, cg.flows, cg.server_secret),
        {}, { auto_cleanup = false })
    cg.cluster:start()
    promote(cg, 'a')
    -- The principal of the tests: every right.
    cg.cluster.a:exec(function(k)
        require('zmq_broker.authz').put('admin', k, { produce = true, consume = true, groups = true,
            queues = { produce = true, consume = true } })
    end, { cg.admin_keys[1] })
    cg.ctx = zmq.context({ linger = 0 })
    cg.clients, cg.consumers = {}, {}
end)

g.after_each(function(cg)
    for _, cons in ipairs(cg.consumers or {}) do
        cons:close()
    end
    for _, c in ipairs(cg.clients or {}) do
        c:close()
    end
    if cg.ctx ~= nil then
        cg.ctx:term(0)
    end
    cg.cluster:drop()
end)

-- The leader loses its quorum while a publish waits for it; another
-- instance becomes the leader without that publish: it is rolled back, and
-- gets neither OK nor MSG, on the old leader nor on the new one. The same
-- for a PUT, and for a TAKE of that PUT.
g.test_rolled_back_write = function(cg)
    local c = new_client(cg)
    local topic, producer, queue = unique('t'), unique('p'), unique('q')
    t.assert_equals({ c:publish(topic, 0, producer, 1, 'm0') }, { 0, false })
    -- The quorum goes, a stays the leader.
    cut_off(cg)
    local ca = new_client(cg, 'a')
    local qa = new_queue_client(cg, 'a')
    local published = go(ca.publish, ca, topic, 0, producer, 2, 'lost')
    local put = go(qa.put, qa, queue, producer, 1, 'lost')
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert_equals(cg.cluster.a:exec(function()
            return box.info.synchro.queue.len
        end), 2)
    end)
    -- Waiting for the quorum: not delivered (FETCH reads what is
    -- confirmed; the TAKE commits after the PUT, so waits for it too).
    t.assert_equals(ca:fetch(topic, 0, 0, 10), { { 0, 'm0' } })
    local taken = go(qa.take, qa, queue)
    fiber.sleep(0.2)
    t.assert_equals(taken:get(0), nil)
    promote(cg, 'b')
    -- The PROMOTE of b rolls the writes of a back.
    local offset, err = unpack(result(published))
    t.assert_equals(offset, nil)
    t.assert_covers(err, { code = 'NOT_COMMITTED' })
    t.assert_equals(err.unknown, nil)
    local msg_id, perr = unpack(result(put))
    t.assert_equals(msg_id, nil)
    t.assert_covers(perr, { code = 'NOT_COMMITTED' })
    local m, terr = unpack(result(taken))
    t.assert_equals(m, nil)
    t.assert_not_equals(terr, nil)
    t.assert_equals(cg.cluster.a:exec(function(tp)
        return box.space.broker_messages:count({ tp })
    end, { topic }), 1)
    -- The new leader has none of them; their ids are free.
    t.assert_equals(c:fetch(topic, 0, 0, 10), { { 0, 'm0' } })
    local q = new_queue_client(cg)
    t.assert_equals(q:take(queue), nil)
    t.assert_equals({ c:publish(topic, 0, producer, 3, 'm2') }, { 1, false })
    t.assert_equals({ c:publish(topic, 0, producer, 2, 'lost') }, { 2, false })
    t.assert_equals(c:fetch(topic, 0, 0, 10), { { 0, 'm0' }, { 1, 'm2' }, { 2, 'lost' } })
end

-- The leader commits a publish and is demoted before it replies: it
-- answers NOT_LEADER, the client sends the publish again with the same
-- (producer_id, seq), to the new leader, and gets the original offset.
g.test_retry_across_failover = function(cg)
    local c = new_client(cg)
    local topic, producer = unique('t'), unique('p')
    t.assert_equals({ c:publish(topic, 0, producer, 1, 'm0') }, { 0, false })
    hold(cg, 'a', topic)
    local published = go(c.publish, c, topic, 0, producer, 2, 'm1')
    wait_held(cg, 'a', 1)
    promote(cg, 'b')
    wait_ro(cg, 'a')
    release(cg, 'a')
    t.assert_equals(published:get(15), { 1, true })
    t.assert_equals(c:fetch(topic, 0, 0, 10), { { 0, 'm0' }, { 1, 'm1' } })
    t.assert_equals(cg.cluster.b:exec(function(tp)
        return box.space.broker_messages:count({ tp })
    end, { topic }), 2)
end

-- Publishers that keep publishing while the leader changes twice: every
-- message is published once, at one offset, whatever the replies lost.
--
-- A publish refused for good is sent again, with the same seq, as
-- README-ha.md tells a publisher to. An election that fails waits
-- election_timeout (1 s) before the next one, so the replicaset may have
-- no leader for more than a second twice in a row, longer than the
-- retries of the client cover (NOT_LEADER); and a write that the old
-- leader has in its synchronous queue is rolled back by the PROMOTE of a
-- new one that does not have it (NOT_COMMITTED).
g.test_publishers_across_failovers = function(cg)
    local c = new_client(cg)
    local topic = unique('t')
    local N, P = 100, 4
    local RESEND = { NOT_LEADER = true, NOT_COMMITTED = true }
    local results = {}
    local done = fiber.channel(P)
    for p = 1, P do
        fiber.create(function()
            local producer = ('%s-%d'):format(topic, p)
            for s = 1, N do
                local offset, dup_or_err
                for _ = 1, 10 do
                    offset, dup_or_err = c:publish(topic, 0, producer, s, producer .. '/' .. s)
                    if offset ~= nil then
                        break
                    end
                    ---@cast dup_or_err broker.Error
                    if not RESEND[dup_or_err.code] then
                        break
                    end
                end
                results[#results + 1] = { producer, s, offset,
                    offset == nil and dup_or_err or nil }
                fiber.sleep(0.001)
            end
            done:put(true)
        end)
    end
    fiber.sleep(0.2)
    promote(cg, 'b')
    fiber.sleep(0.2)
    promote(cg, 'c')
    for _ = 1, P do
        t.assert(done:get(60), 'the publishers are done')
    end
    local offsets = {}
    for _, r in ipairs(results) do
        t.assert_equals(r[4], nil, ('%s seq %d'):format(r[1], r[2]))
        t.assert_equals(offsets[r[3]], nil, 'offset ' .. tostring(r[3]) .. ' given twice')
        offsets[r[3]] = r[1] .. '/' .. r[2]
    end
    local messages = {}
    local from = 0
    repeat
        local batch = assert(c:fetch(topic, 0, from, 1000))
        for _, msg in ipairs(batch) do
            messages[#messages + 1] = msg
        end
        from = from + #batch
    until #batch == 0
    t.assert_equals(#messages, N * P)
    for _, msg in ipairs(messages) do
        t.assert_equals(offsets[msg[1]], msg[2])
    end
end

-- After its demotion, the old leader neither delivers nor acknowledges,
-- also the requests it took while it led, and while its listener is still
-- open: they get NOT_LEADER, with `unknown` for those that may have
-- written; a request that comes after is refused before it is handled.
g.test_old_leader_fenced = function(cg)
    local c = new_client(cg)
    local topic, producer, group = unique('t'), unique('p'), unique('g')
    t.assert_equals(c:publish_batch(topic, 0, producer, 1, { 'm0', 'm1' }), { 0, 1 })
    hold(cg, 'a', topic)
    local ca = new_client(cg, 'a')
    local fetched = go(ca.fetch, ca, topic, 0, 0, 10)
    local committed = go(ca.commit, ca, group, topic, 0, 0)
    local published = go(ca.publish, ca, topic, 0, producer, 3, 'm2')
    wait_held(cg, 'a', 3)
    promote(cg, 'b')
    wait_ro(cg, 'a')
    t.assert_equals(cg.cluster.a:exec(function()
        return require('zmq.role').status().broker.state
    end), 'open')
    release(cg, 'a')
    local messages, ferr = unpack(result(fetched))
    t.assert_equals(messages, nil)
    t.assert_equals(ferr, { id = ferr.id, ok = false, code = 'NOT_LEADER',
        message = 'this instance is not the writable leader' })
    local cursor, cerr = unpack(result(committed))
    t.assert_equals(cursor, nil)
    t.assert_covers(cerr, { code = 'NOT_LEADER', unknown = true })
    local offset, perr = unpack(result(published))
    t.assert_equals(offset, nil)
    t.assert_covers(perr, { code = 'NOT_LEADER', unknown = true })
    -- A request after the demotion: refused before it is handled.
    t.assert_equals(cg.cluster.a:exec(function(tp)
        return { require('zmq_broker.ha').serving(), require('zmq_broker.ha').handle({ 7, 'FETCH', tp, 0, 0, 10 }) }
    end, { topic }), { false, { id = 7, ok = false, code = 'NOT_LEADER',
        message = 'this instance is not the writable leader' } })
    -- The unknown ones, sent again to the new leader: they were done.
    t.assert_equals({ c:publish(topic, 0, producer, 3, 'm2') }, { 2, true })
    t.assert_equals(c:cursor(group, topic, 0), 1)
    t.assert_equals(c:fetch(topic, 0, 0, 10), { { 0, 'm0' }, { 1, 'm1' }, { 2, 'm2' } })
end

-- The queues: a TAKE that the old leader claimed before its demotion is
-- not delivered; a TAKE that comes to it after is refused; the message is
-- not lost: it comes back on the new leader after its visibility timeout
-- (1 s), and the message that no one took is taken there at once.
g.test_queue_failover = function(cg)
    local q = new_queue_client(cg)
    local queue, producer = unique('q'), unique('p')
    local id1 = assert(q:put(queue, producer, 1, 'one'))
    local id2 = assert(q:put(queue, producer, 2, 'two'))
    hold(cg, 'a', queue)
    local qa = new_queue_client(cg, 'a')
    local taken = go(qa.take, qa, queue)
    wait_held(cg, 'a', 1)
    promote(cg, 'b')
    wait_ro(cg, 'a')
    release(cg, 'a')
    local m, err = unpack(result(taken))
    t.assert_equals(m, nil)
    t.assert_covers(err, { code = 'NOT_LEADER', unknown = true })
    -- A TAKE after the demotion: refused, nothing claimed.
    t.assert_covers(cg.cluster.a:exec(function(qn)
        return require('zmq_broker.ha').handle({ 1, 'TAKE', qn })
    end, { queue }), { ok = false, code = 'NOT_LEADER' })
    -- On the new leader: the message no one took, then, after its
    -- visibility timeout, the one the old leader claimed.
    local first = t.assert(q:take(queue)) --[[@as queue.Message]]
    t.assert_covers(first, { msg_id = id2, payload = 'two', attempt = 1 })
    t.assert_equals({ q:ack(first.token) }, { true, false })
    local again
    t.helpers.retrying({ timeout = 10 }, function()
        again = q:take(queue)
        t.assert_not_equals(again, nil)
    end)
    t.assert_covers(again, { msg_id = id1, payload = 'one', attempt = 2 })
    t.assert_equals({ q:ack(again.token) }, { true, false })
    t.assert_equals(q:take(queue), nil)
end

-- A commit that stops waiting for the quorum (its txn_synchro_timeout is
-- shortened here; the role refuses a short one at apply only) leaves its
-- transaction pending. A retry of the request reads at read-confirmed,
-- whatever the global txn_isolation (read-committed here), and gets
-- PENDING with `unknown`, never `ok` nor `duplicate`: the pending write
-- may yet be rolled back. Once the quorum is back and confirms it, a
-- retry gets the original outcome with `duplicate`. The requests go to
-- the leader's handlers directly: broker.handle() while the timeout is
-- short (the fence of ha refuses every request then), ha.handle() after.
g.test_pending_write_not_duplicate = function(cg)
    local c = new_client(cg)
    local q = new_queue_client(cg)
    local topic, producer, queue, group = unique('t'), unique('p'), unique('q'), unique('g')
    t.assert_equals({ c:publish(topic, 0, producer, 1, 'm0') }, { 0, false })
    t.assert_equals({ c:publish(topic, 2, producer, 2, 'k0') }, { 0, false })
    local msg_id = assert(q:put(queue, producer, 1, 'one'))
    local m = q:take(queue) --[[@as queue.Message]]
    t.assert_covers(m, { msg_id = msg_id })
    -- The quorum goes, a stays the leader.
    cut_off(cg)
    -- Each on rows of its own: a request that meets the pending write of
    -- another one gets PENDING as well.
    local requests = {
        { 'PUBLISH', topic, 0, producer, 3, 'm1' },
        { 'PUBLISH_BATCH', topic, 1, producer, 4, { 'n0', 'n1' } },
        { 'PUT', queue, producer, 2, 'two' },
        { 'ACK', m.token },
        { 'COMMIT', group, topic, 2, 0 },
    }
    local function handle_all(timeout)
        return cg.cluster.a:exec(function(reqs, to)
            box.cfg({ txn_synchro_timeout = to, txn_isolation = 'read-committed' })
            if to >= 86400 then
                -- The fence, closed by the short timeout, opens again on
                -- the next status event.
                require('zmq_broker.ha').on_status()
            end
            local replies = {}
            for i, r in ipairs(reqs) do
                -- Below the bound of txn_synchro_timeout the fence of ha
                -- refuses every request: broker.handle(), below it.
                local handle = to < 86400 and require('zmq_broker.broker').handle or require('zmq_broker.ha').handle
                replies[i] = handle({ i, unpack(r) }, require('zmq_broker.authz').metadata('admin'))
            end
            return replies
        end, { requests, timeout })
    end
    -- The commits stop waiting: unknown.
    for i, reply in ipairs(handle_all(0.1)) do
        t.assert_covers(reply, { id = i, ok = false, code = 'INTERNAL', unknown = true })
    end
    t.assert_equals(cg.cluster.a:exec(function()
        return box.info.synchro.queue.len
    end), #requests)
    -- Retried while they are pending (the timeout of a commit long again,
    -- were one made): PENDING, nothing done.
    for i, reply in ipairs(handle_all(5)) do
        t.assert_covers(reply, { id = i, ok = false, code = 'PENDING', unknown = true })
    end
    t.assert_equals(cg.cluster.a:exec(function()
        return box.info.synchro.queue.len
    end), #requests)
    reconnect(cg)
    local replies = handle_all(86400)
    t.assert_covers(replies[1], { ok = true, offset = 1, duplicate = true })
    t.assert_covers(replies[2], { ok = true, offsets = { 0, 1 }, duplicate = true })
    t.assert_covers(replies[3], { ok = true, duplicate = true })
    t.assert_covers(replies[4], { ok = true, msg_id = msg_id, duplicate = true })
    t.assert_covers(replies[5], { ok = true, cursor = 1 })
    t.assert_equals(c:fetch(topic, 0, 0, 10), { { 0, 'm0' }, { 1, 'm1' } })
    t.assert_equals(c:fetch(topic, 1, 0, 10), { { 0, 'n0' }, { 1, 'n1' } })
end

-- A reply that already says its outcome is unknown (the INTERNAL of a
-- commit that stopped waiting, injected here) keeps `unknown` when the
-- last check of the leader fails and replaces it with NOT_LEADER: the
-- caller of the client gets it unknown.
g.test_fenced_unknown_kept = function(cg)
    local topic, producer = unique('t'), unique('p')
    cg.cluster.a:exec(function(tp)
        local f = package.loaded.fiber
        rawset(_G --[[@as table]], 'ha_held', 0)
        require('zmq_broker.ha').test_hooks.before_reply = function(request, reply)
            if request[3] ~= tp then
                return
            end
            reply.ok, reply.code, reply.unknown = false, 'INTERNAL', true
            reply.message, reply.offset, reply.duplicate = 'injected: a commit stopped waiting', nil, nil
            rawset(_G --[[@as table]], 'ha_held', 1)
            while not box.info.ro do
                f.sleep(0.01)
            end
        end
    end, { topic })
    local ca = new_client(cg, 'a')
    local published = go(ca.publish, ca, topic, 0, producer, 1, 'm0')
    wait_held(cg, 'a', 1)
    promote(cg, 'b')
    local offset, err = unpack(result(published))
    t.assert_equals(offset, nil)
    t.assert_covers(err, { code = 'NOT_LEADER', unknown = true })
end

-- A new leader whose schema setup fails partway does not serve, also on a
-- later box.status event with no new ro -> rw (ha.on_status() is the
-- callback of that watcher, called here): the setup is run again, with a
-- backoff, and the leader serves once it is done and verified.
g.test_schema_ready = function(cg)
    cg.cluster.b:exec(function()
        rawset(_G --[[@as table]], 'ha_fail_setup', true)
        require('zmq_broker.ha').test_hooks.before_make_sync = function()
            if rawget(_G --[[@as table]], 'ha_fail_setup') == true then
                error('injected: the setup fails', 0)
            end
        end
    end)
    -- A space the setup of b has to make synchronous again.
    cg.cluster.a:exec(function()
        box.space.broker_acks:alter({ is_sync = false })
    end)
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert_equals(cg.cluster.b:exec(function()
            return box.space.broker_acks.is_sync
        end), false)
    end)
    t.helpers.retrying({ timeout = 30 }, function()
        cg.cluster.b:exec(function()
            box.ctl.promote()
        end)
    end)
    t.helpers.retrying({ timeout = 15 }, function()
        t.assert(cg.cluster.b:exec(function()
            return require('zmq.role').mode() == 'rw' and require('zmq_broker.ha').is_leader()
        end), 'b is the writable leader')
    end)
    local function state()
        return cg.cluster.b:exec(function()
            local ha = require('zmq_broker.ha')
            ha.on_status()
            return { ha.serving(),
                (ha.handle({ 1, 'CURSOR', 'g', 't', 0 }, require('zmq_broker.authz').metadata('admin')) or {}).code }
        end)
    end
    t.assert_equals(state(), { false, 'NOT_LEADER' })
    fiber.sleep(0.3)
    t.assert_equals(state(), { false, 'NOT_LEADER' })
    cg.cluster.b:exec(function()
        rawset(_G --[[@as table]], 'ha_fail_setup', false)
    end)
    t.helpers.retrying({ timeout = 15 }, function()
        t.assert(serves(cg, 'b'), 'b serves')
    end)
    t.assert_equals(cg.cluster.b:exec(function()
        return { box.space.broker_acks.is_sync,
            (require('zmq_broker.ha').handle({ 1, 'CURSOR', 'g', 't', 0 }, require('zmq_broker.authz').metadata('admin')) or {}).ok }
    end), { true, true })
end

-- A reapply of the role that its checks refuse (txn_synchro_timeout below
-- the bound) closes the fence for good: neither a later box.status event
-- nor a retry of a setup that failed before it reopens it. A corrected
-- apply serves again. While serving, the same change at runtime closes the
-- fence at the next status event, and at the next request.
g.test_refused_config_fails_closed = function(cg)
    local function state()
        return cg.cluster.a:exec(function()
            local ha = require('zmq_broker.ha')
            local reply = ha.handle({ 1, 'CURSOR', 'g', 't', 0 }, require('zmq_broker.authz').metadata('admin'))
            return { ha.serving(), (reply or {}).ok and 'ok' or (reply or {}).code }
        end)
    end
    t.assert_equals(state(), { true, 'ok' })
    -- A setup that fails, its retry pending; then a reapply refused.
    local err = cg.cluster.a:exec(function()
        local ha = require('zmq_broker.ha')
        rawset(_G --[[@as table]], 'ha_fail_setup', true)
        ha.test_hooks.before_make_sync = function()
            if rawget(_G --[[@as table]], 'ha_fail_setup') == true then
                error('injected: the setup fails', 0)
            end
        end
        ha.apply({})
        box.cfg({ txn_synchro_timeout = 0.1 })
        local _, e = pcall(ha.apply, {})
        -- The setup would succeed now.
        rawset(_G --[[@as table]], 'ha_fail_setup', false)
        ha.on_status()
        return tostring(e)
    end)
    t.assert_str_contains(err, 'txn_synchro_timeout')
    -- Past the longest backoff of the retry.
    fiber.sleep(1.5)
    cg.cluster.a:exec(function()
        require('zmq_broker.ha').on_status()
    end)
    t.assert_equals(state(), { false, 'NOT_LEADER' })
    -- Corrected: serves.
    cg.cluster.a:exec(function()
        box.cfg({ txn_synchro_timeout = 365 * 86400 })
        require('zmq_broker.ha').apply({})
    end)
    t.assert_equals(state(), { true, 'ok' })
    -- The bound broken at runtime while serving: closed by the next status
    -- event, and by the next request.
    t.assert_equals(cg.cluster.a:exec(function()
        box.cfg({ txn_synchro_timeout = 0.1 })
        require('zmq_broker.ha').on_status()
        return require('zmq_broker.ha').serving()
    end), false)
    t.assert_equals(state(), { false, 'NOT_LEADER' })
    cg.cluster.a:exec(function()
        box.cfg({ txn_synchro_timeout = 365 * 86400 })
        require('zmq_broker.ha').apply({})
    end)
    t.assert_equals(state(), { true, 'ok' })
    cg.cluster.a:exec(function()
        box.cfg({ txn_synchro_timeout = 0.1 })
    end)
    t.assert_equals(state(), { false, 'NOT_LEADER' })
end

-- The retries of a setup that failed: a generation that fails while the
-- retry of an earlier one sleeps is still retried. Once the fault is gone,
-- a request succeeds within the backoff bound, with no status event nor
-- apply.
g.test_setup_retried_for_newest_generation = function(cg)
    cg.cluster.a:exec(function()
        local ha = require('zmq_broker.ha')
        rawset(_G --[[@as table]], 'ha_fail_setup', true)
        ha.test_hooks.before_make_sync = function()
            if rawget(_G --[[@as table]], 'ha_fail_setup') == true then
                error('injected: the setup fails', 0)
            end
        end
        -- Generation A fails; its retries fail and back off.
        ha.apply({})
        package.loaded.fiber.sleep(0.5)
        -- Generation B fails too; then the fault goes.
        ha.apply({})
        rawset(_G --[[@as table]], 'ha_fail_setup', false)
    end)
    local started = fiber.clock()
    t.helpers.retrying({ timeout = 3 }, function()
        t.assert_equals(cg.cluster.a:exec(function()
            local reply = require('zmq_broker.ha').handle({ 1, 'CURSOR', 'g', 't', 0 },
                require('zmq_broker.authz').metadata('admin'))
            return (reply or {}).ok
        end), true)
    end)
    -- Within the longest backoff, and some slack.
    t.assert_lt(fiber.clock() - started, 2)
end

-- The client against fake instances: two ROUTERs of the test process.
local gc = t.group('broker_ha_client')

gc.before_each(function(cg)
    cg.ctx = zmq.context({ linger = 0 })
    local ports = free_ports(2)
    cg.routers, cg.eps = {}, {}
    for i = 1, 2 do
        cg.eps[i] = 'tcp://127.0.0.1:' .. ports[i]
        cg.routers[i] = assert(cg.ctx:socket('router', { bind = cg.eps[i], linger = 0 }))
    end
end)

gc.after_each(function(cg)
    if cg.client ~= nil then
        cg.client:close()
    end
    for _, r in ipairs(cg.routers or {}) do
        r:close(0)
    end
    cg.ctx:term(0)
end)

-- Attempt 1 gets its reply late, attempt 2 a NOT_LEADER; the late OK comes
-- during the backoff after the NOT_LEADER: it is the reply of the call,
-- which sends nothing more.
gc.test_late_reply_during_backoff = function(cg)
    local frames = 0
    for i = 1, 2 do
        fiber.create(function(router)
            while not router:is_closed() do
                local parts = router:recv_multipart(0.05)
                if parts ~= nil then
                    frames = frames + 1
                    local n = frames
                    local req = require('msgpack').decode(parts[2])
                    fiber.create(function()
                        local reply
                        if n == 1 then
                            fiber.sleep(0.5)
                            reply = { id = req[1], ok = true, offset = 5, duplicate = false }
                        else
                            reply = { id = req[1], ok = false, code = 'NOT_LEADER',
                                message = 'this instance is not the writable leader' }
                        end
                        if not router:is_closed() then
                            router:send_multipart({ parts[1], require('msgpack').encode(reply) })
                        end
                    end)
                end
            end
        end, cg.routers[i])
    end
    cg.client = assert(client.new({ connect = cg.eps, context = cg.ctx,
        options = { immediate = true }, timeout = 0.3, retries = 3, backoff = 2 }))
    -- Both connections complete: the DEALER sends to each in turn.
    fiber.sleep(0.3)
    local started = fiber.clock()
    t.assert_equals({ cg.client:publish('t', 0, 'p', 1, 'm') }, { 5, false })
    t.assert_lt(fiber.clock() - started, 1.5)
    fiber.sleep(0.2)
    t.assert_equals(frames, 2)
end

-- With one retry: attempt 1 gets no reply in time, attempt 2 a NOT_LEADER
-- and, right after it, the late OK of attempt 1. The OK, buffered when
-- the last attempt is refused, is the reply; two sends in all.
gc.test_buffered_reply_wins_over_refusal = function(cg)
    local router = cg.routers[1]
    local frames = 0
    fiber.create(function()
        local first
        while not router:is_closed() do
            local parts = router:recv_multipart(0.05)
            if parts ~= nil then
                frames = frames + 1
                local mp = require('msgpack')
                local req = mp.decode(parts[2])
                if frames == 1 then
                    first = parts
                else
                    router:send_multipart({ parts[1], mp.encode({ id = req[1], ok = false,
                        code = 'NOT_LEADER', message = 'this instance is not the writable leader' }) })
                    router:send_multipart({ first[1], mp.encode({ id = req[1], ok = true,
                        offset = 7, duplicate = true }) })
                end
            end
        end
    end)
    cg.client = assert(client.new({ connect = cg.eps[1], context = cg.ctx,
        timeout = 0.3, retries = 1, backoff = 0.05 }))
    t.assert_equals({ cg.client:publish('t', 0, 'p', 1, 'm') }, { 7, true })
    fiber.sleep(0.2)
    t.assert_equals(frames, 2)
    t.assert_equals(cg.client.pending, {})
end

-- A runtime prerequisite of the role lost while subscriptions live
-- (txn_synchro_timeout lowered below its bound): the leader neither pushes
-- nor claims, as it refuses requests; nothing asks admit() first. Each
-- consumer holds the one credit of its window with a message not finished,
-- so the next message is published and not pushed; finishing it gives
-- the credit back once the prerequisite is gone.
g.test_prerequisite_lost_stops_pushing = function(cg)
    local c = new_client(cg, 'a')
    local topic, queue = unique('t'), unique('q')
    local stream = new_consumer(cg, 'a', 1)
    assert(stream:subscribe(unique('g'), topic, 0))
    local q = new_consumer(cg, 'a', 1)
    assert(q:consume(queue))
    assert(c:publish(topic, 0, unique('p'), 1, 'a'))
    assert(c:request('PUT', queue, unique('p'), 1, 'x'))
    local first = assert(stream:recv(10))
    local qfirst = assert(q:recv(10))
    assert(c:publish(topic, 0, unique('p'), 1, 'b'))
    assert(c:request('PUT', queue, unique('p'), 1, 'y'))
    cg.cluster.a:exec(function()
        box.cfg({ txn_synchro_timeout = 0.1 })
    end)
    stream:done(first)
    q:done(qfirst)
    local m = stream:recv(1)
    t.assert_equals(m, nil, 'pushed without the prerequisites')
    m = q:recv(0.1)
    t.assert_equals(m, nil, 'pushed without the prerequisites')
    -- y is never claimed (x, not acknowledged, may be ready again).
    t.assert_equals(cg.cluster.a:exec(function(name)
        local attempts = {}
        for _, row in box.space.broker_queue.index.take:pairs({ name }) do
            if row.payload == 'y' then
                attempts[#attempts + 1] = { row.state, row.attempt }
            end
        end
        return attempts
    end, { queue }), { { 'ready', 0 } }, 'claimed without the prerequisites')
    t.assert_equals(cg.cluster.a:exec(function() return require('zmq_broker.ha').serving() end), false)
end

-- The quorum of instances registered is a transient guard: a claim that
-- meets it (synchro_quorum raised above the instances) is refused, and
-- nothing is claimed, but the leader keeps serving; once the quorum is
-- back, with no status event and no apply, a request and a push succeed.
g.test_quorum_guard_transient = function(cg)
    local c = new_client(cg, 'a')
    local topic, queue = unique('t'), unique('q')
    assert(c:publish(topic, 0, unique('p'), 1, 'a'))
    local q = new_consumer(cg, 'a', 1)
    assert(q:consume(queue))
    assert(c:request('PUT', queue, unique('p'), 1, 'x'))
    local first = assert(q:recv(10))
    assert(c:request('PUT', queue, unique('p'), 1, 'y'))
    cg.cluster.a:exec(function()
        box.cfg({ replication_synchro_quorum = 4 })
    end)
    q:done(first)
    t.assert_equals(q:recv(0.3), nil, 'claimed without the quorum')
    t.assert_equals(cg.cluster.a:exec(function(name)
        local states = {}
        for _, row in box.space.broker_queue.index.take:pairs({ name }) do
            if row.payload == 'y' then
                states[#states + 1] = { row.state, row.attempt }
            end
        end
        local fence = require('zmq_broker.broker').fence --[[@as broker.Fence]]
        local serves = fence.serves --[[@as fun(write?: boolean): boolean]]
        return { serves(true), require('zmq_broker.ha').serving(), states }
    end, { queue }), { false, true, { { 'ready', 0 } } })
    cg.cluster.a:exec(function()
        box.cfg({ replication_synchro_quorum = 2 })
    end)
    t.assert_equals(c:fetch(topic, 0, 0, 1), { { 0, 'a' } })
    t.assert_not_equals(q:recv(10), nil, 'no push once the quorum is back')
end

-- Activation: the role roles.zmq-broker-ha added by a reload to a replicaset whose broker
-- serves already, its spaces asynchronous. a is the leader.
local ga = t.group('broker_ha_activation')

ga.before_each(function(cg)
    local ports = free_ports(2 * #NAMES)
    cg.endpoints, cg.flows, cg.all = {}, {}, {}
    for i, name in ipairs(NAMES) do
        cg.endpoints[name] = 'tcp://127.0.0.1:' .. ports[i]
        cg.flows[name] = 'tcp://127.0.0.1:' .. ports[#NAMES + i]
        cg.all[i] = cg.endpoints[name]
    end
    cg.server_public, cg.server_secret = zmq.curve_keypair()
    cg.admin_keys = { zmq.curve_keypair() }
    cg.cluster = cluster:new(make_config(cg.endpoints, cg.flows, cg.server_secret, true),
        {}, { auto_cleanup = false })
    cg.cluster:start()
    t.helpers.retrying({ timeout = 30 }, function()
        cg.cluster.a:exec(function()
            box.ctl.promote()
        end)
    end)
    t.helpers.retrying({ timeout = 15 }, function()
        t.assert(cg.cluster.a:exec(function()
            return not box.info.ro and box.space.broker_principals ~= nil
        end))
    end)
    cg.cluster.a:exec(function(k)
        require('zmq_broker.authz').put('admin', k, { produce = true, consume = true, groups = true,
            queues = { produce = true, consume = true } })
    end, { cg.admin_keys[1] })
    cg.ctx = zmq.context({ linger = 0 })
    cg.clients, cg.consumers = {}, {}
end)

ga.after_each(function(cg)
    for _, cons in ipairs(cg.consumers or {}) do
        cons:close()
    end
    for _, c in ipairs(cg.clients or {}) do
        c:close()
    end
    if cg.ctx ~= nil then
        cg.ctx:term(0)
    end
    cg.cluster:drop()
end)

---Add the role roles.zmq-broker-ha by a reload: b and c first, then a, in a fiber (its
---setup may be held): a channel that gets the result of a's reload.
---@param cg table
---@return table
local function activate(cg)
    cg.cluster:sync(make_config(cg.endpoints, cg.flows, cg.server_secret))
    for _, name in ipairs({ 'b', 'c' }) do
        cg.cluster[name]:exec(function()
            require('config'):reload()
        end)
    end
    return go(function()
        return pcall(cg.cluster.a.exec, cg.cluster.a, function()
            require('config'):reload()
        end)
    end)
end

---Whether the broker's spaces on a are synchronous.
---@param cg table
---@return boolean
local function a_sync(cg)
    return cg.cluster.a:exec(function()
        return box.space.broker_messages.is_sync
    end)
end

-- While the setup of the activation runs (held before the spaces are made
-- synchronous), the endpoint that the broker already serves takes no
-- write: NOT_LEADER, nothing written. Once the setup is done, writes
-- succeed, on synchronous spaces.
ga.test_setup_fenced = function(cg)
    local topic, producer = unique('t'), unique('p')
    local c = new_client(cg, 'a')
    c.timeout = 2
    t.assert_equals({ c:publish(topic, 0, producer, 1, 'before') }, { 0, false })
    t.assert_equals(a_sync(cg), false)
    cg.cluster.a:exec(function()
        rawset(_G --[[@as table]], 'ha_setup_held', false)
        rawset(_G --[[@as table]], 'ha_setup_release', false)
        require('zmq_broker.ha').test_hooks.before_make_sync = function()
            rawset(_G --[[@as table]], 'ha_setup_held', true)
            while not rawget(_G --[[@as table]], 'ha_setup_release') do
                package.loaded.fiber.sleep(0.01)
            end
        end
    end)
    local reloaded = activate(cg)
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert(cg.cluster.a:exec(function()
            return rawget(_G --[[@as table]], 'ha_setup_held')
        end), 'the setup is held')
    end)
    local offset, err = c:publish(topic, 0, producer, 2, 'during')
    t.assert_equals(offset, nil)
    t.assert_covers(err, { code = 'NOT_LEADER' })
    t.assert_equals(err and err.unknown or false, false)
    t.assert_equals(cg.cluster.a:exec(function(tp)
        return box.space.broker_messages:count({ tp })
    end, { topic }), 1)
    cg.cluster.a:exec(function()
        rawset(_G --[[@as table]], 'ha_setup_release', true)
    end)
    t.assert_equals(result(reloaded), { true })
    t.assert_equals(a_sync(cg), true)
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert_equals({ c:publish(topic, 0, producer, 2, 'during') }, { 1, false })
    end)
end

-- A request in flight when the activation starts (a PUBLISH held before
-- its commit): the activation waits for it before it makes the spaces
-- synchronous. Its reply is sent after the fence is installed, so it is
-- fenced: NOT_LEADER with `unknown`, though it committed, on the
-- asynchronous space. A retry once the setup is done gets its offset with
-- `duplicate = true`.
ga.test_inflight_drained = function(cg)
    local topic, producer = unique('t'), unique('p')
    local c = new_client(cg, 'a')
    c.timeout = 10
    cg.cluster.a:exec(function()
        rawset(_G --[[@as table]], 'ha_commit_held', false)
        rawset(_G --[[@as table]], 'ha_commit_release', false)
        require('zmq_broker.broker').test_hooks.before_commit = function()
            rawset(_G --[[@as table]], 'ha_commit_held', true)
            while not rawget(_G --[[@as table]], 'ha_commit_release') do
                package.loaded.fiber.sleep(0.01)
            end
        end
    end)
    local published = go(c.publish, c, topic, 0, producer, 1, 'inflight')
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert(cg.cluster.a:exec(function()
            return rawget(_G --[[@as table]], 'ha_commit_held')
        end), 'the publish is held')
    end)
    local reloaded = activate(cg)
    fiber.sleep(0.3)
    -- The activation waits for the request in flight.
    t.assert_equals(reloaded:get(0), nil)
    t.assert_equals(a_sync(cg), false)
    cg.cluster.a:exec(function()
        require('zmq_broker.broker').test_hooks.before_commit = nil
        rawset(_G --[[@as table]], 'ha_commit_release', true)
    end)
    local offset, err = unpack(result(published))
    t.assert_equals(offset, nil)
    t.assert_covers(err, { code = 'NOT_LEADER', unknown = true })
    t.assert_equals(result(reloaded), { true })
    t.assert_equals(a_sync(cg), true)
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert_equals({ c:publish(topic, 0, producer, 1, 'inflight') }, { 0, true })
    end)
end

-- A TAKE of a queue subscription (flow.lua) held before its commit when
-- the activation starts: the activation waits for it before it makes the
-- spaces synchronous, as for a request; and the claim is not pushed before
-- the setup is done.
ga.test_flow_take_drained = function(cg)
    local queue = unique('q')
    local q = new_consumer(cg, 'a', 1)
    assert(q:consume(queue))
    cg.cluster.a:exec(function()
        local sock = assert(require('zmq.role').socket('flow'))
        local real = sock.send_multipart
        rawset(_G --[[@as table]], 'ha_pushes', {})
        rawset(sock, 'send_multipart', function(self, parts, timeout)
            if parts[2]:byte(1) == 0 then
                local ha = package.loaded['zmq_broker.ha']
                table.insert(rawget(_G --[[@as table]], 'ha_pushes') --[[@as table]],
                    ha ~= nil and ha.serving() and box.space.broker_queue.is_sync)
            end
            return real(self, parts, timeout)
        end)
        rawset(_G --[[@as table]], 'ha_take_held', false)
        rawset(_G --[[@as table]], 'ha_take_release', false)
        require('zmq_broker.queue').test_hooks.before_commit = function(op)
            if op == 'TAKE' then
                rawset(_G --[[@as table]], 'ha_take_held', true)
                while not rawget(_G --[[@as table]], 'ha_take_release') do
                    package.loaded.fiber.sleep(0.01)
                end
            end
        end
    end)
    assert(new_client(cg, 'a'):request('PUT', queue, unique('p'), 1, 'x'))
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert(cg.cluster.a:exec(function()
            return rawget(_G --[[@as table]], 'ha_take_held')
        end), 'the TAKE is held')
    end)
    local reloaded = activate(cg)
    fiber.sleep(0.3)
    -- The activation waits for the TAKE in flight.
    t.assert_equals(reloaded:get(0), nil)
    t.assert_equals(a_sync(cg), false)
    cg.cluster.a:exec(function()
        require('zmq_broker.queue').test_hooks.before_commit = nil
        rawset(_G --[[@as table]], 'ha_take_release', true)
    end)
    t.assert_equals(result(reloaded), { true })
    t.assert_equals(a_sync(cg), true)
    -- Pushed once the setup is done, not before.
    t.assert_covers(assert(q:recv(10)), { payload = 'x' })
    t.assert_equals(cg.cluster.a:exec(function()
        return rawget(_G --[[@as table]], 'ha_pushes')
    end), { true })
end

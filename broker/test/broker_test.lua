-- The broker (stages 1 and 4) on one instance of luatest's: the roles
-- roles.zmq-broker and zmq.role of the example's config, the clients of
-- zmq_broker.client in the test process. Every client speaks CURVE with keys of a principal: those of stage 1 have every right,
-- those of the tests of stage 4 the rights each test gives. Each test has
-- topics, groups and principals of its own, so the tests run in any order
-- and any number of times on one instance.
local t = require('luatest')
local cbuilder = require('luatest.cbuilder')
local cluster = require('luatest.cluster')
local errno = require('errno')
local fiber = require('fiber')
local msgpack = require('msgpack')
local socket = require('socket')
local zmq = require('zmq')

local client = require('zmq_broker.client')

local g = t.group('broker')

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

---A CURVE keypair, Z85.
---@return string public
---@return string secret
local function keypair()
    local public, secret = zmq.curve_keypair()
    assert(public, secret)
    return public --[[@as string]], secret --[[@as string]]
end

---A client of the principal of `opts.keys` ({public, secret}), the
---stage 1 principal of every right by default, over CURVE to the broker's
---endpoint; `opts.endpoint` another one, without CURVE if `opts.plain`.
---@param cg table
---@param opts? {timeout?: number, retries?: integer, keys?: string[], endpoint?: string, plain?: boolean}
---@return broker.Client
local function new_client(cg, opts)
    opts = opts or {}
    local keys = opts.keys or cg.admin_keys
    local c = assert(client.new({
        connect = opts.endpoint or cg.endpoint, context = cg.ctx,
        timeout = opts.timeout, retries = opts.retries,
        server_key = not opts.plain and cg.server_public or nil,
        public_key = not opts.plain and keys[1] or nil,
        secret_key = not opts.plain and keys[2] or nil,
    }))
    table.insert(cg.clients, c)
    return c
end

---Add a principal of new keys with `rights` on the broker: its name and
---keys.
---@param cg table
---@param rights table
---@return string name
---@return string[] keys {public, secret}
local function new_principal(cg, rights)
    local name = unique('principal')
    local public, secret = keypair()
    cg.server:exec(function(n, k, r)
        require('zmq_broker.authz').put(n, k, r)
    end, { name, public, rights })
    return name, { public, secret }
end

---A 32-bit big-endian length.
---@param n integer
---@return string
local function u32be(n)
    return string.char(math.floor(n / 16777216) % 256, math.floor(n / 65536) % 256,
        math.floor(n / 256) % 256, n % 256)
end

---The reply to `request` from the ROUTER at the tcp `endpoint`, sent as a
---DEALER whose handshake (ZMTP 3.0, NULL) is written here: its READY has
---the properties `props`, {name, value} each, which a peer may set as it
---likes (zmq_setsockopt ZMQ_METADATA).
---@param endpoint string
---@param props string[][]
---@param request table
---@return table
local function zmtp_request(endpoint, props, request)
    local host, port = endpoint:match('^tcp://([^:]+):(%d+)$')
    local s = assert(socket.tcp_connect(host, tonumber(port), 5))
    local ready = '\5READY' .. '\11Socket-Type' .. u32be(6) .. 'DEALER'
    for _, p in ipairs(props) do
        ready = ready .. string.char(#p[1]) .. p[1] .. u32be(#p[2]) .. p[2]
    end
    local body = msgpack.encode(request)
    assert(#ready < 256 and #body < 256)
    local greeting = '\255' .. ('\0'):rep(8) .. '\127\3\0' .. 'NULL' .. ('\0'):rep(16) ..
        '\0' .. ('\0'):rep(31)
    -- The greeting alone, and the ROUTER's, before the READY: libzmq
    -- dropped the connection when they came in one write.
    s:write(greeting)
    assert(#assert(s:read(64, 5)) == 64, 'the greeting of the ROUTER')
    s:write('\4' .. string.char(#ready) .. ready .. '\0' .. string.char(#body) .. body)
    while true do
        local head = assert(s:read(1, 5))
        local flags = head:byte()
        local size
        if bit.band(flags, 2) ~= 0 then
            size = 0
            for _, b in ipairs({ assert(s:read(8, 5)):byte(1, 8) }) do
                size = size * 256 + b
            end
        else
            size = assert(s:read(1, 5)):byte()
        end
        local frame = size > 0 and assert(s:read(size, 5)) or ''
        -- A command (the READY of the ROUTER) or the one frame of a reply.
        if bit.band(flags, 4) == 0 then
            s:close()
            return msgpack.decode(frame)
        end
    end
end

-- The config of the role roles.zmq-broker, which after_each applies again.
local BROKER_CFG = {
    retention = { interval = 0.05 },
    context = 'broker',
    sockets = { 'broker', 'plain' },
    workers = 32,
}

---Apply BROKER_CFG with the retention `r`.
---@param cg table
---@param r table
local function set_retention(cg, r)
    local cfg = {}
    for k, v in pairs(BROKER_CFG) do
        cfg[k] = v
    end
    cfg.retention = r
    cg.server:exec(function(c) require('zmq_broker.broker').apply(c) end, { cfg })
end

g.before_all(function(cg)
    cg.endpoint = 'tcp://127.0.0.1:' .. free_port()
    -- An endpoint without CURVE that the broker serves too: a misconfigured
    -- one, whose requests have no principal.
    cg.plain_endpoint = 'tcp://127.0.0.1:' .. free_port()
    cg.server_public, cg.server_secret = keypair()
    cg.admin_keys = { keypair() }
    cg.role_cfg = {
        context = { name = 'broker' },
        sockets = {
            broker = { type = 'router', bind = cg.endpoint, options = {
                curve_server = true, curve_secretkey = cg.server_secret,
            } },
            plain = { type = 'router', bind = cg.plain_endpoint },
        },
    }
    local config = cbuilder:new()
        :set_global_option('database.use_mvcc_engine', true)
        :set_global_option('roles', { 'roles.zmq-broker', 'zmq.role' })
        :set_global_option('roles_cfg', {
            ['roles.zmq-broker'] = BROKER_CFG,
            ['zmq.role'] = cg.role_cfg,
        })
        :use_group('g')
        :use_replicaset('r')
        :add_instance('broker', {})
        :config()
    cg.cluster = cluster:new(config, {}, { auto_cleanup = false })
    cg.cluster:start()
    cg.server = cg.cluster.broker
    -- The principal of the tests of stage 1: every right.
    cg.server:exec(function(k)
        require('zmq_broker.authz').put('stage1', k, { produce = true, consume = true, groups = true })
    end, { cg.admin_keys[1] })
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
        local broker = require('zmq_broker.broker')
        broker.test_hooks.drop_reply = nil
        broker.test_hooks.before_commit = nil
        broker.apply(cfg)
    end, { BROKER_CFG })
end)

g.test_publish_fetch = function(cg)
    local c = new_client(cg)
    local topic, producer = unique('t'), unique('p')
    t.assert_equals({ c:publish(topic, 0, producer, 1, 'a') }, { 0, false })
    t.assert_equals({ c:publish(topic, 0, producer, 2, 'b') }, { 1, false })
    t.assert_equals({ c:publish(topic, 1, producer, 3, 'c') }, { 0, false })
    t.assert_equals({ c:publish_batch(topic, 0, producer, 4, { 'd', 'e' }) },
        { { 2, 3 }, false })
    t.assert_equals(c:fetch(topic, 0, 0, 10), { { 0, 'a' }, { 1, 'b' }, { 2, 'd' }, { 3, 'e' } })
    t.assert_equals(c:fetch(topic, 0, 1, 2), { { 1, 'b' }, { 2, 'd' } })
    t.assert_equals(c:fetch(topic, 0, 4, 10), {})
    local _, err = c:fetch(topic, 0, 5, 10)
    t.assert_covers(err, { code = 'OFFSET_OUT_OF_RANGE', next = 4 })
    -- A retry of a whole batch gives its offsets back.
    t.assert_equals({ c:publish_batch(topic, 0, producer, 4, { 'd', 'e' }) },
        { { 2, 3 }, true })
end

-- Integers up to 2^53 - 1 go over msgpack as they are, though large ones
-- decode to uint64_t cdata; a batch must fit whole below 2^53.
g.test_large_integers = function(cg)
    local c = new_client(cg)
    local topic, producer = unique('t'), unique('p')
    local top = 2 ^ 53 - 1
    t.assert_equals({ c:publish(topic, 2 ^ 50, producer, top, 'a') }, { 0, false })
    t.assert_equals({ c:publish(topic, 2 ^ 50, producer, top, 'a') }, { 0, true })
    t.assert_equals({ c:publish(topic, 2 ^ 50, producer, top - 1, 'b') }, { 1, false })
    t.assert_equals(c:fetch(topic, 2 ^ 50, 0, 10), { { 0, 'a' }, { 1, 'b' } })
    local _, err = c:publish(topic, 0, producer, 2 ^ 53, 'c')
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    local _, berr = c:publish_batch(topic, 0, producer, top - 1, { 'x', 'y', 'z' })
    t.assert_covers(berr, { code = 'BAD_REQUEST' })
    t.assert_equals(c:publish_batch(topic, 0, unique('p'), top - 2, { 'x', 'y', 'z' }),
        { 0, 1, 2 })
    -- Retention reads such a partition back from its tuple as cdata, and
    -- trims it all the same.
    set_retention(cg, { max_messages = 1, interval = 0.05 })
    t.helpers.retrying({ timeout = 5 }, function()
        local _, e = c:fetch(topic, 2 ^ 50, 0, 10)
        t.assert_covers(e, { code = 'OFFSET_EXPIRED', earliest = 1 })
    end)
end

g.test_bad_request = function(cg)
    local c = new_client(cg)
    local _, err = c:request('NOPE')
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    _, err = c:request('FETCH', 'x', -1, 0, 1)
    t.assert_covers(err, { code = 'BAD_REQUEST', message = 'FETCH: partition must be an integer >= 0 and < 2^53' })
    _, err = c:request('PUBLISH', 'x', 0, 'p', 1, 'a', 'extra')
    t.assert_covers(err, { code = 'BAD_REQUEST' })
    -- A frame that is no msgpack: a reply without an id, which the client
    -- drops; the server goes on.
    c.socket:send('\xc1')
    t.assert_equals({ c:publish(unique('t'), 0, unique('p'), 1, 'a') }, { 0, false })
end

-- The commit succeeds, the reply is lost: the retry of the client, with the
-- same (producer_id, seq), gets the original offset, and the message is
-- stored once.
g.test_reply_lost = function(cg)
    local topic, producer = unique('t'), unique('p')
    cg.server:exec(function(id)
        local broker = require('zmq_broker.broker')
        local dropped = 0
        broker.test_hooks.drop_reply = function(request, reply)
            if request[2] == 'PUBLISH' and request[5] == id and reply.ok and
                dropped < 2 then
                dropped = dropped + 1
                return true
            end
            return false
        end
    end, { producer })
    local c = new_client(cg, { timeout = 0.2, retries = 3 })
    t.assert_equals({ c:publish(topic, 0, unique('p'), 1, 'x') }, { 0, false })
    -- The first attempt is committed at offset 1 and its reply lost, so is
    -- that of the second; the third gets offset 1.
    t.assert_equals({ c:publish(topic, 0, producer, 7, 'payload') }, { 1, true })
    t.assert_equals(c:fetch(topic, 0, 0, 10), { { 0, 'x' }, { 1, 'payload' } })
    -- With no retries left, the outcome is unknown: TIMEOUT. A later
    -- publish of the same seq tells it.
    cg.server:exec(function()
        require('zmq_broker.broker').test_hooks.drop_reply = function() return true end
    end)
    local c0 = new_client(cg, { timeout = 0.1, retries = 0 })
    local offset, err = c0:publish(topic, 0, producer, 8, 'next')
    t.assert_equals(offset, nil)
    t.assert_equals(err, { code = 'TIMEOUT', unknown = true })
    cg.server:exec(function()
        require('zmq_broker.broker').test_hooks.drop_reply = nil
    end)
    t.assert_equals({ c0:publish(topic, 0, producer, 8, 'next') }, { 2, true })
end

-- The client: a retry sends the request as it was encoded at first, a
-- reply that comes while a resend fails is the reply, and a call that ends
-- in any way leaves nothing pending.
g.test_client_retries = function(cg)
    local topic, producer = unique('t'), unique('p')
    cg.server:exec(function(id)
        local dropped = 0
        require('zmq_broker.broker').test_hooks.drop_reply = function(request)
            if request[5] == id and dropped < 1 then
                dropped = dropped + 1
                return true
            end
            return false
        end
    end, { producer })
    -- The caller changes its payloads while the call waits: the retry is
    -- the request of the call, not the changed one.
    local c = new_client(cg, { timeout = 0.3, retries = 2 })
    local payloads = { 'a', 'b' }
    local res
    fiber.create(function()
        res = { c:publish_batch(topic, 0, producer, 1, payloads) }
    end)
    fiber.sleep(0.1)
    payloads[1] = 'changed'
    t.helpers.retrying({ timeout = 5 }, function() t.assert(res ~= nil) end)
    t.assert_equals(res, { { 0, 1 }, true })
    t.assert_equals(c:fetch(topic, 0, 0, 10), { { 0, 'a' }, { 1, 'b' } })

    -- The resend fails, after the reply to the first attempt has come.
    local slow = unique('p')
    cg.server:exec(function(id)
        require('zmq_broker.broker').test_hooks.drop_reply = function(request)
            if request[5] == id then
                package.loaded.fiber.sleep(0.3) -- the reply comes late
            end
            return false
        end
    end, { slow })
    local c1 = new_client(cg, { timeout = 0.2, retries = 1 })
    local real = c1.socket
    local sends = 0
    ---The first send goes; the next ones fail once the reply is in.
    ---@param name string
    local function failing(name)
        return function(_, ...)
            sends = sends + 1
            if sends == 1 then
                return real[name](real, ...)
            end
            fiber.sleep(0.3)
            return nil, 'the resend fails'
        end
    end
    c1.socket = setmetatable({
        send = failing('send'),
        send_value = failing('send_value'),
    }, { __index = function(_, k)
        local v = real[k]
        if type(v) == 'function' then
            return function(_, ...) return v(real, ...) end
        end
        return v
    end }) --[[@as broker.Socket]]
    t.assert_equals({ c1:publish(topic, 1, slow, 1, 'x') }, { 0, false })
    t.assert_equals(next(c1.pending), nil)

    -- A cancelled call leaves nothing pending.
    local c2 = assert(client.new({ connect = 'tcp://127.0.0.1:1', context = cg.ctx,
        timeout = 10 }))
    table.insert(cg.clients, c2)
    local f = fiber.new(function() return c2:fetch(topic, 0, 0, 1) end)
    f:set_joinable(true)
    fiber.sleep(0.05)
    t.assert_not_equals(next(c2.pending), nil)
    f:cancel()
    t.assert_equals(f:join(), false)
    t.assert_equals(next(c2.pending), nil)
end

g.test_seq_conflict = function(cg)
    local c = new_client(cg)
    local topic, producer = unique('t'), unique('p')
    t.assert_equals({ c:publish(topic, 0, producer, 1, 'a') }, { 0, false })
    local _, err = c:publish(topic, 0, producer, 1, 'b')
    t.assert_covers(err, { code = 'SEQ_CONFLICT', seq = 1 })
    _, err = c:publish(topic, 1, producer, 1, 'a')
    t.assert_covers(err, { code = 'SEQ_CONFLICT', seq = 1 })
    _, err = c:publish(unique('t'), 0, producer, 1, 'a')
    t.assert_covers(err, { code = 'SEQ_CONFLICT', seq = 1 })
    -- A batch with one conflicting message publishes none of them.
    local _, berr = c:publish_batch(topic, 0, producer, 0, { 'z', 'b' })
    t.assert_covers(berr, { code = 'SEQ_CONFLICT', seq = 1 })
    t.assert_equals(c:fetch(topic, 0, 0, 10), { { 0, 'a' } })
    -- Another producer may use the seq.
    t.assert_equals({ c:publish(topic, 0, unique('p'), 1, 'b') }, { 1, false })
end

-- The same (producer_id, seq) published at once to two partitions, by a
-- single publish and by a batch, both held just before their commit: one
-- is published, the other gets SEQ_CONFLICT with the seq, never INTERNAL.
-- Partition 0 sent as the msgpack double -0.0 is partition 0, latch
-- included: a publish to it waits for one to 0 in progress.
g.test_partition_negative_zero = function(cg)
    local c = new_client(cg)
    local topic = unique('t')
    cg.server:exec(function()
        rawset(_G --[[@as table]], 'broker_release', false)
        rawset(_G --[[@as table]], 'broker_parked', 0)
        require('zmq_broker.broker').test_hooks.before_commit = function()
            rawset(_G --[[@as table]], 'broker_parked', rawget(_G --[[@as table]], 'broker_parked') + 1)
            while not rawget(_G --[[@as table]], 'broker_release') do
                package.loaded.fiber.sleep(0.01)
            end
        end
    end)
    local first
    fiber.create(function() first = { c:publish(topic, 0, unique('p'), 1, 'a') } end)
    fiber.sleep(0.05)
    -- [id, 'PUBLISH', topic, -0.0, producer_id, seq, payload], the partition
    -- an MP_FLOAT64 of -0.0.
    local raw = '\x97' .. msgpack.encode(1) .. msgpack.encode('PUBLISH') ..
        msgpack.encode(topic) .. '\xcb\x80\0\0\0\0\0\0\0' ..
        msgpack.encode(unique('p')) .. msgpack.encode(1) .. msgpack.encode('b')
    local dealer = assert(cg.ctx:socket('dealer', {
        connect = cg.endpoint, curve_serverkey = cg.server_public,
        curve_publickey = cg.admin_keys[1], curve_secretkey = cg.admin_keys[2],
    }))
    assert(dealer:send(raw))
    fiber.sleep(0.2)
    t.assert_equals(cg.server:exec(function()
        return rawget(_G --[[@as table]], 'broker_parked')
    end), 1, 'the second publish waits for the latch of partition 0')
    cg.server:exec(function() rawset(_G --[[@as table]], 'broker_release', true) end)
    local second = dealer:recv_value(5)
    dealer:close(0)
    t.helpers.retrying({ timeout = 5 }, function() t.assert(first ~= nil) end)
    t.assert_equals(first, { 0, false })
    t.assert_covers(second, { ok = true, offset = 1 })
    t.assert_equals(c:fetch(topic, 0, 0, 10), { { 0, 'a' }, { 1, 'b' } })
end

g.test_seq_race_across_partitions = function(cg)
    for _, batch_first in ipairs({ false, true }) do
        local c = new_client(cg)
        local topic, producer = unique('t'), unique('p')
        cg.server:exec(function()
            rawset(_G --[[@as table]], 'broker_release', false)
            require('zmq_broker.broker').test_hooks.before_commit = function()
                while not rawget(_G --[[@as table]], 'broker_release') do
                    package.loaded.fiber.sleep(0.01)
                end
            end
        end)
        local results = {}
        local function single()
            results.single = { c:publish(topic, 0, producer, 5, 'x') }
        end
        local function batch()
            results.batch = { c:publish_batch(topic, 1, producer, 4, { 'w', 'x' }) }
        end
        fiber.create(batch_first and batch or single)
        fiber.sleep(0.05)
        fiber.create(batch_first and single or batch)
        fiber.sleep(0.2)
        cg.server:exec(function() rawset(_G --[[@as table]], 'broker_release', true) end)
        t.helpers.retrying({ timeout = 5 }, function()
            t.assert(results.single ~= nil and results.batch ~= nil)
        end)
        local first, second = results.single, results.batch
        if batch_first then
            first, second = second, first
        end
        t.assert(first[1] ~= nil, 'the first one is published')
        t.assert(second[1] == nil, 'the second one is not')
        t.assert_covers(second[2] or {}, { code = 'SEQ_CONFLICT', seq = 5 })
        t.assert_equals(c:fetch(topic, batch_first and 0 or 1, 0, 10), {})
    end
end

-- Several clients, several fibers each, publish to one partition while
-- every publish yields between its insert and its commit; a reader follows
-- the partition meanwhile. Offsets are contiguous, each fetch starts at the
-- offset asked (no message is visible before one of a lower offset), and
-- the messages of each producer are in the order it published them.
g.test_order_concurrent = function(cg)
    cg.server:exec(function()
        require('zmq_broker.broker').test_hooks.before_commit = function()
            package.loaded.fiber.sleep(math.random() * 0.002)
        end
    end)
    local topic = unique('t')
    local CLIENTS, FIBERS, MESSAGES = 3, 4, 15
    local total = CLIENTS * FIBERS * MESSAGES
    local done, failures = 0, {}
    for ci = 1, CLIENTS do
        local c = new_client(cg)
        for fi = 1, FIBERS do
            fiber.create(function()
                local producer = ('%s.%d.%d'):format(topic, ci, fi)
                for s = 1, MESSAGES do
                    local offset, err = c:publish(topic, 0, producer, s, producer .. ':' .. s)
                    if offset == nil then
                        table.insert(failures, err)
                    end
                end
                done = done + 1
            end)
        end
    end
    local reader = new_client(cg)
    local seen = {}
    while #seen < total and #failures == 0 do
        local messages = assert(reader:fetch(topic, 0, #seen, 1000))
        for i, m in ipairs(messages) do
            t.assert_equals(m[1], #seen, 'fetch from ' .. (#seen - i + 1))
            seen[#seen + 1] = m[2]
        end
        if #messages == 0 then
            fiber.sleep(0.001)
        end
    end
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert_equals(done, CLIENTS * FIBERS)
    end)
    t.assert_equals(failures, {})
    t.assert_equals(#seen, total)
    local last = {}
    for _, payload in ipairs(seen) do
        local producer, s = payload:match('^(.+):(%d+)$')
        t.assert_equals(tonumber(s), (last[producer] or 0) + 1, payload)
        last[producer] = tonumber(s)
    end
    t.assert_equals(reader:fetch(topic, 0, total, 10), {})
end

-- Acknowledgements out of order: the cursor moves over the contiguous
-- prefix only.
g.test_cursor_gap = function(cg)
    local c = new_client(cg)
    local topic, group = unique('t'), unique('g')
    t.assert_equals(c:publish_batch(topic, 0, unique('p'), 1, { 'a', 'b', 'c', 'd', 'e' }),
        { 0, 1, 2, 3, 4 })
    t.assert_equals(c:cursor(group, topic, 0), 0)
    t.assert_equals(c:commit(group, topic, 0, 0), 1)
    t.assert_equals(c:commit(group, topic, 0, 2), 1)
    t.assert_equals(c:commit(group, topic, 0, 3), 1)
    t.assert_equals(c:cursor(group, topic, 0), 1)
    t.assert_equals(c:commit(group, topic, 0, 1), 4)
    t.assert_equals(c:commit(group, topic, 0, 2), 4) -- acknowledged before
    local _, err = c:commit(group, topic, 0, 5)
    t.assert_covers(err, { code = 'OFFSET_OUT_OF_RANGE', next = 5 })
    t.assert_equals(c:commit(group, topic, 0, 4), 5)
    -- Groups are apart.
    t.assert_equals(c:cursor(unique('g'), topic, 0), 0)
    -- SEEK back forgets the acknowledgements below the new cursor only.
    local other = unique('g')
    t.assert_equals(c:commit(other, topic, 0, 3), 0)
    t.assert_equals(c:commit(other, topic, 0, 1), 0)
    t.assert_equals(c:seek(other, topic, 0, 2), 2)
    t.assert_equals(c:commit(other, topic, 0, 2), 4)
    -- SEEK sets the cursor, then moves it over the acknowledgements already
    -- recorded from there with no gap.
    local third = unique('g')
    t.assert_equals(c:commit(third, topic, 0, 1), 0)
    t.assert_equals(c:commit(third, topic, 0, 2), 0)
    t.assert_equals(c:seek(third, topic, 0, 1), 3)
    -- Back: the acknowledgements the cursor passed are gone with it.
    t.assert_equals(c:seek(third, topic, 0, 0), 0)
    t.assert_equals(c:commit(third, topic, 0, 0), 1)
end

-- Retention by size and by TTL against a lagging group: the group gets
-- OFFSET_EXPIRED with the earliest offset kept, and goes on after a SEEK.
g.test_retention_lagging_group = function(cg)
    local c = new_client(cg)
    local topic, group, producer = unique('t'), unique('g'), unique('p')
    local payloads = {}
    for i = 1, 10 do
        payloads[i] = 'm' .. i
    end
    t.assert_equals(c:publish_batch(topic, 0, producer, 1, payloads),
        { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 })
    t.assert_equals(c:commit(group, topic, 0, 0), 1)
    -- A new group whose first COMMIT is above its cursor stays at 0.
    local ahead = unique('g')
    t.assert_equals(c:commit(ahead, topic, 0, 5), 0)
    set_retention(cg, { max_messages = 3, interval = 0.05 })
    t.helpers.retrying({ timeout = 5 }, function()
        local _, err = c:fetch(topic, 0, 0, 10)
        t.assert_covers(err, { code = 'OFFSET_EXPIRED', earliest = 7 })
    end)
    local _, err = c:cursor(group, topic, 0)
    t.assert_covers(err, { code = 'OFFSET_EXPIRED', earliest = 7 })
    _, err = c:cursor(ahead, topic, 0)
    t.assert_covers(err, { code = 'OFFSET_EXPIRED', earliest = 7 })
    _, err = c:commit(group, topic, 0, 1)
    t.assert_covers(err, { code = 'OFFSET_EXPIRED', earliest = 7 })
    _, err = c:seek(group, topic, 0, 6)
    t.assert_covers(err, { code = 'OFFSET_EXPIRED', earliest = 7 })
    t.assert_equals(c:seek(group, topic, 0, 7), 7)
    t.assert_equals(c:fetch(topic, 0, 7, 10), { { 7, 'm8' }, { 8, 'm9' }, { 9, 'm10' } })
    t.assert_equals(c:commit(group, topic, 0, 7), 8)
    -- A new group starts at the earliest offset kept.
    t.assert_equals(c:cursor(unique('g'), topic, 0), 7)
    -- Deduplication holds as long as the message is kept: seq 1 is gone,
    -- seq 10 is not.
    t.assert_equals({ c:publish(topic, 0, producer, 10, 'm10') }, { 9, true })
    t.assert_equals({ c:publish(topic, 0, producer, 1, 'm1') }, { 10, false })

    -- By TTL: everything published before the TTL is gone.
    set_retention(cg, { ttl = 0.5, interval = 0.05 })
    t.helpers.retrying({ timeout = 5 }, function()
        local _, e = c:fetch(topic, 0, 10, 10)
        t.assert_covers(e, { code = 'OFFSET_EXPIRED', earliest = 11 })
    end)
    t.assert_equals(c:fetch(topic, 0, 11, 10), {})
    t.assert_equals({ c:publish(topic, 0, producer, 11, 'm11') }, { 11, false })
    t.assert_equals(c:fetch(topic, 0, 11, 10), { { 11, 'm11' } })
end

-- A retention config with a TTL or an interval that is not a finite
-- positive number is refused before anything changes: the messages and the
-- policy in force stay.
g.test_retention_rejects_bad_config = function(cg)
    local c = new_client(cg)
    local topic, producer = unique('t'), unique('p')
    set_retention(cg, { max_messages = 3, interval = 0.05 })
    t.assert_equals(c:publish_batch(topic, 0, producer, 1, { 'a', 'b', 'c', 'd' }),
        { 0, 1, 2, 3 })
    t.helpers.retrying({ timeout = 5 }, function()
        local _, err = c:fetch(topic, 0, 0, 10)
        t.assert_covers(err, { code = 'OFFSET_EXPIRED', earliest = 1 })
    end)
    local errs = cg.server:exec(function()
        local broker = require('zmq_broker.broker')
        local res = {}
        for _, r in ipairs({ { ttl = 0 / 0 }, { ttl = 1 / 0 }, { ttl = -1 },
            { interval = 0 / 0 }, { interval = 1 / 0 }, { interval = 0 } }) do
            r.max_messages = 3
            local ok, err = pcall(broker.apply, { retention = r })
            table.insert(res, ok and 'accepted' or tostring(err))
        end
        local ok, err = pcall(broker.apply, { retention = { max_messages = (0 / 0) --[[@as integer]] } })
        table.insert(res, ok and 'accepted' or tostring(err))
        return res
    end)
    t.assert_equals(#errs, 7)
    for _, err in ipairs(errs) do
        t.assert_str_contains(err, 'must be a positive')
    end
    -- The messages kept are still there, and the old policy still applies.
    fiber.sleep(0.2)
    t.assert_equals(c:fetch(topic, 0, 1, 10), { { 1, 'b' }, { 2, 'c' }, { 3, 'd' } })
    t.assert_equals({ c:publish(topic, 0, producer, 5, 'e') }, { 4, false })
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(c:fetch(topic, 0, 2, 10), { { 2, 'c' }, { 3, 'd' }, { 4, 'e' } })
    end)
end

-- Stage 4: CURVE, ZAP and authorisation by principal.

-- A key that is not in the space is refused by ZAP (400): the handshake
-- fails, no request reaches the broker, the calls time out.
g.test_unknown_key_refused = function(cg)
    local topic = unique('t')
    local public, secret = keypair()
    -- A DEALER whose monitor is up before it connects.
    local dealer = assert(cg.ctx:socket('dealer', {
        curve_serverkey = cg.server_public, curve_publickey = public,
        curve_secretkey = secret,
    }))
    local mon = assert(dealer:monitor({ 'handshake_failed_auth', 'handshake_succeeded' }))
    assert(dealer:connect(cg.endpoint))
    local ev = assert(mon:recv(5))
    t.assert_covers(ev, { event = 'handshake_failed_auth', value = 400 })
    -- libzmq 4.3.5 does not reconnect a socket that got an ERROR: what it
    -- sends goes nowhere. The ERROR ends the session, and its pipe ends
    -- once the socket has processed the commands of that, which the send
    -- itself may do while the I/O thread answers them: a send before then
    -- queues the message into the pipe that goes away, a send after then
    -- finds a DEALER with no pipe and waits for one that never comes (a
    -- send without a timeout hung there). Either, and nothing else.
    local ok, err = dealer:send(msgpack.encode({ 1, 'PUBLISH', topic, 0, 'p', 1, 'a' }), 0.3)
    if not ok then
        local code = err and err.code
        t.assert(code == errno.EAGAIN or code == errno.ETIMEDOUT, tostring(err))
    end
    t.assert_equals(mon:recv(0.3), nil)
    t.assert_equals(dealer:recv(0.3), nil)
    mon:close()
    dealer:close(0)
    t.assert_equals(new_client(cg):fetch(topic, 0, 0, 10), {})
    -- The key, once it is a principal's, gets in on a new connection.
    cg.server:exec(function(n, k)
        require('zmq_broker.authz').put(n, k, { produce = true })
    end, { unique('principal'), public })
    local c = new_client(cg, { keys = { public, secret } })
    t.assert_equals({ c:publish(topic, 0, 'p', 1, 'a') }, { 0, false })
end

-- A principal without the right to a topic: FORBIDDEN, and nothing is
-- published or read.
g.test_forbidden_topic = function(cg)
    local mine, other = unique('t'), unique('t')
    local _, keys = new_principal(cg, { produce = { mine } })
    local c = new_client(cg, { keys = keys })
    t.assert_equals({ c:publish(mine, 0, unique('p'), 1, 'a') }, { 0, false })
    local _, err = c:publish(other, 0, unique('p'), 1, 'b')
    t.assert_covers(err, { code = 'FORBIDDEN' })
    err = select(2, c:publish_batch(other, 0, unique('p'), 1, { 'b', 'c' }))
    t.assert_covers(err, { code = 'FORBIDDEN' })
    -- produce is not consume.
    err = select(2, c:fetch(mine, 0, 0, 10))
    t.assert_covers(err, { code = 'FORBIDDEN' })
    local admin = new_client(cg)
    t.assert_equals(admin:fetch(other, 0, 0, 10), {})
    t.assert_equals(admin:fetch(mine, 0, 0, 10), { { 0, 'a' } })
    -- A right taken away refuses the next request of a connection
    -- admitted before; so does a principal deleted.
    local name, keys2 = new_principal(cg, { consume = { mine } })
    local c2 = new_client(cg, { keys = keys2 })
    t.assert_equals(c2:fetch(mine, 0, 0, 10), { { 0, 'a' } })
    cg.server:exec(function(n, k)
        require('zmq_broker.authz').put(n, k, { consume = {} })
    end, { name, keys2[1] })
    err = select(2, c2:fetch(mine, 0, 0, 10))
    t.assert_covers(err, { code = 'FORBIDDEN' })
    cg.server:exec(function(n) require('zmq_broker.authz').delete(n) end, { name })
    err = select(2, c2:fetch(mine, 0, 0, 10))
    t.assert_covers(err, { code = 'UNAUTHENTICATED' })
end

-- The dedup key is (principal, producer_id, seq): two principals with the
-- same producer id and seq publish two messages, and each retry gets its
-- own offset back.
g.test_producer_ids_per_principal = function(cg)
    local topic = unique('t')
    local _, alice = new_principal(cg, { produce = { topic } })
    local _, bob = new_principal(cg, { produce = { topic } })
    local a = new_client(cg, { keys = alice })
    local b = new_client(cg, { keys = bob })
    t.assert_equals({ a:publish(topic, 0, 'p', 1, 'from alice') }, { 0, false })
    t.assert_equals({ b:publish(topic, 0, 'p', 1, 'from bob') }, { 1, false })
    t.assert_equals({ a:publish(topic, 0, 'p', 1, 'from alice') }, { 0, true })
    t.assert_equals({ b:publish(topic, 0, 'p', 1, 'from bob') }, { 1, true })
    -- At once too, to two partitions, each held before its commit: the
    -- latches of the two producers are apart, so neither waits for the
    -- other, and neither is a conflict.
    cg.server:exec(function()
        rawset(_G --[[@as table]], 'broker_release', false)
        rawset(_G --[[@as table]], 'broker_parked', 0)
        require('zmq_broker.broker').test_hooks.before_commit = function()
            rawset(_G --[[@as table]], 'broker_parked', rawget(_G --[[@as table]], 'broker_parked') + 1)
            while not rawget(_G --[[@as table]], 'broker_release') do
                package.loaded.fiber.sleep(0.01)
            end
        end
    end)
    local res = {}
    fiber.create(function() res.a = { a:publish(topic, 1, 'p', 2, 'x') } end)
    fiber.create(function() res.b = { b:publish(topic, 2, 'p', 2, 'y') } end)
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.server:exec(function()
            return rawget(_G --[[@as table]], 'broker_parked')
        end), 2, 'both publishes reach their commit at once')
    end)
    cg.server:exec(function() rawset(_G --[[@as table]], 'broker_release', true) end)
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert(res.a ~= nil and res.b ~= nil)
    end)
    t.assert_equals(res, { a = { 0, false }, b = { 0, false } })
    t.assert_equals(new_client(cg):fetch(topic, 0, 0, 10),
        { { 0, 'from alice' }, { 1, 'from bob' } })
end

-- COMMIT, CURSOR and SEEK need the right to the group as well as consume
-- on the topic.
g.test_group_right = function(cg)
    local topic, mine, other = unique('t'), unique('g'), unique('g')
    t.assert_equals(new_client(cg):publish_batch(topic, 0, unique('p'), 1, { 'a', 'b' }),
        { 0, 1 })
    local _, keys = new_principal(cg, { consume = { topic }, groups = { mine } })
    local c = new_client(cg, { keys = keys })
    t.assert_equals(c:commit(mine, topic, 0, 0), 1)
    t.assert_equals(c:cursor(mine, topic, 0), 1)
    t.assert_equals(c:seek(mine, topic, 0, 0), 0)
    local _, err = c:commit(other, topic, 0, 0)
    t.assert_covers(err, { code = 'FORBIDDEN' })
    err = select(2, c:cursor(other, topic, 0))
    t.assert_covers(err, { code = 'FORBIDDEN' })
    err = select(2, c:seek(other, topic, 0, 1))
    t.assert_covers(err, { code = 'FORBIDDEN' })
    t.assert_equals(new_client(cg):cursor(other, topic, 0), 0, 'nothing committed')
    -- The group's right without consume on the topic is not enough.
    local _, keys2 = new_principal(cg, { groups = true })
    err = select(2, new_client(cg, { keys = keys2 }):commit(mine, topic, 0, 1))
    t.assert_covers(err, { code = 'FORBIDDEN' })
    t.assert_equals(new_client(cg):cursor(mine, topic, 0), 0)
end

-- A request with no principal: on an endpoint without CURVE (here one
-- that the broker serves by mistake) the connection has no User-Id, and
-- every request is UNAUTHENTICATED.
g.test_no_principal = function(cg)
    local c = new_client(cg, { endpoint = cg.plain_endpoint, plain = true })
    local topic = unique('t')
    local _, err = c:publish(topic, 0, unique('p'), 1, 'a')
    t.assert_covers(err, { code = 'UNAUTHENTICATED' })
    err = select(2, c:fetch(topic, 0, 0, 10))
    t.assert_covers(err, { code = 'UNAUTHENTICATED' })
    err = select(2, c:cursor(unique('g'), topic, 0))
    t.assert_covers(err, { code = 'UNAUTHENTICATED' })
    t.assert_equals(new_client(cg):fetch(topic, 0, 0, 10), {})
end

-- A peer that claims a principal: a handshake of its own, which gives
-- the connection the ZMTP properties it likes. The binding does not set
-- ZMQ_METADATA, so the test speaks ZMTP 3.0 itself.
g.test_forged_principal = function(cg)
    local topic = unique('t')
    for _, props in ipairs({
        { { 'User-Id', 'stage1' } },
        { { 'User-Id', 'stage1' }, { 'X-Broker-Auth', 'guess' } },
    }) do
        local reply = zmtp_request(cg.plain_endpoint, props,
            { 1, 'PUBLISH', topic, 0, unique('p'), 1, 'forged' })
        t.assert_covers(reply, { id = 1, ok = false, code = 'UNAUTHENTICATED' })
    end
    t.assert_equals(new_client(cg):fetch(topic, 0, 0, 10), {})
    -- The sockets must be in the context of the broker's ZAP handler: an
    -- apply with another one fails, and changes nothing.
    local err = cg.server:exec(function(cfg)
        cfg.context = 'not-zmq-role'
        local ok, e = pcall(function() require('zmq_broker.broker').apply(cfg) end)
        return not ok and tostring(e) or 'applied'
    end, { BROKER_CFG })
    t.assert_str_contains(err, 'they must be one')
    t.assert_equals({ new_client(cg):publish(topic, 0, unique('p'), 1, 'a') }, { 0, false })
end

-- A principal deleted and created again under its name, with a new key,
-- is a new one: the connections of the old one are refused, and its
-- producers start anew. A put of the name that is there keeps it.
g.test_principal_recreated = function(cg)
    local topic = unique('t')
    local rights = { produce = { topic } }
    local name, old_keys = new_principal(cg, rights)
    local old = new_client(cg, { keys = old_keys })
    t.assert_equals({ old:publish(topic, 0, 'p', 1, 'a') }, { 0, false })
    local public, secret = keypair()
    cg.server:exec(function(n, k, r)
        local authz = require('zmq_broker.authz')
        authz.delete(n)
        authz.put(n, k, r)
    end, { name, public, rights })
    local res, err = old:publish(topic, 0, 'p', 2, 'b')
    t.assert_equals(res, nil)
    t.assert_covers(err, { code = 'UNAUTHENTICATED' })
    local new = new_client(cg, { keys = { public, secret } })
    t.assert_equals({ new:publish(topic, 0, 'p', 1, 'c') }, { 1, false })
    cg.server:exec(function(n, k, r)
        require('zmq_broker.authz').put(n, k, r)
    end, { name, public, { produce = { topic }, consume = { topic } } })
    t.assert_equals({ new:publish(topic, 0, 'p', 1, 'c') }, { 1, true })
    t.assert_equals(new:fetch(topic, 0, 0, 10), { { 0, 'a' }, { 1, 'c' } })
end

-- A principal without an incarnation (a row of the space as it was before
-- incarnations) is refused: none is not taken as matching none.
g.test_principal_without_incarnation = function(cg)
    local name = unique('principal')
    local public, secret = keypair()
    cg.server:exec(function(n, k)
        local s = box.space.broker_principals
        local format = s:format()
        rawset(_G --[[@as table]], 'broker_principals_format', format)
        s:format({ unpack(format, 1, 7) })
        s:insert({ n, k, true, true, true, true, true })
    end, { name, public })
    local ok, res = pcall(function()
        local _, err = new_client(cg, { keys = { public, secret } }):fetch(unique('t'), 0, 0, 10)
        t.assert_covers(err, { code = 'UNAUTHENTICATED' })
    end)
    cg.server:exec(function(n)
        local s = box.space.broker_principals
        s:delete({ n })
        s:format(rawget(_G --[[@as table]], 'broker_principals_format'))
    end, { name })
    if not ok then
        error(res, 0)
    end
end

-- A ZAP handler of new settings that fails to start leaves the old one
-- running: new connections are still admitted with their principal, and
-- a corrected apply then succeeds.
g.test_zap_restart_fails = function(cg)
    local topic = unique('t')
    local err = cg.server:exec(function(cfg)
        local auth = require('zmq').auth --[[@as table]]
        local zap = auth.zap
        rawset(auth, 'zap', function()
            rawset(auth, 'zap', zap)
            error('injected', 0)
        end)
        cfg.zap = { workers = 2 }
        local ok, e = pcall(function() require('zmq_broker.broker').apply(cfg) end)
        rawset(auth, 'zap', zap)
        return not ok and tostring(e) or 'applied'
    end, { BROKER_CFG })
    t.assert_equals(err, 'injected')
    t.assert_equals({ new_client(cg):publish(topic, 0, unique('p'), 1, 'a') }, { 0, false })
    cg.server:exec(function(cfg)
        cfg.zap = { workers = 2 }
        require('zmq_broker.broker').apply(cfg)
    end, { BROKER_CFG })
    t.assert_equals({ new_client(cg):publish(topic, 0, unique('p'), 1, 'b') }, { 1, false })
end

-- A reopen of the socket while a request is in its commit: the reply has
-- no socket to go to and is dropped, and the one fiber that serves the
-- socket serves the new one.
g.test_reopen_during_commit = function(cg)
    local topic = unique('t')
    local cfg = {}
    for k, v in pairs(BROKER_CFG) do
        cfg[k] = v
    end
    cfg.workers = 1
    cg.server:exec(function(c)
        require('zmq_broker.broker').apply(c)
        rawset(_G --[[@as table]], 'broker_release', false)
        rawset(_G --[[@as table]], 'broker_parked', 0)
        require('zmq_broker.broker').test_hooks.before_commit = function()
            rawset(_G --[[@as table]], 'broker_parked', rawget(_G --[[@as table]], 'broker_parked') + 1)
            while not rawget(_G --[[@as table]], 'broker_release') do
                package.loaded.fiber.sleep(0.01)
            end
        end
    end, { cfg })
    local done = false
    fiber.create(function()
        new_client(cg, { timeout = 0.5, retries = 0 }):publish(topic, 0, 'p', 1, 'a')
        done = true
    end)
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.server:exec(function()
            return rawget(_G --[[@as table]], 'broker_parked')
        end), 1)
    end)
    -- Another option: zmq.role reopens the socket; the bind is the same,
    -- so the old one is closed first.
    local role_cfg = { context = cg.role_cfg.context, sockets = {
        broker = { type = 'router', bind = cg.endpoint, options = {
            curve_server = true, curve_secretkey = cg.server_secret, sndhwm = 999,
        } },
        plain = cg.role_cfg.sockets.plain,
    } }
    cg.server:exec(function(c)
        local zrole = require('zmq.role')
        local sock = assert(zrole.socket('broker'))
        zrole.apply(c)
        assert(sock:is_closed() and zrole.socket('broker') ~= sock, 'reopened')
        require('zmq_broker.broker').test_hooks.before_commit = nil
        rawset(_G --[[@as table]], 'broker_release', true)
    end, { role_cfg })
    t.helpers.retrying({ timeout = 5 }, function() t.assert(done) end)
    local ok, res = pcall(function()
        t.assert_equals(cg.server:exec(function(tp)
            return box.space.broker_messages:select({ tp, 0 })[1].payload
        end, { topic }), 'a', 'the publish is committed')
        t.assert_equals({ new_client(cg, { timeout = 2, retries = 0 })
            :publish(topic, 0, 'p', 2, 'b') }, { 1, false })
    end)
    cg.server:exec(function(c) require('zmq.role').apply(c) end, { cg.role_cfg })
    if not ok then
        error(res, 0)
    end
end

---A DEALER of the principal of every right to the broker's endpoint over
---CURVE, with the routing id `routing_id` (libzmq's own if nil).
---@param cg table
---@param routing_id? string
---@return zmq.Socket
local function raw_dealer(cg, routing_id)
    return assert(cg.ctx:socket('dealer', {
        connect = cg.endpoint, linger = 0, routing_id = routing_id,
        curve_serverkey = cg.server_public,
        curve_publickey = cg.admin_keys[1], curve_secretkey = cg.admin_keys[2],
    }))
end

---The ids of the replies that `sock` gets within `timeout` seconds.
---@param sock zmq.Socket
---@param timeout number
---@return any[]
local function reply_ids(sock, timeout)
    local ids = {}
    local deadline = fiber.clock() + timeout
    while true do
        local left = deadline - fiber.clock()
        local data = left > 0 and sock:recv(left) or nil
        if data == nil then
            return ids
        end
        table.insert(ids, msgpack.decode(data).id)
    end
end

-- A client that sets its own routing id gets no reply (hardening: the
-- next client of that id would get its replies). README.md, Threat model.
g.test_own_routing_id = function(cg)
    local topic = unique('t')
    local sock = raw_dealer(cg, 'mine')
    sock:send(msgpack.encode({ 1, 'PUBLISH', topic, 0, unique('p'), 1, 'a' }))
    t.assert_equals(reply_ids(sock, 1), {})
    sock:close(0)
    t.assert_equals(new_client(cg):fetch(topic, 0, 0, 10), {})
end

-- The reply to a request whose client went away is not delivered to the
-- next client in two cases: it sets the readable routing id of the first,
-- or neither sets one. Not a guarantee: README.md, Threat model.
g.test_reply_to_gone_client = function(cg)
    local topic = unique('t')
    t.assert_equals({ new_client(cg):publish(topic, 0, unique('p'), 1, 'secret') },
        { 0, false })
    for _, rid in ipairs({ 'same-id', false }) do
        cg.server:exec(function()
            rawset(_G --[[@as table]], 'broker_release', false)
            rawset(_G --[[@as table]], 'broker_parked', 0)
            require('zmq_broker.broker').test_hooks.drop_reply = function(request)
                if request[2] == 'FETCH' then
                    rawset(_G --[[@as table]], 'broker_parked',
                        rawget(_G --[[@as table]], 'broker_parked') + 1)
                    while not rawget(_G --[[@as table]], 'broker_release') do
                        package.loaded.fiber.sleep(0.01)
                    end
                end
                return false
            end
        end)
        local first = raw_dealer(cg, rid or nil)
        first:send(msgpack.encode({ 1, 'FETCH', topic, 0, 0, 10 }))
        -- With its own id, the fixed broker drops it before the hook.
        pcall(t.helpers.retrying, { timeout = 1 }, function()
            t.assert_equals(cg.server:exec(function()
                return rawget(_G --[[@as table]], 'broker_parked')
            end), 1)
        end)
        first:close(0)
        fiber.sleep(0.2)
        local second = raw_dealer(cg, rid or nil)
        second:send(msgpack.encode({ 2, 'FETCH', unique('t'), 0, 0, 10 }))
        fiber.sleep(0.2)
        cg.server:exec(function() rawset(_G --[[@as table]], 'broker_release', true) end)
        local ids = reply_ids(second, 1)
        second:close(0)
        for _, id in ipairs(ids) do
            t.assert_not_equals(id, 1, 'the reply to the first client')
        end
        if not rid then
            t.assert_equals(ids, { 2 })
        end
    end
end

-- An apply fails if the config of zmq.role sets router_handover on a
-- socket that the broker serves.
g.test_router_handover_refused = function(cg)
    local err = cg.server:exec(function(cfg)
        local config = require('config')
        local own = rawget(config, 'get')
        local get = config.get
        rawset(config, 'get', function(self, path)
            local v = get(self, path)
            if path == 'roles_cfg' then
                local mp = package.loaded.msgpack
                v = mp.decode(mp.encode(v))
                v['zmq.role'].sockets.broker.options.router_handover = true
            end
            return v
        end)
        local ok, e = pcall(function() require('zmq_broker.broker').apply(cfg) end)
        rawset(config, 'get', own)
        return not ok and tostring(e) or 'applied'
    end, { BROKER_CFG })
    t.assert_str_contains(err, 'router_handover')
end

-- client.new takes the three CURVE keys together, or none: with some of
-- them it would connect without CURVE.
g.test_client_keys = function(cg)
    local public, secret = keypair()
    for _, opts in ipairs({
        { public_key = public, secret_key = secret },
        { server_key = cg.server_public, public_key = public },
        { secret_key = secret },
    }) do
        opts.connect, opts.context = cg.endpoint, cg.ctx
        t.assert_error_msg_contains('all three, or none', function() client.new(opts) end)
    end
end

-- authz.put refuses what is not a principal, and a key that another
-- principal has.
g.test_put_checks = function(cg)
    local errs = cg.server:exec(function(public)
        local authz = require('zmq_broker.authz')
        local res = {}
        for _, args in ipairs({
            { '', public, {} },
            { 'bad\1name', public, {} },
            { 'n', 'short', {} },
            { 'n', public, { produce = 'orders' } },
            { 'n', public, { produce = { 'a', [3] = 'b' } } },
            { 'n', public, { produce = { '' } } },
            { 'n', public, { admin = true } },
        }) do
            local ok, err = pcall(authz.put, args[1], args[2], args[3])
            table.insert(res, ok and 'accepted' or tostring(err))
        end
        authz.put('one-key-a', public, {})
        local ok, err = pcall(authz.put, 'one-key-b', public, {})
        authz.delete('one-key-a')
        table.insert(res, ok and 'accepted' or tostring(err))
        return res
    end, { (keypair()) })
    t.assert_equals(#errs, 8)
    for _, err in ipairs(errs) do
        t.assert_not_equals(err, 'accepted')
    end
end

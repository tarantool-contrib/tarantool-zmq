-- The application role zmq.role in a cluster of luatest's:
--
--   replicaset r:  i1 (the leader) and i2, manual failover;
--   replicaset rp: p, alone, with an iproto peer URI of host 127.0.0.1 and
--                  an application thread;
--   replicaset c:  c1, a client.
--
-- Every test reloads the config it needs; after_each reloads the base one
-- (the role on every instance, no socket, i1 the leader). The test process
-- talks to the instances with sockets of its own.
local t = require('luatest')
local cbuilder = require('luatest.cbuilder')
local cluster = require('luatest.cluster')
local socket = require('socket')
local zmq = require('zmq')

local g = t.group('role')

local INSTANCES = { 'i1', 'i2', 'p', 'c1' }

---@param port number
---@return string
local function tcp(port)
    return 'tcp://127.0.0.1:' .. port
end

---Free tcp ports of 127.0.0.1, by name: below the ephemeral range of
---Linux (32768-60999), so that no connection and no bind to port * takes
---one of them while the tests use it.
---@param names string[]
---@return table<string, integer>
local function free_ports(names)
    local ctx = zmq.context()
    local ports = {}
    local r = require('digest').urandom(2)
    local port = 20000 + (r:byte(1) * 256 + r:byte(2)) % 9000
    for _, name in ipairs(names) do
        while true do
            port = port + 1
            local s = ctx:socket('pull', { bind = tcp(port), linger = 0 })
            if s ~= nil then
                s:close(0)
                break
            end
        end
        ports[name] = port
    end
    ctx:term(0)
    return ports
end


---The config: the role on every instance (unless opts.no_role), the role
---config of each instance from `roles_cfg`.
---@param cg table
---@param roles_cfg? table<string, table>
---@param opts? {leader?: string, no_role?: boolean}
---@return table
local function make_config(cg, roles_cfg, opts)
    opts = opts or {}
    local b = cbuilder:new()
        :use_group('g')
        :use_replicaset('r')
        :set_replicaset_option('replication.failover', 'manual')
        :set_replicaset_option('leader', opts.leader or 'i1')
        :add_instance('i1', {})
        :add_instance('i2', {})
        :use_replicaset('rp')
        :add_instance('p', {
            iproto = { advertise = { peer = { uri = '127.0.0.1:' .. cg.ports.iproto } } },
            threads = { groups = { { name = 'workers', size = 1 } } },
        })
        :use_replicaset('c')
        :add_instance('c1', {})
    if not opts.no_role then
        b:set_global_option('roles', { 'zmq.role' })
    end
    for name, rc in pairs(roles_cfg or {}) do
        b:set_instance_option(name, 'roles_cfg', { ['zmq.role'] = rc })
    end
    return b:config()
end

---Write the config and reload it on every instance: the errors of those
---that failed, by name.
---@param cg table
---@param config table
---@return table<string, string>
local function reload(cg, config)
    cg.cluster:sync(config)
    local errs = {}
    for _, name in ipairs(INSTANCES) do
        local ok, err = cg.cluster[name]:exec(function()
            local cfg = require('config')
            local rok, rerr = pcall(cfg.reload, cfg)
            return rok, rok and nil or tostring(rerr)
        end)
        if not ok then
            errs[name] = err
        end
    end
    return errs
end

---@param cg table
---@param config table
local function reload_ok(cg, config)
    t.assert_equals(reload(cg, config), {})
end

---Whether something listens on the tcp port.
---@param port integer
---@return boolean
local function listens(port)
    local s = socket.tcp_connect('127.0.0.1', port, 0.5)
    if s == nil then
        return false
    end
    s:close()
    return true
end

g.before_all(function(cg)
    cg.ports = free_ports({ 'iproto', 'ev1', 'ev2', 'a', 'b', 'c', 'rpc', 'wild',
        'busy', 'busy2', 'pub' })
    cg.cluster = cluster:new(make_config(cg), nil, { auto_cleanup = false })
    cg.cluster:start()
end)

g.after_all(function(cg)
    cg.cluster:drop()
end)

g.before_each(function(cg)
    cg.ctx = zmq.context({ linger = 0 })
end)

g.after_each(function(cg)
    cg.ctx:term(0)
    for _, name in ipairs(INSTANCES) do
        cg.cluster[name]:exec(function()
            local role = require('zmq.role')
            if rawget(_G --[[@as table]], 'test_hook') ~= nil then
                role.on_change(nil, rawget(_G --[[@as table]], 'test_hook') --[[@as function]])
                rawset(_G --[[@as table]], 'test_hook', nil)
            end
            local handlers = package.loaded['test.role_handlers']
            if handlers ~= nil then
                handlers.changes = {}
            end
            -- Socket methods a test made fail (methods_fail).
            local saved = rawget(_G --[[@as table]], 'test_saved') --[[@as table?]]
            if saved ~= nil then
                rawset(_G --[[@as table]], 'test_saved', nil)
                local ctx = require('zmq').context({ linger = 0 })
                local s = assert(ctx:socket('pull'))
                local methods = getmetatable(s).__index --[[@as table]]
                s:close(0)
                ctx:term(0)
                for method, fn in pairs(saved) do
                    rawset(methods, method, fn)
                end
            end
        end)
    end
    reload_ok(cg, make_config(cg))
end)

g.test_when_rw_follows_the_leader = function(cg)
    local function events(port)
        return { on_change = 'test.role_handlers.on_change',
                 sockets = { events = { type = 'pub', bind = tcp(port), when = 'rw' } } }
    end
    local roles_cfg = {
        i1 = events(cg.ports.ev1),
        i2 = events(cg.ports.ev2),
        c1 = { sockets = { feed = { type = 'sub', subscribe = '',
            connect = { replicaset = 'r', socket = 'events' } } } },
    }
    reload_ok(cg, make_config(cg, roles_cfg))
    for _, name in ipairs({ 'i1', 'i2' }) do
        cg.cluster[name]:exec(function()
            local role = require('zmq.role')
            local seen = {}
            rawset(_G --[[@as table]], 'test_changes', seen)
            rawset(_G --[[@as table]], 'test_hook', role.on_change(function(old, new)
                seen[#seen + 1] = { 'api', old, new,
                    role.socket('events') ~= nil, box.info.ro }
            end))
        end)
    end
    t.assert_equals(cg.cluster.i1:exec(function()
        local role = require('zmq.role')
        return { role.mode(), role.socket('events') ~= nil }
    end), { 'rw', true })
    t.assert_equals(cg.cluster.i2:exec(function()
        local role = require('zmq.role')
        return { role.mode(), role.socket('events') ~= nil, role.status().events.state }
    end), { 'ro', false, 'closed' })
    t.assert_equals(cg.cluster.c1:exec(function()
        return require('zmq.role').status().feed.connect
    end), { tcp(cg.ports.ev1), tcp(cg.ports.ev2) })

    local function delivered(from, data)
        t.helpers.retrying({ timeout = 5 }, function()
            cg.cluster[from]:exec(function(d)
                assert(assert(require('zmq.role').socket('events')):send(d))
            end, { data })
            t.assert_equals(cg.cluster.c1:exec(function(d)
                local s = assert(require('zmq.role').socket('feed'))
                while true do
                    local got = s:recv(0.1)
                    if got == nil or got == d then
                        return got
                    end
                end
            end, { data }), data)
        end)
    end
    delivered('i1', 'from-i1')

    -- The leader moves to i2: i1 closes, then calls its hooks; i2 calls
    -- its hooks, then opens. The config hook comes first.
    reload_ok(cg, make_config(cg, roles_cfg, { leader = 'i2' }))
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.cluster.i1:exec(function()
            return require('zmq.role').mode()
        end), 'ro')
        t.assert_equals(cg.cluster.i2:exec(function()
            return require('zmq.role').socket('events') ~= nil
        end), true)
    end)
    local function changes(name)
        return cg.cluster[name]:exec(function()
            local all = {}
            for _, c in ipairs(package.loaded['test.role_handlers'].changes) do
                all[#all + 1] = c
            end
            for _, c in ipairs(rawget(_G --[[@as table]], 'test_changes') --[[@as table]]) do
                all[#all + 1] = c
            end
            return all
        end)
    end
    t.assert_equals(changes('i1'), {
        { 'cfg', 'rw', 'ro', false, true },
        { 'api', 'rw', 'ro', false, true },
    })
    t.assert_equals(changes('i2'), {
        { 'cfg', 'ro', 'rw', false, false },
        { 'api', 'ro', 'rw', false, false },
    })
    t.assert_not(listens(cg.ports.ev1))
    delivered('i2', 'from-i2')
end

g.test_on_change_usage = function(cg)
    cg.cluster.c1:exec(function()
        local role = require('zmq.role')
        ---@param msg string
        ---@param f function
        local function fails(msg, f)
            local ok, err = pcall(f)
            t.assert_not(ok)
            t.assert_str_contains(tostring(err), msg)
        end
        fails('fn must be a function', function() return role.on_change(1 --[[@as function]]) end)
        fails('old_fn is not a hook',
            function() return role.on_change(nil, function() end) end)
        local f = function() end
        t.assert_is(role.on_change(f), f)
        local f2 = function() end
        t.assert_is(role.on_change(f2, f), f2)
        role.on_change(nil, f2)
        fails('old_fn is not a hook', function() return role.on_change(nil, f2) end)
        t.assert_equals(role.mode(), 'rw')
    end)
end

g.test_bind_change_is_in_place = function(cg)
    local function jobs(port)
        return { p = { sockets = { jobs = { type = 'pull', bind = tcp(port) } } } }
    end
    reload_ok(cg, make_config(cg, jobs(cg.ports.a)))
    local before = cg.cluster.p:exec(function()
        return tostring(require('zmq.role').socket('jobs'))
    end)
    reload_ok(cg, make_config(cg, jobs(cg.ports.b)))
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { tostring(role.socket('jobs')), role.status().jobs.bind }
    end), { before, { tcp(cg.ports.b) } })
    t.assert_not(listens(cg.ports.a))
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.b) }))
    assert(push:send('job'))
    t.assert_equals(cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'job')
end

g.test_subscribe_change_is_in_place = function(cg)
    local pub = assert(cg.ctx:socket('pub', { bind = tcp(cg.ports.pub) }))
    local function feed(prefix)
        return { c1 = { sockets = { feed = { type = 'sub', connect = tcp(cg.ports.pub),
            subscribe = prefix } } } }
    end
    reload_ok(cg, make_config(cg, feed('a')))
    local before = cg.cluster.c1:exec(function()
        return tostring(require('zmq.role').socket('feed'))
    end)
    reload_ok(cg, make_config(cg, feed('b')))
    t.assert_equals(cg.cluster.c1:exec(function()
        return tostring(require('zmq.role').socket('feed'))
    end), before)
    t.helpers.retrying({ timeout = 5 }, function()
        assert(pub:send('a1'))
        assert(pub:send('b1'))
        t.assert_equals(cg.cluster.c1:exec(function()
            return assert(require('zmq.role').socket('feed')):recv(0.1)
        end), 'b1')
    end)
end

g.test_option_change_reopens = function(cg)
    local function jobs(options)
        return { p = { sockets = { jobs = { type = 'pull', bind = tcp(cg.ports.a),
            options = options } } } }
    end
    reload_ok(cg, make_config(cg, jobs({ rcvhwm = 100 })))
    local before = cg.cluster.p:exec(function()
        return tostring(require('zmq.role').socket('jobs'))
    end)
    -- linger is set on the open socket.
    reload_ok(cg, make_config(cg, jobs({ rcvhwm = 100, linger = 0.5 })))
    t.assert_equals(cg.cluster.p:exec(function()
        local s = assert(require('zmq.role').socket('jobs'))
        return { tostring(s), s.opts.linger }
    end), { before, 0.5 })
    -- Another option reopens it, on the same endpoint.
    reload_ok(cg, make_config(cg, jobs({ rcvhwm = 10 })))
    t.assert_not_equals(cg.cluster.p:exec(function()
        return tostring(require('zmq.role').socket('jobs'))
    end), before)
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.a) }))
    assert(push:send('job'))
    t.assert_equals(cg.cluster.p:exec(function()
        local s = assert(require('zmq.role').socket('jobs'))
        return { s:recv(5), s.opts.rcvhwm }
    end), { 'job', 10 })
end

g.test_rep_handler_and_metrics = function(cg)
    local function rpc(handler)
        return { p = { sockets = { rpc = { type = 'rep', bind = tcp(cg.ports.rpc),
            handler = handler, decode = true } } } }
    end
    reload_ok(cg, make_config(cg, rpc('test.role_handlers.echo')))
    local req = assert(cg.ctx:socket('req', { connect = tcp(cg.ports.rpc) }))
    assert(req:send_value({ x = 1 }))
    t.assert_equals(req:recv_value(5), { x = 1 })
    local before = cg.cluster.p:exec(function()
        return tostring(require('zmq.role').socket('rpc'))
    end)
    -- Another handler: the server restarts, the socket stays.
    reload_ok(cg, make_config(cg, rpc('test.role_handlers.tag')))
    assert(req:send_value('hi'))
    t.assert_equals(req:recv_value(5), { tag = 'v2', msg = 'hi' })
    t.assert_equals(cg.cluster.p:exec(function()
        return tostring(require('zmq.role').socket('rpc'))
    end), before)
    -- A handler that raises: an error reply, counted.
    reload_ok(cg, make_config(cg, rpc('test.role_handlers.fail')))
    assert(req:send_value('x'))
    t.assert_equals(req:recv_value(5), { error = 'failed on x' })

    local values = cg.cluster.p:exec(function()
        local metrics = require('metrics')
        local res = {}
        for _, m in ipairs(metrics.collect({ invoke_callbacks = true })) do
            if m.metric_name:sub(1, 8) == 'tnt_zmq_' and m.label_pairs.socket == 'rpc' then
                local key = m.metric_name .. (m.label_pairs.direction or '')
                res[key] = m.value
            end
        end
        return res
    end)
    t.assert_equals(values, {
        tnt_zmq_messages_totalin = 3,
        tnt_zmq_messages_totalout = 3,
        tnt_zmq_errors_total = 1,
        tnt_zmq_peers = 1,
    })
    -- A socket the config removes: closed, its metrics gone.
    reload_ok(cg, make_config(cg))
    t.assert_not(listens(cg.ports.rpc))
    t.assert_equals(cg.cluster.p:exec(function()
        local n = 0
        for _, m in ipairs(require('metrics').collect({ invoke_callbacks = true })) do
            if m.metric_name:sub(1, 8) == 'tnt_zmq_' and m.label_pairs.socket == 'rpc' then
                n = n + 1
            end
        end
        return { require('zmq.role').socket('rpc'), n }
    end), { nil, 0 })
end

g.test_serve_from_app_code = function(cg)
    reload_ok(cg, make_config(cg, { p = { sockets = {
        jobs = { type = 'pull', bind = tcp(cg.ports.a) },
        out = { type = 'pub', bind = tcp(cg.ports.b) },
    } } }))
    cg.cluster.p:exec(function()
        local role = require('zmq.role')
        ---@param msg string
        ---@param f function
        local function fails(msg, f)
            local ok, err = pcall(f)
            t.assert_not(ok)
            t.assert_str_contains(tostring(err), msg)
        end
        fails("no socket 'nope'", function() return role.serve('nope', function() end) end)
        fails('a rep, router, pull, sub or dealer socket',
            function() return role.serve('out', function() end) end)
        fails('handler must be a function',
            function() return role.serve('jobs', 1 --[[@as function]]) end)
        local got = {}
        rawset(_G --[[@as table]], 'test_got', got)
        role.serve('jobs', function(msg) got[#got + 1] = msg end)
    end)
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.a) }))
    assert(push:send('one'))
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.cluster.p:exec(function()
            return rawget(_G --[[@as table]], 'test_got')
        end), { 'one' })
    end)
    -- Stopped: the socket is the app's again.
    cg.cluster.p:exec(function() require('zmq.role').serve('jobs', nil) end)
    assert(push:send('two'))
    t.assert_equals(cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'two')
end

g.test_failed_apply_keeps_what_works = function(cg)
    local busy = assert(cg.ctx:socket('pull', { bind = tcp(cg.ports.busy) }))
    local function jobs(port, options)
        return { p = { sockets = { jobs = { type = 'pull', bind = tcp(port),
            options = options } } } }
    end
    reload_ok(cg, make_config(cg, jobs(cg.ports.a)))
    local before = cg.cluster.p:exec(function()
        return tostring(require('zmq.role').socket('jobs'))
    end)
    -- In place: the new bind fails, the old one stays.
    local errs = reload(cg, make_config(cg, jobs(cg.ports.busy)))
    t.assert_str_contains(errs.p, ('sockets.jobs: bind %s: zmq_bind: Address already in use')
        :format(tcp(cg.ports.busy)))
    -- A reopen: the new socket fails, the old one stays.
    errs = reload(cg, make_config(cg, jobs(cg.ports.busy, { rcvhwm = 5 })))
    t.assert_str_contains(errs.p, 'sockets.jobs: bind')
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { tostring(role.socket('jobs')), role.status().jobs.bind,
                 require('config'):info().status }
    end), { before, { tcp(cg.ports.a) }, 'check_errors' })
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.a) }))
    assert(push:send('job'))
    t.assert_equals(cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'job')
    busy:close(0)
end

g.test_discovery_replaces_a_wildcard_host = function(cg)
    reload_ok(cg, make_config(cg, {
        p = { sockets = { wild = { type = 'pub', bind = 'tcp://*:' .. cg.ports.wild } } },
        c1 = { sockets = { feed = { type = 'sub', subscribe = '',
            connect = { instance = 'p', socket = 'wild' } } } },
    }))
    t.assert_equals(cg.cluster.c1:exec(function()
        return require('zmq.role').status().feed.connect
    end), { tcp(cg.ports.wild) })
    t.helpers.retrying({ timeout = 5 }, function()
        cg.cluster.p:exec(function()
            assert(assert(require('zmq.role').socket('wild')):send('w'))
        end)
        t.assert_equals(cg.cluster.c1:exec(function()
            return assert(require('zmq.role').socket('feed')):recv(0.1)
        end), 'w')
    end)
end

g.test_validate_errors = function(cg)
    reload_ok(cg, make_config(cg, { i1 = { sockets = {
        multi = { type = 'pub', bind = { tcp(cg.ports.a), tcp(cg.ports.b) } },
        eph = { type = 'pub', bind = 'tcp://127.0.0.1:*' },
        wild = { type = 'pub', bind = 'tcp://*:' .. cg.ports.c },
    } } }))
    cg.cluster.c1:exec(function()
        local role = require('zmq.role')
        local function sock(s)
            return { sockets = { a = s } }
        end
        local function sub(connect)
            return sock({ type = 'sub', connect = connect })
        end
        local cases = {
            { { foo = 1 }, 'foo: unknown field' },
            { 1, 'the config: expected a map' },
            { { metrics = 1 }, 'metrics: expected a boolean' },
            { { stop_timeout = -1 }, 'stop_timeout: expected seconds' },
            { { on_change = 'nomodule.fn' }, "on_change: cannot load module 'nomodule'" },
            { { context = { nope = 1 } }, 'context.nope: unknown context option' },
            { { context = { io_threads = 'x' } }, 'context.io_threads: expected an integer' },
            { { context = { linger = -1 } }, 'context.linger: expected seconds' },
            { { context = { name = '' } }, 'context.name: expected a non-empty string' },
            { sock({ type = 'nope', bind = 'inproc://a' }),
              'sockets.a.type: expected a socket type' },
            { sock({ type = 'pub' }), 'sockets.a: expected bind or connect' },
            { sock({ type = 'pub', bind = 'inproc://a', foo = 1 }),
              'sockets.a.foo: unknown field' },
            { sock({ type = 'pub', bind = { 'inproc://a', 1 } }),
              'sockets.a.bind[2]: expected a string' },
            { sock({ type = 'pub', bind = 'inproc://a', subscribe = 'x' }),
              'sockets.a.subscribe: only a sub socket subscribes' },
            { sock({ type = 'pub', bind = 'inproc://a', options = { nope = 1 } }),
              'sockets.a.options.nope: unknown socket option' },
            { sock({ type = 'pub', bind = 'inproc://a', options = { sndhwm = 'x' } }),
              'sockets.a.options.sndhwm: expected an integer' },
            { sock({ type = 'pub', bind = 'inproc://a', options = { type = 1 } }),
              'sockets.a.options.type: the socket option is read-only' },
            { sock({ type = 'sub', bind = 'inproc://a', options = { subscribe = 'x' } }),
              'sockets.a.options.subscribe: set it with the field subscribe' },
            { sock({ type = 'pub', bind = 'inproc://a', options = { linger = -1 } }),
              'sockets.a.options.linger: expected seconds' },
            { sock({ type = 'pub', bind = 'inproc://a', codec = 'x' }),
              "sockets.a.codec: expected 'msgpack' or 'json'" },
            { sock({ type = 'pub', bind = 'inproc://a', when = 'x' }),
              "sockets.a.when: expected 'any', 'rw' or 'ro'" },
            { sock({ type = 'pub', bind = 'inproc://a', handler = 'test.role_handlers.echo' }),
              'sockets.a.handler: a handler serves a rep, router, pull, sub or dealer socket' },
            { sock({ type = 'rep', bind = 'inproc://a', handler = 'nomodule.fn' }),
              "sockets.a.handler: cannot load module 'nomodule'" },
            { sock({ type = 'rep', bind = 'inproc://a', handler = 'test.role_handlers.nope' }),
              "sockets.a.handler: module 'test.role_handlers' has no function 'nope'" },
            { sock({ type = 'rep', bind = 'inproc://a', handler = 'echo' }),
              "sockets.a.handler: expected 'module.function', got 'echo'" },
            { sock({ type = 'rep', bind = 'inproc://a', workers = 2 }),
              'sockets.a.workers: only with a handler' },
            { sock({ type = 'rep', bind = 'inproc://a', workers = 2,
                     handler = 'test.role_handlers.echo' }),
              'sockets.a.workers: must be 1 for a rep socket' },
            -- Only libzmq knows: the dry run.
            { sock({ type = 'pub', bind = 'inproc://a', options = { router_mandatory = true } }),
              "sockets.a: zmq: setting socket option 'router_mandatory': Invalid argument" },
            -- Discovery.
            { sub({ instance = 'zz', socket = 'x' }), "sockets.a.connect: no instance 'zz'" },
            { sub({ { instance = 'i2', socket = 'x' } }),
              "sockets.a.connect[1]: instance 'i2' has no zmq.role socket 'x'" },
            { sub({ replicaset = 'zz', socket = 'x' }), "no replicaset 'zz' in the config" },
            { sub({ replicaset = 'c', socket = 'x' }),
              "replicaset 'c' has no instance but this one" },
            { sub({ instance = 'i1', replicaset = 'r', socket = 'x' }),
              'expected one of instance and replicaset' },
            { sub({ instance = 'i1' }), 'sockets.a.connect.socket: expected a socket name' },
            { sub({ instance = 'i1', socket = 'multi' }),
              "socket 'multi' of instance 'i1' has 2 binds: pick one with index" },
            { sub({ instance = 'i1', socket = 'multi', index = 3 }),
              "socket 'multi' of instance 'i1' has no bind #3" },
            { sub({ instance = 'i1', socket = 'eph' }),
              "socket 'eph' of instance 'i1' binds no fixed port" },
            { sub({ instance = 'i1', socket = 'wild' }),
              "the iproto peer URI of instance 'i1' has no host" },
        }
        for _, case in ipairs(cases) do
            local ok, err = pcall(role.validate, case[1])
            t.assert_not(ok, case[2])
            t.assert_str_contains(tostring(err), case[2])
        end
        -- What is right.
        role.validate(nil)
        role.validate(sub({ instance = 'i1', socket = 'multi', index = 2 }))
        role.validate(sock({ type = 'rep', bind = 'inproc://a', codec = 'json',
            handler = 'test.role_handlers.echo', decode = true, workers = 1,
            on_error = 'test.role_handlers.echo' }))
    end)
end

g.test_curve_server_warning = function(cg)
    local _, secret = zmq.curve_keypair()
    reload_ok(cg, make_config(cg, { p = { sockets = { sec = { type = 'rep',
        bind = tcp(cg.ports.a), options = { curve_server = true,
        curve_secretkey = secret } } } } }))
    t.assert(cg.cluster.p:grep_log('sockets.sec: curve_server = true without a ZAP handler'))
end

g.test_failure_outside_apply_retries = function(cg)
    local busy = assert(cg.ctx:socket('pull', { bind = tcp(cg.ports.busy) }))
    local function roles_cfg(context)
        return {
            i1 = { sockets = { events = { type = 'pub', bind = tcp(cg.ports.ev1),
                when = 'rw' } } },
            i2 = { context = context, sockets = {
                events = { type = 'pub', bind = tcp(cg.ports.busy), when = 'rw' },
                side = { type = 'pull', bind = 'inproc://role-test-side' },
            } },
        }
    end
    ---The zmq.role alerts of i2 (not the one of a failed apply).
    local function role_alerts()
        return cg.cluster.i2:exec(function()
            local res = {}
            for _, a in ipairs(require('config'):info().alerts) do
                if a.message:startswith('zmq.role: sockets.') then
                    res[#res + 1] = a.message
                end
            end
            return res
        end)
    end
    reload_ok(cg, make_config(cg, roles_cfg()))
    t.assert_equals(cg.cluster.i2:exec(function() return require('zmq.role').health_check() end),
        true)
    reload_ok(cg, make_config(cg, roles_cfg(), { leader = 'i2' }))
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.cluster.i2:exec(function()
            local role = require('zmq.role')
            local ok, reason = role.health_check()
            return { role.status().events.state, ok, reason ~= nil }
        end), { 'failed', false, true })
        t.assert_str_contains(role_alerts()[1] or '', 'zmq.role: sockets.events: bind')
    end)
    -- A change of the context while the retry waits: every socket opens in
    -- the new context; the one that fails is reported by apply.
    local errs = reload(cg, make_config(cg, roles_cfg({ io_threads = 2 }), { leader = 'i2' }))
    t.assert_str_contains(errs.i2 or '', 'sockets.events: bind')
    t.assert_equals(cg.cluster.i2:exec(function()
        local status = require('zmq.role').status()
        return { status.side.state, status.events.state }
    end), { 'open', 'failed' })
    busy:close(0)
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert_equals(cg.cluster.i2:exec(function()
            local role = require('zmq.role')
            return { role.status().events.state, role.health_check() }
        end), { 'open', true })
        t.assert_equals(role_alerts(), {})
    end)

end

g.test_context_change_reopens_everything = function(cg)
    local function jobs(context)
        return { p = { context = context, sockets = {
            jobs = { type = 'pull', bind = tcp(cg.ports.a) } } } }
    end
    reload_ok(cg, make_config(cg, jobs({ io_threads = 1 })))
    local before = cg.cluster.p:exec(function()
        return { tostring(require('zmq.role').socket('jobs')),
                 tostring(require('zmq.role').context()) }
    end)
    reload_ok(cg, make_config(cg, jobs({ io_threads = 2 })))
    local after = cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { tostring(role.socket('jobs')), tostring(role.context()),
                 assert(role.context()).opts.io_threads }
    end)
    t.assert_not_equals(after[1], before[1])
    t.assert_not_equals(after[2], before[2])
    t.assert_equals(after[3], 2)
    t.assert(cg.cluster.p:grep_log('the context changed: every socket is reopened'))
end

g.test_threads_reach_a_named_context = function(cg)
    reload_ok(cg, make_config(cg, { p = { context = { name = 'role-test-bus' },
        sockets = { jobs = { type = 'pull', bind = 'inproc://role-test-jobs' } } } }))
    t.assert_equals(cg.cluster.p:exec(function()
        local ok, threads = pcall(require, 'threads')
        if not ok then
            threads = require('experimental.threads') -- 3.8, 3.9
        end
        threads.eval('workers', [[
            local zmq = require('zmq')
            local ctx = zmq.context({ name = 'role-test-bus' })
            local s = assert(ctx:socket('push', { connect = 'inproc://role-test-jobs' }))
            assert(s:send('from-thread'))
            s:close(1)
            ctx:term()
        ]], {}, { target = 1 })
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'from-thread')
end

g.test_stop_frees_everything = function(cg)
    reload_ok(cg, make_config(cg, nil, { no_role = true }))
    local function resources()
        return cg.cluster.p:exec(function()
            local fio = require('fio')
            local threads = 0
            for _, task in ipairs(fio.listdir('/proc/self/task') or {}) do
                local f = io.open('/proc/self/task/' .. task .. '/comm')
                local name = f and f:read('*l')
                if f then f:close() end
                if name ~= nil and name ~= 'coio' then
                    threads = threads + 1
                end
            end
            return { threads = threads, fds = #(fio.listdir('/proc/self/fd') or {}) }
        end)
    end
    local base = resources()
    reload_ok(cg, make_config(cg, { p = { sockets = {
        rpc = { type = 'rep', bind = tcp(cg.ports.rpc), handler = 'test.role_handlers.echo' },
        out = { type = 'pub', bind = tcp(cg.ports.a) },
        jobs = { type = 'pull', bind = 'inproc://role-test-stop' },
    } } }))
    local req = assert(cg.ctx:socket('req', { connect = tcp(cg.ports.rpc) }))
    assert(req:send('ping'))
    t.assert_equals(req:recv(5), 'ping')
    reload_ok(cg, make_config(cg, nil, { no_role = true }))
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { role.context() == nil, role.socket('rpc') == nil, role.mode() }
    end), { true, true, nil })
    t.assert_not(listens(cg.ports.rpc))
    if base.fds > 0 then
        t.helpers.retrying({ timeout = 5 }, function()
            local now = resources()
            t.assert_le(now.threads, base.threads, 'threads')
            t.assert_le(now.fds, base.fds, 'fds')
        end)
    end
end

g.test_ipc_reopen_keeps_the_path = function(cg)
    local function jobs(options)
        return { p = { sockets = { jobs = { type = 'pull', bind = 'ipc://role-test-jobs.ipc',
            options = options } } } }
    end
    reload_ok(cg, make_config(cg, jobs({ rcvhwm = 100 })))
    local dir, before = unpack(cg.cluster.p:exec(function()
        return { require('fio').cwd(), tostring(require('zmq.role').socket('jobs')) }
    end))
    -- A reopen on the same ipc path: the old socket closes, then the new
    -- one binds the path.
    reload_ok(cg, make_config(cg, jobs({ rcvhwm = 10 })))
    t.assert_not_equals(cg.cluster.p:exec(function()
        return tostring(require('zmq.role').socket('jobs'))
    end), before)
    local ep = 'ipc://' .. dir .. '/role-test-jobs.ipc'
    local push = assert(cg.ctx:socket('push', { connect = ep }))
    assert(push:send('job'))
    t.assert_equals(cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'job')
end

g.test_ipc_failed_reopen_keeps_the_old_listener = function(cg)
    t.skip_if(not zmq.has('ipc'), 'no ipc')
    local busy = assert(cg.ctx:socket('pull', { bind = tcp(cg.ports.busy) }))
    local ipc = 'ipc://role-test-rollback.ipc'
    local function jobs(options, binds)
        return { p = { sockets = { jobs = { type = 'pull', bind = binds,
            options = options } } } }
    end
    reload_ok(cg, make_config(cg, jobs({ rcvhwm = 100 }, { ipc })))
    local dir = cg.cluster.p:exec(function() return require('fio').cwd() end)
    -- The new socket binds the ipc path, then fails on the tcp port: the
    -- old one opens again, on the path.
    local errs = reload(cg, make_config(cg, jobs({ rcvhwm = 10 }, { ipc, tcp(cg.ports.busy) })))
    t.assert_str_contains(errs.p or '', 'sockets.jobs: bind ' .. tcp(cg.ports.busy))
    t.assert_equals(cg.cluster.p:exec(function()
        local s = assert(require('zmq.role').socket('jobs'))
        return s.opts.rcvhwm
    end), 100)
    local push = assert(cg.ctx:socket('push',
        { connect = 'ipc://' .. dir .. '/role-test-rollback.ipc' }))
    assert(push:send('job'))
    t.assert_equals(cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'job')
    busy:close(0)
end

g.test_validate_uses_the_context_options = function(cg)
    local function jobs(context)
        return { p = { context = context, sockets = {
            jobs = { type = 'pull', bind = tcp(cg.ports.a) } } } }
    end
    reload_ok(cg, make_config(cg, jobs()))
    local before = cg.cluster.p:exec(function()
        return tostring(require('zmq.role').socket('jobs'))
    end)
    -- Refused by validate: apply does not run, the socket stays.
    local errs = reload(cg, make_config(cg, jobs({ max_sockets = 0 })))
    t.assert_str_contains(errs.p or '', 'context: ')
    t.assert_str_contains(errs.p, 'max_sockets')
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { tostring(role.socket('jobs')), role.context() ~= nil }
    end), { before, true })
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.a) }))
    assert(push:send('job'))
    t.assert_equals(cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'job')
end

g.test_app_handler_invalid_for_a_new_type = function(cg)
    local function config(stype, more)
        local sockets = { jobs = { type = stype, bind = tcp(cg.ports.a) } }
        if more then
            sockets.zz = { type = 'pull', bind = tcp(cg.ports.b) }
        end
        return make_config(cg, { p = { sockets = sockets } })
    end
    reload_ok(cg, config('pull'))
    local before = cg.cluster.p:exec(function()
        local role = require('zmq.role')
        local got = {}
        rawset(_G --[[@as table]], 'test_got', got)
        role.serve('jobs', function(msg) got[#got + 1] = msg end, { workers = 2 })
        return tostring(role.socket('jobs'))
    end)
    -- The handler cannot serve a rep socket: the pull one stays, served,
    -- and the other socket of the config opens.
    for _ = 1, 2 do
        local errs = reload(cg, config('rep', true))
        t.assert_str_contains(errs.p or '', 'sockets.jobs: ')
        t.assert_str_contains(errs.p, 'workers must be 1 for a rep socket')
        t.assert_equals(cg.cluster.p:exec(function()
            local role = require('zmq.role')
            local status = role.status()
            return { tostring(role.socket('jobs')), status.jobs.state, status.zz.state,
                     role.health_check() }
        end), { before, 'open', 'open', true })
    end
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.a) }))
    assert(push:send('one'))
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.cluster.p:exec(function()
            return rawget(_G --[[@as table]], 'test_got')
        end), { 'one' })
    end)
end

g.test_serve_during_a_removal = function(cg)
    local function config(with_jobs)
        local rc = { stop_timeout = 10, sockets = {} }
        if with_jobs then
            rc.sockets.jobs = { type = 'pull', bind = tcp(cg.ports.a) }
        end
        return make_config(cg, { p = rc })
    end
    reload_ok(cg, config(true))
    cg.cluster.p:exec(function()
        local fiber = require('fiber')
        local busy, release = fiber.channel(1), fiber.channel()
        rawset(_G --[[@as table]], 'test_busy', busy)
        rawset(_G --[[@as table]], 'test_release', release)
        require('zmq.role').serve('jobs', function()
            busy:put(true)
            release:get()
        end)
    end)
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.a) }))
    assert(push:send('one'))
    cg.cluster.p:exec(function()
        assert(rawget(_G --[[@as table]], 'test_busy'):get(5))
    end)
    -- The removal waits for the busy handler, holding the latch; serve()
    -- waits for it and finds no socket.
    cg.cluster:sync(config(false))
    local res = cg.cluster.p:exec(function()
        local fiber = require('fiber')
        local cfg = require('config')
        local role = require('zmq.role')
        local reloading = fiber.new(function() return pcall(cfg.reload, cfg) end)
        reloading:set_joinable(true)
        fiber.sleep(0.2)
        local serving = fiber.new(function()
            return pcall(role.serve, 'jobs', function() end)
        end)
        serving:set_joinable(true)
        fiber.sleep(0.1)
        local waited = serving:status() ~= 'dead'
        rawget(_G --[[@as table]], 'test_release'):put(true)
        local _, rok = reloading:join()
        local _, sok, serr = serving:join()
        return { waited, rok, sok, tostring(serr), role.socket('jobs') == nil }
    end)
    t.assert_equals({ res[1], res[2], res[3], res[5] }, { true, true, false, true })
    t.assert_str_contains(res[4], "no socket 'jobs'")
    -- Added again: no handler of before takes its messages.
    reload_ok(cg, config(true))
    assert(push:send('two'))
    t.assert_equals(cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'two')
end

g.test_monitor_follows_metrics_and_endpoints = function(cg)
    local function config(metrics, bind)
        return make_config(cg, { p = { metrics = metrics, sockets = {
            jobs = { type = 'pull', bind = bind } } } })
    end
    ---The fibers of the peers monitors and the peers metric of jobs.
    local function peers()
        return cg.cluster.p:exec(function()
            local n, value = 0, nil
            for _, f in pairs(require('fiber').info()) do
                if f.name == 'zmq.role.peers' then
                    n = n + 1
                end
            end
            for _, m in ipairs(require('metrics').collect({ invoke_callbacks = true })) do
                if m.metric_name == 'tnt_zmq_peers' and m.label_pairs.socket == 'jobs' then
                    value = m.value
                end
            end
            return { n, value }
        end)
    end
    local function eventually(want)
        t.helpers.retrying({ timeout = 5 }, function()
            t.assert_equals(peers(), want)
        end)
    end
    reload_ok(cg, config(false, tcp(cg.ports.a)))
    eventually({ 0, nil })
    -- Metrics on, the same socket: a new peer is counted.
    reload_ok(cg, config(true, tcp(cg.ports.a)))
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.a) }))
    eventually({ 1, 1 })
    push:close(0)
    -- Metrics off: the monitor stops.
    reload_ok(cg, config(false, tcp(cg.ports.a)))
    eventually({ 0, nil })
    -- An inproc socket has no monitor until it binds a tcp port in place.
    reload_ok(cg, config(true, 'inproc://role-test-monitor'))
    eventually({ 0, 0 })
    reload_ok(cg, config(true, { 'inproc://role-test-monitor', tcp(cg.ports.b) }))
    push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.b) }))
    eventually({ 1, 1 })
    -- Back to inproc only: the monitor stops.
    reload_ok(cg, config(true, 'inproc://role-test-monitor'))
    eventually({ 0, 0 })
end

g.test_context_linger_is_the_live_default = function(cg)
    local function jobs(linger)
        return { p = { context = { linger = linger }, sockets = {
            jobs = { type = 'pull', bind = tcp(cg.ports.a) } } } }
    end
    reload_ok(cg, make_config(cg, jobs(1)))
    local before = cg.cluster.p:exec(function()
        return tostring(require('zmq.role').socket('jobs'))
    end)
    reload_ok(cg, make_config(cg, jobs(2)))
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        local s = assert(assert(role.context()):socket('pull'))
        local linger = s.opts.linger
        s:close(0)
        local sock = assert(role.socket('jobs'))
        return { tostring(sock), sock.opts.linger, linger }
    end), { before, 2, 2 })
end

g.test_bind_pinned_to_the_port_it_has = function(cg)
    local function jobs(bind, options)
        return { p = { sockets = { jobs = { type = 'pull', bind = bind,
            options = options } } } }
    end
    reload_ok(cg, make_config(cg, jobs('tcp://127.0.0.1:*')))
    local bound, before = unpack(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { role.status().jobs.bind[1], tostring(role.socket('jobs')) }
    end))
    -- In place: the listener it has.
    reload_ok(cg, make_config(cg, jobs(bound)))
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { tostring(role.socket('jobs')), role.status().jobs.bind }
    end), { before, { bound } })
    -- A reopen: the port of the old socket overlaps.
    reload_ok(cg, make_config(cg, jobs('tcp://127.0.0.1:*')))
    bound = cg.cluster.p:exec(function()
        return require('zmq.role').status().jobs.bind[1]
    end)
    reload_ok(cg, make_config(cg, jobs(bound, { rcvhwm = 10 })))
    local push = assert(cg.ctx:socket('push', { connect = bound }))
    assert(push:send('job'))
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        local s = assert(role.socket('jobs'))
        return { s:recv(5), s.opts.rcvhwm, role.status().jobs.bind }
    end), { 'job', 10, { bound } })
end

g.test_failed_unbind_and_disconnect_are_kept = function(cg)
    local function jobs(bind, connect)
        return { p = { sockets = { jobs = { type = 'pull', bind = bind,
            connect = connect } } } }
    end
    reload_ok(cg, make_config(cg, jobs({ tcp(cg.ports.a), tcp(cg.ports.b) },
        tcp(cg.ports.c))))
    -- unbind and disconnect fail (not as "no such endpoint").
    cg.cluster.p:exec(function()
        local mt = getmetatable(assert(require('zmq.role').socket('jobs')))
        local methods = mt.__index --[[@as table]]
        rawset(_G --[[@as table]], 'test_methods',
            { unbind = methods.unbind, disconnect = methods.disconnect })
        local function fail()
            return nil, { code = require('errno').EINVAL, message = 'test failure' }
        end
        methods.unbind, methods.disconnect = fail, fail
    end)
    local function endpoints()
        return cg.cluster.p:exec(function()
            local status = require('zmq.role').status()
            return { status.jobs.bind, status.jobs.connect }
        end)
    end
    local all = { { tcp(cg.ports.a), tcp(cg.ports.b) }, { tcp(cg.ports.c) } }
    local errs = reload(cg, make_config(cg, jobs({ tcp(cg.ports.a), tcp(cg.ports.b) })))
    t.assert_str_contains(errs.p or '', 'disconnect ' .. tcp(cg.ports.c) .. ': test failure')
    t.assert_equals(endpoints(), all)
    errs = reload(cg, make_config(cg, jobs(tcp(cg.ports.a))))
    t.assert_str_contains(errs.p or '', 'unbind ' .. tcp(cg.ports.b) .. ': test failure')
    t.assert_equals(endpoints(), all)
    t.assert(listens(cg.ports.b))
    cg.cluster.p:exec(function()
        local mt = getmetatable(assert(require('zmq.role').socket('jobs')))
        local saved = rawget(_G --[[@as table]], 'test_methods') --[[@as table]]
        local methods = mt.__index --[[@as table]]
        methods.unbind, methods.disconnect = saved.unbind, saved.disconnect
    end)
    reload_ok(cg, make_config(cg, jobs(tcp(cg.ports.a))))
    t.assert_equals(endpoints(), { { tcp(cg.ports.a) }, {} })
    t.assert_not(listens(cg.ports.b))
end

g.test_alerts_of_names_alike = function(cg)
    local busy = assert(cg.ctx:socket('pull', { bind = tcp(cg.ports.busy) }))
    local busy2 = assert(cg.ctx:socket('pull', { bind = tcp(cg.ports.busy2) }))
    local roles_cfg = { i2 = { sockets = {
        ['a:b'] = { type = 'pub', bind = tcp(cg.ports.busy), when = 'rw' },
        ['a.b'] = { type = 'pub', bind = tcp(cg.ports.busy2), when = 'rw' },
    } } }
    local function role_alerts()
        return cg.cluster.i2:exec(function()
            local res = {}
            for _, a in ipairs(require('config'):info().alerts) do
                if a.message:startswith('zmq.role: sockets.') then
                    res[#res + 1] = a.message:match('^zmq.role: sockets%.(.-): ')
                end
            end
            table.sort(res)
            return res
        end)
    end
    reload_ok(cg, make_config(cg, roles_cfg))
    reload_ok(cg, make_config(cg, roles_cfg, { leader = 'i2' }))
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(role_alerts(), { 'a.b', 'a:b' })
    end)
    -- a:b opens: the alert of a.b stays.
    busy:close(0)
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert_equals(cg.cluster.i2:exec(function()
            return require('zmq.role').status()['a:b'].state
        end), 'open')
    end)
    t.assert_equals(role_alerts(), { 'a.b' })
    busy2:close(0)
end

g.test_promotion_rechecks_the_mode_after_the_hooks = function(cg)
    local roles_cfg = { i2 = { sockets = {
        events = { type = 'pub', bind = tcp(cg.ports.ev2), when = 'rw' } } } }
    reload_ok(cg, make_config(cg, roles_cfg))
    cg.cluster.i2:exec(function()
        local fiber = require('fiber')
        local role = require('zmq.role')
        local entered, release = fiber.channel(1), fiber.channel()
        local seen = {}
        rawset(_G --[[@as table]], 'test_entered', entered)
        rawset(_G --[[@as table]], 'test_release', release)
        rawset(_G --[[@as table]], 'test_seen', seen)
        rawset(_G --[[@as table]], 'test_hook', role.on_change(function(old, new)
            seen[#seen + 1] = old .. '->' .. new
            if new == 'rw' then
                entered:put(true)
                release:get()
            end
        end))
    end)
    -- i2 becomes rw; its hook waits while it goes ro again.
    cg.cluster:sync(make_config(cg, roles_cfg, { leader = 'i2' }))
    cg.cluster.i1:exec(function() require('config'):reload() end)
    local res = cg.cluster.i2:exec(function()
        local fiber = require('fiber')
        local cfg = require('config')
        local role = require('zmq.role')
        local reloading = fiber.new(function() return pcall(cfg.reload, cfg) end)
        reloading:set_joinable(true)
        assert(rawget(_G --[[@as table]], 'test_entered'):get(10))
        box.cfg({ read_only = true })
        -- Whether the role makes a socket from here on.
        local ctx = assert(role.context())
        local opened = false
        rawset(ctx, 'socket', function(...)
            opened = true
            return getmetatable(ctx).__index.socket(...)
        end)
        rawget(_G --[[@as table]], 'test_release'):put(true)
        reloading:join()
        t.helpers.retrying({ timeout = 5 }, function()
            t.assert_equals(role.mode(), 'ro')
        end)
        rawset(ctx, 'socket', nil)
        return { opened, role.socket('events') == nil,
                 rawget(_G --[[@as table]], 'test_seen') }
    end)
    t.assert_equals(res, { false, true, { 'ro->rw', 'rw->ro' } })
end

g.test_ipc_failed_reopens_leak_nothing = function(cg)
    t.skip_if(not zmq.has('ipc'), 'no ipc')
    local ipc = 'ipc://role-test-fds.ipc'
    local function jobs(options, binds)
        return { p = { sockets = { jobs = { type = 'pull', bind = binds,
            options = options } } } }
    end
    local function fds()
        return cg.cluster.p:exec(function()
            return #(require('fio').listdir('/proc/self/fd') or {})
        end)
    end
    reload_ok(cg, make_config(cg, jobs({ rcvhwm = 100 }, { ipc })))
    local base = fds()
    t.skip_if(base == 0, 'no /proc/self/fd')
    for _ = 1, 20 do
        local errs = reload(cg, make_config(cg, jobs({ rcvhwm = 10 },
            { ipc, 'nosuch://fail' })))
        t.assert_str_contains(errs.p or '', 'sockets.jobs: bind nosuch://fail')
    end
    t.assert_equals(cg.cluster.p:exec(function()
        return require('zmq.role').status().jobs.state
    end), 'open')
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_le(fds(), base + 2)
    end)
end

g.test_ipc_path_spelled_another_way = function(cg)
    t.skip_if(not zmq.has('ipc'), 'no ipc')
    local function jobs(options, binds)
        return { p = { sockets = { jobs = { type = 'pull', bind = binds,
            options = options } } } }
    end
    reload_ok(cg, make_config(cg, jobs({ rcvhwm = 100 }, { 'ipc://role-test-alias.ipc' })))
    local dir = cg.cluster.p:exec(function() return require('fio').cwd() end)
    -- The same file by another name: the old socket stays reachable.
    local errs = reload(cg, make_config(cg, jobs({ rcvhwm = 10 },
        { 'ipc://./role-test-alias.ipc', 'nosuch://fail' })))
    t.assert_str_contains(errs.p or '', 'sockets.jobs: bind nosuch://fail')
    local push = assert(cg.ctx:socket('push',
        { connect = 'ipc://' .. dir .. '/role-test-alias.ipc' }))
    assert(push:send('job'))
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { role.status().jobs.state, assert(role.socket('jobs')):recv(5) }
    end), { 'open', 'job' })
    -- A directory that does not exist: validate refuses the path.
    errs = reload(cg, make_config(cg, jobs(nil, { 'ipc://no-such-dir/x.ipc' })))
    t.assert_str_contains(errs.p or '', 'sockets.jobs.bind: ipc://no-such-dir/x.ipc')
end

g.test_ipc_failed_restore_is_reported = function(cg)
    t.skip_if(not zmq.has('ipc'), 'no ipc')
    local function jobs(options, binds)
        return { p = { sockets = { jobs = { type = 'pull', bind = binds,
            options = options } } } }
    end
    local old = jobs({ rcvhwm = 100 }, { 'ipc://role-test-restore.ipc' })
    reload_ok(cg, make_config(cg, old))
    -- No socket can be made: neither the new one nor the old one again.
    cg.cluster.p:exec(function()
        rawset(assert(require('zmq.role').context()), 'socket', function()
            return nil, { message = 'test failure' }
        end)
    end)
    local errs = reload(cg, make_config(cg, jobs({ rcvhwm = 10 },
        { 'ipc://role-test-restore.ipc' })))
    t.assert_str_contains(errs.p or '', 'the old socket failed to open again: test failure')
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        rawset(assert(role.context()), 'socket', nil)
        local healthy = role.health_check()
        return { role.status().jobs.state, healthy }
    end), { 'failed', false })
    reload_ok(cg, make_config(cg, old))
    t.assert_equals(cg.cluster.p:exec(function()
        return require('zmq.role').status().jobs.state
    end), 'open')
end

g.test_app_handler_checked_before_a_context_change = function(cg)
    local function config(context, stype)
        return make_config(cg, { p = { context = context, sockets = {
            jobs = { type = stype, bind = tcp(cg.ports.a) },
            other = { type = 'pull', bind = tcp(cg.ports.b) },
        } } })
    end
    reload_ok(cg, config(nil, 'pull'))
    local before = cg.cluster.p:exec(function()
        local role = require('zmq.role')
        local got = {}
        rawset(_G --[[@as table]], 'test_got', got)
        role.serve('jobs', function(msg) got[#got + 1] = msg end, { workers = 2 })
        return { tostring(role.socket('jobs')), tostring(role.socket('other')),
                 tostring(role.context()) }
    end)
    -- The context changes too: the reload fails before anything closes.
    local errs = reload(cg, config({ name = 'role-test-preflight' }, 'rep'))
    t.assert_str_contains(errs.p or '', 'sockets.jobs: ')
    t.assert_str_contains(errs.p, 'workers must be 1 for a rep socket')
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { tostring(role.socket('jobs')), tostring(role.socket('other')),
                 tostring(role.context()) }
    end), before)
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.a) }))
    local push2 = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.b) }))
    assert(push:send('one'))
    assert(push2:send('two'))
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.cluster.p:exec(function()
            return rawget(_G --[[@as table]], 'test_got')
        end), { 'one' })
    end)
    t.assert_equals(cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('other')):recv(5)
    end), 'two')
end

g.test_validate_counts_sockets_per_mode = function(cg)
    local sockets = {}
    for _, name in ipairs({ 'w1', 'w2', 'r1', 'r2' }) do
        sockets[name] = { type = 'pull', bind = 'inproc://role-test-' .. name,
            when = name:sub(1, 1) == 'w' and 'rw' or 'ro' }
    end
    -- Two sockets at a time in either mode: max_sockets = 2 is enough.
    reload_ok(cg, make_config(cg, { p = { metrics = false,
        context = { max_sockets = 2 }, sockets = sockets } }))
    t.assert_equals(cg.cluster.p:exec(function()
        local status = require('zmq.role').status()
        return { status.w1.state, status.w2.state, status.r1.state, status.r2.state }
    end), { 'open', 'open', 'closed', 'closed' })
    -- Three in rw mode are too many.
    sockets.w3 = { type = 'pull', bind = 'inproc://role-test-w3', when = 'any' }
    local errs = reload(cg, make_config(cg, { p = { metrics = false,
        context = { max_sockets = 2 }, sockets = sockets } }))
    t.assert_str_contains(errs.p or '', 'Too many open files')
end

g.test_app_handler_and_a_type_it_cannot_serve = function(cg)
    local function config(stype)
        return make_config(cg, { p = { sockets = {
            jobs = { type = stype, bind = tcp(cg.ports.a) } } } })
    end
    reload_ok(cg, config('pull'))
    local before = cg.cluster.p:exec(function()
        local role = require('zmq.role')
        local got = {}
        rawset(_G --[[@as table]], 'test_got', got)
        role.serve('jobs', function(msg) got[#got + 1] = msg end)
        return tostring(role.socket('jobs'))
    end)
    -- A pub socket cannot be served: the reload fails for it.
    local errs = reload(cg, config('pub'))
    t.assert_str_contains(errs.p or '', 'sockets.jobs: the handler of zmq.role.serve() ' ..
        'cannot serve it: a rep, router, pull, sub or dealer socket, not pub')
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { tostring(role.socket('jobs')), role.status().jobs.state }
    end), { before, 'open' })
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.a) }))
    assert(push:send('one'))
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.cluster.p:exec(function()
            return rawget(_G --[[@as table]], 'test_got')
        end), { 'one' })
    end)
    -- Once the app stops its handler, the change goes through.
    cg.cluster.p:exec(function() require('zmq.role').serve('jobs', nil) end)
    reload_ok(cg, config('pub'))
end

g.test_ipc_path_through_a_symlink = function(cg)
    t.skip_if(not zmq.has('ipc'), 'no ipc')
    local function jobs(options, binds)
        return { p = { sockets = { jobs = { type = 'pull', bind = binds,
            options = options } } } }
    end
    -- alias/.. is real/sub/.., that is real, for the kernel.
    local dir = cg.cluster.p:exec(function()
        local fio = require('fio')
        fio.rmtree('role-test-real')
        fio.unlink('role-test-alias')
        assert(fio.mktree('role-test-real/sub'))
        assert(fio.symlink('role-test-real/sub', 'role-test-alias'))
        return fio.cwd()
    end)
    reload_ok(cg, make_config(cg, jobs({ rcvhwm = 100 }, { 'ipc://role-test-real/sock' })))
    local errs = reload(cg, make_config(cg, jobs({ rcvhwm = 10 },
        { 'ipc://role-test-alias/../sock', 'nosuch://fail' })))
    t.assert_str_contains(errs.p or '', 'sockets.jobs: bind nosuch://fail')
    local push = assert(cg.ctx:socket('push',
        { connect = 'ipc://' .. dir .. '/role-test-real/sock' }))
    assert(push:send('job'))
    t.assert_equals(cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'job')
end

g.test_failed_rebind_in_place_is_reported = function(cg)
    local function jobs(binds)
        return { p = { sockets = { jobs = { type = 'pull', bind = binds } } } }
    end
    ---Make every bind of p fail (unbind stays), or bind again.
    local function binds_fail(on)
        cg.cluster.p:exec(function(fail)
            local mt = getmetatable(assert(require('zmq.role').socket('jobs')))
            local methods = mt.__index --[[@as table]]
            if fail then
                rawset(_G --[[@as table]], 'test_bind', methods.bind)
                rawset(methods, 'bind', function()
                    return nil, { code = require('errno').EINVAL, message = 'test failure' }
                end)
            else
                rawset(methods, 'bind', rawget(_G --[[@as table]], 'test_bind'))
            end
        end, { on })
    end
    local function state()
        return cg.cluster.p:exec(function()
            local role = require('zmq.role')
            local status = role.status().jobs
            local healthy = role.health_check()
            return { status.state, status.bind, status.error ~= nil, healthy }
        end)
    end
    -- One endpoint of two is lost: open, serving the other, with an error.
    reload_ok(cg, make_config(cg, jobs({ tcp(cg.ports.a), tcp(cg.ports.b) })))
    binds_fail(true)
    local errs = reload(cg, make_config(cg, jobs({ tcp(cg.ports.a), 'tcp://*:' .. cg.ports.b })))
    binds_fail(false)
    t.assert_str_contains(errs.p or '', ('the old bind %s failed to bind again: test failure')
        :format(tcp(cg.ports.b)))
    t.assert_equals(state(), { 'open', { tcp(cg.ports.a) }, true, true })
    -- No endpoint left: failed.
    reload_ok(cg, make_config(cg, jobs(tcp(cg.ports.a))))
    t.assert_equals(state(), { 'open', { tcp(cg.ports.a) }, false, true })
    binds_fail(true)
    errs = reload(cg, make_config(cg, jobs('tcp://*:' .. cg.ports.a)))
    t.assert_str_contains(errs.p or '', ('the old bind %s failed to bind again: test failure')
        :format(tcp(cg.ports.a)))
    t.assert_equals(state(), { 'failed', {}, true, false })
    cg.cluster.p:exec(function()
        -- The socket is closed: bind is of the metatable all sockets share.
        local ctx = assert(require('zmq.role').context())
        local s = assert(ctx:socket('pull'))
        local methods = getmetatable(s).__index --[[@as table]]
        rawset(methods, 'bind', rawget(_G --[[@as table]], 'test_bind'))
        s:close(0)
    end)
    reload_ok(cg, make_config(cg, jobs('tcp://*:' .. cg.ports.a)))
    t.assert_equals(state()[1], 'open')
end

---Make the methods `names` of the sockets of p fail (on), or restore them.
---@param cg table
---@param names string[]
---@param on boolean
local function methods_fail(cg, names, on)
    cg.cluster.p:exec(function(list, fail)
        local ctx = assert(require('zmq.role').context())
        local s = assert(ctx:socket('pull'))
        local methods = getmetatable(s).__index --[[@as table]]
        s:close(0)
        local saved = rawget(_G --[[@as table]], 'test_saved') or {}
        rawset(_G --[[@as table]], 'test_saved', saved)
        for _, name in ipairs(list) do
            if fail then
                saved[name] = saved[name] or methods[name]
                rawset(methods, name, function()
                    return nil, { code = require('errno').EINVAL, message = 'test failure' }
                end)
            else
                rawset(methods, name, saved[name])
            end
        end
    end, { names, on })
end

---The status of socket jobs of p: {state, bind, connect, error, healthy}.
---@param cg table
---@return table
local function jobs_state(cg)
    return cg.cluster.p:exec(function()
        local role = require('zmq.role')
        local st = role.status().jobs
        local healthy = role.health_check()
        return { st.state, st.bind, st.connect, st.error or '', healthy }
    end)
end

---@param fields table
---@return table
local function jobs_cfg(cg, fields)
    local jobs = { type = 'pull' }
    for k, v in pairs(fields) do
        jobs[k] = v
    end
    return make_config(cg, { p = { sockets = { jobs = jobs } } })
end

g.test_in_place_adds_before_it_removes = function(cg)
    reload_ok(cg, jobs_cfg(cg, { bind = 'inproc://role-test-old' }))
    -- The connect fails: the bind it was to replace stays.
    local errs = reload(cg, jobs_cfg(cg, { connect = 'nosuch://fail' }))
    t.assert_str_contains(errs.p or '', 'sockets.jobs: connect nosuch://fail')
    local st = jobs_state(cg)
    t.assert_equals({ st[1], st[2], st[3], st[5] },
        { 'open', { 'inproc://role-test-old' }, {}, true })
    t.assert_str_contains(st[4], 'connect nosuch://fail is not in effect')
    t.assert_str_contains(st[4], 'bind inproc://role-test-old is still in effect')
end

g.test_in_place_error_stays_while_it_differs = function(cg)
    local keep = 'inproc://role-test-keep'
    reload_ok(cg, jobs_cfg(cg, { bind = { keep, tcp(cg.ports.a) } }))
    -- The new bind and the restore of the old one fail, twice.
    methods_fail(cg, { 'bind' }, true)
    for _ = 1, 2 do
        local errs = reload(cg, jobs_cfg(cg, { bind = { keep, 'tcp://*:' .. cg.ports.a } }))
        t.assert_str_contains(errs.p or '', 'test failure')
        local st = jobs_state(cg)
        t.assert_equals({ st[1], st[2], st[5] }, { 'open', { keep }, true })
        t.assert_not_equals(st[4], '')
    end
    t.assert_str_contains(jobs_state(cg)[4],
        ('bind tcp://*:%d is not in effect'):format(cg.ports.a))
    methods_fail(cg, { 'bind' }, false)
    reload_ok(cg, jobs_cfg(cg, { bind = { keep, 'tcp://*:' .. cg.ports.a } }))
    t.assert_equals(jobs_state(cg)[4], '')
end

g.test_in_place_failed_bind_is_in_status = function(cg)
    local busy = assert(cg.ctx:socket('pull', { bind = tcp(cg.ports.busy) }))
    reload_ok(cg, jobs_cfg(cg, { bind = tcp(cg.ports.a) }))
    local errs = reload(cg, jobs_cfg(cg, { bind = { tcp(cg.ports.a), tcp(cg.ports.busy) } }))
    t.assert_str_contains(errs.p or '', 'bind ' .. tcp(cg.ports.busy))
    local st = jobs_state(cg)
    t.assert_equals({ st[1], st[2], st[5] }, { 'open', { tcp(cg.ports.a) }, true })
    t.assert_str_contains(st[4], ('bind %s is not in effect'):format(tcp(cg.ports.busy)))
    busy:close(0)
end

g.test_in_place_failed_removal_is_in_status = function(cg)
    reload_ok(cg, jobs_cfg(cg, { bind = { tcp(cg.ports.a), tcp(cg.ports.b) },
        connect = tcp(cg.ports.c) }))
    methods_fail(cg, { 'unbind', 'disconnect' }, true)
    local errs = reload(cg, jobs_cfg(cg, { bind = tcp(cg.ports.a) }))
    methods_fail(cg, { 'unbind', 'disconnect' }, false)
    t.assert_str_contains(errs.p or '', 'test failure')
    local st = jobs_state(cg)
    t.assert_equals({ st[1], st[2], st[3], st[5] },
        { 'open', { tcp(cg.ports.a), tcp(cg.ports.b) }, { tcp(cg.ports.c) }, true })
    t.assert_str_contains(st[4], ('bind %s is still in effect'):format(tcp(cg.ports.b)))
    t.assert_str_contains(st[4], ('connect %s is still in effect'):format(tcp(cg.ports.c)))
    reload_ok(cg, jobs_cfg(cg, { bind = tcp(cg.ports.a) }))
    t.assert_equals(jobs_state(cg), { 'open', { tcp(cg.ports.a) }, {}, '', true })
end

g.test_bind_to_connect_on_the_same_address = function(cg)
    -- A port below the ephemeral range: a connect to an ephemeral port
    -- with no listener can connect to itself (a TCP self-connect).
    local ep = tcp(cg.ports.b)
    reload_ok(cg, jobs_cfg(cg, { bind = ep }))
    -- libzmq's unbind of the address would end the new connect too.
    reload_ok(cg, jobs_cfg(cg, { connect = ep }))
    local push
    t.helpers.retrying({ timeout = 5 }, function()
        push = assert(cg.ctx:socket('push', { bind = ep }))
    end)
    t.assert(push:send('job', 5))
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { assert(role.socket('jobs')):recv(5), role.status().jobs.connect }
    end), { 'job', { ep } })
end

g.test_connect_to_bind_on_the_same_address = function(cg)
    reload_ok(cg, jobs_cfg(cg, { connect = tcp(cg.ports.c) }))
    -- libzmq's disconnect of the address would end the new bind too.
    reload_ok(cg, jobs_cfg(cg, { bind = tcp(cg.ports.c) }))
    t.assert(listens(cg.ports.c))
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.c) }))
    t.assert(push:send('job', 5))
    t.assert_equals(cg.cluster.p:exec(function()
        local role = require('zmq.role')
        return { assert(role.socket('jobs')):recv(5), role.status().jobs.bind }
    end), { 'job', { tcp(cg.ports.c) } })
end

g.test_rollback_binds_the_address_it_had = function(cg)
    reload_ok(cg, jobs_cfg(cg, { bind = 'tcp://127.0.0.1:*' }))
    local ep = cg.cluster.p:exec(function()
        return require('zmq.role').status().jobs.bind[1]
    end)
    -- A reopen (the address changes direction) that fails: the old socket
    -- opens again on the port it had, not on a new one.
    local errs = reload(cg, jobs_cfg(cg, { connect = { ep, 'nosuch://fail' } }))
    t.assert_str_contains(errs.p or '', 'sockets.jobs: connect nosuch://fail')
    local st = jobs_state(cg)
    t.assert_equals({ st[1], st[2], st[3], st[4], st[5] }, { 'open', { ep }, {}, '', true })
    local push = assert(cg.ctx:socket('push', { connect = ep }))
    t.assert(push:send('job', 5))
    t.assert_equals(cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'job')
end

g.test_context_change_keeps_the_address = function(cg)
    local function config(context)
        return make_config(cg, { p = { context = context, sockets = {
            jobs = { type = 'pull', bind = 'tcp://127.0.0.1:*' } } } })
    end
    reload_ok(cg, config({ io_threads = 1 }))
    local ep = cg.cluster.p:exec(function()
        return require('zmq.role').status().jobs.bind[1]
    end)
    reload_ok(cg, config({ io_threads = 2 }))
    t.assert_equals(jobs_state(cg)[2], { ep })
end

---Send to the address socket jobs of p advertises for its first bind; what
---the socket receives.
---@param cg table
---@return any
local function delivered_to_jobs(cg)
    local ep = cg.cluster.p:exec(function()
        return require('zmq.role').status().jobs.bind[1]
    end)
    local push = assert(cg.ctx:socket('push', { connect = ep }))
    t.assert(push:send('job', 5))
    local got = cg.cluster.p:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end)
    push:close(0)
    return got
end

g.test_ipc_wildcard_reopens = function(cg)
    t.skip_if(not zmq.has('ipc'), 'no ipc')
    reload_ok(cg, jobs_cfg(cg, { bind = 'ipc://*' }))
    -- libzmq removes the directory of an ipc://* path on close: the new
    -- socket binds ipc://* anew, a new path.
    reload_ok(cg, jobs_cfg(cg, { bind = 'ipc://*', options = { rcvhwm = 123 } }))
    t.assert_equals(jobs_state(cg)[1], 'open')
    t.assert_equals(delivered_to_jobs(cg), 'job')
end

g.test_ipc_wildcard_in_a_new_context = function(cg)
    t.skip_if(not zmq.has('ipc'), 'no ipc')
    local function config(context)
        return make_config(cg, { p = { context = context, sockets = {
            jobs = { type = 'pull', bind = 'ipc://*' } } } })
    end
    reload_ok(cg, config({ io_threads = 1 }))
    reload_ok(cg, config({ io_threads = 2 }))
    t.assert_equals(jobs_state(cg)[1], 'open')
    t.assert_equals(delivered_to_jobs(cg), 'job')
end

-- What libzmq of the module (4.3.5) does with endpoints bound twice: a
-- path a listener has can be bound again, by another socket or by the same
-- one, and the close of the old listener leaves the file of the new one.
-- tcp ports and inproc names cannot be bound twice. zmq.role closes the old
-- listener first in all three cases: the old one could not get a path back.
-- A change that the handler of app code cannot serve is refused: the
-- socket does not become it later either, on a change of the mode.
g.test_refused_change_is_not_opened_later = function(cg)
    local function jobs(stype)
        return make_config(cg, { i1 = { sockets = { jobs = { type = stype,
            bind = tcp(cg.ports.c), when = 'rw' } } } })
    end
    reload_ok(cg, jobs('pull'))
    cg.cluster.i1:exec(function()
        local got = {}
        rawset(_G --[[@as table]], 'test_jobs', got)
        require('zmq.role').serve('jobs', function(msg)
            got[#got + 1] = msg
        end, { workers = 2 })
    end)
    local errs = reload(cg, jobs('pub'))
    t.assert_str_contains(errs.i1 or '', 'sockets.jobs: the handler of zmq.role.serve()')
    -- rw -> ro -> rw: jobs closes and opens again.
    cg.cluster.i1:exec(function()
        local role = require('zmq.role')
        box.cfg({ read_only = true })
        t.helpers.retrying({ timeout = 5 }, function()
            t.assert_equals(role.mode(), 'ro')
            t.assert_equals(role.socket('jobs'), nil)
        end)
        box.cfg({ read_only = false })
        t.helpers.retrying({ timeout = 5 }, function()
            t.assert_equals(role.mode(), 'rw')
            t.assert_not_equals(role.socket('jobs'), nil)
        end)
    end)
    t.assert_equals(cg.cluster.i1:exec(function()
        local role = require('zmq.role')
        local st = role.status().jobs
        local s = assert(role.socket('jobs'))
        return { s.opts.type == require('zmq').socket_types.pull, st.state, st.bind,
                 (role.health_check()) }
    end), { true, 'open', { tcp(cg.ports.c) }, true })
    local push = assert(cg.ctx:socket('push', { connect = tcp(cg.ports.c) }))
    assert(push:send('after', 1))
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_equals(cg.cluster.i1:exec(function()
            return #rawget(_G --[[@as table]], 'test_jobs')
        end), 1)
    end)
end

local gi = t.group('role_ipc')

gi.before_each(function(cg)
    cg.ctx = zmq.context({ linger = 0 })
    cg.dir = require('fio').pathjoin(require('luatest.server').vardir, 'role-ipc')
    require('fio').mktree(cg.dir)
end)

gi.after_each(function(cg)
    cg.ctx:term(0)
    require('fio').rmtree(cg.dir)
end)

---Which of `socks` a new client's message reaches: its name, or nil.
---@param ctx zmq.Context
---@param ep string
---@param socks table<string, zmq.Socket>
---@return string?
local function reaches(ctx, ep, socks)
    local fiber = require('fiber')
    local push = assert(ctx:socket('push', { connect = ep }))
    assert(push:send('m'))
    local deadline = fiber.clock() + 2
    while fiber.clock() < deadline do
        for name, s in pairs(socks) do
            if s:recv(0) then
                push:close(0)
                return name
            end
        end
        fiber.sleep(0.01)
    end
    push:close(0)
    return nil
end

gi.test_ipc_path_bound_again = function(cg)
    t.skip_if(not zmq.has('ipc'), 'no ipc')
    local fio = require('fio')
    local path = fio.pathjoin(cg.dir, 'a.ipc')
    local ep = 'ipc://' .. path
    local old = assert(cg.ctx:socket('pull', { bind = ep }))
    local old_inode = fio.stat(path).inode
    -- Another socket binds the path the old one has: a file of its own.
    local new = assert(cg.ctx:socket('pull', { bind = ep }))
    local new_inode = fio.stat(path).inode
    t.assert_not_equals(new_inode, old_inode)
    t.assert_equals(reaches(cg.ctx, ep, { old = old, new = new }), 'new')
    -- The close of the old listener leaves the new one's file and clients.
    old:close(0)
    require('fiber').sleep(0.1)
    t.assert_equals(fio.stat(path).inode, new_inode)
    t.assert_equals(reaches(cg.ctx, ep, { new = new }), 'new')
    -- The same socket binds its own path again.
    t.assert(new:bind(ep))
    t.assert_equals(reaches(cg.ctx, ep, { new = new }), 'new')
end

gi.test_tcp_and_inproc_bound_once = function(cg)
    local a = assert(cg.ctx:socket('pull', { bind = 'tcp://127.0.0.1:*' }))
    local _, err = cg.ctx:socket('pull', { bind = a.opts.last_endpoint })
    t.assert_equals(err and err.code, require('errno').EADDRINUSE)
    assert(cg.ctx:socket('pull', { bind = 'inproc://role-ipc-once' }))
    _, err = cg.ctx:socket('pull', { bind = 'inproc://role-ipc-once' })
    t.assert_equals(err and err.code, require('errno').EADDRINUSE)
end

-- The ZAP handler of zmq.role (`context.zap`) in a cluster of luatest's:
-- replicaset r of i1 (the leader) and i2, manual failover.
--
-- The test process is the CURVE client; the role's socket `sec` is a CURVE
-- server PULL, read in the instance with its User-Id. instrument() records,
-- in the instance, the order of what the role does: `sec` closed or opened
-- (with whether a ZAP handler of the role runs then), a ZAP handler
-- started or stopped (with whether `sec` is open then).
local t = require('luatest')
local cbuilder = require('luatest.cbuilder')
local cluster = require('luatest.cluster')
local socket = require('socket')
local zmq = require('zmq')

local g = t.group('role_zap')

local INSTANCES = { 'i1', 'i2' }

---@param port number
---@return string
local function tcp(port)
    return 'tcp://127.0.0.1:' .. port
end

---Free tcp ports of 127.0.0.1, by name, below the ephemeral range.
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

---The config: the role on every instance, the role config of each instance
---from `roles_cfg`.
---@param roles_cfg? table<string, table>
---@param opts? {leader?: string, no_role?: boolean}
---@return table
local function make_config(roles_cfg, opts)
    opts = opts or {}
    local b = cbuilder:new()
        :use_group('g')
        :use_replicaset('r')
        :set_replicaset_option('replication.failover', 'manual')
        :set_replicaset_option('leader', opts.leader or 'i1')
        :add_instance('i1', {})
        :add_instance('i2', {})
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

---The role config of an instance: socket `sec`, a CURVE server PULL bound
---to `port`, and the context `context`.
---@param cg table
---@param port integer
---@param context? table
---@param when? string
---@return table
local function sec_cfg(cg, port, context, when)
    return { context = context, sockets = { sec = { type = 'pull', bind = tcp(port),
        when = when, options = { curve_server = true, curve_secretkey = cg.server[2] } } } }
end

---A CURVE PUSH of the test process to `port` with the key pair `keys`,
---that sends `data`.
---@param cg table
---@param port integer
---@param keys string[]
---@param data string
---@return zmq.Socket
local function send_from(cg, port, keys, data)
    local c = assert(cg.ctx:socket('push', { connect = tcp(port), linger = 0,
        curve_serverkey = cg.server[1], curve_publickey = keys[1],
        curve_secretkey = keys[2] }))
    assert(c:send(data, 1))
    return c
end

---What socket `sec` of the instance receives within `timeout`: {data =,
---user =} (the User-Id that ZAP gave), {} for nothing.
---@param server table
---@param timeout number
---@return table
local function received(server, timeout)
    return server:exec(function(tmo)
        local s = require('zmq.role').socket('sec')
        if s == nil then
            return { closed = true }
        end
        local data, meta = s:recv({ timeout = tmo, meta = true })
        if data == nil then
            return {}
        end
        return { data = data, user = meta['User-Id'] }
    end, { timeout })
end

---Whether a client of `keys` is admitted to `sec` of `server` on `port`
---(and its message received): the User-Id it got, nil if refused.
---@param cg table
---@param server table
---@param port integer
---@param keys string[]
---@param timeout? number
---@return string?
local function admitted(cg, server, port, keys, timeout)
    local c = send_from(cg, port, keys, 'hello')
    local res = received(server, timeout or 5)
    c:close(0)
    if res.data == nil then
        return nil
    end
    t.assert_equals(res.data, 'hello')
    return res.user or ''
end

---Record, in the instance, the order of what the role does (see the head
---of the file) into _G.test_events; after_each undoes it.
---@param server table
---@param running boolean whether a ZAP handler of the role runs now
local function instrument(server, running)
    server:exec(function(zap_runs)
        local zmq_ = package.loaded.zmq --[[@as table]]
        local auth = require('zmq.auth') --[[@as table]]
        local role = require('zmq.role')
        local events = {}
        local restore = (rawget(_G --[[@as table]], 'test_restore') or {}) --[[@as function[] ]]
        rawset(_G --[[@as table]], 'test_events', events)
        rawset(_G --[[@as table]], 'test_restore', restore)

        local scratch = zmq_.context({ linger = 0 })
        local z = auth.zap(function() return false end, { context = scratch })
        local Zap = getmetatable(z).__index --[[@as table]]
        z:stop()
        local s = assert(scratch:socket('pull'))
        local methods = getmetatable(s).__index --[[@as table]]
        s:close(0)
        scratch:term(0)

        local stop0 = Zap.stop
        rawset(Zap, 'stop', function(self, ...)
            events[#events + 1] = { 'stop', role.socket('sec') ~= nil }
            zap_runs = false
            return stop0(self, ...)
        end)
        local zap0 = auth.zap
        rawset(auth, 'zap', function(...)
            local res = zap0(...)
            events[#events + 1] = { 'start', role.socket('sec') ~= nil }
            zap_runs = true
            return res
        end)
        local close0 = methods.close
        rawset(methods, 'close', function(self, ...)
            if self == role.socket('sec') then
                events[#events + 1] = { 'close', zap_runs }
            end
            return close0(self, ...)
        end)
        local ctx = assert(role.context())
        rawset(ctx, 'socket', function(self, stype, opts)
            if type(opts) == 'table' and opts.curve_server then
                events[#events + 1] = { 'open', zap_runs }
            end
            return getmetatable(self).__index.socket(self, stype, opts)
        end)
        restore[#restore + 1] = function()
            rawset(Zap, 'stop', stop0)
            rawset(auth, 'zap', zap0)
            rawset(methods, 'close', close0)
            rawset(ctx, 'socket', nil)
        end
    end, { running })
end

---@param server table
---@return table[]
local function events_of(server)
    return server:exec(function()
        return rawget(_G --[[@as table]], 'test_events')
    end)
end

---Start, in the instance, a ZAP handler of its own on the role's context:
---the role's cannot start then.
---@param server table
local function squat(server)
    server:exec(function()
        local ctx = assert(require('zmq.role').context())
        rawset(_G --[[@as table]], 'test_squatter',
            require('zmq.auth').zap(function() return false end, { context = ctx }))
    end)
end

---@param server table
local function unsquat(server)
    server:exec(function()
        local z = rawget(_G --[[@as table]], 'test_squatter') --[[@as zmq.Zap?]]
        if z ~= nil then
            rawset(_G --[[@as table]], 'test_squatter', nil)
            z:stop()
        end
    end)
end

---@param server table
---@return table {state, error, healthy, reason}
local function sec_state(server)
    return server:exec(function()
        local role = require('zmq.role')
        local st = role.status().sec
        local ok, reason = role.health_check()
        return { st and st.state, st and st.error or '', ok, reason or '' }
    end)
end

g.before_all(function(cg)
    t.skip_if(not zmq.has('curve'), 'libzmq without CURVE')
    cg.ports = free_ports({ 'sec', 'sec2', 'busy' })
    cg.server = { zmq.curve_keypair() }
    cg.first = { zmq.curve_keypair() }
    cg.second = { zmq.curve_keypair() }
    cg.other = { zmq.curve_keypair() }
    cg.cluster = cluster:new(make_config(), nil, { auto_cleanup = false })
    cg.cluster:start()
    for _, name in ipairs(INSTANCES) do
        cg.cluster[name]:exec(function(first, second)
            local h = require('test.role_handlers')
            h.zap_keys.first, h.zap_keys.second = first, second
        end, { cg.first[1], cg.second[1] })
    end
end)

g.after_all(function(cg)
    if cg.cluster ~= nil then
        cg.cluster:drop()
    end
end)

g.before_each(function(cg)
    cg.ctx = zmq.context({ linger = 0 })
end)

g.after_each(function(cg)
    cg.ctx:term(0)
    for _, name in ipairs(INSTANCES) do
        cg.cluster[name]:exec(function()
            local restore = rawget(_G --[[@as table]], 'test_restore') or {}
            rawset(_G --[[@as table]], 'test_restore', nil)
            for i = #restore, 1, -1 do
                restore[i]()
            end
            local z = rawget(_G --[[@as table]], 'test_squatter') --[[@as zmq.Zap?]]
            if z ~= nil then
                rawset(_G --[[@as table]], 'test_squatter', nil)
                z:stop()
            end
        end)
    end
    reload_ok(cg, make_config())
end)

local ZAP_FIRST = { zap = 'test.role_handlers.zap_first',
                    zap_options = { workers = 2, timeout = 2 } }
-- The function of ZAP_FIRST changed, its options not.
local ZAP_SECOND = { zap = 'test.role_handlers.zap_second',
                     zap_options = { workers = 2, timeout = 2 } }
-- The options of ZAP_SECOND changed: the handler restarts.
local ZAP_SECOND_3 = { zap = 'test.role_handlers.zap_second',
                       zap_options = { workers = 3, timeout = 2 } }

g.test_curve_admits_the_known_key_only = function(cg)
    local port = cg.ports.sec
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_FIRST) }))
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.first), 'first')
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other, 1), nil)
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.second, 1), nil)
    t.assert_equals(sec_state(cg.cluster.i1), { 'open', '', true, '' })
end

g.test_warning_only_without_zap = function(cg)
    -- Socket names of this run only, to find in the log; ports of their
    -- own (libzmq frees the port of a removed socket after its close).
    local suffix = tostring(math.random(1, 1000000000))
    local bare, guarded = 'bare_' .. suffix, 'guarded_' .. suffix
    local function cfg(name, context)
        local rc = sec_cfg(cg, name == bare and cg.ports.sec or cg.ports.sec2, context)
        rc.sockets = { [name] = rc.sockets.sec }
        return make_config({ i1 = rc })
    end
    reload_ok(cg, cfg(bare))
    t.assert(cg.cluster.i1:grep_log('sockets%.' .. bare ..
        ': curve_server = true without a ZAP handler'))
    reload_ok(cg, cfg(guarded, ZAP_FIRST))
    t.assert(cg.cluster.i1:grep_log('zap: test%.role_handlers%.zap_first runs'))
    t.assert_equals(cg.cluster.i1:grep_log('sockets%.' .. guarded ..
        ': curve_server = true'), nil)
end

g.test_reload_replaces_the_handler = function(cg)
    local port = cg.ports.sec
    local function sock_id()
        return cg.cluster.i1:exec(function()
            return tostring(require('zmq.role').socket('sec'))
        end)
    end
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_FIRST) }))
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.first), 'first')
    local before = sock_id()
    -- Another function: swapped in the handler that runs, nothing closes,
    -- stops or opens.
    instrument(cg.cluster.i1, true)
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_SECOND) }))
    t.assert_equals(events_of(cg.cluster.i1), {})
    t.assert_equals(sock_id(), before)
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.first, 1), nil)
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.second), 'second')
    -- Other options restart the handler: the protected socket is closed
    -- before the old one stops and opens again, on its address, once the
    -- new one runs.
    instrument(cg.cluster.i1, true)
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_SECOND_3) }))
    t.assert_equals(events_of(cg.cluster.i1), {
        { 'close', true }, { 'stop', false }, { 'start', false }, { 'open', true },
    })
    t.assert_equals(cg.cluster.i1:exec(function()
        return require('zmq.role').status().sec.bind
    end), { tcp(port) })
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.second), 'second')
    -- An unchanged handler is left alone.
    instrument(cg.cluster.i1, true)
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_SECOND_3) }))
    t.assert_equals(events_of(cg.cluster.i1), {})
end

g.test_function_swap_under_load = function(cg)
    local port = cg.ports.sec
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_FIRST) }))
    -- The instance keeps what `sec` receives: {data, User-Id}.
    cg.cluster.i1:exec(function()
        local fiber = require('fiber')
        local role = require('zmq.role')
        local kept = {}
        local run = { on = true }
        rawset(_G --[[@as table]], 'test_got', kept)
        rawset(_G --[[@as table]], 'test_drain', run)
        fiber.new(function()
            while run.on do
                local s = role.socket('sec')
                if s == nil then
                    fiber.sleep(0.01)
                else
                    local data, meta = s:recv({ timeout = 0.05, meta = true })
                    if data ~= nil then
                        kept[#kept + 1] = { data, meta['User-Id'] or '' }
                    end
                end
            end
        end)
    end)
    ---Whether `tag` came, with its User-Id.
    local function got(tag)
        return cg.cluster.i1:exec(function(tg)
            for _, m in ipairs(rawget(_G --[[@as table]], 'test_got') --[[@as table[] ]]) do
                if m[1] == tg then
                    return m[2]
                end
            end
        end, { tag })
    end
    local function sock_id()
        return cg.cluster.i1:exec(function()
            return tostring(require('zmq.role').socket('sec'))
        end)
    end
    local before = sock_id()
    -- Clients of a key no policy admits, handshaking all the time.
    local fiber = require('fiber')
    local load = { on = true, n = 0 }
    local fibers = {}
    for _ = 1, 4 do
        fibers[#fibers + 1] = fiber.new(function()
            while load.on do
                local c = send_from(cg, port, cg.other, 'intruder')
                load.n = load.n + 1
                fiber.sleep(0.02)
                c:close(0)
            end
        end)
    end
    local open = {}
    for i = 1, 6 do
        local new, old = cg.second, cg.first
        local zap = ZAP_SECOND
        if i % 2 == 0 then
            new, old, zap = cg.first, cg.second, ZAP_FIRST
        end
        reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, zap) }))
        -- Once the swap returns: the new policy admits, the old one no
        -- more.
        open[#open + 1] = send_from(cg, port, old, 'stale-' .. i)
        open[#open + 1] = send_from(cg, port, new, 'fresh-' .. i)
        t.helpers.retrying({ timeout = 5 }, function()
            t.assert_equals(got('fresh-' .. i), i % 2 == 0 and 'first' or 'second')
        end)
    end
    load.on = false
    fiber.sleep(0.5)
    for _, c in ipairs(open) do
        c:close(0)
    end
    cg.cluster.i1:exec(function()
        rawget(_G --[[@as table]], 'test_drain').on = false
    end)
    t.assert_gt(load.n, 20)
    -- Never closed: no interval without the handler.
    t.assert_equals(sock_id(), before)
    for i = 1, 6 do
        t.assert_equals(got('stale-' .. i), nil)
    end
    t.assert_equals(got('intruder'), nil)
end

g.test_handler_stops_after_the_sockets = function(cg)
    local port = cg.ports.sec
    -- The handler and its socket removed by a reload.
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_FIRST) }))
    instrument(cg.cluster.i1, true)
    reload_ok(cg, make_config({ i1 = {} }))
    t.assert_equals(events_of(cg.cluster.i1), { { 'close', true }, { 'stop', false } })
    -- The role removed.
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_FIRST) }))
    instrument(cg.cluster.i1, true)
    reload_ok(cg, make_config(nil, { no_role = true }))
    t.assert_equals(events_of(cg.cluster.i1), { { 'close', true }, { 'stop', false } })
    t.assert_not(listens(port))
    -- The handler removed, the socket kept: it stops after the reload's
    -- changes, and the socket admits any key from then on.
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_FIRST) }))
    instrument(cg.cluster.i1, true)
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port) }))
    t.assert_equals(events_of(cg.cluster.i1), { { 'stop', true } })
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other), '')
end

g.test_start_failure_keeps_protected_sockets_closed = function(cg)
    local port = cg.ports.sec
    local plain = { type = 'pull', bind = 'inproc://role-zap-plain' }
    local function cfg(context)
        local rc = sec_cfg(cg, port, context)
        rc.sockets.plain = plain
        return make_config({ i1 = rc })
    end
    reload_ok(cg, cfg())
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other), '')
    squat(cg.cluster.i1)
    instrument(cg.cluster.i1, false)
    local errs = reload(cg, cfg(ZAP_FIRST))
    t.assert_str_contains(errs.i1 or '', 'context.zap: ')
    t.assert_str_contains(errs.i1 or '', 'sockets.sec: the ZAP handler is not running')
    local st = sec_state(cg.cluster.i1)
    t.assert_equals(st[1], 'failed')
    t.assert_str_contains(st[2], 'the ZAP handler is not running')
    t.assert_equals(st[3], false)
    t.assert_str_contains(st[4], 'context.zap: ')
    t.assert_str_contains(st[4], 'sockets.sec: ')
    t.assert_equals(cg.cluster.i1:exec(function()
        return require('zmq.role').status().plain.state
    end), 'open')
    t.helpers.retrying({ timeout = 5 }, function()
        t.assert_not(listens(port))
    end)
    -- The retry raises an alert while the handler cannot start.
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert(cg.cluster.i1:exec(function()
            for _, a in ipairs(require('config'):info().alerts) do
                if a.message:startswith('zmq.role: zap: ') then
                    return true
                end
            end
            return false
        end))
    end)
    unsquat(cg.cluster.i1)
    t.helpers.retrying({ timeout = 20 }, function()
        t.assert_equals(sec_state(cg.cluster.i1), { 'open', '', true, '' })
    end)
    t.assert_equals(events_of(cg.cluster.i1), {
        { 'close', false }, { 'stop', false }, { 'start', false }, { 'open', true },
    })
    t.assert_equals(cg.cluster.i1:exec(function()
        for _, a in ipairs(require('config'):info().alerts) do
            if a.message:startswith('zmq.role: ') then
                return a.message
            end
        end
    end), nil)
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other, 1), nil)
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.first), 'first')
end

g.test_rw_sockets_open_once_zap_runs = function(cg)
    local port = cg.ports.sec2
    reload_ok(cg, make_config({ i2 = sec_cfg(cg, port, nil, 'rw') }))
    squat(cg.cluster.i2)
    instrument(cg.cluster.i2, false)
    local errs = reload(cg, make_config({ i2 = sec_cfg(cg, port, ZAP_FIRST, 'rw') }))
    t.assert_str_contains(errs.i2 or '', 'context.zap: ')
    t.assert_equals(sec_state(cg.cluster.i2)[1], 'closed')
    t.assert_equals(sec_state(cg.cluster.i2)[3], false)
    -- ro -> rw while the handler cannot start: the rw socket stays closed.
    cg.cluster.i2:exec(function() box.cfg({ read_only = false }) end)
    t.helpers.retrying({ timeout = 5 }, function()
        local st = sec_state(cg.cluster.i2)
        t.assert_equals(st[1], 'failed')
        t.assert_str_contains(st[2], 'the ZAP handler is not running')
    end)
    t.assert_not(listens(port))
    unsquat(cg.cluster.i2)
    t.helpers.retrying({ timeout = 20 }, function()
        t.assert_equals(sec_state(cg.cluster.i2), { 'open', '', true, '' })
    end)
    t.assert_equals(events_of(cg.cluster.i2), {
        { 'stop', false }, { 'start', false }, { 'open', true },
    })
    t.assert_equals(admitted(cg, cg.cluster.i2, port, cg.first), 'first')
    t.assert_equals(admitted(cg, cg.cluster.i2, port, cg.other, 1), nil)
    cg.cluster.i2:exec(function() box.cfg({ read_only = true }) end)
end

g.test_validate = function(cg)
    cg.cluster.i1:exec(function()
        local role = require('zmq.role')
        local good = 'test.role_handlers.zap_first'
        local function err(context, sockets)
            local ok, e = pcall(role.validate, { context = context, sockets = sockets })
            return not ok and tostring(e) or 'ok'
        end
        t.assert_str_contains(err({ zap = 42 }),
            "context.zap: expected 'module.function', got number")
        t.assert_str_contains(err({ zap = 'role_zap_test_no_such_module.fn' }),
            "context.zap: cannot load module 'role_zap_test_no_such_module'")
        t.assert_equals(err({ zap = 'test.role_handlers.nope' }),
            "context.zap: module 'test.role_handlers' has no function 'nope'")
        t.assert_equals(err({ zap_options = { workers = 2 } }),
            'context.zap_options: only with zap')
        t.assert_equals(err({ zap = good, zap_options = { workers = 0 } }),
            'context.zap_options.workers: expected an integer >= 1')
        t.assert_equals(err({ zap = good, zap_options = { queue = 1.5 } }),
            'context.zap_options.queue: expected an integer >= 1')
        t.assert_equals(err({ zap = good, zap_options = { timeout = 0 } }),
            'context.zap_options.timeout: expected seconds, a finite number > 0')
        t.assert_equals(err({ zap = good, zap_options = { domain = 1 } }),
            'context.zap_options.domain: expected a string, got number')
        t.assert_equals(err({ zap = good, zap_options = { size = 1 } }),
            'context.zap_options.size: unknown field')
        -- Not the defaults: only an absent zap_options is.
        t.assert_equals(err({ zap = good, zap_options = false }),
            'context.zap_options: expected a map, got boolean')
        t.assert_equals(err({ zap = good, zap_options = { workers = 2, timeout = 1,
            queue = 10, domain = 'd' } }), 'ok')
        -- The handler's socket counts in max_sockets.
        local one = { a = { type = 'pull', bind = 'inproc://role-zap-validate' } }
        t.assert_equals(err({ max_sockets = 1 }, one), 'ok')
        t.assert_str_contains(err({ max_sockets = 1, zap = good }, one), 'sockets.a: ')
    end)
end

g.test_failed_replacement_keeps_the_addresses = function(cg)
    local function cfg(context)
        return make_config({ i1 = { context = context, sockets = { sec = {
            type = 'pull', bind = 'tcp://127.0.0.1:*', options = {
                curve_server = true, curve_secretkey = cg.server[2] } } } } })
    end
    local function bound()
        return cg.cluster.i1:exec(function()
            return require('zmq.role').status().sec.bind
        end)
    end
    reload_ok(cg, cfg(ZAP_FIRST))
    local before = bound()
    t.assert_equals(#before, 1)
    -- The new handler fails to start, once the old one has stopped.
    cg.cluster.i1:exec(function()
        local auth = require('zmq.auth') --[[@as table]]
        local zap0 = auth.zap
        rawset(auth, 'zap', function()
            error('test failure', 0)
        end)
        local restore = (rawget(_G --[[@as table]], 'test_restore') or {}) --[[@as function[] ]]
        rawset(_G --[[@as table]], 'test_restore', restore)
        local function unbreak()
            rawset(auth, 'zap', zap0)
        end
        restore[#restore + 1] = unbreak
        rawset(_G --[[@as table]], 'test_unbreak', unbreak)
    end)
    local errs = reload(cg, cfg(ZAP_SECOND_3))
    t.assert_str_contains(errs.i1 or '', 'context.zap: test failure')
    t.assert_equals(sec_state(cg.cluster.i1)[1], 'failed')
    t.assert_equals(bound(), {})
    cg.cluster.i1:exec(function()
        local unbreak = rawget(_G --[[@as table]], 'test_unbreak') --[[@as fun()]]
        unbreak()
    end)
    t.helpers.retrying({ timeout = 20 }, function()
        t.assert_equals(sec_state(cg.cluster.i1), { 'open', '', true, '' })
    end)
    t.assert_equals(bound(), before)
    local port = assert(tonumber(before[1]:match(':(%d+)$'))) --[[@as integer]]
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.second), 'second')
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.first, 1), nil)
end

g.test_failed_removal_keeps_the_handler = function(cg)
    local port = cg.ports.sec
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_FIRST) }))
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.first), 'first')
    -- zap removed, and a change of sec that fails (libzmq refuses the
    -- connect): sec keeps what it has, and so does its handler.
    local bad = sec_cfg(cg, port)
    bad.sockets.sec.connect = 'tcp://127.0.0.1'
    local errs = reload(cg, make_config({ i1 = bad }))
    t.assert_str_contains(errs.i1 or '', 'sockets.sec: connect tcp://127.0.0.1')
    t.assert_equals(cg.cluster.i1:exec(function()
        local st = require('zmq.role').status().sec
        return { st.state, st.bind }
    end), { 'open', { tcp(port) } })
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other, 1), nil)
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.first), 'first')
    -- The corrected reload removes it: sec admits any key from then on.
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port) }))
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other), '')
end

---Make bind() of the sockets of the instance fail, until the returned
---function of _G.test_unbreak_bind restores it (after_each does too).
---@param server table
local function break_bind(server)
    server:exec(function()
        local ctx = assert(require('zmq.role').context())
        local s = assert(ctx:socket('pull'))
        local methods = getmetatable(s).__index --[[@as table]]
        s:close(0)
        local bind0 = methods.bind
        rawset(methods, 'bind', function()
            return nil, { code = require('errno').EINVAL, message = 'test failure' }
        end)
        local restore = (rawget(_G --[[@as table]], 'test_restore') or {}) --[[@as function[] ]]
        rawset(_G --[[@as table]], 'test_restore', restore)
        local function unbreak()
            rawset(methods, 'bind', bind0)
        end
        restore[#restore + 1] = unbreak
        rawset(_G --[[@as table]], 'test_unbreak_bind', unbreak)
    end)
end

---@param server table
local function unbreak_bind(server)
    server:exec(function()
        local unbreak = rawget(_G --[[@as table]], 'test_unbreak_bind') --[[@as fun()]]
        unbreak()
    end)
end

g.test_retry_opens_what_the_config_says = function(cg)
    local port = cg.ports.sec2
    local function cfg(zap, bind)
        return make_config({ i1 = { context = zap, sockets = {
            jobs = { type = 'pull', bind = bind } } } })
    end
    reload_ok(cg, cfg(ZAP_FIRST, tcp(port)))
    -- The handler fails to restart, and jobs loses its bind: the new one
    -- overlaps it (the same port), and neither it nor the old one binds.
    break_bind(cg.cluster.i1)
    local errs = reload(cg, cfg(ZAP_SECOND_3, 'tcp://*:' .. port))
    t.assert_str_contains(errs.i1 or '', 'context.zap: ')
    t.assert_str_contains(errs.i1 or '', 'sockets.jobs: ')
    local function jobs()
        return cg.cluster.i1:exec(function()
            local role = require('zmq.role')
            local st = role.status().jobs
            return { st.state, st.bind, (role.health_check()) }
        end)
    end
    t.assert_equals(jobs(), { 'failed', {}, false })
    unbreak_bind(cg.cluster.i1)
    -- The retry opens jobs as the config says, not as it was left.
    t.helpers.retrying({ timeout = 20 }, function()
        t.assert_equals(jobs(), { 'open', { 'tcp://0.0.0.0:' .. port }, true })
    end)
    local push = assert(cg.ctx:socket('push', { connect = tcp(port), linger = 0 }))
    assert(push:send('fresh', 1))
    t.assert_equals(cg.cluster.i1:exec(function()
        return assert(require('zmq.role').socket('jobs')):recv(5)
    end), 'fresh')
    push:close(0)
end

g.test_saved_port_survives_bind_errors = function(cg)
    local function cfg(zap)
        return make_config({ i1 = { context = zap, sockets = { sec = {
            type = 'pull', bind = 'tcp://127.0.0.1:*', options = {
                curve_server = true, curve_secretkey = cg.server[2] } } } } })
    end
    local function sec()
        return cg.cluster.i1:exec(function()
            local st = require('zmq.role').status().sec
            return { st.state, st.bind, st.error or '' }
        end)
    end
    reload_ok(cg, cfg(ZAP_FIRST))
    local before = sec()[2]
    local port = assert(tonumber(before[1]:match(':(%d+)$'))) --[[@as integer]]
    -- The restart of the handler fails: sec is closed, its port saved.
    cg.cluster.i1:exec(function()
        local auth = require('zmq.auth') --[[@as table]]
        local zap0 = auth.zap
        rawset(auth, 'zap', function()
            error('test failure', 0)
        end)
        local restore = (rawget(_G --[[@as table]], 'test_restore') or {}) --[[@as function[] ]]
        rawset(_G --[[@as table]], 'test_restore', restore)
        local function unbreak()
            rawset(auth, 'zap', zap0)
        end
        restore[#restore + 1] = unbreak
        rawset(_G --[[@as table]], 'test_unbreak', unbreak)
    end)
    t.assert_str_contains(reload(cg, cfg(ZAP_SECOND_3)).i1 or '', 'context.zap: ')
    -- Another listener takes the port while the retries go on.
    local squatter ---@type zmq.Socket?
    t.helpers.retrying({ timeout = 5 }, function()
        squatter = assert(cg.ctx:socket('pull', { bind = tcp(port), linger = 0 }))
    end)
    cg.cluster.i1:exec(function()
        local unbreak = rawget(_G --[[@as table]], 'test_unbreak') --[[@as fun()]]
        unbreak()
    end)
    t.helpers.retrying({ timeout = 10 }, function()
        t.assert_str_contains(sec()[3], 'Address already in use')
    end)
    -- The next retries fail too: never on another port.
    local fiber = require('fiber')
    local deadline = fiber.clock() + 7
    while fiber.clock() < deadline do
        t.assert_equals(sec()[1], 'failed')
        fiber.sleep(0.1)
    end
    assert(squatter):close(0)
    t.helpers.retrying({ timeout = 40 }, function()
        t.assert_equals(sec(), { 'open', before, '' })
    end)
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.second), 'second')
end

g.test_repeated_failed_removal_keeps_the_handler = function(cg)
    local port = cg.ports.sec
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port, ZAP_FIRST) }))
    -- zap removed, sec kept, and a protected socket added that cannot
    -- open: the same reload twice.
    local bad = sec_cfg(cg, port)
    bad.sockets.bad = { type = 'pull', bind = 'nosuch://fail', options = {
        curve_server = true, curve_secretkey = cg.server[2] } }
    for _ = 1, 2 do
        local errs = reload(cg, make_config({ i1 = bad }))
        t.assert_str_contains(errs.i1 or '', 'sockets.bad: bind nosuch://fail')
        t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other, 1), nil)
        -- The handler is bound still: no other one binds.
        t.assert_equals(cg.cluster.i1:exec(function()
            local auth = require('zmq.auth')
            local ok, z = pcall(auth.zap, function() return false end,
                { context = require('zmq.role').context() })
            if ok then
                z:stop()
            end
            return ok
        end), false)
    end
    -- The correction removes it: sec admits any key from then on.
    reload_ok(cg, make_config({ i1 = sec_cfg(cg, port) }))
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other), '')
end

g.test_refused_removal_keeps_the_handler = function(cg)
    local port = cg.ports.sec
    ---The config of i1: sec, and jobs, a protected PULL that app code
    ---serves with 2 workers, of type `jobs_type`; `side` when ro.
    local function cfg(zap, jobs_type)
        local rc = sec_cfg(cg, port, zap)
        rc.sockets.jobs = { type = jobs_type, bind = tcp(cg.ports.sec2), options = {
            curve_server = true, curve_secretkey = cg.server[2] } }
        rc.sockets.side = { type = 'pull', bind = tcp(cg.ports.busy), when = 'ro' }
        return make_config({ i1 = rc })
    end
    local function bound()
        local res = cg.cluster.i1:exec(function()
            local auth = require('zmq.auth')
            local ok, z = pcall(auth.zap, function() return false end,
                { context = require('zmq.role').context() })
            if ok then
                z:stop()
            end
            return ok
        end)
        -- Bound still when no other handler binds.
        return not res
    end
    reload_ok(cg, cfg(ZAP_FIRST, 'pull'))
    cg.cluster.i1:exec(function()
        require('zmq.role').serve('jobs', function() end, { workers = 2 })
    end)
    -- zap removed and jobs made a REP, which the app's handler cannot
    -- serve: the reload is refused as a whole, twice.
    for _ = 1, 2 do
        local errs = reload(cg, cfg(nil, 'rep'))
        t.assert_str_contains(errs.i1 or '', 'sockets.jobs: the handler of zmq.role.serve()')
        t.assert(bound())
        t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other, 1), nil)
    end
    -- A retry of another socket (side fails in ro) keeps it too.
    local busy = assert(cg.ctx:socket('pull', { bind = tcp(cg.ports.busy) }))
    cg.cluster.i1:exec(function()
        local role = require('zmq.role')
        box.cfg({ read_only = true })
        t.helpers.retrying({ timeout = 5 }, function()
            t.assert_equals(role.status().side.state, 'failed')
        end)
        -- Two retries at least.
        require('fiber').sleep(3.5)
    end)
    t.assert(bound())
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other, 1), nil)
    cg.cluster.i1:exec(function()
        box.cfg({ read_only = false })
    end)
    busy:close(0)
    -- The correction (no type change) removes it.
    reload_ok(cg, cfg(nil, 'pull'))
    t.assert_not(bound())
    t.assert_equals(admitted(cg, cg.cluster.i1, port, cg.other), '')
end

g.test_reorder_with_removal_retires_the_handler = function(cg)
    local a, b = tcp(cg.ports.sec), tcp(cg.ports.sec2)
    local function cfg(zap, binds)
        local rc = sec_cfg(cg, cg.ports.sec, zap)
        rc.sockets.sec.bind = binds
        return make_config({ i1 = rc })
    end
    reload_ok(cg, cfg(ZAP_FIRST, { a, b }))
    -- zap removed, the binds only reordered: nothing to change on sec.
    reload_ok(cg, cfg(nil, { b, a }))
    t.assert_equals(cg.cluster.i1:exec(function()
        local role = require('zmq.role')
        return { role.status().sec.bind, (role.health_check()) }
    end), { { b, a }, true })
    -- The handler is gone: another one binds.
    t.assert(cg.cluster.i1:exec(function()
        local auth = require('zmq.auth')
        local ok, z = pcall(auth.zap, function() return false end,
            { context = require('zmq.role').context() })
        if ok then
            z:stop()
        end
        return ok
    end))
    -- Both listeners serve, and admit any key.
    t.assert_equals(admitted(cg, cg.cluster.i1, cg.ports.sec, cg.other), '')
    t.assert_equals(admitted(cg, cg.cluster.i1, cg.ports.sec2, cg.other), '')
end

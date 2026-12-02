-- zmq.role: the Tarantool 3 application role that opens the sockets of
-- `roles_cfg['zmq.role']` (see README.md, "Role").
--
--   roles: [zmq.role]
--   roles_cfg:
--     zmq.role:
--       context: {name: bus, linger: 1, io_threads: 1, zap: 'app.auth.check'}
--       on_change: 'app.hooks.on_change'
--       metrics: true
--       stop_timeout: 1
--       sockets:
--         events:
--           type: pub
--           bind: 'tcp://*:5601'
--           when: rw
--         feed:
--           type: sub
--           connect: {instance: storage-a, socket: events}
--           subscribe: ''
--           handler: 'app.feed.on_event'
--           decode: true
--
-- The role keeps its own state of what is open; a reload is applied as the
-- difference between that state and the new config:
--
--   type, options (but linger), codec     the socket is reopened
--   bind, connect, subscribe              changed on the open socket (the
--                                         new ones first)
--   linger (options or context)           set on the open socket (that
--                                         of the context also on it)
--   when                                  the socket is opened or closed
--   handler, workers, decode, multipart,
--   on_error                              the server is restarted
--   context (but linger)                  every socket is reopened
--
-- A reopen opens the new socket before it closes the old one, unless their
-- binds overlap (the same tcp port, inproc name or ipc path): then the old
-- one is closed first, and reopened if the new one fails. libzmq refuses to
-- bind a tcp port or an inproc name twice; it binds an ipc path again (it
-- replaces the file), but the old listener could not be given the path
-- back if the new socket failed, so ipc has the gap too. Paths are
-- compared as files: a relative one against the cwd, in the real path of
-- its directory; an abstract one ('@name') by its name.
--
-- `when: rw | ro` follows box.info.ro, re-read on every on_event of the
-- role. On a change of the mode the role closes the sockets whose `when`
-- no longer holds, calls the on_change hooks (old, new), then opens the
-- sockets whose `when` now holds, unless the mode changed while the hooks
-- ran: then it follows that change instead. Listening on rw only is not
-- fencing: the node is already read-only when the role learns it.
--
-- `context.zap` names the ZAP handler of the context (zmq.auth.zap). It
-- starts before any socket binds or connects, and stops only after every
-- socket is closed (on stop, or once a reload removes it: after the
-- sockets of that reload). While it is configured and does not run, no
-- protected socket (curve_server, plain_server, a zap_domain) is open: a
-- start that fails leaves them failed and retried. The handler that runs
-- calls the function of the config through a slot (dispatcher()): another
-- function is swapped in without a gap. Other zap_options restart it, and
-- a context has one at most: the protected sockets of the role are closed,
-- the handler restarted, then they open again on the addresses they had.
--
-- apply, on_event, stop and the functions of the module that change the
-- state run under one latch: Tarantool calls on_event in the middle of an
-- apply that yields.
local ffi = require('ffi')
local fiber = require('fiber')
local fio = require('fio')
local clock = require('clock')
local errno = require('errno')
local log = require('log')
local uri = require('uri')
local zmq = require('zmq')
local auth = require('zmq.auth')
local serve = require('zmq.serve')
---@type zmq.lib
local lib = require('zmq.lib')

-- The longest linger, seconds: its ms fit an int (LINGER_MAX of zmq.lib).
local LINGER_MAX = math.floor(0x7fffffff / 1000)
-- The linger of the role's sockets when the config says none.
local DEFAULT_LINGER = 1
-- How long a close waits for the busy handlers of its server, seconds.
local DEFAULT_STOP_TIMEOUT = 1
-- The retries of a socket that failed to open outside apply, seconds.
local RETRY_MIN, RETRY_MAX = 1, 30
-- How long a bind waits for a port that the role closed just before:
-- libzmq closes a listener in its I/O thread, after close() or unbind()
-- returns (an immediate bind of the port failed 13 times in 200, and the
-- port was free within 3 ms).
local REBIND_TIMEOUT = 1

local WHEN = { any = true, rw = true, ro = true }
local CODECS = { msgpack = true, json = true }
-- The socket types serve() takes.
local SERVABLE = { rep = true, router = true, pull = true, sub = true, dealer = true }
-- Hosts of a bind that are no address to connect to.
local WILDCARD_HOSTS = { ['*'] = true, ['0.0.0.0'] = true, ['::'] = true, ['[::]'] = true }
-- Options the role config sets otherwise.
local OPTION_FIELDS = { subscribe = 'subscribe', unsubscribe = 'subscribe' }

local TOP_KEYS = { context = true, on_change = true, metrics = true,
                   stop_timeout = true, sockets = true }
local SOCKET_KEYS = { type = true, bind = true, connect = true, subscribe = true,
                      options = true, codec = true, when = true, handler = true,
                      workers = true, decode = true, multipart = true,
                      on_error = true }
local TARGET_KEYS = { instance = true, replicaset = true, socket = true, index = true }
local ZAP_OPTION_KEYS = { workers = true, timeout = true, queue = true, domain = true }

-- {{{ Types

---A function named in the config: 'module.function'.
---@class zmq.role.FuncRef
---@field name string
---@field fn function

---The ZAP handler of the config, normalized.
---@class zmq.role.ZapSpec
---@field handler zmq.role.FuncRef
---@field options {workers?: integer, timeout?: number, queue?: integer, domain?: string}

---The context of the config, normalized.
---@class zmq.role.ContextSpec
---@field name? string
---@field linger number
---@field options table<string, any> context options but name, linger, zap and zap_options
---@field zap? zmq.role.ZapSpec

---A socket of the config, normalized: lists have no duplicates, the
---targets of `connect` are resolved to endpoints.
---@class zmq.role.SocketSpec
---@field type string
---@field bind string[]
---@field connect string[]
---@field subscribe string[]
---@field options table<string, any> socket options but linger
---@field linger number
---@field codec? string
---@field when 'any'|'rw'|'ro'
---@field handler? zmq.role.FuncRef
---@field workers? integer
---@field decode? boolean
---@field multipart? boolean
---@field on_error? zmq.role.FuncRef

---The config, normalized.
---@class zmq.role.Desired
---@field context zmq.role.ContextSpec
---@field on_change? zmq.role.FuncRef
---@field metrics boolean
---@field stop_timeout number
---@field sockets table<string, zmq.role.SocketSpec>

---What the role has of a socket of the config.
---@class zmq.role.Entry
---@field name string
---@field spec zmq.role.SocketSpec what is in effect (binds, connects and subscriptions as done)
---@field want? zmq.role.SocketSpec what the config wants: a socket that opens anew opens as it says
---@field sock? zmq.Socket nil when closed
---@field bound table<string, string> a bind of the config -> its last_endpoint
---@field pin? table<string, string> a bind of the config -> the address to bind it to, kept across a close by the next open
---@field rebind? boolean the next open waits for its binds, closed just before in this context
---@field monitor? zmq.Monitor
---@field peers table<string, table<integer, true>> endpoint -> fds of the connections
---@field server? zmq.Server
---@field server_done? {done: boolean, cond: zmq.Cond}
---@field server_key? table what the server runs
---@field status 'open'|'closed'|'failed'
---@field error? string why it failed
---@field failed_apply? boolean an apply failed it (not a retry, nor a change of the mode)
---@field counters zmq.ServeCounters
---@field reported zmq.ServeCounters what the metrics have of the counters

---What open_socket() made.
---@class zmq.role.Opened
---@field sock zmq.Socket
---@field bound table<string, string>
---@field monitor? zmq.Monitor
---@field peers table

---A handler that app code gave to serve().
---@class zmq.role.AppHandler
---@field fn function
---@field opts zmq.ServeOpts

-- }}}

---What the role has.
---@class zmq.role.State
---@field ctx? zmq.Context
---@field ctx_spec? zmq.role.ContextSpec
---@field sockets table<string, zmq.role.Entry>
---@field mode? 'rw'|'ro'
---@field on_change? zmq.role.FuncRef the hook of the config
---@field hooks function[] the hooks of on_change(), in the order they came
---@field app_handlers table<string, zmq.role.AppHandler>
---@field metrics boolean
---@field stop_timeout number
---@field retry_fiber? any the fiber that retries the sockets that failed
---@field alerts? any the alerts namespace of the config, when there is one
---@field zap_spec? zmq.role.ZapSpec the ZAP handler of the config
---@field zap? zmq.Zap the ZAP handler that runs
---@field zap_key? zmq.role.ZapSpec what it runs
---@field zap_slot? {fn: function} the policy it calls (dispatcher())
---@field zap_error? string why it failed to start
---@field requested? table<string, zmq.role.SocketSpec> the sockets of the config the last reload asked for

---A handler of a socket, from the config or from app code.
---@class zmq.role.ServerOf
---@field fn function
---@field opts zmq.ServeOpts
---@field key table what restarts the server when it changes

local M = {}

local state = {
    sockets = {},
    hooks = {},
    app_handlers = {},
    metrics = false,
    stop_timeout = DEFAULT_STOP_TIMEOUT,
} --[[@as zmq.role.State]]

-- {{{ The latch

-- Reentrant: a hook may call the functions of the module.
---@class zmq.role.Latch
---@field owner? integer the id of the fiber that holds it
---@field depth integer
---@field cond zmq.Cond
local latch = { depth = 0, cond = serve.cond() } --[[@as zmq.role.Latch]]

local function lock()
    local me = fiber.id()
    if latch.owner == me then
        latch.depth = latch.depth + 1
        return
    end
    while latch.owner ~= nil do
        latch.cond:wait()
        fiber.testcancel()
    end
    latch.owner = me
    latch.depth = 1
end

local function unlock()
    latch.depth = latch.depth - 1
    if latch.depth == 0 then
        latch.owner = nil
        latch.cond:broadcast()
    end
end

---Call `f(...)` holding the latch; raise what it raises.
---@param f function
---@param ... any
---@return any
local function locked(f, ...)
    lock()
    local res = { pcall(f, ...) }
    unlock()
    if not res[1] then
        error(res[2], 0)
    end
    return unpack(res, 2, table.maxn(res))
end

-- }}}

-- {{{ Validation and normalization

---@param path string
---@param fmt string
---@param ... any
---@return never
local function cfg_error(path, fmt, ...)
    error(path .. ': ' .. fmt:format(...), 0)
end

---@param value any
---@return boolean
local function is_array(value)
    if type(value) ~= 'table' then
        return false
    end
    local n = 0
    for k in pairs(value) do
        if type(k) ~= 'number' then
            return false
        end
        n = n + 1
    end
    return n == #value
end

---@param value any
---@param path string
---@param keys table<string, true>
local function check_map(value, path, keys)
    if type(value) ~= 'table' or (next(value) ~= nil and is_array(value)) then
        cfg_error(path == '' and 'the config' or path, 'expected a map, got %s',
            type(value))
    end
    for k in pairs(value) do
        if type(k) ~= 'string' then
            cfg_error(path == '' and 'the config' or path,
                'a key must be a string, got %s', type(k))
        end
        if keys ~= nil and not keys[k] then
            cfg_error(path == '' and k or path .. '.' .. k, 'unknown field')
        end
    end
end

---A string or an array of strings: the array, without duplicates.
---@param value any
---@param path string
---@return string[]
local function string_list(value, path)
    if type(value) == 'string' then
        return { value }
    end
    if not is_array(value) then
        cfg_error(path, 'expected a string or an array of strings, got %s',
            type(value))
    end
    local list, seen = {}, {}
    for i, v in ipairs(value) do
        if type(v) ~= 'string' then
            cfg_error(('%s[%d]'):format(path, i), 'expected a string, got %s', type(v))
        end
        if not seen[v] then
            seen[v] = true
            list[#list + 1] = v
        end
    end
    return list
end

---@param value any
---@param path string
---@return number
local function check_linger(value, path)
    if type(value) ~= 'number' or not (value >= 0 and value <= LINGER_MAX) then
        cfg_error(path, 'expected seconds, a number from 0 to %d', LINGER_MAX)
    end
    return value
end

---Check the value of an option of zmq.socket_options or zmq.context_options.
---@param def zmq.OptionDef
---@param value any
---@param path string
local function check_option_value(def, value, path)
    local t = def.type
    if t == 'bool' then
        if type(value) ~= 'boolean' then
            cfg_error(path, 'expected a boolean, got %s', type(value))
        end
    elseif t == 'ms' then
        if type(value) ~= 'number' or value ~= value or value == math.huge then
            cfg_error(path, 'expected seconds, got %s', tostring(value))
        end
    elseif t == 'int' or t == 'int64' or t == 'uint64' then
        if type(value) ~= 'number' or value ~= math.floor(value) or
                value == math.huge or value == -math.huge or
                (t == 'uint64' and value < 0) then
            cfg_error(path, 'expected an integer, got %s', tostring(value))
        end
    elseif type(value) ~= 'string' then
        cfg_error(path, 'expected a string, got %s', type(value))
    end
end

---A function named 'module.function', loaded.
---@param value any
---@param path string
---@return zmq.role.FuncRef
local function func_ref(value, path)
    if type(value) ~= 'string' then
        cfg_error(path, "expected 'module.function', got %s", type(value))
    end
    local mod, name = value:match('^(.+)%.([^.]+)$')
    if mod == nil then
        cfg_error(path, "expected 'module.function', got '%s'", value)
    end
    local ok, m = pcall(require, mod)
    if not ok then
        cfg_error(path, "cannot load module '%s': %s", mod, tostring(m))
    end
    local fn = type(m) == 'table' and m[name] or nil
    local mt = type(fn) == 'table' and getmetatable(fn) or nil
    if type(fn) ~= 'function' and not (type(mt) == 'table' and mt.__call ~= nil) then
        cfg_error(path, "module '%s' has no function '%s'", mod, name)
    end
    return { name = value, fn = fn }
end

---@param ep string
---@return string? transport
---@return string? address
local function split_endpoint(ep)
    return ep:match('^(%w+)://(.*)$')
end

---The host and the port of a tcp address.
---@param address string
---@return string? host
---@return string? port
local function split_host_port(address)
    return address:match('^(.*):([^:%]]+)$')
end

pcall(ffi.cdef, 'char *realpath(const char *path, char *resolved_path);')
pcall(ffi.cdef, 'void free(void *ptr);')
---@class zmq.role.Libc
---@field realpath fun(path: string, resolved: nil): any
---@field free fun(p: any)
local libc = (ffi --[[@as table]]).C --[[@as zmq.role.Libc]]

---The file of an ipc address, to compare: '@name' (abstract) as it is,
---a path as the real path of its directory and its name; nil for '*' (a
---new path each time). The directory is resolved as given (against the
---cwd, symlinks before '..', as the kernel does), not normalized first.
---@param address string
---@return string|false|nil key false when the directory cannot be resolved
---@return string? err
local function ipc_file(address)
    if address:sub(1, 1) == '*' then
        return nil
    end
    if address:sub(1, 1) == '@' then
        return address
    end
    local dir, base = fio.dirname(address), fio.basename(address)
    local real = libc.realpath(dir, nil)
    if real == nil then
        return false, errno.strerror(ffi.errno())
    end
    local res = ffi.string(real)
    libc.free(real)
    return fio.pathjoin(res, base)
end

---Whether binding `a` fails while `b` is bound, or takes what `b` has: the
---same tcp port, inproc name (EADDRINUSE) or ipc file (libzmq binds it
---again: test/role_test.lua, group role_ipc; a file that cannot be found
---counts as the same). Other transports: the same endpoint.
---@param a string
---@param b string
---@return boolean
local function overlaps(a, b)
    local ta, aa = split_endpoint(a)
    local tb, ab = split_endpoint(b)
    if ta == nil or tb == nil or ta ~= tb then
        return a == b
    end
    if ta == 'tcp' then
        local _, pa = split_host_port(aa --[[@as string]])
        local _, pb = split_host_port(ab --[[@as string]])
        return pa ~= nil and pa ~= '*' and pa == pb
    end
    if ta == 'ipc' then
        local fa = ipc_file(aa --[[@as string]])
        local fb = ipc_file(ab --[[@as string]])
        if fa == nil or fb == nil then
            return false
        end
        return fa == false or fb == false or fa == fb
    end
    return aa == ab
end

---The config module, loaded lazily: zmq.role runs where it is.
---@return table
local function config()
    return require('config')
end

---The name of this instance.
---@return string?
local function self_name()
    return box.info.name
end

---The host to connect to instance `name`: the host of its iproto peer URI.
---@param name string
---@param path string
---@return string
local function peer_host(name, path)
    local ok, u = pcall(config().instance_uri, config(), 'peer', { instance = name })
    if not ok or type(u) ~= 'table' or type(u.uri) ~= 'string' then
        cfg_error(path, "instance '%s' has no iproto peer URI to take a host from",
            name)
    end
    local parsed = uri.parse(u.uri)
    local host = parsed and parsed.host --[[@as string?]]
    if host == nil or parsed.unix ~= nil then
        cfg_error(path, "the iproto peer URI of instance '%s' has no host: " ..
            'bind to an explicit host', name)
    end
    if WILDCARD_HOSTS[host] then
        cfg_error(path, "the iproto peer URI of instance '%s' has a wildcard " ..
            'host: set iproto.advertise.peer or bind to an explicit host', name)
    end
    if host:find(':', 1, true) then
        host = '[' .. host .. ']'
    end
    return host
end

---The endpoint to connect to socket `socket` of instance `name`.
---@param name string
---@param socket string
---@param index? integer
---@param path string
---@return string
local function target_endpoint(name, socket, index, path)
    local cfg = config()
    if cfg:instances()[name] == nil then
        cfg_error(path, "no instance '%s' in the config", name)
    end
    local has_role = false
    for _, role in ipairs(cfg:get('roles', { instance = name }) or {}) do
        if role == 'zmq.role' then
            has_role = true
        end
    end
    if not has_role then
        cfg_error(path, "instance '%s' does not run zmq.role", name)
    end
    local rc = cfg:get('roles_cfg', { instance = name })
    rc = type(rc) == 'table' and rc['zmq.role'] or nil
    local sockets = type(rc) == 'table' and rc.sockets or nil
    local s = type(sockets) == 'table' and sockets[socket] or nil
    if type(s) ~= 'table' then
        cfg_error(path, "instance '%s' has no zmq.role socket '%s'", name, socket)
    end
    local ok, binds = pcall(string_list, s.bind or {}, 'bind')
    if not ok or #binds == 0 then
        cfg_error(path, "socket '%s' of instance '%s' has no bind", socket, name)
    end
    local is_self = name == self_name()
    local ep ---@type string
    if index ~= nil then
        local picked = binds[index]
        if picked == nil then
            cfg_error(path, "socket '%s' of instance '%s' has no bind #%d",
                socket, name, index)
        end
        ep = picked
        if not is_self and split_endpoint(ep) ~= 'tcp' then
            cfg_error(path, "bind #%d of socket '%s' of instance '%s' is not tcp",
                index, socket, name)
        end
    else
        local candidates = {}
        for _, b in ipairs(binds) do
            if is_self or split_endpoint(b) == 'tcp' then
                candidates[#candidates + 1] = b
            end
        end
        if #candidates == 0 then
            cfg_error(path, "socket '%s' of instance '%s' has no tcp bind",
                socket, name)
        end
        if #candidates > 1 then
            cfg_error(path, "socket '%s' of instance '%s' has %d binds: pick " ..
                'one with index', socket, name, #candidates)
        end
        ep = candidates[1]
    end
    local transport, address = split_endpoint(ep)
    if transport == 'tcp' then
        local host, port = split_host_port(address --[[@as string]])
        if host == nil or port == '*' or port == '0' then
            cfg_error(path, "socket '%s' of instance '%s' binds no fixed port: %s",
                socket, name, ep)
        end
        if WILDCARD_HOSTS[host] then
            ep = ('tcp://%s:%s'):format(peer_host(name, path), port)
        end
    end
    return ep
end

---The endpoints of a target of `connect`: {instance = , socket = [, index = ]}
---or {replicaset = , socket = [, index = ]} (every instance of it but this
---one).
---@param t table
---@param path string
---@return string[]
local function resolve_target(t, path)
    check_map(t, path, TARGET_KEYS)
    if (t.instance == nil) == (t.replicaset == nil) then
        cfg_error(path, 'expected one of instance and replicaset')
    end
    if type(t.socket) ~= 'string' or t.socket == '' then
        cfg_error(path .. '.socket', 'expected a socket name')
    end
    if t.index ~= nil and not serve.is_integer(t.index, 1) then
        cfg_error(path .. '.index', 'expected an integer >= 1')
    end
    if t.instance ~= nil then
        if type(t.instance) ~= 'string' then
            cfg_error(path .. '.instance', 'expected a string, got %s', type(t.instance))
        end
        return { target_endpoint(t.instance, t.socket, t.index, path) }
    end
    if type(t.replicaset) ~= 'string' then
        cfg_error(path .. '.replicaset', 'expected a string, got %s', type(t.replicaset))
    end
    local names, known = {}, false
    local me = self_name()
    for name, info in pairs(config():instances()) do
        if info.replicaset_name == t.replicaset then
            known = true
            if name ~= me then
                names[#names + 1] = name
            end
        end
    end
    if not known then
        cfg_error(path, "no replicaset '%s' in the config", t.replicaset)
    end
    if #names == 0 then
        cfg_error(path, "replicaset '%s' has no instance but this one", t.replicaset)
    end
    table.sort(names)
    local eps = {}
    for i, name in ipairs(names) do
        eps[i] = target_endpoint(name, t.socket, t.index, path)
    end
    return eps
end

---The endpoints of `connect`: strings and targets, or an array of them.
---@param value any
---@param path string
---@return string[]
local function connect_list(value, path)
    local items = value
    if type(value) ~= 'table' or not is_array(value) or next(value) == nil then
        items = { value }
    end
    local list, seen = {}, {}
    local function add(ep)
        if not seen[ep] then
            seen[ep] = true
            list[#list + 1] = ep
        end
    end
    for i, item in ipairs(items) do
        local p = items == value and ('%s[%d]'):format(path, i) or path
        if type(item) == 'string' then
            add(item)
        elseif type(item) == 'table' then
            for _, ep in ipairs(resolve_target(item, p)) do
                add(ep)
            end
        else
            cfg_error(p, 'expected an endpoint or {instance = , socket = }, got %s',
                type(item))
        end
    end
    return list
end

---The options of the ZAP handler: those of zmq.auth.zap() but context.
---@param value any
---@param path string
---@return {workers?: integer, timeout?: number, queue?: integer, domain?: string}
local function zap_options(value, path)
    check_map(value, path, ZAP_OPTION_KEYS)
    for _, key in ipairs({ 'workers', 'queue' }) do
        if value[key] ~= nil and not serve.is_integer(value[key], 1) then
            cfg_error(path .. '.' .. key, 'expected an integer >= 1')
        end
    end
    local timeout = value.timeout
    if timeout ~= nil and (type(timeout) ~= 'number' or not (timeout > 0) or
            timeout == math.huge) then
        cfg_error(path .. '.timeout', 'expected seconds, a finite number > 0')
    end
    if value.domain ~= nil and type(value.domain) ~= 'string' then
        cfg_error(path .. '.domain', 'expected a string, got %s', type(value.domain))
    end
    return { workers = value.workers, timeout = timeout, queue = value.queue,
             domain = value.domain }
end

---@param value any
---@param path string
---@return zmq.role.ContextSpec
local function context_spec(value, path)
    ---@type zmq.role.ContextSpec
    local spec = { linger = DEFAULT_LINGER, options = {} }
    if value == nil then
        return spec
    end
    check_map(value, path)
    if value.zap_options ~= nil and value.zap == nil then
        cfg_error(path .. '.zap_options', 'only with zap')
    end
    for key, v in pairs(value) do
        local p = path .. '.' .. key
        if key == 'zap' then
            spec.zap = {
                handler = func_ref(v, p),
                -- The defaults when it is absent only: false is no map.
                options = zap_options(value.zap_options == nil and {} or value.zap_options,
                    path .. '.zap_options'),
            }
        elseif key == 'zap_options' then -- with zap
        elseif key == 'name' then
            if type(v) ~= 'string' or v == '' or v:find('\0', 1, true) then
                cfg_error(p, 'expected a non-empty string without NUL')
            end
            spec.name = v
        elseif key == 'linger' then
            spec.linger = check_linger(v, p)
        else
            local def = zmq.context_options[key:lower()]
            if def == nil or not def.writable then
                cfg_error(p, def == nil and 'unknown context option' or
                    'the context option is read-only')
            end
            check_option_value(def, v, p)
            spec.options[key:lower()] = v
        end
    end
    return spec
end

---@param name string
---@param value any
---@param context zmq.role.ContextSpec
---@return zmq.role.SocketSpec
local function socket_spec(name, value, context)
    local path = 'sockets.' .. name
    check_map(value, path, SOCKET_KEYS)
    local stype = value.type
    if type(stype) ~= 'string' or zmq.socket_types[stype:lower()] == nil then
        cfg_error(path .. '.type', 'expected a socket type, got %s', tostring(stype))
    end
    stype = stype:lower()
    ---@type zmq.role.SocketSpec
    local spec = {
        type = stype,
        bind = value.bind ~= nil and string_list(value.bind, path .. '.bind') or {},
        connect = value.connect ~= nil and connect_list(value.connect, path .. '.connect')
            or {},
        subscribe = {},
        options = {},
        linger = context.linger,
        when = 'any',
    }
    if #spec.bind == 0 and #spec.connect == 0 then
        cfg_error(path, 'expected bind or connect')
    end
    for _, ep in ipairs(spec.bind) do
        local t, address = split_endpoint(ep)
        if t == 'ipc' then
            local file, err = ipc_file(address --[[@as string]])
            if file == false then
                cfg_error(path .. '.bind', '%s: its directory: %s', ep, err)
            end
        end
    end
    if value.subscribe ~= nil then
        if stype ~= 'sub' then
            cfg_error(path .. '.subscribe', 'only a sub socket subscribes')
        end
        spec.subscribe = string_list(value.subscribe, path .. '.subscribe')
    end
    if value.options ~= nil then
        check_map(value.options, path .. '.options')
        for key, v in pairs(value.options) do
            local p = path .. '.options.' .. key
            local k = key:lower()
            local def = zmq.socket_options[k]
            if def == nil then
                cfg_error(p, 'unknown socket option')
            end
            if not def.writable then
                cfg_error(p, 'the socket option is read-only')
            end
            if OPTION_FIELDS[k] then
                cfg_error(p, 'set it with the field %s of the socket', OPTION_FIELDS[k])
            end
            if k == 'linger' then
                spec.linger = check_linger(v, p)
            else
                check_option_value(def, v, p)
                spec.options[k] = v
            end
        end
    end
    if value.codec ~= nil then
        if not CODECS[value.codec] then
            cfg_error(path .. '.codec', "expected 'msgpack' or 'json'")
        end
        spec.codec = value.codec
    end
    if value.when ~= nil then
        if not WHEN[value.when] then
            cfg_error(path .. '.when', "expected 'any', 'rw' or 'ro'")
        end
        spec.when = value.when
    end
    local serving = { 'workers', 'decode', 'multipart', 'on_error' }
    if value.handler == nil then
        for _, key in ipairs(serving) do
            if value[key] ~= nil then
                cfg_error(path .. '.' .. key, 'only with a handler')
            end
        end
        return spec
    end
    if not SERVABLE[stype] then
        cfg_error(path .. '.handler', 'a handler serves a rep, router, pull, sub ' ..
            'or dealer socket, not %s', stype)
    end
    spec.handler = func_ref(value.handler, path .. '.handler')
    if value.workers ~= nil then
        if not serve.is_integer(value.workers, 1) then
            cfg_error(path .. '.workers', 'expected an integer >= 1')
        end
        if stype == 'rep' and value.workers ~= 1 then
            cfg_error(path .. '.workers', 'must be 1 for a rep socket')
        end
        spec.workers = value.workers
    end
    for _, key in ipairs({ 'decode', 'multipart' }) do
        if value[key] ~= nil and type(value[key]) ~= 'boolean' then
            cfg_error(path .. '.' .. key, 'expected a boolean, got %s', type(value[key]))
        end
        spec[key] = value[key]
    end
    if value.on_error ~= nil then
        spec.on_error = func_ref(value.on_error, path .. '.on_error')
    end
    return spec
end

---The config, checked and normalized; raises on an error, naming its path.
---@param given any
---@return zmq.role.Desired
local function desired_of(given)
    if given == nil then
        given = {}
    end
    check_map(given, '', TOP_KEYS)
    local cfg = given --[[@as table]]
    ---@type zmq.role.Desired
    local d = {
        context = context_spec(cfg.context, 'context'),
        metrics = true,
        stop_timeout = DEFAULT_STOP_TIMEOUT,
        sockets = {},
    }
    if cfg.metrics ~= nil then
        if type(cfg.metrics) ~= 'boolean' then
            cfg_error('metrics', 'expected a boolean, got %s', type(cfg.metrics))
        end
        d.metrics = cfg.metrics
    end
    if cfg.stop_timeout ~= nil then
        local v = cfg.stop_timeout
        if type(v) ~= 'number' or not (v >= 0 and v < math.huge) then
            cfg_error('stop_timeout', 'expected seconds, a finite number >= 0')
        end
        d.stop_timeout = v
    end
    if cfg.on_change ~= nil then
        d.on_change = func_ref(cfg.on_change, 'on_change')
    end
    if cfg.sockets ~= nil then
        check_map(cfg.sockets, 'sockets')
        for name, value in pairs(cfg.sockets) do
            if name == '' then
                cfg_error('sockets', 'a socket name must not be empty')
            end
            d.sockets[name] = socket_spec(name, value, d.context)
        end
    end
    return d
end

---The options of context:socket() for a spec, without bind and connect.
---@param spec zmq.role.SocketSpec
---@return table
local function socket_opts(spec)
    local opts = { linger = spec.linger, codec = spec.codec }
    for k, v in pairs(spec.options) do
        opts[k] = v
    end
    if #spec.subscribe > 0 then
        opts.subscribe = spec.subscribe
    end
    return opts
end

---An error message without the position Lua adds to it.
---@param err any
---@return string
local function message_of(err)
    if type(err) == 'cdata' or type(err) == 'table' then
        return tostring(err.message or err)
    end
    return (tostring(err):gsub('^[^:]+:%d+: ', ''))
end

---Make a scratch context with the options of `d` (anonymous: the context
---of the role is not touched), then the socket of its ZAP handler, if it
---has one, and the sockets of `d` that are open in `mode` (`when` any or
---that mode) with their options in it, all open at once, to find what
---only libzmq refuses (a context option out of range, too many sockets, an
---option the type does not take).
---@param d zmq.role.Desired
---@param mode 'rw'|'ro'
local function dry_run_mode(d, mode)
    local opts = { linger = d.context.linger }
    for k, v in pairs(d.context.options) do
        opts[k] = v
    end
    local cok, ctx = pcall(zmq.context, opts)
    if not cok then
        cfg_error('context', '%s', message_of(ctx))
    end
    local socks = {}
    local ok, err = pcall(function()
        if d.context.zap ~= nil then
            -- The ROUTER that zmq.auth.zap() makes: max_sockets counts it.
            local s, serr = ctx:socket('router', { linger = 0 })
            if s == nil then
                cfg_error('context.zap', '%s', message_of(serr))
            end
            socks[#socks + 1] = s
        end
        local names = {}
        for name in pairs(d.sockets) do
            names[#names + 1] = name
        end
        table.sort(names)
        for _, name in ipairs(names) do
            local spec = d.sockets[name]
            if spec.when == 'any' or spec.when == mode then
                local sok, s, serr = pcall(ctx.socket, ctx, spec.type, socket_opts(spec))
                if not sok then
                    cfg_error('sockets.' .. name, '%s', message_of(s))
                end
                if s == nil then
                    cfg_error('sockets.' .. name, '%s', message_of(serr))
                end
                socks[#socks + 1] = s
            end
        end
    end)
    for _, s in ipairs(socks) do
        s:close(0)
    end
    ctx:term(0)
    if not ok then
        error(err, 0)
    end
end

---The dry run of `d`: for each mode on a context of its own, since the
---sockets of `when: rw` and of `when: ro` are never open at once.
---@param d zmq.role.Desired
local function dry_run(d)
    dry_run_mode(d, 'rw')
    dry_run_mode(d, 'ro')
end

-- }}}

-- {{{ Metrics

local metrics_mod ---@type table?
local collectors ---@type {messages: table, errors: table, peers: table}?

---@return {messages: table, errors: table, peers: table}?
local function get_collectors()
    if collectors == nil then
        local ok, m = pcall(require, 'metrics')
        if not ok then
            return nil
        end
        metrics_mod = m
        collectors = {
            messages = m.counter('tnt_zmq_messages_total',
                'Messages received and replies sent by the servers of zmq.role'),
            errors = m.counter('tnt_zmq_errors_total',
                'Failures of the servers of zmq.role'),
            peers = m.gauge('tnt_zmq_peers',
                'Connections of the tcp and ipc endpoints of zmq.role sockets'),
        }
    end
    return collectors
end

---@param e zmq.role.Entry
---@return integer
local function peer_count(e)
    local n = 0
    for _, fds in pairs(e.peers) do
        for _ in pairs(fds) do
            n = n + 1
        end
    end
    return n
end

---The metrics callback: what the counters gained since the last call.
local function collect()
    local c = collectors
    if c == nil then
        return
    end
    for name, e in pairs(state.sockets) do
        local now, was = e.counters, e.reported
        if now.received > was.received then
            c.messages:inc(now.received - was.received, { socket = name, direction = 'in' })
            was.received = now.received
        end
        if now.sent > was.sent then
            c.messages:inc(now.sent - was.sent, { socket = name, direction = 'out' })
            was.sent = now.sent
        end
        if now.errors > was.errors then
            c.errors:inc(now.errors - was.errors, { socket = name })
            was.errors = now.errors
        end
        c.peers:set(peer_count(e), { socket = name })
    end
end

---Show the metrics of a socket, at 0 for a new one.
---@param name string
local function metrics_add(name)
    local c = get_collectors()
    if c == nil then
        return
    end
    c.messages:inc(0, { socket = name, direction = 'in' })
    c.messages:inc(0, { socket = name, direction = 'out' })
    c.errors:inc(0, { socket = name })
    c.peers:set(0, { socket = name })
end

---@param name string
local function metrics_remove(name)
    local c = collectors
    if c == nil then
        return
    end
    c.messages:remove({ socket = name, direction = 'in' })
    c.messages:remove({ socket = name, direction = 'out' })
    c.errors:remove({ socket = name })
    c.peers:remove({ socket = name })
end

---Turn the metrics on or off.
---@param on boolean
local function metrics_enable(on)
    if on == state.metrics then
        return
    end
    if on and get_collectors() == nil then
        return
    end
    state.metrics = on
    local m = metrics_mod --[[@as table]]
    if on then
        m.register_callback(collect)
        for name in pairs(state.sockets) do
            metrics_add(name)
        end
    else
        m.unregister_callback(collect)

        for name in pairs(state.sockets) do
            metrics_remove(name)
        end
    end
end

-- }}}

-- {{{ Alerts

---The alert key of a socket. A key cannot have a colon (Tarantool asserts
---it): '%' and ':' of the name are written as %25 and %3A, so that each
---name has a key of its own.
---@param e zmq.role.Entry
---@return string
local function alert_key(e)
    local name = e.name:gsub('[%%:]', function(c)
        return ('%%%02X'):format(c:byte())
    end)
    return 'socket.' .. name
end

---The alerts namespace of the config: nil where there is none.
---@return any
local function alerts()
    if state.alerts == nil then
        local cfg = package.loaded.config
        if type(cfg) == 'table' and type(cfg.new_alerts_namespace) == 'function' then
            state.alerts = cfg:new_alerts_namespace('zmq.role')
        end
    end
    return state.alerts
end

---@param e zmq.role.Entry
---@param message? string the alert, nil to drop it
local function set_alert(e, message)
    local ns = alerts()
    if ns == nil then
        return
    end
    if message == nil then
        ns:unset(alert_key(e))
    else
        ns:set(alert_key(e), { message = message })
    end
end

---@param message? string the alert of the ZAP handler, nil to drop it
local function set_zap_alert(message)
    local ns = alerts()
    if ns == nil then
        return
    end
    if message == nil then
        ns:unset('zap')
    else
        ns:set('zap', { message = message })
    end
end

-- }}}

-- {{{ Sockets

---@return 'rw'|'ro'
local function current_mode()
    return box.info.ro and 'ro' or 'rw'
end

---Whether the socket of `spec` is to be open in the current mode.
---@param spec zmq.role.SocketSpec
---@return boolean
local function wanted(spec)
    return spec.when == 'any' or spec.when == state.mode
end

---@param spec zmq.role.SocketSpec
---@return boolean
local function has_transport(spec)
    for _, list in ipairs({ spec.bind, spec.connect }) do
        for _, ep in ipairs(list) do
            local t = split_endpoint(ep)
            if t ~= 'inproc' then
                return true
            end
        end
    end
    return false
end

---Whether libzmq asks the ZAP handler of the context about the handshakes
---of a socket of `spec`: a PLAIN or CURVE server, or a zap_domain.
---@param spec zmq.role.SocketSpec
---@return boolean
local function protected(spec)
    local o = spec.options
    return o.curve_server == true or o.plain_server == true or
        (type(o.zap_domain) == 'string' and o.zap_domain ~= '')
end

---Whether the ZAP handler of the role runs.
---@return boolean
local function zap_running()
    local z = state.zap
    return z ~= nil and z:is_running()
end

---Why a socket of `spec` cannot open: it is protected, and the ZAP handler
---of the config does not run. nil when it can.
---@param spec zmq.role.SocketSpec
---@return string?
local function zap_gate(spec)
    if state.zap_spec == nil or not protected(spec) or zap_running() then
        return nil
    end
    return 'the ZAP handler is not running' ..
        (state.zap_error ~= nil and ': ' .. state.zap_error or '')
end

---Count the connections of a socket from the events of its monitor.
---@param mon zmq.Monitor
---@param peers table<string, table<integer, true>>
local function watch_peers(mon, peers)
    while true do
        -- Raises once the monitor is closed.
        local ok, ev, err = pcall(mon.recv, mon)
        if not ok then
            break
        end
        if ev == nil then
            ---@cast err zmq.Error
            if err.code ~= errno.EINVAL then
                break -- the monitor is closed, or its context
            end
        else
            local ep = ev.endpoint or ''
            if ev.event == 'accepted' or ev.event == 'connected' then
                peers[ep] = peers[ep] or {}
                peers[ep][ev.value] = true
            elseif ev.event == 'disconnected' then
                if peers[ep] ~= nil then
                    peers[ep][ev.value] = nil
                end
            elseif ev.event == 'closed' then
                -- The listener is gone, and with it its connections
                -- (no disconnected event comes for them).
                peers[ep] = nil
            end
        end
    end
end

---Start the monitor of the peers of a socket: nil if libzmq refuses it.
---@param name string
---@param sock zmq.Socket
---@param peers table<string, table<integer, true>>
---@return zmq.Monitor?
local function start_monitor(name, sock, peers)
    local mon, merr = sock:monitor({ 'accepted', 'connected', 'disconnected', 'closed' })
    if mon == nil then
        log.warn('zmq.role: sockets.%s: no monitor, no peers metric: %s', name,
            message_of(merr))
        return nil
    end
    local f = fiber.new(watch_peers, mon, peers)
    f:name('zmq.role.peers', { truncate = true })
    return mon
end

---The handler of a socket and its options, from the config or from app
---code; nil when there is none.
---@param e zmq.role.Entry
---@return zmq.role.ServerOf?
local function server_of(e)
    local spec = e.spec
    local fn, opts ---@type function, zmq.ServeOpts
    if spec.handler ~= nil then
        fn = spec.handler.fn
        local on_error = spec.on_error and spec.on_error.fn or nil
        opts = {
            workers = spec.workers,
            decode = spec.decode,
            multipart = spec.multipart,
            on_error = on_error --[[@as fun(err: any, msg: any, envelope?: string[]): any]],
        }
    else
        local h = state.app_handlers[e.name]
        if h == nil or not SERVABLE[spec.type] then
            return nil
        end
        fn, opts = h.fn, h.opts
    end
    return {
        fn = fn,
        opts = opts,
        key = { fn, opts.workers, opts.decode, opts.multipart, opts.on_error },
    }
end

---What the server of the socket is to run; nil for none.
---@param e zmq.role.Entry
---@return table?
local function server_key(e)
    local s = server_of(e)
    return s and s.key
end

---@param a table?
---@param b table?
---@return boolean
local function same_key(a, b)
    if a == nil or b == nil then
        return a == b
    end
    for i = 1, 5 do
        if a[i] ~= b[i] then
            return false
        end
    end
    return true
end

---Why the handler that app code gave to serve() cannot serve a socket of
---`spec`; nil when it can, or when there is none.
---@param name string
---@param spec zmq.role.SocketSpec
---@return string?
local function app_handler_error(name, spec)
    local h = state.app_handlers[name]
    if h == nil or spec.handler ~= nil then
        return nil
    end
    if not SERVABLE[spec.type] then
        return 'the handler of zmq.role.serve() cannot serve it: ' ..
            'a rep, router, pull, sub or dealer socket, not ' .. spec.type
    end
    if spec.type == 'rep' and (h.opts.workers or 1) ~= 1 then
        return 'the handler of zmq.role.serve() cannot serve it: ' ..
            'workers must be 1 for a rep socket'
    end
    return nil
end

---Start the server of the open socket, if it is to have one.
---@param e zmq.role.Entry
---@return boolean|nil ok
---@return string? err
local function start_server(e)
    if e.sock == nil or e.server ~= nil then
        return true
    end
    local s = server_of(e)
    if s == nil then
        return true
    end
    local done = { done = false, cond = serve.cond() }
    local ok, server = pcall(serve.serve, e.sock, s.fn, s.opts, 'zmq.role: serve',
        function()
            done.done = true
            done.cond:broadcast()
        end, e.counters)
    if not ok then
        return nil, 'serve: ' .. message_of(server)
    end
    e.server = server
    e.server_done = done
    e.server_key = s.key
    return true
end

---Stop the server of the socket and wait, up to stop_timeout, for its busy
---handlers: whether it is idle.
---@param e zmq.role.Entry
---@return boolean
local function stop_server(e)
    local server, done = e.server, e.server_done
    if server == nil or done == nil then
        return true
    end
    e.server, e.server_done, e.server_key = nil, nil, nil
    server:stop()
    local deadline = clock.monotonic() + state.stop_timeout
    while not done.done do
        local left = deadline - clock.monotonic()
        if left <= 0 then
            log.warn("zmq.role: sockets.%s: a handler is still busy after %s s",
                e.name, state.stop_timeout)
            break
        end
        done.cond:wait(left)
    end
    return done.done
end

---Bind the endpoint; with `rebind`, wait up to REBIND_TIMEOUT for an
---address in use, which a listener closed just before may still hold.
---@param sock zmq.Socket
---@param ep string
---@param rebind? boolean
---@return true|nil ok
---@return zmq.Error? err
local function bind_endpoint(sock, ep, rebind)
    local ok, err = sock:bind(ep)
    if ok or not rebind then
        return ok, err
    end
    local deadline = clock.monotonic() + REBIND_TIMEOUT
    while not ok and err ~= nil and err.code == errno.EADDRINUSE and
            clock.monotonic() < deadline do
        fiber.sleep(0.005)
        ok, err = sock:bind(ep)
    end
    return ok, err
end

---Open a socket of `spec`: bound, connected, watched; no server yet. A
---bind that `pin` has is bound to the address it gives (the one it had:
---`tcp://host:*` keeps its port), recorded under the bind of the config.
---@param name string
---@param spec zmq.role.SocketSpec
---@param rebind? boolean its binds may have been closed just before
---@param pin? table<string, string>
---@return zmq.role.Opened|nil
---@return string? err
local function open_socket(name, spec, rebind, pin)
    local zerr = zap_gate(spec)
    if zerr ~= nil then
        return nil, zerr
    end
    if #spec.bind == 0 and #spec.connect == 0 then
        return nil, 'no endpoint to bind or connect'
    end
    local ctx = state.ctx --[[@as zmq.Context]]
    local ok, sock, err = pcall(ctx.socket, ctx, spec.type, socket_opts(spec))
    if not ok then
        return nil, message_of(sock)
    end
    if sock == nil then
        return nil, message_of(err)
    end
    ---@cast sock zmq.Socket
    local res = { sock = sock, bound = {}, peers = {} }
    if state.metrics and has_transport(spec) then
        res.monitor = start_monitor(name, sock, res.peers)
    end
    local function fail(what, ep, e)
        if res.monitor ~= nil then
            res.monitor:close()
        end
        sock:close(0)
        return nil, ('%s %s: %s'):format(what, ep, message_of(e))
    end
    for _, ep in ipairs(spec.bind) do
        local addr = ep
        if pin ~= nil and pin[ep] ~= nil then
            addr = pin[ep]
        end
        local bound, berr = bind_endpoint(sock, addr, rebind)
        if not bound then
            local what = ep ---@type string
            if addr ~= ep then
                what = ep .. ' (as ' .. addr .. ')'
            end
            return fail('bind', what, berr)
        end
        res.bound[ep] = sock.opts.last_endpoint
    end
    for _, ep in ipairs(spec.connect) do
        local connected, cerr = sock:connect(ep)
        if not connected then
            return fail('connect', ep, cerr)
        end
    end
    return res
end

---Take what open_socket() made.
---@param e zmq.role.Entry
---@param opened zmq.role.Opened
local function adopt(e, opened)
    e.sock, e.bound, e.monitor, e.peers = opened.sock, opened.bound,
        opened.monitor, opened.peers
    e.status, e.error, e.failed_apply = 'open', nil, nil
end

---Close the socket: its server first (waiting for busy handlers), then the
---monitor, then the socket with its linger.
---@param e zmq.role.Entry
local function close_socket(e)
    stop_server(e)
    if e.monitor ~= nil then
        e.monitor:close()
        e.monitor = nil
    end
    if e.sock ~= nil then
        e.sock:close()
        e.sock = nil
    end
    e.bound, e.peers = {}, {}
end

---The server of the socket failed to start: close the socket.
---@param e zmq.role.Entry
---@param err string
local function server_failed(e, err)
    close_socket(e)
    e.status, e.error = 'failed', err
end

---Start or stop the monitor of an open socket as the metrics and its
---endpoints now say: a socket that stays open across a change of either.
---@param e zmq.role.Entry
local function sync_monitor(e)
    local want = e.sock ~= nil and state.metrics and has_transport(e.spec)
    local mon = e.monitor
    if want and mon == nil then
        e.peers = {}
        e.monitor = start_monitor(e.name, e.sock --[[@as zmq.Socket]], e.peers)
    elseif not want and mon ~= nil then
        mon:close()
        e.monitor, e.peers = nil, {}
    end
end

---What the socket has bound, to bind again: a bind of the config -> its
---address. Not an ipc://* bind: libzmq makes a directory of its own for
---its path and removes it on close, so it is bound anew (a new path).
---@param e zmq.role.Entry
---@return table<string, string>
local function copy_bound(e)
    local had = {}
    for ep, addr in pairs(e.bound) do
        local t, address = split_endpoint(ep)
        if not (t == 'ipc' and address ~= nil and address:sub(1, 1) == '*') then
            had[ep] = addr
        end
    end
    return had
end

---Open the socket of the entry and start its server: open only once the
---server runs. Its binds go to the addresses of `pin`, else of `e.pin`.
---`e.pin` (and `e.rebind`) is dropped once the socket is open, and kept
---while it fails to open: a bind error does not lose a saved port.
---@param e zmq.role.Entry
---@param rebind? boolean its binds may have been closed just before
---@param pin? table<string, string>
---@return boolean|nil ok
---@return string? err
local function open_entry(e, rebind, pin)
    local zerr = zap_gate(e.spec)
    if zerr ~= nil then
        return nil, zerr
    end
    -- A backstop: a socket that the handler of app code cannot serve does
    -- not open (apply refuses such a change before).
    local herr = app_handler_error(e.name, e.spec)
    if herr ~= nil then
        return nil, herr
    end
    pin = pin or e.pin
    rebind = rebind or e.rebind
    local opened, err = open_socket(e.name, e.spec, rebind, pin)
    if opened == nil then
        return nil, err
    end
    adopt(e, opened)
    e.pin, e.rebind = nil, nil
    local ok, serr = start_server(e)
    if not ok then
        -- Its addresses stay for the next open.
        local had = copy_bound(e)
        server_failed(e, serr --[[@as string]])
        e.pin, e.rebind = had, true
        return nil, serr
    end
    return true
end

local schedule_retry, ensure_zap, retire_zap

---Record that the socket failed to open. Outside apply (`runtime`), also
---raise an alert and retry it later.
---@param e zmq.role.Entry
---@param err string
---@param runtime boolean
local function set_failed(e, err, runtime)
    e.status, e.error = 'failed', err
    if runtime then
        e.failed_apply = nil
    end
    log.error('zmq.role: sockets.%s: %s', e.name, err)
    if runtime then
        set_alert(e, ('zmq.role: sockets.%s: %s; retrying'):format(e.name, err))
        schedule_retry()
    end
end

---A copy of `spec` to take as what is in effect: its lists of its own (a
---change in place edits them).
---@param spec zmq.role.SocketSpec
---@return zmq.role.SocketSpec
local function copy_spec(spec)
    local c = {}
    for k, v in pairs(spec) do
        c[k] = v
    end
    c.bind, c.connect, c.subscribe = { unpack(spec.bind) }, { unpack(spec.connect) },
        { unpack(spec.subscribe) }
    return c --[[@as zmq.role.SocketSpec]]
end

---Open or close the socket as its `when` says. A socket that opens opens
---as the config wants it, not as a change that failed left it.
---@param e zmq.role.Entry
---@param runtime boolean outside apply
---@return boolean|nil ok
---@return string? err
local function ensure(e, runtime)
    if wanted(e.spec) then
        if e.sock ~= nil then
            return true
        end
        if e.want ~= nil then
            e.spec = copy_spec(e.want)
        end
        local ok, err = open_entry(e)
        if not ok then
            local msg = (err or 'failed') --[[@as string]]
            set_failed(e, msg, runtime)
            return nil, msg
        end
        set_alert(e, nil)
        return true
    end
    if e.sock ~= nil then
        close_socket(e)
    end
    e.status, e.error = 'closed', nil
    set_alert(e, nil)
    return true
end

---The entries in the order they open: binders first, then by name.
---@param names table<string, any>
---@return string[]
local function open_order(names, specs)
    local list = {}
    for name in pairs(names) do
        list[#list + 1] = name
    end
    table.sort(list, function(a, b)
        local ba, bb = #specs[a].bind > 0, #specs[b].bind > 0
        if ba ~= bb then
            return ba
        end
        return a < b
    end)
    return list
end

---Retry the sockets that are to be open and are not: whether any still
---fails.
---@return boolean
local function retry_failed()
    if state.ctx == nil then
        return false
    end
    local failing = false
    if state.zap_spec ~= nil and not zap_running() then
        failing = not ensure_zap(true)
    end
    local specs = {}
    for name, e in pairs(state.sockets) do
        specs[name] = e.spec
    end
    for _, name in ipairs(open_order(state.sockets, specs)) do
        local e = state.sockets[name]
        -- Failed, or closed for a ZAP handler that started meanwhile.
        if e.sock == nil and wanted(e.spec) then
            if e.want ~= nil then
                e.spec = copy_spec(e.want)
            end
            local ok, err = open_entry(e)
            if ok then
                log.info('zmq.role: sockets.%s: open', name)
                set_alert(e, nil)
            else
                e.status, e.error = 'failed', err
                set_alert(e, ('zmq.role: sockets.%s: %s; retrying'):format(name, err))
                failing = true
            end
        end
    end
    -- A handler that a reload removed, kept for a protected socket that
    -- was not as the config wants it.
    retire_zap(false)
    return failing
end

schedule_retry = function()
    if state.retry_fiber ~= nil then
        return
    end
    local f = fiber.new(function()
        local delay = RETRY_MIN
        while true do
            local ok, failing = pcall(function()
                fiber.sleep(delay)
                return locked(retry_failed)
            end)
            if not ok then
                log.error('zmq.role: retry: %s', tostring(failing))
            end
            if not ok or not failing then
                break
            end
            delay = math.min(delay * 2, RETRY_MAX)
        end
        state.retry_fiber = nil
    end)
    f:name('zmq.role.retry', { truncate = true })
    state.retry_fiber = f
end

---@param a any
---@param b any
---@return boolean
local function same(a, b)
    if type(a) ~= 'table' or type(b) ~= 'table' then
        return a == b
    end
    for k, v in pairs(a) do
        if not same(v, b[k]) then
            return false
        end
    end
    for k in pairs(b) do
        if a[k] == nil then
            return false
        end
    end
    return true
end

---What is in `new` and not in `old`, and what is in `old` and not in `new`.
---@param old string[]
---@param new string[]
---@return string[] added
---@return string[] removed
local function list_diff(old, new)
    local in_old, in_new = {}, {}
    for _, v in ipairs(old) do in_old[v] = true end
    for _, v in ipairs(new) do in_new[v] = true end
    local added, removed = {}, {}
    for _, v in ipairs(new) do
        if not in_old[v] then added[#added + 1] = v end
    end
    for _, v in ipairs(old) do
        if not in_new[v] then removed[#removed + 1] = v end
    end
    return added, removed
end

-- The fields of a socket spec that are sets: libzmq has no order of the
-- endpoints nor of the subscriptions, and a change in place compares them
-- as sets (list_diff()).
local SET_FIELDS = { 'bind', 'connect', 'subscribe' }
local IS_SET_FIELD = { bind = true, connect = true, subscribe = true }

---Whether two socket specs are the same: the sets (SET_FIELDS) as sets, the
---rest exactly. Every comparison of what a socket has with what the config
---wants goes by it, so that they agree with the change in place.
---@param a zmq.role.SocketSpec
---@param b zmq.role.SocketSpec
---@return boolean
local function same_spec(a, b)
    for _, field in ipairs(SET_FIELDS) do
        local added, removed = list_diff(a[field], b[field])
        if #added > 0 or #removed > 0 then
            return false
        end
    end
    for k, v in pairs(a) do
        if not IS_SET_FIELD[k] and not same(v, b[k]) then
            return false
        end
    end
    for k in pairs(b) do
        if not IS_SET_FIELD[k] and a[k] == nil then
            return false
        end
    end
    return true
end

---Take the order of the config for the sets that what the socket has
---matches: status() lists them as the config does.
---@param e zmq.role.Entry
---@param spec zmq.role.SocketSpec
local function take_order(e, spec)
    for _, field in ipairs(SET_FIELDS) do
        local added, removed = list_diff(e.spec[field], spec[field])
        if #added == 0 and #removed == 0 then
            e.spec[field] = { unpack(spec[field]) }
        end
    end
end

---@param list string[]
---@param value string
local function list_remove(list, value)
    for i, v in ipairs(list) do
        if v == value then
            table.remove(list, i)
            return
        end
    end
end

---Unbind or disconnect `ep` of the open socket: nil once it is gone (also
---when libzmq has no such endpoint), else why it is not.
---@param e zmq.role.Entry
---@param what 'unbind'|'disconnect'
---@param ep string the endpoint of the config
---@param native string the endpoint as libzmq has it
---@return string? err
local function drop_endpoint(e, what, ep, native)
    local sock = e.sock --[[@as zmq.Socket]]
    local ok, err = sock[what](sock, native)
    if ok or (err ~= nil and err.code == errno.ENOENT) then
        return nil
    end
    return ('%s %s: %s'):format(what, ep, message_of(err))
end

---Bind the endpoints of `binds` that the open socket does not have. A new
---endpoint that is what an old one bound (a pinned `tcp://host:*`) takes
---its listener over; an old one that overlaps a new one (compared as
---bound) is unbound first, and bound again if the new one fails (if that
---fails too, it is lost, and the error says so). Stops at the first
---failure.
---@param e zmq.role.Entry
---@param binds string[]
---@return string? err
local function add_binds(e, binds)
    local sock = e.sock --[[@as zmq.Socket]]
    local cur = e.spec.bind
    local added, removed = list_diff(cur, binds)
    for _, ep in ipairs(added) do
        local same_as ---@type string?
        for _, old in ipairs(removed) do
            if e.bound[old] == ep then
                same_as = old
            end
        end
        if same_as ~= nil then
            e.bound[ep], e.bound[same_as] = e.bound[same_as], nil
            list_remove(cur, same_as)
            cur[#cur + 1] = ep
        else
            local freed = {} ---@type {[1]: string, [2]: string}[]
            local err ---@type string?
            for _, old in ipairs(removed) do
                local last = e.bound[old]
                if last ~= nil and overlaps(ep, last) then
                    err = drop_endpoint(e, 'unbind', old, last)
                    if err ~= nil then
                        break
                    end
                    e.bound[old] = nil
                    list_remove(cur, old)
                    freed[#freed + 1] = { old, last }
                end
            end
            if err == nil then
                local ok, berr = bind_endpoint(sock, ep, #freed > 0)
                if ok then
                    e.bound[ep] = sock.opts.last_endpoint
                    cur[#cur + 1] = ep
                else
                    err = ('bind %s: %s'):format(ep, message_of(berr))
                end
            end
            if err ~= nil then
                for _, f in ipairs(freed) do
                    local rok, rerr = bind_endpoint(sock, f[2], true)
                    if rok then
                        e.bound[f[1]] = sock.opts.last_endpoint
                        cur[#cur + 1] = f[1]
                    else
                        err = ('%s; the old bind %s failed to bind again: %s')
                            :format(err, f[1], message_of(rerr))
                    end
                end
                return err
            end
        end
    end
    return nil
end

---Unbind the endpoints of the open socket that `binds` does not have. An
---unbind that fails keeps the endpoint.
---@param e zmq.role.Entry
---@param binds string[]
---@return string? err the first failure
local function remove_binds(e, binds)
    local cur = e.spec.bind
    local _, removed = list_diff(cur, binds)
    local first_err ---@type string?
    for _, ep in ipairs(removed) do
        local err = drop_endpoint(e, 'unbind', ep, e.bound[ep] or ep)
        if err == nil then
            e.bound[ep] = nil
            list_remove(cur, ep)
        else
            first_err = first_err or err
        end
    end
    return first_err
end

---Connect the endpoints of `connects` that the open socket does not have.
---Stops at the first failure.
---@param e zmq.role.Entry
---@param connects string[]
---@return string? err
local function add_connects(e, connects)
    local sock = e.sock --[[@as zmq.Socket]]
    local cur = e.spec.connect
    local added = list_diff(cur, connects)
    for _, ep in ipairs(added) do
        local ok, err = sock:connect(ep)
        if not ok then
            return ('connect %s: %s'):format(ep, message_of(err))
        end
        cur[#cur + 1] = ep
    end
    return nil
end

---Disconnect the endpoints of the open socket that `connects` does not
---have. A disconnect that fails keeps the endpoint.
---@param e zmq.role.Entry
---@param connects string[]
---@return string? err the first failure
local function remove_connects(e, connects)
    local cur = e.spec.connect
    local _, removed = list_diff(cur, connects)
    local first_err ---@type string?
    for _, ep in ipairs(removed) do
        local err = drop_endpoint(e, 'disconnect', ep, ep)
        if err == nil then
            list_remove(cur, ep)
        else
            first_err = first_err or err
        end
    end
    return first_err
end

---How the endpoints and subscriptions in effect differ from `spec`: nil
---when they do not.
---@param e zmq.role.Entry
---@param spec zmq.role.SocketSpec
---@return string?
local function drift(e, spec)
    local parts = {}
    for _, field in ipairs(SET_FIELDS) do
        local missing, extra = list_diff(e.spec[field], spec[field])
        for _, v in ipairs(missing) do
            parts[#parts + 1] = ('%s %s is not in effect'):format(field, v)
        end
        for _, v in ipairs(extra) do
            parts[#parts + 1] = ('%s %s is still in effect'):format(field, v)
        end
    end
    if #parts == 0 then
        return nil
    end
    return table.concat(parts, '; ')
end

---@param e zmq.role.Entry
---@param prefixes string[]
---@return boolean|nil ok
---@return string? err
local function change_subscribe(e, prefixes)
    local opts = (e.sock --[[@as zmq.Socket]]).opts
    local cur = e.spec.subscribe
    local added, removed = list_diff(cur, prefixes)
    local ok, err = pcall(function()
        for _, p in ipairs(added) do
            opts.subscribe = p
            cur[#cur + 1] = p
        end
        for _, p in ipairs(removed) do
            opts.unsubscribe = p
            list_remove(cur, p)
        end
    end)
    if not ok then
        return nil, message_of(err)
    end
    return true
end

---Whether the socket must be reopened to get from `old` to `new`.
---@param old zmq.role.SocketSpec
---@param new zmq.role.SocketSpec
---@return boolean
local function needs_reopen(old, new)
    return old.type ~= new.type or old.codec ~= new.codec or
        not same(old.options, new.options)
end

---Whether going from what the socket has to `spec` removes an address in
---one direction and adds it in the other (a bind becomes a connect, or a
---connect a bind): the same tcp port, inproc name or ipc file, the old
---bind as bound. libzmq 4.3.5 unbinds and disconnects an address by what
---it resolves to, ending every endpoint of the socket on it: the new one
---too (see README, Reload).
---@param e zmq.role.Entry
---@param spec zmq.role.SocketSpec
---@return boolean
local function crosses(e, spec)
    local _, unbound = list_diff(e.spec.bind, spec.bind)
    local connected, disconnected = list_diff(e.spec.connect, spec.connect)
    local bound = list_diff(e.spec.bind, spec.bind)
    for _, old in ipairs(unbound) do
        for _, ep in ipairs(connected) do
            if overlaps(ep, e.bound[old] or old) then
                return true
            end
        end
    end
    for _, old in ipairs(disconnected) do
        for _, ep in ipairs(bound) do
            if overlaps(ep, old) then
                return true
            end
        end
    end
    return false
end

---@param a zmq.role.ZapSpec?
---@param b zmq.role.ZapSpec?
---@return boolean
local function same_zap_options(a, b)
    if a == nil or b == nil then
        return a == b
    end
    return same(a.options, b.options)
end

---The handler that the role gives zmq.auth.zap(): it calls the policy of
---`slot`, the function of the config, which a reload swaps. A decision
---that a swap overtook is taken again by the new policy: once the swap
---returns, no handshake is decided by the old one.
---@param slot {fn: function}
---@return zmq.ZapHandler
local function dispatcher(slot)
    return function(req)
        while true do
            local fn = slot.fn
            local res = { n = 0 }
            local function keep(...)
                res = { n = select('#', ...), ... }
            end
            keep(fn(req))
            if slot.fn == fn then
                return unpack(res, 1, res.n)
            end
        end
    end
end

---Close the protected sockets that are open, to open again on the
---addresses they had: the entries closed.
---@return zmq.role.Entry[]
local function close_protected()
    local closed = {}
    for _, e in pairs(state.sockets) do
        if e.sock ~= nil and protected(e.spec) then
            local had = copy_bound(e)
            close_socket(e)
            e.status, e.error, e.pin, e.rebind = 'closed', nil, had, true
            closed[#closed + 1] = e
            log.info('zmq.role: sockets.%s: closed until the ZAP handler starts', e.name)
        end
    end
    return closed
end

---Stop the ZAP handler that runs, if any.
local function stop_zap()
    local z = state.zap
    if z == nil then
        return
    end
    state.zap, state.zap_key, state.zap_slot = nil, nil, nil
    local ok, err = pcall(z.stop, z, state.stop_timeout)
    if not ok then
        log.error('zmq.role: zap: stop: %s', message_of(err))
    end
end

---Start the ZAP handler of the config unless it runs. A context has one
---handler at most: the one that runs another config (or no longer runs)
---is stopped first, and before it the protected sockets are closed, to
---open again on the addresses they had once the new one runs (by the
---caller: apply, a transition, the retry). A start that fails is retried;
---outside apply (`runtime`) it also raises an alert and fails the
---protected sockets it closed.
---@param runtime boolean
---@return boolean|nil ok
---@return string? err
ensure_zap = function(runtime)
    local spec = state.zap_spec
    if spec == nil then
        state.zap_error = nil
        set_zap_alert(nil)
        return true
    end
    if zap_running() and same_zap_options(state.zap_key, spec) then
        -- Another function: swapped in the handler that runs, at once and
        -- without a gap.
        local slot = state.zap_slot --[[@as {fn: function}]]
        if slot.fn ~= spec.handler.fn then
            slot.fn = spec.handler.fn
            log.info('zmq.role: zap: %s runs', spec.handler.name)
        end
        state.zap_key = spec
        return true
    end
    if state.zap ~= nil then
        log.warn('zmq.role: zap: the options changed: the protected sockets are ' ..
            'closed until the handler runs again')
    end
    local closed = close_protected()
    stop_zap()
    local o = spec.options
    local slot = { fn = spec.handler.fn }
    local ok, z = pcall(auth.zap, dispatcher(slot), {
        context = state.ctx, workers = o.workers, timeout = o.timeout,
        queue = o.queue, domain = o.domain,
    })
    if ok then
        state.zap, state.zap_key, state.zap_error = z, spec, nil
        state.zap_slot = slot
        set_zap_alert(nil)
        log.info('zmq.role: zap: %s runs', spec.handler.name)
        return true
    end
    local err = message_of(z)
    state.zap_error = err
    log.error('zmq.role: zap: %s: %s', spec.handler.name, err)
    if runtime then
        set_zap_alert(('zmq.role: zap: %s; retrying'):format(err))
        for _, e in ipairs(closed) do
            if wanted(e.spec) then
                set_failed(e, zap_gate(e.spec) --[[@as string]], true)
            end
        end
    end
    schedule_retry()
    return nil, err
end

---Whether every protected socket of the role (protected in what is in
---effect or in what the config wants) is as the config wants it: open with
---what it wants while its `when` holds (no failure, no difference), closed
---while it does not.
---@return boolean
local function protected_settled()
    -- Compared with the config that the reload asked for (state.requested),
    -- not with e.want: e.want leaves out a change that apply refused, and a
    -- refused change must not count as done. What drives the removal is the
    -- config the user asked for.
    local requested = state.requested or {}
    for name, e in pairs(state.sockets) do
        local want = requested[name]
        if want == nil then
            -- The config removes it: settled once it is gone.
            if protected(e.spec) and e.sock ~= nil then
                return false
            end
        elseif protected(want) or protected(e.spec) then
            if wanted(want) then
                if e.sock == nil or e.error ~= nil or not same_spec(e.spec, want) then
                    return false
                end
            elseif e.sock ~= nil then
                return false
            end
        end
    end
    for name, want in pairs(requested) do
        if state.sockets[name] == nil and protected(want) and wanted(want) then
            return false
        end
    end
    return true
end

---Stop the ZAP handler that the config no longer has, once every protected
---socket is as the config wants it: until then it stays, with its function,
---for what is in effect.
---@param apply boolean
retire_zap = function(apply)
    if state.zap_spec ~= nil or state.zap == nil then
        return
    end
    if protected_settled() then
        stop_zap()
    elseif apply then
        log.warn('zmq.role: zap: kept: a protected socket is not as the config says')
    end
end

---Reopen the socket with `spec`: the new one first, unless their binds
---overlap or an address changes direction (crosses()); then the old one is
---closed first and reopened if the new one fails.
---@param e zmq.role.Entry
---@param spec zmq.role.SocketSpec
---@return boolean|nil ok
---@return string? err
local function reopen(e, spec)
    -- What the old socket has bound: a rollback binds it again, and a bind
    -- that stays in the config keeps its address (tcp://host:* its port).
    local had = copy_bound(e)
    local overlap = crosses(e, spec)
    for _, a in ipairs(spec.bind) do
        for _, b in ipairs(e.spec.bind) do
            if overlaps(had[a] or a, e.bound[b] or b) then
                overlap = true
            end
        end
    end
    if not overlap then
        local opened, err = open_socket(e.name, spec)
        if opened == nil then
            return nil, err --[[@as string]]
        end
        close_socket(e)
        e.spec = spec
        adopt(e, opened --[[@as zmq.role.Opened]])
        local ok, serr = start_server(e)
        if not ok then
            server_failed(e, serr --[[@as string]])
            return nil, serr
        end
        return true
    end
    local old = e.spec
    close_socket(e)
    e.spec = spec
    local ok, err = open_entry(e, true, had)
    if ok then
        return true
    end
    -- The rollback: the addresses it had, no other (no new port for *).
    e.spec = old
    local rok, rerr = open_entry(e, true, had)
    if rok then
        return nil, err
    end
    err = ('%s; the old socket failed to open again: %s'):format(err, rerr)
    e.spec = spec
    e.status, e.error = 'failed', err
    -- The addresses it had, for the next open.
    e.pin, e.rebind = had, true
    return nil, err
end

---Bring an entry from what it has to `spec`.
---@param e zmq.role.Entry
---@param spec zmq.role.SocketSpec
---@return boolean|nil ok
---@return string? err
local function update_entry(e, spec)
    if e.sock == nil or not wanted(spec) then
        e.spec = spec
        return ensure(e, false)
    end
    -- An address that changes direction cannot change in place: removing
    -- the old endpoint would end the new one (crosses()).
    if needs_reopen(e.spec, spec) or crosses(e, spec) then
        return reopen(e, spec)
    end
    local cur = e.spec
    if cur.linger ~= spec.linger then
        local ok, err = pcall(function()
            (e.sock --[[@as zmq.Socket]]).opts.linger = spec.linger
        end)
        if not ok then
            return nil, message_of(err)
        end
        cur.linger = spec.linger
    end
    cur.when = spec.when
    -- The new endpoints first; the old ones go only once all of them are
    -- in (but an old bind that a new one overlaps, see add_binds).
    local err = add_binds(e, spec.bind) or add_connects(e, spec.connect)
    if err == nil then
        local _, serr = change_subscribe(e, spec.subscribe)
        err = serr
    end
    if err == nil then
        local berr = remove_binds(e, spec.bind)
        local cerr = remove_connects(e, spec.connect)
        err = berr or cerr
    end
    -- The state follows what is in effect, whichever step failed.
    if #cur.bind == 0 and #cur.connect == 0 then
        local msg = err or 'no endpoint is left'
        close_socket(e)
        e.status, e.error = 'failed', msg
        return nil, msg
    end
    e.error = drift(e, spec)
    take_order(e, spec)
    if err == nil and e.error ~= nil then
        err = e.error
    end
    local ok = err == nil or nil
    -- What serves the socket: the new config even if the endpoints failed.
    cur.handler, cur.workers, cur.decode, cur.multipart, cur.on_error =
        spec.handler, spec.workers, spec.decode, spec.multipart, spec.on_error
    local key = server_key(e)
    if not same_key(key, e.server_key) then
        if not stop_server(e) and cur.type == 'rep' then
            -- The REP socket still owes a reply of the old handler: a new
            -- server could not receive.
            local rok, rerr = reopen(e, cur)
            if not rok then
                return nil, rerr
            end
        end
        local sok, serr = start_server(e)
        if not sok then
            server_failed(e, serr --[[@as string]])
            return nil, serr
        end
    end
    return ok, err
end

---@param name string
---@param spec zmq.role.SocketSpec
---@return zmq.role.Entry
local function new_entry(name, spec)
    local e = {
        name = name,
        spec = spec,
        bound = {},
        peers = {},
        status = 'closed',
        counters = { received = 0, sent = 0, errors = 0 },
        reported = { received = 0, sent = 0, errors = 0 },
    }
    if state.metrics then
        metrics_add(name)
    end
    return e
end

---Close the socket and forget it.
---@param name string
local function remove_entry(name)
    local e = assert(state.sockets[name])
    close_socket(e)
    set_alert(e, nil)
    if state.metrics then
        collect()
        metrics_remove(name)
    end
    state.sockets[name] = nil
    state.app_handlers[name] = nil
end

---Call the hooks of a change of the mode.
---@param old 'rw'|'ro'
---@param new 'rw'|'ro'
local function call_hooks(old, new)
    local hooks = {}
    if state.on_change ~= nil then
        hooks[1] = { name = state.on_change.name, fn = state.on_change.fn }
    end
    for _, fn in ipairs(state.hooks) do
        hooks[#hooks + 1] = { name = tostring(fn), fn = fn }
    end
    for _, h in ipairs(hooks) do
        local ok, err = pcall(h.fn, old, new)
        if not ok then
            log.error('zmq.role: on_change %s: %s', h.name, tostring(err))
        end
    end
end

---Follow a change of the mode: close what no longer applies, call the
---hooks, open what now applies. The hooks may yield: if the mode changed
---meanwhile, nothing opens, and the change that came is followed instead.
---@param new 'rw'|'ro'
local function transition(new)
    while state.mode ~= new do
        local old = state.mode
        state.mode = new
        log.info('zmq.role: %s -> %s', tostring(old), new)
        for _, e in pairs(state.sockets) do
            if not wanted(e.spec) then
                ensure(e, true)
            end
        end
        call_hooks(old --[[@as 'rw'|'ro']], new)
        local now = current_mode()
        if now == new then
            -- The protected sockets open only once the ZAP handler runs.
            ensure_zap(true)
            local specs = {}
            for name, e in pairs(state.sockets) do
                specs[name] = e.spec
            end
            for _, name in ipairs(open_order(state.sockets, specs)) do
                local e = state.sockets[name]
                if e ~= nil and wanted(e.spec) and e.sock == nil then
                    ensure(e, true)
                end
            end
            return
        end
        new = now
    end
end

---@param spec zmq.role.ContextSpec
---@return zmq.Context
local function new_context(spec)
    local opts = { name = spec.name, linger = spec.linger }
    for k, v in pairs(spec.options) do
        opts[k] = v
    end
    return zmq.context(opts)
end

---Bring the socket `name` to `spec`.
---@param name string
---@param spec zmq.role.SocketSpec
---@param ctx_changed boolean the context was made anew
---@return boolean|nil ok
---@return string? err
local function apply_entry(name, spec, ctx_changed)
    local want = spec
    spec = copy_spec(want)
    local e = state.sockets[name]
    if e == nil then
        e = new_entry(name, spec)
        e.want = want
        state.sockets[name] = e
        return ensure(e, false)
    end
    -- What the config wants becomes e.want only once it is accepted: a
    -- refused change never opens later (a retry, a change of the mode).
    if same_spec(e.spec, spec) and not ctx_changed then
        e.want = want
        if e.sock ~= nil then
            -- What it has is what the config wants: no difference to
            -- report.
            e.error = nil
            take_order(e, spec)
        end
        if e.sock == nil and wanted(spec) then
            if e.status ~= 'failed' or e.failed_apply then
                -- An apply failed it: this one reports it again.
                return ensure(e, false)
            elseif state.retry_fiber == nil then
                -- Unchanged, it failed to open outside a change of the
                -- config (a mode change, a port taken meanwhile): it is
                -- retried, not reported by apply.
                ensure(e, true)
            end
        end
        return true
    end
    if same_spec(e.spec, spec) then
        -- The context changed: the socket opens in the new one.
        e.want = want
        return ensure(e, false)
    end
    -- A handler of app code that cannot serve the new socket: the change
    -- waits until the app stops it.
    local herr = app_handler_error(name, spec)
    if herr ~= nil then
        return nil, herr
    end
    e.want = want
    local ok, err = update_entry(e, spec)
    if not ok and e.status ~= 'failed' and e.sock == nil then
        e.status, e.error = 'failed', err --[[@as string]]
    end
    return ok, err
end

---Raise if a handler of app code cannot serve its socket of `d`.
---@param d zmq.role.Desired
---@param protected_only? boolean only the sockets protected in `d` or in effect
local function check_app_handlers(d, protected_only)
    local errors = {}
    for _, name in ipairs(open_order(d.sockets, d.sockets)) do
        local spec, e = d.sockets[name], state.sockets[name]
        local herr ---@type string?
        if not protected_only or protected(spec) or (e ~= nil and protected(e.spec)) then
            herr = app_handler_error(name, spec)
        end
        if herr ~= nil then
            errors[#errors + 1] = ('sockets.%s: %s'):format(name, herr)
        end
    end
    if #errors > 0 then
        error(table.concat(errors, '; '), 0)
    end
end

---@param d zmq.role.Desired
local function apply_desired(d)
    -- What the reload asks for: a removal of the ZAP handler goes by it.
    state.requested = d.sockets
    if d.context.zap == nil and state.zap ~= nil then
        -- The handler is removed only if every protected socket can change
        -- as asked. The checks that depend on the state (a handler of app
        -- code that cannot serve the new socket: the only one) run first,
        -- and one that refuses a protected socket fails the whole reload,
        -- before anything changes: the handler stays.
        check_app_handlers(d, true)
    end
    local old_ctx = state.ctx_spec
    local ctx_changed = state.ctx ~= nil and old_ctx ~= nil and
        (old_ctx.name ~= d.context.name or not same(old_ctx.options, d.context.options))
    if ctx_changed then
        -- It reopens every socket: a handler of app code that cannot serve
        -- its new socket fails the whole reload, before anything changes.
        check_app_handlers(d)
        state.stop_timeout = d.stop_timeout
        log.warn('zmq.role: the context changed: every socket is reopened')
        for _, e in pairs(state.sockets) do
            -- Opened again in the new context on the addresses it had.
            local had = copy_bound(e)
            close_socket(e)
            e.status, e.pin = 'closed', had
        end
        -- Every socket is closed: its ZAP handler goes, and starts again in
        -- the new context.
        stop_zap()
        local ctx = state.ctx --[[@as zmq.Context]]
        state.ctx = nil
        ctx:term()
    end
    if state.mode == nil then
        state.mode = current_mode()
    end
    state.stop_timeout = d.stop_timeout
    state.on_change = d.on_change
    metrics_enable(d.metrics)
    if state.ctx == nil then
        state.ctx = new_context(d.context)
    elseif old_ctx ~= nil and old_ctx.linger ~= d.context.linger then
        -- The linger of the new sockets of the context: of role.context(),
        -- and of every thread for a named one.
        lib.ctx_set_linger(rawget(state.ctx --[[@as table]], 1) --[[@as userdata]],
            d.context.linger)
    end
    state.ctx_spec = d.context

    for name in pairs(state.sockets) do
        if d.sockets[name] == nil then
            remove_entry(name)
        end
    end

    local errors = {}
    -- The ZAP handler before any bind or connect; one that the config no
    -- longer has stops after the sockets.
    state.zap_spec = d.context.zap
    local zok, zerr = ensure_zap(false)
    if not zok then
        errors[1] = 'context.zap: ' .. zerr
    end
    for _, name in ipairs(open_order(d.sockets, d.sockets)) do
        local spec = d.sockets[name]
        if spec.options.curve_server == true and d.context.zap == nil then
            log.warn('zmq.role: sockets.%s: curve_server = true without a ZAP ' ..
                'handler: libzmq admits every client key (see README, Role)', name)
        end
        -- What raises fails this socket, not the ones after it.
        local pok, ok, err = pcall(apply_entry, name, spec, ctx_changed)
        if not pok then
            ok, err = nil, message_of(ok)
        end
        if not ok then
            errors[#errors + 1] = ('sockets.%s: %s'):format(name, err)
            local e = state.sockets[name]
            if e ~= nil and e.sock == nil then
                e.failed_apply = true
            end
        end
    end
    for _, e in pairs(state.sockets) do
        sync_monitor(e)
        -- A saved address stays until the socket opens on it, or until the
        -- config no longer has its bind.
        if e.sock ~= nil then
            e.pin, e.rebind = nil, nil
        elseif e.pin ~= nil then
            local pin = e.pin --[[@as table<string, string>]]
            local keep = {} ---@type table<string, string>
            for _, ep in ipairs((e.want or e.spec).bind) do
                keep[ep] = pin[ep]
            end
            if next(keep) ~= nil then
                e.pin = keep
            else
                e.pin, e.rebind = nil, nil
            end
        end
    end
    if state.zap_spec == nil then
        retire_zap(true)
        state.zap_error = nil
    end
    if #errors > 0 then
        local msg = errors[1]
        if #errors > 1 then
            msg = ('%s (and %d more: %s)'):format(msg, #errors - 1,
                table.concat(errors, '; ', 2))
        end
        error(msg, 0)
    end
end

-- }}}

-- {{{ The role

---Check the config of the role; raises an error that names the path of
---what is wrong. Resolves the targets of `connect` and makes each socket
---once in a scratch context with the context options of the config.
---@param cfg any
function M.validate(cfg)
    dry_run(desired_of(cfg))
end

---Apply the config: see the head of this file.
---@param cfg any
function M.apply(cfg)
    locked(function()
        apply_desired(desired_of(cfg))
    end)
end

---Close every socket (servers first, waiting for their busy handlers up to
---stop_timeout) and terminate the context, waiting for the queued
---messages up to the linger of each socket.
function M.stop()
    locked(function()
        local retry = state.retry_fiber
        if retry ~= nil then
            pcall(retry.cancel, retry)
            state.retry_fiber = nil
        end

        for name in pairs(state.sockets) do
            remove_entry(name)
        end
        -- Every socket is closed: the ZAP handler goes.
        stop_zap()
        state.zap_spec, state.zap_error, state.requested = nil, nil, nil
        set_zap_alert(nil)
        metrics_enable(false)
        local ctx = state.ctx
        state.ctx, state.ctx_spec, state.mode, state.on_change = nil, nil, nil, nil
        state.app_handlers = {}
        if ctx ~= nil then
            ctx:term()
        end
    end)
end

---Follow box.status: open and close the sockets of `when: rw | ro`.
---@param _cfg any
---@param _key string
---@param _value any
function M.on_event(_cfg, _key, _value)
    locked(function()
        if state.ctx ~= nil then
            transition(current_mode())
        end
    end)
end

---For the health checks of Tarantool (3.9 and later): fails while a socket
---that is to be open is not. Does not yield.
---@return boolean ok
---@return string? reason
function M.health_check()
    local failed = {}
    if state.zap_spec ~= nil and not zap_running() then
        failed[#failed + 1] = 'context.zap: ' .. (state.zap_error or 'not running')
    end
    for name, e in pairs(state.sockets) do
        if wanted(e.spec) and e.sock == nil then
            failed[#failed + 1] = ('sockets.%s: %s'):format(name, e.error or 'not open')
        end
    end
    if #failed == 0 then
        return true
    end
    table.sort(failed)
    return false, 'zmq.role: ' .. table.concat(failed, '; ')
end

-- }}}

-- {{{ The API of applications

---The socket `name` of the role: nil when it is not open (its `when` says
---no, it failed, or there is none). A reopen closes the object it gave
---before: take it anew for each use.
---@param name string
---@return zmq.Socket?
function M.socket(name)
    if type(name) ~= 'string' then
        error('Usage: zmq.role.socket(name): name must be a string', 2)
    end
    local e = state.sockets[name]
    return e and e.sock or nil
end

---The context of the role's sockets; nil before the role applies a config
---or after it stops. In application threads, open it by its name
---(`context.name` of the config).
---@return zmq.Context?
function M.context()
    return state.ctx
end

---The mode `when` follows: 'rw' or 'ro'; nil while the role is stopped.
---@return 'rw'|'ro'|nil
function M.mode()
    return state.mode
end

---What the role has of its sockets: for each name, `state` ('open',
---'closed' by `when`, 'failed'), `error` (also of an open socket whose
---endpoints or subscriptions differ from the config), `bind` (the
---endpoints bound, as libzmq reports them), `connect`.
---@return table<string, {state: string, error?: string, bind: string[], connect: string[]}>
function M.status()
    local res = {}
    for name, e in pairs(state.sockets) do
        local binds = {}
        for _, ep in ipairs(e.spec.bind) do
            binds[#binds + 1] = e.bound[ep]
        end
        res[name] = {
            state = e.status,
            error = e.error,
            bind = binds,
            connect = e.sock ~= nil and { unpack(e.spec.connect) } or {},
        }
    end
    return res
end

local ON_CHANGE_USAGE = 'zmq.role.on_change([fn[, old_fn]])'

---Set a hook of the changes of the mode: `fn(old, new)` with 'rw' or 'ro',
---called after the sockets that no longer apply are closed and before
---those that now apply are opened. `old_fn` replaces a hook set before;
---`on_change(nil, old_fn)` removes it. Returns `fn`. Hooks are no fencing:
---check box.info.ro before you deliver or acknowledge.
---@param fn? function
---@param old_fn? function
---@return function?
function M.on_change(fn, old_fn)
    if fn ~= nil and type(fn) ~= 'function' then
        error(('Usage: %s: fn must be a function'):format(ON_CHANGE_USAGE), 2)
    end
    if old_fn ~= nil and type(old_fn) ~= 'function' then
        error(('Usage: %s: old_fn must be a function'):format(ON_CHANGE_USAGE), 2)
    end
    local hooks = state.hooks
    if old_fn ~= nil then
        local found = false
        for i, h in ipairs(hooks) do
            if h == old_fn then
                found = true
                if fn ~= nil then
                    hooks[i] = fn
                else
                    table.remove(hooks, i)
                end
                break
            end
        end
        if not found then
            error(('Usage: %s: old_fn is not a hook'):format(ON_CHANGE_USAGE), 2)
        end
    elseif fn ~= nil then
        hooks[#hooks + 1] = fn
    end
    return fn
end

local SERVE_USAGE = 'zmq.role.serve(name, handler[, {workers = , decode = , ' ..
    'multipart = , on_error = }])'

---Serve socket `name` of the config with `handler`, as socket:serve() does
---(see README): for a socket whose config names no handler. The server
---runs while the socket is open, across reopens; `serve(name, nil)` stops
---it. The handler goes away with the socket when a reload removes it.
---@param name string
---@param handler? fun(msg: any, envelope?: string[]): any
---@param opts? zmq.ServeOpts
---@return true
function M.serve(name, handler, opts)
    if type(name) ~= 'string' then
        error(('Usage: %s: name must be a string'):format(SERVE_USAGE), 2)
    end
    local mt = type(handler) == 'table' and getmetatable(handler) or nil
    if handler ~= nil and type(handler) ~= 'function' and
            not (type(mt) == 'table' and mt.__call ~= nil) then
        error(('Usage: %s: handler must be a function'):format(SERVE_USAGE), 2)
    end
    if opts ~= nil and type(opts) ~= 'table' then
        error(('Usage: %s: options must be a table'):format(SERVE_USAGE), 2)
    end
    opts = opts or {}
    if handler ~= nil then
        if opts.workers ~= nil and not serve.is_integer(opts.workers, 1) then
            error(('Usage: %s: workers must be an integer >= 1'):format(SERVE_USAGE), 2)
        end
        for _, key in ipairs({ 'decode', 'multipart' }) do
            if opts[key] ~= nil and type(opts[key]) ~= 'boolean' then
                error(('Usage: %s: %s must be a boolean'):format(SERVE_USAGE, key), 2)
            end
        end
        if opts.on_error ~= nil and type(opts.on_error) ~= 'function' then
            error(('Usage: %s: on_error must be a function'):format(SERVE_USAGE), 2)
        end
    end
    -- The socket as it is once the latch is ours: an apply may change or
    -- remove it meanwhile.
    locked(function()
        local e = state.sockets[name]
        if e == nil then
            error(("zmq.role: no socket '%s' in the config"):format(name), 0)
        end
        if e.spec.handler ~= nil then
            error(("zmq.role: socket '%s' has a handler in the config"):format(name), 0)
        end
        if handler ~= nil then
            if not SERVABLE[e.spec.type] then
                error(('Usage: %s: a rep, router, pull, sub or dealer socket, not %s')
                    :format(SERVE_USAGE, e.spec.type), 0)
            end
            if e.spec.type == 'rep' and (opts.workers or 1) ~= 1 then
                error(('Usage: %s: workers must be 1 for a rep socket'):format(SERVE_USAGE), 0)
            end
        end
        if handler == nil then
            state.app_handlers[name] = nil
        else
            state.app_handlers[name] = {
                fn = handler,
                opts = {
                    workers = opts.workers,
                    decode = opts.decode,
                    multipart = opts.multipart,
                    on_error = opts.on_error,
                },
            }
        end
        local key = server_key(e)
        if not same_key(key, e.server_key) then
            if not stop_server(e) and e.spec.type == 'rep' and e.sock ~= nil then
                local ok, err = reopen(e, e.spec)
                if not ok then
                    error(('zmq.role: sockets.%s: %s'):format(name, err), 0)
                end
            end
            local ok, err = start_server(e)
            if not ok then
                server_failed(e, err --[[@as string]])
                error(('zmq.role: sockets.%s: %s'):format(name, err), 0)
            end
        end
    end)
    return true
end

-- }}}

return M

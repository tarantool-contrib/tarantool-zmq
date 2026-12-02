-- ZeroMQ for Tarantool: fiber-aware sockets on top of the C core zmq.lib.
--
--   local zmq = require('zmq')
--   local rep = zmq.socket('rep', { bind = 'tcp://127.0.0.1:5555' })
--   local req = rep:recv()
--   rep:send('pong')
--
-- Wrong arguments and closed objects raise. Failures of libzmq, timeouts
-- among them, return nil and a box.error of type ZMQError: err.code is the
-- errno, err.op the libzmq call.

local ffi = require('ffi')
---What is used of the bit module of LuaJIT: the analyzer has a type of it,
---bitlib, but without these functions.
---@class zmq.bit
---@field bor fun(x: integer, ...: integer): integer
---@field band fun(x: integer, ...: integer): integer

local bit = require('bit') --[[@as zmq.bit]]
local fiber = require('fiber')
local errno = require('errno')
local clock = require('clock') --[[@as {monotonic: fun(): number}]]

---@type zmq.lib
local lib = require('zmq.lib')

local SOCKET_OPTIONS = lib.socket_options
local CONTEXT_OPTIONS = lib.context_options
local SOCKET_TYPES = lib.socket_types
local MONITOR_EVENTS = lib.monitor_events

local EAGAIN, ENOTSOCK, ETIMEDOUT, EINVAL, ECANCELED =
    errno.EAGAIN, errno.ENOTSOCK, errno.ETIMEDOUT, errno.EINVAL, errno.ECANCELED

local FOREVER = 1 / 0

-- The linger of a new socket, in seconds, unless the context or the socket
-- says otherwise. That of libzmq, forever, makes ctx:term() wait forever
-- for a peer that is gone.
local DEFAULT_LINGER = 1
-- The longest linger, seconds: its ms fit an int (LINGER_MAX of lib).
local LINGER_MAX = math.floor(0x7fffffff / 1000)

-- {{{ Errors and validation

---@param level integer
---@param fmt string
---@param ... any
---@return never
local function usage_error(level, fmt, ...)
    error(fmt:format(...), level + 1)
end

---zmq_strerror of the errno that a function of zmq.lib returns after its
---nil: never nil then, but the analyzer does not tie the second result of
---a call to the first.
---@param code integer?
---@return string
local function strerror(code)
    return lib.strerror(code --[[@as integer]])
end

---The error of a failed call of libzmq: a box.error of type ZMQError.
---@param op string the libzmq call
---@param code integer? the errno, as strerror() takes it
---@return zmq.Error
local function zmq_error(op, code)
    return box.error.new({
        type = 'ZMQError',
        reason = op .. ': ' .. strerror(code),
        code = code,
        op = op,
    }) --[[@as zmq.Error]]
end

---@param op string
---@param code integer? the errno, as strerror() takes it
---@return nil
---@return zmq.Error err
local function fail(op, code)
    return nil, zmq_error(op, code)
end

---Validate a timeout argument; `nil` is forever.
---@param timeout any
---@param usage string
local function check_timeout(timeout, usage)
    if timeout ~= nil and (type(timeout) ~= 'number' or not (timeout >= 0)) then
        usage_error(3, 'Usage: %s: timeout must be a number >= 0', usage)
    end
end

---@param value any
---@param usage string
local function check_opts_table(value, usage)
    if value ~= nil and type(value) ~= 'table' then
        usage_error(3, 'Usage: %s: options must be a table', usage)
    end
end

---The deadline of a timeout, taken when the first wait starts: the fast
---path does not read the clock.
---@param timeout number?
---@return number
local function deadline_of(timeout)
    if timeout == nil then
        return FOREVER
    end
    return clock.monotonic() + timeout
end

---Seconds of Lua to milliseconds of libzmq; a negative value is -1, which
---means "forever" or "never" to libzmq, by the option.
---@param seconds number
---@return integer
local function to_ms(seconds)
    if seconds < 0 then
        return -1
    end
    -- An int of libzmq: longer is forever all the same.
    return math.min(math.floor(seconds * 1000 + 0.5), 0x7fffffff)
end

---The zmq.lib userdata of a wrapper table (socket, context, options): [1].
---@param obj table
---@return userdata
local function ud_of(obj)
    return rawget(obj, 1) --[[@as userdata]]
end

-- }}}

-- {{{ Options

---The value of option `def` as zmq_setsockopt takes it.
---@param def zmq.OptionDef
---@param name string
---@param value any
---@param level integer
---@return integer|string
local function to_option(def, name, value, level)
    local t = def.type
    if t == 'bool' then
        if type(value) ~= 'boolean' then
            usage_error(level + 1, "zmq: option '%s' takes a boolean, got %s",
                name, type(value))
        end
        return value and 1 or 0
    elseif t == 'ms' then
        if type(value) ~= 'number' or value ~= value then
            usage_error(level + 1, "zmq: option '%s' takes seconds, got %s",
                name, type(value))
        end
        return to_ms(value)
    elseif t == 'int' or t == 'int64' or t == 'uint64' then
        if type(value) ~= 'number' or value ~= math.floor(value) then
            usage_error(level + 1, "zmq: option '%s' takes an integer, got %s",
                name, type(value))
        end
        if t == 'uint64' and value < 0 then
            usage_error(level + 1, "zmq: option '%s' takes an integer >= 0",
                name)
        end
        return value
    end
    if type(value) ~= 'string' then
        usage_error(level + 1, "zmq: option '%s' takes a string, got %s",
            name, type(value))
    end
    return value
end

---The value of option `def` as zmq_getsockopt gave it, for Lua.
---@param def zmq.OptionDef
---@param value integer|string
---@return integer|number|string|boolean
local function from_option(def, value)
    local t = def.type
    if t == 'bool' then
        return value ~= 0
    elseif t == 'ms' then
        ---@cast value integer
        return value < 0 and -1 or value / 1000
    end
    return value
end

---@param defs table<string, zmq.OptionDef>
---@param name any
---@param kind string
---@param level integer
---@return zmq.OptionDef, string
local function option_def(defs, name, kind, level)
    if type(name) ~= 'string' then
        usage_error(level + 1, 'zmq: %s option name must be a string', kind)
    end
    local key = name:lower()
    local def = defs[key]
    if def == nil then
        usage_error(level + 1, "zmq: unknown %s option '%s'", kind, name)
    end
    return def, key
end

---A writable socket option and its value for zmq_setsockopt.
---@param name any
---@param value any
---@param level integer
---@return zmq.OptionDef def
---@return string key
---@return integer|string value
local function socket_setting(name, value, level)
    local def, key = option_def(SOCKET_OPTIONS, name, 'socket', level + 1)
    if not def.writable then
        usage_error(level + 1, "zmq: socket option '%s' is read-only", key)
    end
    return def, key, to_option(def, key, value, level + 1)
end

local socket_opts_mt = {
    __index = function(self, name)
        local def, key = option_def(SOCKET_OPTIONS, name, 'socket', 2)
        if not def.readable then
            usage_error(2, "zmq: socket option '%s' is write-only", key)
        end
        local value, code = lib.getopt(ud_of(self), def.id, def.type)
        if value == nil then
            usage_error(2, "zmq: getting socket option '%s': %s", key,
                strerror(code))
        end
        return from_option(def, value)
    end,
    __newindex = function(self, name, value)
        local def, key, v = socket_setting(name, value, 2)
        local ok, code = lib.setopt(ud_of(self), def.id, def.type, v)
        if not ok then
            usage_error(2, "zmq: setting socket option '%s': %s", key,
                strerror(code))
        end
    end,
    __tostring = function() return 'zmq.socket options' end,
}

local context_opts_mt = {
    __index = function(self, name)
        local def, key = option_def(CONTEXT_OPTIONS, name, 'context', 2)
        if not def.readable then
            usage_error(2, "zmq: context option '%s' is write-only", key)
        end
        local value, code = lib.ctx_get(ud_of(self), def.id)
        if value == nil then
            usage_error(2, "zmq: getting context option '%s': %s", key,
                strerror(code))
        end
        return from_option(def, value)
    end,
    __newindex = function(self, name, value)
        local def, key = option_def(CONTEXT_OPTIONS, name, 'context', 2)
        if not def.writable then
            usage_error(2, "zmq: context option '%s' is read-only", key)
        end
        local ok, code = lib.ctx_set(ud_of(self), def.id,
            to_option(def, key, value, 2))
        if not ok then
            usage_error(2, "zmq: setting context option '%s': %s", key,
                strerror(code))
        end
    end,
    __tostring = function() return 'zmq.context options' end,
}

-- }}}

-- {{{ Send and receive: the fast path through the FFI
--
-- Trying an operation is an FFI call of zmq.lib, compiled into the trace of
-- the caller; only on EAGAIN does wait(), a lua_CFunction that yields, run.
-- See tntzmq_send() in lib/fastpath.c. The fast path is one try with no loop: a
-- loop there would become a trace of its own, and the loop of the caller
-- could not be compiled around it.

-- The data of a frame bigger than this is freed once copied out.
local RELEASE_SIZE = 64 * 1024

local F = {
    send = ffi.cast('int (*)(void *, const char *, size_t, int)', lib.ffi.send),
    recv = ffi.cast('int64_t (*)(void *)', lib.ffi.recv),
    rdata = ffi.cast('const char *(*)(void *)', lib.ffi.rdata),
    rmore = ffi.cast('int (*)(void *)', lib.ffi.rmore),
    rrelease = ffi.cast('void (*)(void *)', lib.ffi.rrelease),
}
local c_wait = lib.wait

-- What a fiber waits for (lib.wait): ZMQ_POLLIN, ZMQ_POLLOUT.
local POLLIN, POLLOUT = 1, 2

local socket_mt

---The userdata of a socket object, raising on anything else.
---@param self any
---@param usage string
---@return userdata
local function sock_ud(self, usage)
    if getmetatable(self) == socket_mt then
        return rawget(self, 1) --[[@as userdata]]
    end
    return usage_error(3, 'Usage: %s', usage)
end

---The slow path of send_frame(): wait and try again.
---@param ud userdata
---@param data string
---@param more integer
---@param timeout number?
---@param code integer the errno of the first try
---@return true|nil ok
---@return zmq.Error? err
local function send_wait(ud, data, more, timeout, code)
    local deadline = deadline_of(timeout)
    ---@type number
    local backoff = 0
    while true do
        if code == ENOTSOCK then
            error('zmq: socket is closed', 4)
        end
        if code ~= EAGAIN then
            return fail('zmq_send', code)
        end
        local ok, wcode = c_wait(ud, deadline, POLLOUT, backoff)
        if not ok then
            return fail('zmq_send', wcode)
        end
        backoff = wcode --[[@as number]]
        code = F.send(ud, data, #data, more)
        if code == 0 then
            return true
        end
    end
end

---Send one frame of `ud`, waiting up to `timeout` on EAGAIN.
---@param ud userdata
---@param data string
---@param more integer 1: ZMQ_SNDMORE
---@param timeout number?
---@return true|nil ok
---@return zmq.Error? err
local function send_frame(ud, data, more, timeout)
    local code = F.send(ud, data, #data, more)
    if code == 0 then
        return true
    end
    return send_wait(ud, data, more, timeout, code)
end

---The slow path of recv_frame(): wait and try again.
---@param ud userdata
---@param timeout number?
---@param size ffi.cdata* minus the errno of the first try
---@return integer|nil size
---@return zmq.Error? err
local function recv_wait(ud, timeout, size)
    local deadline = deadline_of(timeout)
    ---@type number
    local backoff = 0
    while true do
        local code = -tonumber(size) --[[@as integer]]
        if code == ENOTSOCK then
            error('zmq: socket is closed', 4)
        end
        if code ~= EAGAIN then
            return fail('zmq_recv', code)
        end
        -- The failed recv processed every command: ZMQ_FD is consistent.
        local ok, wcode = c_wait(ud, deadline, POLLIN, backoff, true)
        if not ok then
            return fail('zmq_recv', wcode)
        end
        backoff = wcode --[[@as number]]
        size = F.recv(ud)
        if size >= 0 then
            return tonumber(size) --[[@as integer]]
        end
    end
end

---Receive one frame of `ud` into the socket, waiting up to `timeout`.
---@param ud userdata
---@param timeout number?
---@return integer|nil size
---@return zmq.Error? err
local function recv_frame(ud, timeout)
    local size = F.recv(ud)
    if size >= 0 then
        return tonumber(size) --[[@as integer]]
    end
    return recv_wait(ud, timeout, size)
end

---@param ud userdata
---@param size integer
---@return string
local function take_frame(ud, size)
    local data = ffi.string(F.rdata(ud), size)
    if size > RELEASE_SIZE then
        F.rrelease(ud)
    end
    return data
end

local META_PROPERTIES = { 'Socket-Type', 'Routing-Id', 'Peer-Address', 'User-Id' }

---The metadata of the frame `ud` received last: the properties of
---META_PROPERTIES, and those of `extra` if a table.
---@param ud userdata
---@param extra boolean|string[]
---@return table<string, string>
local function frame_meta(ud, extra)
    local meta = {}
    for _, name in ipairs(META_PROPERTIES) do
        meta[name] = lib.meta(ud, name)
    end
    if type(extra) == 'table' then
        for _, name in ipairs(extra) do
            meta[name] = lib.meta(ud, name)
        end
    end
    return meta
end

---Whether `list` is a dense array of ZMTP property names: 1 to 255 bytes
---of [A-Za-z0-9-_.+] (no NUL: libzmq looks them up as C strings), and
---nothing else.
---@param list table
---@return boolean
local function is_property_list(list)
    local n = #list
    local count = 0
    for k, name in pairs(list) do
        count = count + 1
        if type(k) ~= 'number' or k < 1 or k > n or k ~= math.floor(k) or
                type(name) ~= 'string' or #name == 0 or #name > 255 or
                name:find('[^%w%-_%.%+]') then
            return false
        end
    end
    return count == n
end

---Split the argument of recv: a timeout or {timeout =, meta =}. `meta` is
---false (none), true, or an array of more property names.
---@param opts any
---@param usage string
---@return number? timeout
---@return boolean|string[] meta
local function recv_args(opts, usage)
    if type(opts) == 'table' then
        local o = opts --[[@as zmq.RecvOpts]]
        check_timeout(o.timeout, usage)
        local meta = o.meta
        if type(meta) == 'table' then
            if not is_property_list(meta) then
                usage_error(3, 'Usage: %s: meta must be true or an array of property names',
                    usage)
            end
            return o.timeout, meta
        end
        if meta ~= nil and type(meta) ~= 'boolean' then
            usage_error(3, 'Usage: %s: meta must be true or an array of property names',
                usage)
        end
        return o.timeout, meta == true
    end
    check_timeout(opts, usage)
    return opts --[[@as number?]], false
end

-- }}}

-- {{{ Socket

---@class (partial) zmq.Socket
local Socket = {}

socket_mt = {
    __index = Socket,
    __tostring = function(self) return tostring(self[1]) end,
}

local SEND_USAGE = 'socket:send(data[, timeout | {timeout = , more = }])'

---Send one frame. Fails with ETIMEDOUT when the timeout passes.
---@param data string
---@param opts? number|zmq.SendOpts a timeout in seconds, or options
---@return true|nil ok
---@return zmq.Error? err
function Socket:send(data, opts)
    local ud = sock_ud(self, SEND_USAGE)
    if type(data) ~= 'string' then
        usage_error(2, 'Usage: %s: data must be a string', SEND_USAGE)
    end
    local more, timeout = 0, opts
    if type(opts) == 'table' then
        local o = opts --[[@as zmq.SendOpts]]
        more = o.more and 1 or 0
        timeout = o.timeout
    end
    ---@cast timeout number?
    check_timeout(timeout, SEND_USAGE)
    return send_frame(ud, data, more, timeout)
end

local RECV_USAGE = 'socket:recv([timeout | {timeout = , meta = }])'

---Receive one frame. With `meta = true`, also its metadata: a table of
---"Socket-Type", "Routing-Id", "Peer-Address", "User-Id" that it has; with
---`meta` an array of names, those properties too (the metadata a ZAP
---handler gave the connection: see zmq.auth).
---@param opts? number|zmq.RecvOpts a timeout in seconds, or options
---@return string|nil data
---@return zmq.Error|table<string, string>|nil err_or_meta
function Socket:recv(opts)
    local ud = sock_ud(self, RECV_USAGE)
    local timeout, meta = recv_args(opts, RECV_USAGE)
    local size, err = recv_frame(ud, timeout)
    if size == nil then
        return nil, err
    end
    if meta then
        local m = frame_meta(ud, meta)
        return take_frame(ud, size), m
    end
    return take_frame(ud, size)
end

local SEND_MP_USAGE = 'socket:send_multipart(parts[, timeout])'

---Send the frames of one message.
---@param parts string[]
---@param timeout? number seconds for each frame to wait
---@return true|nil ok
---@return zmq.Error? err
function Socket:send_multipart(parts, timeout)
    local ud = sock_ud(self, SEND_MP_USAGE)
    if type(parts) ~= 'table' or #parts == 0 then
        usage_error(2, 'Usage: %s: parts must be a non-empty array', SEND_MP_USAGE)
    end
    local n = #parts
    for i = 1, n do
        if type(parts[i]) ~= 'string' then
            usage_error(2, 'Usage: %s: parts[%d] must be a string',
                SEND_MP_USAGE, i)
        end
    end
    check_timeout(timeout, SEND_MP_USAGE)
    for i = 1, n do
        local ok, err = send_frame(ud, parts[i], i < n and 1 or 0, timeout)
        if not ok then
            -- The cast: EmmyLua 0.30.0pre1 counts 3 values here otherwise.
            return nil, err --[[@as zmq.Error]]
        end
    end
    return true
end

local RECV_MP_USAGE = 'socket:recv_multipart([timeout | {timeout = , meta = }])'

---Receive every frame of one message; with `meta = true`, also the
---metadata of the message, as socket:recv() gives it.
---@param opts? number|zmq.RecvOpts
---@return string[]|nil parts
---@return zmq.Error|table<string, string>|nil err_or_meta
function Socket:recv_multipart(opts)
    local ud = sock_ud(self, RECV_MP_USAGE)
    local timeout, meta = recv_args(opts, RECV_MP_USAGE)
    local parts = {}
    local m
    repeat
        -- The frames of a message come together: only the first one waits.
        local size, err = recv_frame(ud, timeout)
        if size == nil then
            return nil, err
        end
        if meta and m == nil then
            m = frame_meta(ud, meta)
        end
        parts[#parts + 1] = take_frame(ud, size)
    until F.rmore(ud) == 0
    return parts, m
end

---@param op string
---@param usage string
---@return fun(self: zmq.Socket, endpoint: string): true|nil, zmq.Error?
local function endpoint_method(op, usage)
    local c = lib[op]
    local zop = 'zmq_' .. op
    ---@param self zmq.Socket
    ---@param endpoint string
    ---@return true|nil ok
    ---@return zmq.Error? err
    local function method(self, endpoint)
        local ud = sock_ud(self, usage)
        if type(endpoint) ~= 'string' then
            usage_error(2, 'Usage: %s: endpoint must be a string', usage)
        end
        local ok, code = c(ud, endpoint)
        if not ok then
            return fail(zop, code)
        end
        return true
    end
    return method
end

---@param endpoint string "tcp://127.0.0.1:5555", "tcp://*:*", "inproc://name", ...
---@return true|nil ok
---@return zmq.Error? err
Socket.bind = endpoint_method('bind', 'socket:bind(endpoint)')

---@param endpoint string
---@return true|nil ok
---@return zmq.Error? err
Socket.unbind = endpoint_method('unbind', 'socket:unbind(endpoint)')

---@param endpoint string
---@return true|nil ok
---@return zmq.Error? err
Socket.disconnect = endpoint_method('disconnect', 'socket:disconnect(endpoint)')

local CONNECT_USAGE = 'socket:connect(endpoint[, timeout])'
local c_connect = endpoint_method('connect', CONNECT_USAGE)
local CONNECT_TIMEOUT = SOCKET_OPTIONS.connect_timeout

---Connect; `timeout` is the connect_timeout of this connection, seconds.
---@param endpoint string
---@param timeout? number
---@return true|nil ok
---@return zmq.Error? err
function Socket:connect(endpoint, timeout)
    if timeout == nil then
        return c_connect(self, endpoint)
    end
    local ud = sock_ud(self, CONNECT_USAGE)
    check_timeout(timeout, CONNECT_USAGE)
    local def = CONNECT_TIMEOUT
    local old = lib.getopt(ud, def.id, def.type)
    lib.setopt(ud, def.id, def.type, to_ms(timeout))
    local ok, err = c_connect(self, endpoint)
    if old ~= nil then
        lib.setopt(ud, def.id, def.type, old)
    end
    return ok, err
end

---Close the socket; fibers waiting on it fail with ENOTSOCK. Its queued
---messages have `linger` seconds to go, else `opts.linger`, taken now: 0
---if the context is shut down by then; a shutdown after this call does not
---change it, also while the zmq socket waits for the last waiting fiber to
---leave before it closes (with -1, the last term may then wait without
---bound). Only an explicit close or term delivers: a socket the GC
---collects drops its queue.
---@param linger? number
---@return true
function Socket:close(linger)
    local ud = sock_ud(self, 'socket:close([linger])')
    if linger ~= nil then
        if type(linger) ~= 'number' or linger ~= linger then
            usage_error(2, 'Usage: socket:close([linger]): linger must be a number')
        end
        return lib.close(ud, to_ms(linger))
    end
    return lib.close(ud)
end

---@return boolean
function Socket:is_closed()
    return lib.is_closed(sock_ud(self, 'socket:is_closed()'))
end

---@class zmq.Monitor
---@field package [1] zmq.Socket the pair socket the events come to
---@field package target zmq.Socket the socket watched
local Monitor = {}

local monitor_mt = {
    __index = Monitor,
    __tostring = function() return 'zmq.monitor' end,
}

local EVENT_NAMES = {}
for name, value in pairs(MONITOR_EVENTS) do
    EVENT_NAMES[value] = name
end

local u16 = ffi.new('uint16_t[1]')
local u32 = ffi.new('uint32_t[1]')

local MONITOR_USAGE = 'socket:monitor([events])'

---Watch the events of the connections of the socket: an object whose
---recv() returns them, `{event = 'connected', value = <fd>, endpoint = ...}`.
---`events` names the events to watch, all by default.
---@param events? zmq.MonitorEvent[]
---@return zmq.Monitor|nil monitor
---@return zmq.Error? err
function Socket:monitor(events)
    local ud = sock_ud(self, MONITOR_USAGE)
    local mask = 0
    if events == nil then
        mask = 0xFFFF
    else
        if type(events) ~= 'table' or #events == 0 then
            usage_error(2, 'Usage: %s: events must be a non-empty array of names',
                MONITOR_USAGE)
        end
        for _, name in ipairs(events) do
            local value = MONITOR_EVENTS[name]
            if value == nil then
                usage_error(2, "zmq: unknown monitor event '%s'", tostring(name))
            end
            mask = bit.bor(mask, value)
        end
    end
    -- Unique in the process: the context may be shared with other states.
    local endpoint = ('inproc://tarantool-zmq-monitor-%d'):format(lib.unique())
    local ok, code = lib.monitor(ud, endpoint, mask)
    if not ok then
        return fail('zmq_socket_monitor', code)
    end
    local pair, err = rawget(self, 2):socket('pair', { connect = endpoint, linger = 0 })
    if pair == nil then
        lib.monitor(ud, nil, 0)
        return nil, err
    end
    return setmetatable({ pair, target = self }, monitor_mt) --[[@as zmq.Monitor]]
end

---The next event, waiting up to `timeout` seconds.
---@param timeout? number
---@return zmq.MonitorRecord|nil event
---@return zmq.Error? err
function Monitor:recv(timeout)
    if getmetatable(self) ~= monitor_mt then
        usage_error(2, 'Usage: monitor:recv([timeout])')
    end
    local parts, err = self[1]:recv_multipart(timeout)
    if parts == nil then
        return nil, err --[[@as zmq.Error]]
    end
    local head = parts[1]
    if #head < 6 then
        return fail('zmq_socket_monitor', EINVAL)
    end
    ffi.copy(u16, head, 2)
    ffi.copy(u32, head:sub(3, 6), 4)
    local event = u16[0]
    return {
        event = EVENT_NAMES[event] or event,
        value = tonumber(u32[0]),
        endpoint = parts[2],
    }
end

---Stop watching.
---@return true
function Monitor:close()
    if getmetatable(self) ~= monitor_mt then
        usage_error(2, 'Usage: monitor:close()')
    end
    local target = self.target
    if not target:is_closed() then
        lib.monitor(ud_of(target), nil, 0)
    end
    if not self[1]:is_closed() then
        self[1]:close()
    end
    return true
end

-- }}}

-- {{{ Context

---@class zmq.Context
local Context = {}

local context_mt = {
    __index = Context,
    __tostring = function(self) return tostring(self[1]) end,
}

---@param self any
---@param usage string
---@return userdata
local function ctx_ud(self, usage)
    if getmetatable(self) == context_mt then
        return rawget(self, 1) --[[@as userdata]]
    end
    return usage_error(3, 'Usage: %s', usage)
end

---@param value any
---@param name string
---@param usage string
---@return string[]
local function string_list(value, name, usage)
    if type(value) == 'string' then
        return { value }
    end
    if type(value) ~= 'table' then
        usage_error(4, 'Usage: %s: %s must be a string or an array of them',
            usage, name)
    end
    for i, v in ipairs(value) do
        if type(v) ~= 'string' then
            usage_error(4, 'Usage: %s: %s[%d] must be a string', usage, name, i)
        end
    end
    return value
end

local SOCKET_USAGE = 'context:socket(type[, options])'

-- Keys of the options of context:socket() that are not socket options.
local SOCKET_ACTIONS = { bind = true, connect = true, subscribe = true }

---Open a socket. `opts` are socket options to set, plus `bind`,
---`connect` and `subscribe`: an endpoint (a prefix) or an array of them.
---Fails, closing the socket, when a bind or a connect does.
---@param stype zmq.SocketType
---@param opts? zmq.SocketOpts
---@return zmq.Socket|nil socket
---@return zmq.Error? err
function Context:socket(stype, opts)
    local ud = ctx_ud(self, SOCKET_USAGE)
    if type(stype) ~= 'string' then
        usage_error(2, 'Usage: %s: type must be a string', SOCKET_USAGE)
    end
    local typeno = SOCKET_TYPES[stype:lower()]
    if typeno == nil then
        usage_error(2, "zmq: unknown socket type '%s'", stype)
    end
    check_opts_table(opts, SOCKET_USAGE)
    opts = opts or {}

    -- Validate everything before the socket exists.
    local binds = opts.bind and string_list(opts.bind, 'bind', SOCKET_USAGE)
    local connects = opts.connect and
        string_list(opts.connect, 'connect', SOCKET_USAGE)
    local settings = {
        { socket_setting('linger', opts.linger or lib.ctx_linger(ud), 2) },
    }
    for name, value in pairs(opts) do
        if not SOCKET_ACTIONS[name] and name ~= 'linger' then
            settings[#settings + 1] = { socket_setting(name, value, 2) }
        end
    end
    if opts.subscribe then
        for _, prefix in ipairs(string_list(opts.subscribe, 'subscribe',
                                            SOCKET_USAGE)) do
            settings[#settings + 1] = { socket_setting('subscribe', prefix, 2) }
        end
    end

    local sud, code = lib.ctx_socket(ud, typeno)
    if sud == nil then
        return fail('zmq_socket', code)
    end
    local sock = setmetatable({ sud, self, opts = setmetatable({ sud }, socket_opts_mt) },
        socket_mt) --[[@as zmq.Socket]]
    for _, s in ipairs(settings) do
        local def, key, value = s[1], s[2], s[3]
        local ok, scode = lib.setopt(sud, def.id, def.type, value)
        if not ok then
            lib.close(sud, 0)
            usage_error(2, "zmq: setting socket option '%s': %s", key,
                strerror(scode))
        end
    end
    for _, endpoint in ipairs(binds or {}) do
        local bound, err = sock:bind(endpoint)
        if not bound then
            lib.close(sud, 0)
            return nil, err
        end
    end
    for _, endpoint in ipairs(connects or {}) do
        local connected, err = sock:connect(endpoint)
        if not connected then
            lib.close(sud, 0)
            return nil, err
        end
    end
    return sock
end

---Close the sockets of this thread in the context and stop the proxy
---threads made of them, then let the context go: when no other thread
---uses it, wait (yielding) for the queued messages to go, at most `linger`
---seconds if given (else as the sockets have it: `opts.linger`; 0 for a
---socket that saw a shutdown of the context), and free it. `linger` is for
---the sockets this call closes: one closed before keeps the linger its
---close took, and the wait is for that too (without bound with -1). A fiber
---cancelled meanwhile completes the term, then raises FiberIsCancelled.
---@param linger? number
---@return true
function Context:term(linger)
    local ud = ctx_ud(self, 'context:term([linger])')
    if linger ~= nil and (type(linger) ~= 'number' or linger ~= linger) then
        usage_error(2, 'Usage: context:term([linger]): linger must be a number')
    end
    if linger ~= nil then
        lib.ctx_term(ud, to_ms(linger))
    else
        lib.ctx_term(ud)
    end
    fiber.testcancel()
    return true
end

---zmq_ctx_shutdown: the waits on its sockets fail with ETERM, in every
---thread that uses the context, and a socket closed from now on closes
---with linger 0, dropping its queue. A socket whose close (close(), term(),
---proxy:stop()) took its linger before keeps it: the shutdown does not cut
---that wait short. Its name is free from now on.
---@return true|nil ok
---@return zmq.Error? err
function Context:shutdown()
    local ok, code = lib.ctx_shutdown(ctx_ud(self, 'context:shutdown()'))
    if not ok then
        return fail('zmq_ctx_shutdown', code)
    end
    return true
end

---@return boolean
function Context:is_closed()
    return lib.ctx_is_closed(ctx_ud(self, 'context:is_closed()'))
end

local CONTEXT_USAGE = 'zmq.context([options])'

---Create a context, or open the one of `opts.name` that the process has:
---a named context is shared by every thread (Lua state) of the process.
---`opts` are context options (io_threads, max_sockets, ipv6, ...),
---`linger`, the linger of its new sockets, seconds (1 by default; -1 waits
---forever), and `name`. The options of a named context are those of the
---context, for every thread: a new one gets them before any other thread
---can open it, an existing one has them set again.
---@param opts? zmq.ContextOpts
---@return zmq.Context
local function context(opts)
    check_opts_table(opts, CONTEXT_USAGE)
    opts = opts or {}
    local linger, name = opts.linger, opts.name
    -- NaN and the infinities fail; lib.context checks again.
    if linger ~= nil and (type(linger) ~= 'number' or not (linger == -1 or
            (linger >= 0 and linger <= LINGER_MAX))) then
        usage_error(2, 'Usage: %s: linger must be a number: -1 or finite >= 0',
            CONTEXT_USAGE)
    end
    -- The registry of lib.c compares C strings: no NUL in a name.
    if name ~= nil and (type(name) ~= 'string' or name == '' or
            name:find('\0', 1, true)) then
        usage_error(2, 'Usage: %s: name must be a non-empty string without NUL',
            CONTEXT_USAGE)
    end
    -- Validated before the context exists; lib.context sets them.
    local settings, keys = {}, {}
    for key, value in pairs(opts) do
        if key ~= 'linger' and key ~= 'name' then
            local def, k = option_def(CONTEXT_OPTIONS, key, 'context', 2)
            if not def.writable then
                usage_error(2, "zmq: context option '%s' is read-only", k)
            end
            settings[#settings + 1] = def.id
            settings[#settings + 1] = to_option(def, k, value, 2)
            keys[#keys + 1] = k
        end
    end
    local ud, code, index = lib.context(name, settings, linger, DEFAULT_LINGER)
    if ud == nil then
        if index ~= nil then
            usage_error(2, "zmq: setting context option '%s': %s",
                keys[index], strerror(code))
        end
        error(zmq_error('zmq_ctx_new', code), 2)
    end
    return setmetatable({ ud, name = name,
        opts = setmetatable({ ud }, context_opts_mt) }, context_mt) --[[@as zmq.Context]]
end

---@type zmq.Context?
local default_ctx

---@param ctx zmq.Context
---@return boolean
local function is_shut_down(ctx)
    local info = lib.ctx_info(ud_of(ctx))
    return info ~= nil and info.shut_down
end

---The context of zmq.socket(): the context named "default", which every
---thread of the process shares, opened by the first call in each thread
---(again after it is terminated here or shut down anywhere).
---@return zmq.Context
local function default_context()
    local ctx = default_ctx
    if ctx ~= nil and not ctx:is_closed() and not is_shut_down(ctx) then
        return ctx
    end
    local new = context({ name = 'default' })
    default_ctx = new
    return new
end

-- }}}

-- {{{ Poll and proxy

local EVENTS = SOCKET_OPTIONS.events

---Whether the socket has a message to receive; nil and the errno when
---ZMQ_EVENTS fails (ETERM: the context is shut down).
---@param sock zmq.Socket
---@return boolean|nil readable
---@return integer? code
local function readable(sock)
    local ud = ud_of(sock)
    -- Closed while poll() waited: a failure of poll(), as of a recv.
    if lib.is_closed(ud) then
        return nil, ENOTSOCK
    end
    local ev, code = lib.getopt(ud, EVENTS.id, EVENTS.type)
    if ev == nil then
        return nil, code
    end
    return bit.band(ev --[[@as integer]], POLLIN) ~= 0 -- an int option
end

local POLL_USAGE = 'zmq.poll(sockets[, timeout])'

---Wait until any of `sockets` may have become readable, or `deadline`.
---A fiber waits for one fd only: a waiter fiber for each socket.
---
---Each waiter checks its socket itself before it waits, with no yield
---in between (lib.wait reads ZMQ_EVENTS first): between the checks of
---poll() and the start of a waiter other fibers may run and consume the
---edge of ZMQ_FD; a call of another fiber after that wakes the waiter
---(notify() in lib/wait.c). The waiters always end by the deadline (sock_wait
---in lib/wait.c), or by cancellation, which this function does to those left
---in any case, its own cancellation included.
---Returns the errno of a wait that failed otherwise (ETERM), if any.
---@param sockets zmq.Socket[]
---@param deadline number
---@return integer? code
local function wait_any(sockets, deadline)
    local cond = fiber.cond()
    local waiters = {}
    local failure
    for i, s in ipairs(sockets) do
        waiters[i] = fiber.new(function()
            -- Raises when the socket is closed before this fiber runs:
            -- ENOTSOCK as when it is closed while the fiber waits.
            local ok, wok, code = pcall(c_wait, ud_of(s), deadline, POLLIN, 0)
            if not ok then
                failure = failure or ENOTSOCK
            elseif not wok and code ~= ETIMEDOUT and code ~= ECANCELED then
                failure = failure or code
            end
            cond:signal()
        end)
    end
    -- An early wake-up of the event loop can leave the deadline in the
    -- past by now: cond:wait() takes no negative timeout.
    local ok, err = pcall(cond.wait, cond,
        math.max(0, deadline - clock.monotonic()))
    for _, f in ipairs(waiters) do
        if f:status() ~= 'dead' then
            f:cancel()
        end
    end
    if not ok then
        error(err, 0)
    end
    return failure --[[@as integer?]]
end

---Wait until any of `sockets` has a message to receive, at most `timeout`
---seconds: the array of those that have one, empty on timeout; nil and
---the error when a socket fails (ETERM: its context is shut down;
---ENOTSOCK: it is closed meanwhile). A socket closed already raises.
---@param sockets zmq.Socket[]
---@param timeout? number
---@return zmq.Socket[]|nil ready
---@return zmq.Error? err
local function poll(sockets, timeout)
    if type(sockets) ~= 'table' or #sockets == 0 then
        usage_error(2, 'Usage: %s: sockets must be a non-empty array', POLL_USAGE)
    end
    for i, s in ipairs(sockets) do
        if getmetatable(s) ~= socket_mt then
            usage_error(2, 'Usage: %s: sockets[%d] must be a socket', POLL_USAGE, i)
        end
    end
    check_timeout(timeout, POLL_USAGE)
    for _, s in ipairs(sockets) do
        if lib.is_closed(ud_of(s)) then
            error('zmq: socket is closed', 2)
        end
    end
    local deadline = deadline_of(timeout)
    while true do
        local ready = {}
        for _, s in ipairs(sockets) do
            local yes, code = readable(s)
            if yes == nil then
                return fail('zmq_poll', code)
            end
            if yes then
                ready[#ready + 1] = s
            end
        end
        if #ready > 0 or clock.monotonic() >= deadline then
            return ready
        end
        -- A failure of the wait other than these is returned: going round
        -- would not yield (the wait fails at once again).
        local code
        if #sockets == 1 then
            -- readable() was the call into the socket right before: the
            -- fiber can wait for ZMQ_FD itself.
            local ok
            ok, code = c_wait(ud_of(sockets[1] --[[@as zmq.Socket]]),
                deadline, POLLIN, 0)
            if ok or code == ETIMEDOUT or code == ECANCELED then
                code = nil
            end
        else
            code = wait_any(sockets, deadline)
        end
        if code ~= nil then
            return fail('zmq_poll', code)
        end
        -- c_wait() fails at once in a cancelled fiber: do not spin.
        fiber.testcancel()
    end
end

---Forward the messages of `frontend` to `backend` and back, and copy each
---to `capture` if given, until one of them fails or is closed. Runs in the
---calling fiber: start it in a fiber of its own.
---@param frontend zmq.Socket
---@param backend zmq.Socket
---@param capture? zmq.Socket
---@return nil
---@return zmq.Error err
local function proxy(frontend, backend, capture)
    for _, s in ipairs({ frontend, backend, capture }) do
        if getmetatable(s) ~= socket_mt then
            usage_error(2, 'Usage: zmq.proxy(frontend, backend[, capture])')
        end
    end
    local pair = { frontend, backend }
    while true do
        local ready, perr = poll(pair)
        if ready == nil then
            return nil, perr --[[@as zmq.Error]]
        end
        for _, s in ipairs(ready) do
            local other = s == frontend and backend or frontend
            local parts, err = s:recv_multipart(0)
            if parts ~= nil then
                if capture ~= nil then
                    capture:send_multipart(parts, 0)
                end
                local ok, serr = other:send_multipart(parts)
                if not ok then
                    return nil, serr --[[@as zmq.Error]]
                end
            elseif err.code ~= ETIMEDOUT then
                return nil, err --[[@as zmq.Error]]
            end
        end
    end
end

---@class zmq.ProxyThread
---@field package [1] userdata the zmq.lib proxy: it keeps the context alive
local ProxyThread = {}

local proxy_thread_mt = {
    __index = ProxyThread,
    __tostring = function(self) return tostring(self[1]) end,
}

---@param self any
---@param usage string
---@return userdata
local function proxy_ud(self, usage)
    if getmetatable(self) == proxy_thread_mt then
        return rawget(self, 1) --[[@as userdata]]
    end
    return usage_error(3, 'Usage: %s', usage)
end

local PROXY_THREAD_USAGE = 'zmq.proxy_thread(frontend, backend[, capture])'

---Forward the messages of `frontend` to `backend` and back, and copy each
---to `capture` if given, in a native thread of its own: no fiber, no event
---loop is involved. The sockets are the thread's from now on: their
---objects are closed. They must be of one context, and no fiber may wait
---on them, nor be REQ or REP sockets (use ROUTER and DEALER). A message
---goes when its destination takes it, its frames
---together; the capture never holds the proxy up: a message it does not
---take is dropped from it (stats().capture_dropped).
---@param frontend zmq.Socket
---@param backend zmq.Socket
---@param capture? zmq.Socket
---@return zmq.ProxyThread|nil proxy
---@return zmq.Error? err
local function proxy_thread(frontend, backend, capture)
    if getmetatable(frontend) ~= socket_mt or getmetatable(backend) ~= socket_mt
            or (capture ~= nil and getmetatable(capture) ~= socket_mt) then
        usage_error(2, 'Usage: %s', PROXY_THREAD_USAGE)
    end
    local pud, code = lib.proxy(ud_of(frontend), ud_of(backend),
        capture ~= nil and ud_of(capture --[[@as zmq.Socket]]) or nil)
    if pud == nil then
        return fail('zmq_proxy', code)
    end
    return setmetatable({ pud }, proxy_thread_mt) --[[@as zmq.ProxyThread]]
end

---Stop forwarding, between messages; they queue in the sockets (up to
---their HWM). Raises when the proxy is stopped.
---@return true
function ProxyThread:pause()
    return lib.proxy_command(proxy_ud(self, 'proxy:pause()'), 'pause')
end

---Forward again. Raises when the proxy is stopped.
---@return true
function ProxyThread:resume()
    return lib.proxy_command(proxy_ud(self, 'proxy:resume()'), 'resume')
end

---The counters of the proxy, also once it is stopped: frames and bytes
---of each socket, and the messages the capture dropped.
---@return zmq.ProxyStats
function ProxyThread:stats()
    local v1, v2, v3, v4, v5, v6, v7, v8, v9 =
        lib.proxy_stats(proxy_ud(self, 'proxy:stats()'))
    return {
        frontend = { messages_in = v1, bytes_in = v2, messages_out = v3,
            bytes_out = v4 },
        backend = { messages_in = v5, bytes_in = v6, messages_out = v7,
            bytes_out = v8 },
        capture_dropped = v9,
    }
end

---Stop the proxy and wait (yielding, never blocking the thread) until its
---thread ends; it closes the sockets with the linger each had when it was
---handed over (0 if the context is shut down by then, or if the proxy
---ended by itself on an error). A shutdown after the thread took the
---linger does not change it. Fails with the error
---that ended the proxy before, if any (ETERM: the context was shut down),
---or ECANCELED: the proxy stops all the same, stop() again waits for it.
---@return true|nil ok
---@return zmq.Error? err
function ProxyThread:stop()
    local ok, code, op = lib.proxy_stop(proxy_ud(self, 'proxy:stop()'))
    if not ok then
        return fail(op or 'zmq_proxy', code)
    end
    return true
end

---Whether the thread still runs: false once stopped, or ended by a
---failure.
---@return boolean
function ProxyThread:is_running()
    return lib.proxy_is_running(proxy_ud(self, 'proxy:is_running()'))
end

-- }}}

-- {{{ CURVE

---A new CURVE key pair, Z85.
---@return string|nil public
---@return string|zmq.Error secret_or_err
local function curve_keypair()
    local public, secret = lib.curve_keypair()
    if public == nil then
        return fail('zmq_curve_keypair', secret --[[@as integer]])
    end
    return public, secret --[[@as string]]
end

---The CURVE public key of a secret one, Z85.
---@param secret string
---@return string|nil public
---@return zmq.Error? err
local function curve_public(secret)
    if type(secret) ~= 'string' then
        usage_error(2, 'Usage: zmq.curve_public(secret): secret must be a string')
    end
    local public, code = lib.curve_public(secret)
    if public == nil then
        return fail('zmq_curve_public', code)
    end
    return public
end

---Z85 of `data`, whose length is a multiple of 4.
---@param data string
---@return string
local function z85_encode(data)
    if type(data) ~= 'string' then
        usage_error(2, 'Usage: zmq.z85_encode(data): data must be a string')
    end
    return lib.z85_encode(data)
end

---The data of Z85 `text`, whose length is a multiple of 5.
---@param text string
---@return string|nil data
---@return zmq.Error? err
local function z85_decode(text)
    if type(text) ~= 'string' then
        usage_error(2, 'Usage: zmq.z85_decode(text): text must be a string')
    end
    local data, code = lib.z85_decode(text)
    if data == nil then
        return fail('zmq_z85_decode', code)
    end
    return data
end

-- }}}

-- zmq/_version.lua is what tt package build generates.
local ok_version, version = pcall(require, 'zmq._version')

---Open a socket of the default context.
---@param stype zmq.SocketType
---@param opts? zmq.SocketOpts
---@return zmq.Socket|nil socket
---@return zmq.Error? err
local function socket(stype, opts)
    return default_context():socket(stype, opts)
end

-- With the methods of zmq/sugar.lua: codecs, messages(), serve(), zmq.rpc.
return require('zmq.sugar').install({
    ---The version of the module.
    _VERSION = ok_version and type(version) == 'table' and version.version or nil,
    ---The version of libzmq the module runs with.
    libzmq_version = lib.version(),
    context = context,
    default_context = default_context,
    socket = socket,
    poll = poll,
    proxy = proxy,
    proxy_thread = proxy_thread,
    ---A named channel of the process, for fibers and threads: see
    ---zmq/channel.lua.
    channel = require('zmq.channel').channel,
    ---Authentication of the connections of a context: zmq.auth.zap(), a ZAP
    ---handler (zmq/auth.lua).
    auth = require('zmq.auth'),
    curve_keypair = curve_keypair,
    curve_public = curve_public,
    z85_encode = z85_encode,
    z85_decode = z85_decode,
    ---zmq_strerror of an errno.
    strerror = lib.strerror,
    ---zmq_has: whether libzmq supports a capability ("curve", "ipc", ...).
    has = lib.has,
    socket_types = SOCKET_TYPES,
    socket_options = SOCKET_OPTIONS,
    context_options = CONTEXT_OPTIONS,
    monitor_events = MONITOR_EVENTS,
}, Socket, Context)

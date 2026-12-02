-- zmq.channel: named channels between the fibers and the threads (Lua
-- states) of the process, over inproc:// of a private context and a
-- broker in a native thread of each channel (zmq/lib/channel.c).
--
--   local ch = zmq.channel('jobs')            -- in tx and in a thread
--   ch:put({ id = 1 })                        -- one thread
--   local job = ch:get()                      -- another
--
-- Channels of one name are one channel in every Lua state of the process.
-- A state has one set of sockets of a channel, shared by its handles and
-- fibers and made on first use: a PUSH for put (queue, broadcast: latest
-- puts into the channel itself), a PULL (queue) or a SUB (broadcast,
-- latest) for get. The state keeps them while the channel
-- lives: a handle that is collected loses nothing. It lets them go once
-- the channel is closed and drained and it has nothing more of it to get:
-- when a get sees the end, or once no handle is left (see watch()).
--
-- close() is Go-style: it closes the channel for sending, in every state;
-- what was put before is still got, then get() fails with EPIPE. A channel
-- lives until it is closed and drained, handles or not; then its name is
-- free.

local ffi = require('ffi')
local errno = require('errno')
local clock = require('clock') --[[@as {monotonic: fun(): number}]]
local bit = require('bit') --[[@as zmq.bit]]
local codec = require('zmq.codec')

---@type zmq.lib
local lib = require('zmq.lib')

local EAGAIN, EPIPE, ENOTSOCK = errno.EAGAIN, errno.EPIPE, errno.ENOTSOCK
local ETIMEDOUT = errno.ETIMEDOUT

-- lib.chan_state(): the flags of a channel.
local CLOSED, DRAINED = 1, 2
-- What a fiber waits for (lib.chan_wait).
local POLLIN, POLLOUT = 1, 2
-- The kind byte of a frame: a value, or the welcome of the broker.
local KIND_DATA, KIND_WELCOME = string.byte('d'), string.byte('w')
-- The data of a frame bigger than this is freed once copied out.
local RELEASE_SIZE = 64 * 1024
local FOREVER = 1 / 0
-- The bound of size and prefetch: libzmq 4.3.5 makes the HWM of an inproc
-- pipe the sum of the HWMs of both ends, as an int (the other end has 1
-- here, or a size or a prefetch).
local MAX_COUNT = 2 ^ 30

local DEFAULT_MODE, DEFAULT_SIZE, DEFAULT_CODEC = 'queue', 1000, 'msgpack'
local DEFAULT_PREFETCH = 100

local MODES = { queue = true, broadcast = true, latest = true }
local CODECS = { msgpack = true, raw = true }
local OPTIONS = { mode = true, size = true, codec = true, prefetch = true }

local SOCKET_TYPES = lib.socket_types --[[@as table<string, integer>]]
local SOCKET_OPTIONS = lib.socket_options

local F = {
    put = ffi.cast('int (*)(void *, void *, const char *, size_t)',
        lib.ffi.chan_put),
    recv = ffi.cast('int64_t (*)(void *)', lib.ffi.recv),
    rdata = ffi.cast('const char *(*)(void *)', lib.ffi.rdata),
    rrelease = ffi.cast('void (*)(void *)', lib.ffi.rrelease),
}

---@alias zmq.ChannelMode "queue"|"broadcast"|"latest"
---@alias zmq.ChannelCodec "msgpack"|"raw"

---The options of zmq.channel().
---@class zmq.ChannelOpts
---@field mode? zmq.ChannelMode "queue" (the default): each value to one consumer; "broadcast": to every subscribed consumer; "latest": a consumer gets the newest value
---@field size? integer the approximate capacity per producer thread (and per subscriber with broadcast), 1 to 2^30; 1000 by default, ignored with latest
---@field codec? zmq.ChannelCodec "msgpack" (the default): any value msgpack encodes; "raw": strings
---@field prefetch? integer queue: the values a thread takes ahead of its get() calls, 1 to 2^30; 100 by default, set by the first open in the thread

-- {{{ Errors

---@param level integer
---@param fmt string
---@param ... any
---@return never
local function usage_error(level, fmt, ...)
    error(fmt:format(...), level + 1)
end

---@param op string
---@param code integer?
---@return nil
---@return zmq.Error err
local function fail(op, code)
    return nil, box.error.new({
        type = 'ZMQError',
        reason = op .. ': ' .. lib.strerror(code --[[@as integer]]),
        code = code,
        op = op,
    }) --[[@as zmq.Error]]
end

---The end of a closed channel: everything put before the close is got.
---@param op string
---@return nil
---@return zmq.Error err
local function drained_error(op)
    return nil, box.error.new({
        type = 'ZMQError',
        reason = op .. ': channel is closed',
        code = EPIPE,
        op = op,
    }) --[[@as zmq.Error]]
end

---@param timeout any
---@param usage string
local function check_timeout(timeout, usage)
    if timeout ~= nil and (type(timeout) ~= 'number' or not (timeout >= 0)) then
        usage_error(3, 'Usage: %s: timeout must be a number >= 0', usage)
    end
end

---@param timeout number?
---@return number
local function deadline_of(timeout)
    if timeout == nil then
        return FOREVER
    end
    return clock.monotonic() + timeout
end

-- }}}

-- {{{ The channel in this state

---The part of a channel in this Lua state: its sockets, shared by the
---handles and fibers of the state.
---@class zmq.ChannelLocal
---@field ud userdata the reference of this state to the channel (lib.chan_open)
---@field name string
---@field mode zmq.ChannelMode
---@field size integer
---@field codec zmq.ChannelCodec
---@field prefetch integer
---@field id integer the endpoints of the broker are named after it
---@field raw boolean
---@field latest boolean
---@field seen integer latest: the version of the value got last here
---@field push userdata? the PUSH of put, once made (not with latest)
---@field rsock userdata? the PULL or SUB of get, once made
---@field subscribed boolean the SUB has had the welcome of the broker
---@field pending string[] values received while waiting for the welcome
---@field phead integer the first of pending
---@field ptail integer the last of pending
---@field handles integer the handles of it not collected yet

-- The private context of the channels, for this state (lib.chan_context).
---@type userdata?
local ctx_ud

-- The channels of this state, by name. Strong: the sockets live as long
-- as the channel, whatever the handles.
---@type table<string, zmq.ChannelLocal>
local locals = {}

-- The channels of this state with no handle left: let go once drained,
-- looked at on every cycle of the garbage collector (watch()).
---@type table<zmq.ChannelLocal, true>
local orphans = {}

---A socket of the private context, with options set and connected to
---endpoints of the broker (lib.chan_connect: EPIPE once it is drained).
---@param att zmq.ChannelLocal
---@param stype string a socket type: "push", "pull", "sub"
---@param settings (string|integer)[] option names and values
---@param endpoints ("in"|"out"|"ctl")[]
---@return userdata|nil socket
---@return integer? code
local function new_socket(att, stype, settings, endpoints)
    if ctx_ud == nil then
        local ud, code = lib.chan_context()
        if ud == nil then
            return nil, code
        end
        ctx_ud = ud
    end
    local s, code = lib.ctx_socket(ctx_ud --[[@as userdata]],
        SOCKET_TYPES[stype])
    if s == nil then
        return nil, code
    end
    for i = 1, #settings, 2 do
        local def = SOCKET_OPTIONS[settings[i] --[[@as string]]]
        local ok, scode = lib.setopt(s, def.id, def.type,
            settings[i + 1] --[[@as string|integer]])
        if not ok then
            lib.close(s, 0)
            return nil, scode
        end
    end
    for _, ep in ipairs(endpoints) do
        local ok, ccode = lib.chan_connect(att.ud, s, ep)
        if not ok then
            lib.close(s, 0)
            return nil, ccode
        end
    end
    return s
end

---The PUSH of put (queue, broadcast), made on first use.
---@param att zmq.ChannelLocal
---@return userdata|nil socket
---@return integer? code
local function make_push(att)
    local settings = { 'sndhwm', att.size }
    local s, code = new_socket(att, 'push', settings, { 'in' })
    if s == nil then
        return nil, code --[[@as integer?]]
    end
    att.push = s
    return s
end

---The socket of get, made on first use: a PULL taking `prefetch` values
---ahead (queue), a SUB of `size` values (broadcast) or of the ticks of new
---values (latest: the value is in the channel, lib.chan_latest). It
---connects to ctl too, whose end wakes it (lib/channel.c), and before
---out: once out is connected, the broker may send this socket the last
---values and end, so nothing fails after that connect (the socket would be
---closed with them). No ZMQ_CONFLATE: see lib/channel.c.
---@param att zmq.ChannelLocal
---@return userdata|nil socket
---@return integer? code
local function make_rsock(att)
    local stype, settings
    if att.mode == 'queue' then
        stype, settings = 'pull', { 'rcvhwm', att.prefetch }
    elseif att.latest then
        stype, settings = 'sub', { 'rcvhwm', 1, 'subscribe', '' }
    else
        stype, settings = 'sub', { 'rcvhwm', att.size, 'subscribe', '' }
    end
    local s, code = new_socket(att, stype, settings, { 'ctl', 'out' })
    if s == nil then
        return nil, code --[[@as integer?]]
    end
    att.rsock = s
    return s
end

---@param att zmq.ChannelLocal
---@return boolean
local function is_drained(att)
    return bit.band(lib.chan_state(att.ud), DRAINED) ~= 0
end

---Whether a handle of this state can still get something of a channel,
---socket or not: latest, a value newer than the one got last (by its
---version: the value itself may be big to copy out); queue and broadcast,
---values taken ahead into the socket of this state.
---@param att zmq.ChannelLocal
---@return boolean
local function readable(att)
    if att.latest then
        return lib.chan_version(att.ud) > att.seen
    end
    if att.phead <= att.ptail then
        return true
    end
    local s = att.rsock
    if s == nil then
        return false
    end
    local def = SOCKET_OPTIONS.events
    local ev = lib.getopt(s, def.id, def.type)
    return ev ~= nil and bit.band(ev --[[@as integer]], POLLIN) ~= 0
end

---Let a channel go in this state: close its sockets (the fibers waiting
---on them see the end) and release the reference. Its handles see the
---channel closed and drained.
---@param att zmq.ChannelLocal
local function release(att)
    if locals[att.name] == att then
        locals[att.name] = nil
    end
    orphans[att] = nil
    local push, rsock = att.push, att.rsock
    att.push, att.rsock = nil, nil
    if push ~= nil and not lib.is_closed(push) then
        lib.close(push, 0)
    end
    if rsock ~= nil and not lib.is_closed(rsock) then
        lib.close(rsock, 0)
    end
    lib.chan_release(att.ud)
end

---What this state keeps of a drained channel; every path that lets one go
---comes here. Its name, for zmq.channel() to get the rest: while it is
---readable() and this state gets from it (has its socket: what it took
---ahead, or the newest value it subscribed to); else zmq.channel() of the
---name opens a new one. The channel itself: while it keeps its name, or
---while it is readable() and a handle lives (the newest value of latest,
---which get() takes with no socket). Then it is let go.
---@param att zmq.ChannelLocal
local function retire(att)
    local rest = readable(att)
    if not (rest and att.rsock ~= nil) then
        if locals[att.name] == att then
            locals[att.name] = nil
        end
        orphans[att] = nil
    end
    if not rest or (att.handles == 0 and locals[att.name] ~= att) then
        release(att)
    end
end

---Retire the channels of this state that are drained.
local function sweep()
    for _, att in pairs(locals) do
        if is_drained(att) then
            retire(att)
        end
    end
end

-- A finalizer runs on the next cycle of the garbage collector.
---@type boolean
local watching = false

---Look at the channels with no handle left on every cycle of the garbage
---collector while there are any: a state that drops its handles and does
---nothing more with channels lets them go once they are drained (but
---keeps what it has to get, until a zmq.channel() of the name gets it).
local function watch()
    if watching then
        return
    end
    watching = true
    ffi.gc(ffi.new('char[1]'), function()
        watching = false
        for att in pairs(orphans) do
            if is_drained(att) then
                retire(att)
            end
        end
        if next(orphans) ~= nil then
            watch()
        end
    end)
end

---The finalizer of a handle.
---@param att zmq.ChannelLocal
local function handle_gone(att)
    att.handles = att.handles - 1
    if att.handles > 0 then
        return
    end
    if locals[att.name] == att then
        orphans[att] = true
        watch()
    else
        -- Neither a handle nor its name: nothing can get from it.
        release(att)
    end
end

---The end of a closed and drained channel, seen by a get or a subscribe
---(which may leave a value for get: see retire()).
---@param att zmq.ChannelLocal
---@param op string
---@return nil
---@return zmq.Error err
local function ended(att, op)
    retire(att)
    return drained_error(op)
end

-- }}}

-- {{{ Channel

---A handle of a channel; any number of them, in any thread.
---@class zmq.Channel
---@field package [1] zmq.ChannelLocal
---@field package [2] ffi.cdata* its finalizer counts the handles
---@field name string
---@field mode zmq.ChannelMode
---@field size integer
---@field codec zmq.ChannelCodec
local Channel = {}

local channel_mt = {
    __index = Channel,
    __tostring = function(self)
        return ('zmq.channel: %s (%s)%s'):format(self.name, self.mode,
            Channel.is_closed(self) and ' (closed)' or '')
    end,
}

---@param self any
---@param usage string
---@return zmq.ChannelLocal
local function local_of(self, usage)
    if getmetatable(self) == channel_mt then
        return rawget(self, 1) --[[@as zmq.ChannelLocal]]
    end
    return usage_error(3, 'Usage: %s', usage)
end

local MSGPACK = codec.msgpack --[[@as zmq.Codec]]
local mp_encode = MSGPACK.encode

---The value of a frame's payload.
---@param att zmq.ChannelLocal
---@param data string
---@return any value
---@return zmq.CodecError? err
local function decode(att, data)
    if att.raw then
        return data
    end
    return codec.decode(MSGPACK, data)
end

---The payload of the frame received last (after its kind byte).
---@param s userdata
---@param p ffi.cdata*
---@param size integer
---@return string
local function take(s, p, size)
    local data = ffi.string(p + 1, size - 1)
    if size > RELEASE_SIZE then
        F.rrelease(s)
    end
    return data
end

---The slow path of put: wait and try again. The channel closed meanwhile
---raises, in every fiber of the state that waits in put.
---@param att zmq.ChannelLocal
---@param push userdata
---@param data string
---@param timeout number?
---@param code integer the result of the first try
---@return true|nil ok
---@return zmq.Error? err
local function put_wait(att, push, data, timeout, code)
    local deadline = deadline_of(timeout)
    ---@type number
    local backoff = 0
    while true do
        if code == EPIPE or (code == ENOTSOCK and is_drained(att)) then
            if not lib.is_closed(push) then
                lib.chan_wake(push)
            end
            error('zmq: channel is closed', 2)
        end
        if code ~= EAGAIN then
            return fail('channel:put', code)
        end
        local ok, wcode = lib.chan_wait(push, att.ud, deadline, POLLOUT,
            backoff, false, CLOSED)
        if not ok then
            if wcode == ENOTSOCK then
                error('zmq: channel is closed', 2)
            end
            return fail('channel:put', wcode)
        end
        backoff = wcode --[[@as number]]
        code = F.put(att.ud, push, data, #data)
        if code == 0 then
            return true
        end
    end
end

---The first put of the state: make its PUSH.
---@param att zmq.ChannelLocal
---@param data string
---@param timeout number?
---@return true|nil ok
---@return zmq.Error? err
local function put_first(att, data, timeout)
    if bit.band(lib.chan_state(att.ud), CLOSED) ~= 0 then
        -- put() tail-calls this: level 2 is its caller.
        error('zmq: channel is closed', 2)
    end
    local push, code = make_push(att)
    if push == nil then
        if code == EPIPE then
            error('zmq: channel is closed', 2)
        end
        return fail('channel:put', code)
    end
    code = F.put(att.ud, push, data, #data)
    if code == 0 then
        return true
    end
    return put_wait(att, push, data, timeout, code --[[@as integer]])
end

local PUT_USAGE = 'channel:put(value[, timeout])'

---Put a value. A queue or a broadcast channel waits while it is full
---(queue: no consumer takes; broadcast: the broker is behind), at most
---`timeout` seconds; latest never waits. Raises "zmq: channel is closed"
---once the channel is closed, also in a fiber that waits in put then; a
---value that put returned true for is delivered. nil and a value the codec
---cannot encode raise.
---@param value any
---@param timeout? number
---@return true|nil ok
---@return zmq.Error? err ETIMEDOUT, ECANCELED
function Channel:put(value, timeout)
    local att = local_of(self, PUT_USAGE)
    if value == nil then
        usage_error(2, 'Usage: %s: value must not be nil', PUT_USAGE)
    end
    check_timeout(timeout, PUT_USAGE)
    local data
    if att.raw then
        if type(value) ~= 'string' then
            usage_error(2, 'Usage: %s: a raw channel takes strings', PUT_USAGE)
        end
        data = value
    else
        data = mp_encode(value)
    end
    if att.latest then
        -- Into the channel itself, over the value before: never waits.
        local code = F.put(att.ud, nil, data, #data)
        if code == 0 then
            return true
        elseif code == EPIPE then
            error('zmq: channel is closed', 2)
        end
        return fail('channel:put', code)
    end
    local push = att.push
    if push == nil then
        return put_first(att, data, timeout)
    end
    local code = F.put(att.ud, push, data, #data)
    if code == 0 then
        return true
    end
    return put_wait(att, push, data, timeout, code --[[@as integer]])
end

---Receive from the socket of get until a value comes (with `subscribing`:
---until the welcome of the broker, or a value, which waits in pending).
---`size` is the result of a recv done already, if any.
---@param att zmq.ChannelLocal
---@param deadline number
---@param size ffi.cdata*|nil
---@param subscribing boolean
---@param op string
---@return any value true when subscribing
---@return zmq.Error|zmq.CodecError|nil err
local function pump(att, deadline, size, subscribing, op)
    local s = att.rsock --[[@as userdata]]
    ---@type number
    local backoff = 0
    while true do
        if subscribing then
            if att.subscribed then
                return true
            end
        elseif att.phead <= att.ptail then
            local data = att.pending[att.phead] --[[@as string]]
            att.pending[att.phead] = nil
            att.phead = att.phead + 1
            return decode(att, data)
        end
        if size == nil then
            size = F.recv(s)
        end
        local n = tonumber(size) --[[@as integer]]
        size = nil
        if n >= 1 then
            local p = F.rdata(s)
            local kind = p[0]
            if kind == KIND_DATA then
                att.subscribed = true
                local data = take(s, p, n)
                if not subscribing then
                    return decode(att, data)
                end
                att.ptail = att.ptail + 1
                att.pending[att.ptail] = data
                return true
            elseif kind == KIND_WELCOME then
                att.subscribed = true
            end
            -- Another kind: not of this version, skipped.
        elseif n < 0 then
            local code = -n
            if code == ENOTSOCK and is_drained(att) then
                return ended(att, op)
            end
            if code ~= EAGAIN then
                return fail(op, code)
            end
            if is_drained(att) then
                -- One more recv: what the broker sent before the flag.
                size = F.recv(s)
                if size < 0 then
                    -- The others of this state waiting here may have
                    -- lost the wake-up of ctl to these recvs.
                    lib.chan_wake(s)
                    return ended(att, op)
                end
            else
                local ok, wcode = lib.chan_wait(s, att.ud, deadline, POLLIN,
                    backoff, true, DRAINED)
                if not ok then
                    if wcode == ENOTSOCK and is_drained(att) then
                        return ended(att, op)
                    end
                    return fail(op, wcode)
                end
                backoff = wcode --[[@as number]]
            end
        end
    end
end

---The slow path of get: no socket yet, values pending, or the frame
---received was not a value.
---@param att zmq.ChannelLocal
---@param timeout number?
---@param size ffi.cdata*|nil
---@return any value
---@return zmq.Error|zmq.CodecError|nil err
local function get_slow(att, timeout, size)
    if att.rsock == nil then
        if is_drained(att) then
            return ended(att, 'channel:get')
        end
        local s, code = make_rsock(att)
        if s == nil then
            if code == EPIPE then
                return ended(att, 'channel:get')
            end
            return fail('channel:get', code)
        end
    end
    return pump(att, deadline_of(timeout), size, false, 'channel:get')
end

---get() of latest: the newest value if this state has not got it yet,
---else wait for a tick of the broker (lib/channel.c).
---@param att zmq.ChannelLocal
---@param timeout number?
---@return any value
---@return zmq.Error|zmq.CodecError|nil err
local function get_latest(att, timeout)
    local op = 'channel:get'
    local deadline = deadline_of(timeout)
    if not att.subscribed then
        -- A value in the channel is got without waiting for the
        -- subscription (the broker may be behind).
        local data, version = lib.chan_latest(att.ud, att.seen)
        if data ~= nil then
            att.seen = version --[[@as integer]]
            return decode(att, data)
        end
    end
    if not att.subscribed and not is_drained(att) then
        local s, code = att.rsock, nil
        if s == nil then
            s, code = make_rsock(att)
            if s == nil and code ~= EPIPE then
                return fail(op, code --[[@as integer?]])
            end
        end
        if s ~= nil then
            local ok, err = pump(att, deadline, nil, true, op)
            if not ok and err ~= nil and err.code ~= EPIPE then
                -- A value put while it subscribed, which no tick told.
                if err.code == ETIMEDOUT then
                    local data, version = lib.chan_latest(att.ud, att.seen)
                    if data ~= nil then
                        att.seen = version --[[@as integer]]
                        return decode(att, data)
                    end
                end
                return nil, err --[[@as zmq.Error]]
            end
        end
    end
    local s = att.rsock
    ---@type number
    local backoff = 0
    while true do
        if s ~= nil then
            -- The ticks first: one that comes after is for a value this
            -- look may miss.
            local size = F.recv(s)
            while size >= 0 do
                size = F.recv(s)
            end
            local code = -tonumber(size) --[[@as integer]]
            if code ~= EAGAIN then
                if code == ENOTSOCK and is_drained(att) then
                    return ended(att, op)
                end
                return fail(op, code)
            end
        end
        local state = lib.chan_state(att.ud)
        local data, version = lib.chan_latest(att.ud, att.seen)
        if data ~= nil then
            att.seen = version --[[@as integer]]
            return decode(att, data)
        end
        if s == nil or bit.band(state, DRAINED) ~= 0 then
            if s ~= nil then
                lib.chan_wake(s)
            end
            return ended(att, op)
        end
        local ok, wcode = lib.chan_wait(s, att.ud, deadline, POLLIN, backoff,
            true, DRAINED)
        if not ok then
            -- Closed by another getter of this state that saw the end.
            if wcode == ENOTSOCK and is_drained(att) then
                return ended(att, op)
            end
            return fail(op, wcode)
        end
        backoff = wcode --[[@as number]]
    end
end

local GET_USAGE = 'channel:get([timeout])'

---Get a value: the next one (queue: each value goes to one getter of the
---process; broadcast: every subscribed thread gets each), or the newest
---one not got yet (latest). The first get of a thread subscribes it (see
---subscribe()). Waits at most `timeout` seconds: ETIMEDOUT. Once the
---channel is closed and everything put before is got, fails with EPIPE,
---also in a fiber that waits in get then.
---@param timeout? number
---@return any value
---@return zmq.Error|zmq.CodecError|nil err ETIMEDOUT, EPIPE, ECANCELED
function Channel:get(timeout)
    local att = local_of(self, GET_USAGE)
    check_timeout(timeout, GET_USAGE)
    if att.latest then
        return get_latest(att, timeout)
    end
    local s = att.rsock
    if s == nil or att.phead <= att.ptail then
        return get_slow(att, timeout)
    end
    local size = F.recv(s)
    if size > 0 then
        local p = F.rdata(s)
        if p[0] == KIND_DATA then
            return decode(att, take(s, p, tonumber(size) --[[@as integer]]))
        end
    end
    return get_slow(att, timeout, size)
end

local SUBSCRIBE_USAGE = 'channel:subscribe([timeout])'

---Subscribe this thread (broadcast, latest): wait, at most `timeout`
---seconds, until the broker has the subscription. Values put from then on
---are got here; with latest, the newest value put before is got too. The
---first get() calls it; true at once if subscribed, and with queue.
---@param timeout? number
---@return true|nil ok
---@return zmq.Error? err ETIMEDOUT, EPIPE (closed and drained), ECANCELED
function Channel:subscribe(timeout)
    local att = local_of(self, SUBSCRIBE_USAGE)
    check_timeout(timeout, SUBSCRIBE_USAGE)
    if att.mode == 'queue' or att.subscribed then
        return true
    end
    if att.rsock == nil then
        if is_drained(att) then
            return ended(att, 'channel:subscribe')
        end
        local s, code = make_rsock(att)
        if s == nil then
            if code == EPIPE then
                return ended(att, 'channel:subscribe')
            end
            return fail('channel:subscribe', code --[[@as integer?]])
        end
    end
    return pump(att, deadline_of(timeout), nil, true, 'channel:subscribe') --[[@as true?]]
end

---Close the channel for sending, in every thread: put() raises from now
---on, also in the fibers that wait in it; get() still gets what was put
---before, then fails with EPIPE. Closing a closed channel does nothing.
---@return true
function Channel:close()
    local att = local_of(self, 'channel:close()')
    lib.chan_close(att.ud)
    if att.push ~= nil and not lib.is_closed(att.push) then
        lib.chan_wake(att.push)
    end
    return true
end

---Whether the channel is closed (by any thread).
---@return boolean
function Channel:is_closed()
    local att = local_of(self, 'channel:is_closed()')
    return bit.band(lib.chan_state(att.ud), CLOSED) ~= 0
end

-- }}}

local CHANNEL_USAGE = 'zmq.channel(name[, options])'

---@param value any
---@param name string
local function check_count(value, name)
    if value ~= nil and (type(value) ~= 'number' or value ~= math.floor(value)
            or value < 1 or value > MAX_COUNT) then
        usage_error(4, 'Usage: %s: %s must be an integer from 1 to 2^30',
            CHANNEL_USAGE, name)
    end
end

---@param opts zmq.ChannelOpts
local function check_options(opts)
    for key in pairs(opts) do
        if not OPTIONS[key] then
            usage_error(3, "zmq: unknown channel option '%s'", tostring(key))
        end
    end
    if opts.mode ~= nil and not MODES[opts.mode] then
        usage_error(3, "Usage: %s: mode must be 'queue', 'broadcast' or 'latest'",
            CHANNEL_USAGE)
    end
    if opts.codec ~= nil and not CODECS[opts.codec] then
        usage_error(3, "Usage: %s: codec must be 'msgpack' or 'raw'",
            CHANNEL_USAGE)
    end
    check_count(opts.size, 'size')
    check_count(opts.prefetch, 'prefetch')
end

---Raise if an option given differs from what the channel has.
---@param att zmq.ChannelLocal
---@param opts zmq.ChannelOpts
local function check_same(att, opts)
    for _, key in ipairs({ 'mode', 'size', 'codec', 'prefetch' }) do
        local want = opts[key]
        if want ~= nil and want ~= att[key] then
            usage_error(3, "zmq: channel '%s' is open with %s %s%s", att.name,
                key, tostring(att[key]),
                key == 'prefetch' and ' in this thread' or '')
        end
    end
end

---Open the channel `name` of the process: a new one if there is none (or
---it is closed and drained), with the options given and the defaults for
---the others. Opening an existing one raises when an option given differs
---from its own; the options left out are its own. Fails (nil, err) when
---the broker or a socket cannot be made.
---@param name string
---@param opts? zmq.ChannelOpts
---@return zmq.Channel|nil channel
---@return zmq.Error? err
local function channel(name, opts)
    if type(name) ~= 'string' or name == '' or name:find('\0', 1, true) then
        usage_error(2, 'Usage: %s: name must be a non-empty string without NUL',
            CHANNEL_USAGE)
    end
    if opts ~= nil and type(opts) ~= 'table' then
        usage_error(2, 'Usage: %s: options must be a table', CHANNEL_USAGE)
    end
    opts = opts or {}
    check_options(opts)
    local att = locals[name]
    if att ~= nil and is_drained(att) then
        retire(att)
        if locals[name] ~= att then
            att = nil
        end
    end
    if att == nil then
        sweep()
        local ud, a, b, c, id = lib.chan_open(name, opts.mode, opts.size,
            opts.codec, DEFAULT_MODE, DEFAULT_SIZE, DEFAULT_CODEC)
        if ud == nil then
            if type(a) == 'string' then
                usage_error(2, "zmq: channel '%s' is open with %s %s", name, a,
                    tostring(b))
            end
            return fail('zmq.channel', a --[[@as integer]])
        end
        att = {
            ud = ud,
            name = name,
            mode = a --[[@as zmq.ChannelMode]],
            size = b --[[@as integer]],
            codec = c --[[@as zmq.ChannelCodec]],
            prefetch = opts.prefetch or DEFAULT_PREFETCH,
            id = id --[[@as integer]],
            raw = c == 'raw',
            latest = a == 'latest',
            seen = 0,
            subscribed = false --[[@as boolean]],
            pending = {},
            phead = 1,
            ptail = 0,
            handles = 0,
        }
        locals[name] = att
    else
        check_same(att, opts)
    end
    att.handles = att.handles + 1
    orphans[att] = nil
    local owner = att --[[@as zmq.ChannelLocal]]
    -- Its finalizer counts the handles of att.
    local gc = ffi.gc(ffi.new('char[1]'), function() handle_gone(owner) end)
    return setmetatable({ att, gc, name = name, mode = att.mode,
        size = att.size, codec = att.codec }, channel_mt) --[[@as zmq.Channel]]
end

return {
    channel = channel,
}

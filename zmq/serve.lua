-- sock:messages() and sock:serve(): loops over the messages of a socket.
-- The methods are installed on sockets by zmq/sugar.lua, which checks
-- `self`; these functions take a socket.
--
-- serve(), by the type of the socket:
--
--   rep     handler(msg) -> reply, sent back (one worker: REP alternates
--           receive and send);
--   router  handler(body, envelope) -> reply, sent back with the envelope:
--           the frames up to and including the first empty one (the
--           delimiter of REQ and of DEALERs that add one), or the routing
--           id alone if there is no empty frame; a nil reply sends nothing
--           (nil itself: box.NULL is a value, which the codec encodes);
--   pull, sub, dealer
--           handler(msg), the result is ignored.
--
-- `msg` (and `body`) is one frame, a string; with `multipart` the array of
-- the frames (a message of more than one frame without `multipart` is an
-- error). With `decode`, the frames are values of the codec of the socket
-- and so are the frames of the reply. A reply is a string (a value with
-- `decode`), or with `multipart` an array of them; on rep a nil reply is an
-- empty frame (with `decode`, the codec's encoding of nil).
--
-- Errors. A handler that raises, a frame the codec cannot decode, a reply
-- that cannot be encoded, a reply that cannot be sent: the server goes on;
-- `on_error(err, msg, envelope)` is called. On rep and router, the reply to
-- a request that failed before its reply was sent is what on_error
-- returns, treated as the handler's reply would be (after a failed send
-- its result is ignored: there is nothing to send it to). The default
-- on_error logs the error and returns `{error = tostring(err)}` with
-- `decode` (inside an array with `multipart`), nil without: so an empty
-- frame on rep, no reply on router. When on_error's result cannot be
-- encoded either, rep replies with an empty frame, past the codec, and
-- router sends nothing: a REP socket never stays owing a reply. A REP
-- that fails with EFSM all the same (another fiber used it) stops the
-- server.

local fiber = require('fiber')
local errno = require('errno')
local log = require('log')
local codec = require('zmq.codec')

---@type zmq.lib
local lib = require('zmq.lib')

local ETERM = 156384765 -- ZMQ_HAUSNUMERO + 53, not an errno of the system
local EFSM = 156384763 -- ZMQ_HAUSNUMERO + 51
local ETIMEDOUT = errno.ETIMEDOUT

-- The failures that end a loop: the socket is closed, its context
-- terminated, the fiber cancelled.
---@type table<integer, true>
local ENDS = { [errno.ENOTSOCK] = true, [ETERM] = true, [errno.ECANCELED] = true }

local TYPE_NAMES = {}
for name, value in pairs(lib.socket_types) do
    TYPE_NAMES[value] = name
end

-- What serve() does by socket type: whether a reply goes back, and whether
-- the message has an envelope.
local KINDS = {
    rep = { reply = true },
    router = { reply = true, envelope = true },
    pull = {},
    sub = {},
    dealer = {},
}

---@class zmq.MessagesOpts
---@field timeout? number seconds to wait for each message; the iteration ends when it passes. `nil` waits forever
---@field multipart? boolean each message is the array of its frames
---@field decode? boolean frames are values of the codec of the socket

---@class zmq.ServeOpts
---@field workers? integer the fibers that receive and handle messages, 1 by default; must be 1 for rep
---@field decode? boolean the handler gets and returns values of the codec of the socket
---@field multipart? boolean the handler gets and returns arrays of frames
---@field on_error? fun(err: any, msg: any, envelope?: string[]): any called on a failure; on rep and router, its result is the reply

---Internal: the counts of a server that zmq/role.lua reads for its
---metrics. serve() adds to them; nothing else of it depends on them.
---@class zmq.ServeCounters
---@field received integer the messages received
---@field sent integer the replies sent
---@field errors integer the calls of on_error

---What is used of fiber.cond(): Tarantool ships no EmmyLua types of it.
---@class zmq.Cond
---@field wait fun(self: zmq.Cond, timeout?: number): boolean
---@field signal fun(self: zmq.Cond)
---@field broadcast fun(self: zmq.Cond)

local M = {}

---Whether `value` is a finite integer >= `min`.
---@param value any
---@param min integer
---@return boolean
function M.is_integer(value, min)
    return type(value) == 'number' and value >= min and value < math.huge and
        value == math.floor(value)
end

---A new fiber.cond().
---@return zmq.Cond
function M.cond()
    return fiber.cond() --[[@as zmq.Cond]]
end

---@param level integer
---@param fmt string
---@param ... any
---@return never
local function usage_error(level, fmt, ...)
    error(fmt:format(...), level + 1)
end

---@param value any
---@param name string
---@param usage string
local function check_flag(value, name, usage)
    if value ~= nil and type(value) ~= 'boolean' then
        usage_error(4, 'Usage: %s: %s must be a boolean', usage, name)
    end
end

-- {{{ messages()

---Decode the frame, or every frame of the array, raising on failure. A
---nil value is box.NULL: nil would end a for loop.
---@param c zmq.Codec
---@param msg string|string[]
---@param multipart boolean
---@return any
local function decode_message(c, msg, multipart)
    if not multipart then
        ---@cast msg string
        local value, err = codec.decode(c, msg)
        if err ~= nil then
            error(err)
        end
        if value == nil then
            return box.NULL
        end
        return value
    end
    ---@cast msg string[]
    for i = 1, #msg do
        local value, err = codec.decode(c, msg[i])
        if err ~= nil then
            error(err)
        end
        if value == nil then
            value = box.NULL -- no hole in the array
        end
        msg[i] = value
    end
    return msg
end

---@param sock zmq.Socket
---@param opts? zmq.MessagesOpts
---@param usage string
---@return fun(): any
function M.messages(sock, opts, usage)
    if opts ~= nil and type(opts) ~= 'table' then
        usage_error(3, 'Usage: %s: options must be a table', usage)
    end
    opts = opts or {}
    local timeout = opts.timeout
    if timeout ~= nil and (type(timeout) ~= 'number' or not (timeout >= 0)) then
        usage_error(3, 'Usage: %s: timeout must be a number >= 0', usage)
    end
    check_flag(opts.multipart, 'multipart', usage)
    check_flag(opts.decode, 'decode', usage)
    local multipart = opts.multipart == true
    local c = opts.decode and codec.of(sock) or nil
    local recv = multipart and sock.recv_multipart or sock.recv
    return function()
        if sock:is_closed() then
            return nil
        end
        local msg, err = recv(sock, timeout)
        if msg == nil then
            ---@cast err zmq.Error
            if ENDS[err.code] or err.code == ETIMEDOUT then
                return nil
            end
            error(err)
        end
        if c ~= nil then
            return decode_message(c, msg, multipart)
        end
        return msg
    end
end

-- }}}

-- {{{ serve()

---@class zmq.Server
---@field package socket zmq.Socket
---@field package running boolean
---@field package idle table<any, true> the worker waiting in recv
---@field package receiving boolean a worker waits in recv
---@field package turn zmq.Cond the other idle workers wait on it for their turn
---@field package busy number the workers handling a message
---@field package alive integer the workers not ended
---@field package done boolean
---@field package on_done? fun() called once, when stopped and no worker is busy
local Server = {}

local server_mt = {
    __index = Server,
    __tostring = function() return 'zmq.server' end,
}

---Stop when stopped and no handler is running any more.
---@param server zmq.Server
local function maybe_done(server)
    if server.running or server.busy > 0 or server.done then
        return
    end
    server.done = true
    if server.on_done ~= nil then
        server.on_done()
    end
end

---@param on_error fun(err: any, msg: any, envelope?: string[]): any
---@param err any
---@param msg any
---@param envelope? string[]
---@return any reply
local function report(on_error, err, msg, envelope)
    local ok, reply = pcall(on_error, err, msg, envelope)
    if not ok then
        log.error('zmq: serve: on_error failed: %s (on %s)', tostring(reply),
            tostring(err))
        return nil
    end
    return reply
end

---The handling of one message by a server: a function of the frames,
---false when the socket is gone.
---@param sock zmq.Socket
---@param kind {reply?: boolean, envelope?: boolean}
---@param handler fun(msg: any, envelope?: string[]): any
---@param opts zmq.ServeOpts
---@param on_error fun(err: any, msg: any, envelope?: string[]): any
---@param counters? zmq.ServeCounters
---@return fun(parts: string[]): boolean
local function message_handler(sock, kind, handler, opts, on_error, counters)
    local multipart = opts.multipart == true
    local c = opts.decode and codec.of(sock) or nil
    local is_router = kind.envelope == true

    ---The frames of a reply; raises if it is not one.
    ---@param reply any
    ---@return string[]?
    local function reply_frames(reply)
        -- Not `reply == nil`: box.NULL is a value, the codec's to encode.
        if type(reply) == 'nil' then
            if is_router then
                return nil
            end
            return { c ~= nil and c.encode(nil) or '' }
        end
        local values = reply
        if not multipart or (c == nil and type(reply) == 'string') then
            values = { reply }
        elseif type(reply) ~= 'table' or #reply == 0 then
            error(('zmq: serve: a reply of multipart must be a non-empty array, got %s')
                :format(type(reply)), 0)
        end
        local frames = {}
        for i = 1, #values do
            local v = values[i]
            if c ~= nil then
                v = c.encode(v)
            elseif type(v) ~= 'string' then
                error(('zmq: serve: a reply frame must be a string, got %s')
                    :format(type(v)), 0)
            end
            frames[i] = v
        end
        return frames
    end

    ---The message the handler gets, or nil and an error.
    ---@param body string[]
    ---@return any msg
    ---@return any err
    local function message_of(body)
        if not multipart then
            if #body ~= 1 then
                return nil, ('zmq: serve: a message of %d frames: serve it with multipart = true')
                    :format(#body)
            end
            local frame = body[1] --[[@as string]]
            if c == nil then
                return frame
            end
            return codec.decode(c, frame)
        end
        if c ~= nil then
            for i = 1, #body do
                local value, err = codec.decode(c, body[i])
                if err ~= nil then
                    return nil, err
                end
                if value == nil then
                    value = box.NULL -- no hole in the array
                end
                body[i] = value
            end
        end
        return body
    end

    ---Send the reply; false when the socket is gone.
    ---@param reply any
    ---@param msg any
    ---@param envelope? string[]
    ---@return boolean
    local function send_reply(reply, msg, envelope)
        local ok, frames = pcall(reply_frames, reply)
        if not ok then
            ok, frames = pcall(reply_frames, report(on_error, frames, msg, envelope))
            if not ok then
                -- The last resort, which no codec can fail: REP owes a
                -- reply, ROUTER does not.
                log.error('zmq: serve: the reply of on_error: %s', tostring(frames))
                frames = not is_router and { '' } or nil
            end
        end
        if frames == nil then
            return true
        end
        if envelope ~= nil then
            local parts = {} ---@type string[]
            for i, frame in ipairs(envelope --[[@as string[] ]]) do
                parts[i] = frame
            end
            for i = 1, #frames do
                parts[#parts + 1] = frames[i]
            end
            frames = parts
        end
        -- Nothing yields between the check and the first try of the send.
        if sock:is_closed() then
            return false
        end
        local sent, err = sock:send_multipart(frames)
        if not sent then
            ---@cast err zmq.Error
            if ENDS[err.code] then
                return false
            end
            -- There is nothing to send another reply to: the result of
            -- on_error is not one here.
            report(on_error, err, msg, envelope)
        elseif counters ~= nil then
            counters.sent = counters.sent + 1
        end
        return true
    end

    ---@param parts string[]
    ---@return boolean
    return function(parts)
        if counters ~= nil then
            counters.received = counters.received + 1
        end
        local body = parts
        local envelope ---@type string[]?
        if is_router then
            -- The envelope: up to the empty delimiter, or the routing id.
            local n = 1
            for i = 1, #parts do
                if parts[i] == '' then
                    n = i
                    break
                end
            end
            envelope, body = {}, {}
            for i = 1, n do
                envelope[i] = parts[i]
            end
            for i = n + 1, #parts do
                body[i - n] = parts[i]
            end
        end
        local msg, err = message_of(body)
        local reply
        if err ~= nil then
            reply = report(on_error, err, multipart and body or body[1], envelope)
        else
            local ok, res = pcall(handler, msg, envelope)
            if ok then
                reply = res
            else
                reply = report(on_error, res, msg, envelope)
            end
        end
        if kind.reply then
            return send_reply(reply, msg, envelope)
        end
        return true
    end
end

---A worker of a server: receive and handle until stopped or the socket is
---gone.
---
---One worker at a time waits on the socket, the receiver: a message wakes
---one fiber, not every worker (each wake-up of a fiber waiting on the
---socket costs a try of recv). The receiver hands the turn over as soon as
---it has a message, before it handles it.
---@param server zmq.Server
---@param handle fun(parts: string[]): boolean
---@param on_error fun(err: any, msg: any, envelope?: string[]): any
---@param is_rep boolean
local function worker(server, handle, on_error, is_rep)
    local sock = server.socket
    local idle = server.idle
    local turn = server.turn
    local me = fiber.self()
    while server.running and not sock:is_closed() do
        if server.receiving then
            if not pcall(turn.wait, turn) then
                break -- cancelled
            end
        else
            server.receiving = true
            idle[me] = true
            local parts, err = sock:recv_multipart()
            idle[me] = nil
            server.receiving = false
            turn:signal()
            if parts == nil then
                ---@cast err zmq.Error
                if ENDS[err.code] then
                    break
                end
                if is_rep and err.code == EFSM then
                    -- REP owes a reply it cannot know: someone else used
                    -- the socket. Serving it can go no further.
                    log.error('zmq: serve: %s: the server stops', tostring(err))
                    server.running = false
                    break
                end
                report(on_error, err)
                -- Not fiber.yield(): a failure that repeats would keep the
                -- event loop from running.
                fiber.sleep(0.01)
            else
                ---@cast parts string[]
                server.busy = server.busy + 1
                local ok, alive = pcall(handle, parts)
                server.busy = server.busy - 1
                if not ok then
                    log.error('zmq: serve: %s', tostring(alive))
                    if is_rep and not sock:is_closed() then
                        sock:send('') -- REP owes a reply
                    end
                elseif not alive then
                    break
                end
            end
        end
    end
    turn:broadcast()
    server.alive = server.alive - 1
    if server.alive == 0 then
        server.running = false
    end
    maybe_done(server)
end

---@param sock zmq.Socket
---@param handler fun(msg: any, envelope?: string[]): any
---@param opts? zmq.ServeOpts
---@param usage string
---@param on_done? fun() internal: called once when the server is stopped and idle
---@param counters? zmq.ServeCounters internal: counts of what the server does
---@return zmq.Server
function M.serve(sock, handler, opts, usage, on_done, counters)
    if type(handler) ~= 'function' and
       not (type(handler) == 'table' and getmetatable(handler) ~= nil and
            getmetatable(handler).__call ~= nil) then
        usage_error(3, 'Usage: %s: handler must be a function', usage)
    end
    if opts ~= nil and type(opts) ~= 'table' then
        usage_error(3, 'Usage: %s: options must be a table', usage)
    end
    opts = opts or {}
    local stype = TYPE_NAMES[sock.opts.type]
    local kind = KINDS[stype]
    if kind == nil then
        usage_error(3, 'Usage: %s: a rep, router, pull, sub or dealer socket, not %s',
            usage, tostring(stype))
    end
    local workers = opts.workers or 1
    if not M.is_integer(workers, 1) then
        usage_error(3, 'Usage: %s: workers must be an integer >= 1', usage)
    end
    if stype == 'rep' and workers ~= 1 then
        usage_error(3, 'Usage: %s: workers must be 1 for a rep socket', usage)
    end
    check_flag(opts.decode, 'decode', usage)
    check_flag(opts.multipart, 'multipart', usage)
    if opts.on_error ~= nil and type(opts.on_error) ~= 'function' then
        usage_error(3, 'Usage: %s: on_error must be a function', usage)
    end

    local server = setmetatable({
        socket = sock,
        running = true,
        idle = {},
        receiving = false,
        turn = M.cond(),
        busy = 0,
        alive = workers,
        done = false,
        on_done = on_done,
    }, server_mt) --[[@as zmq.Server]]
    local multipart = opts.multipart == true
    local c = opts.decode and codec.of(sock) or nil
    -- The default: log, and with a codec reply {error = <text>} (rep,
    -- router), so that a request that failed gets a reply it can decode.
    local on_error = opts.on_error or function(err)
        log.error('zmq: serve: %s', tostring(err))
        if c ~= nil then
            local reply = { error = tostring(err) }
            return multipart and { reply } or reply
        end
        return nil
    end
    if counters ~= nil then
        local user_on_error = on_error
        on_error = function(err, msg, envelope)
            counters.errors = counters.errors + 1
            return user_on_error(err, msg, envelope)
        end
    end
    local handle = message_handler(sock, kind, handler, opts, on_error, counters)
    for _ = 1, workers do
        local f = fiber.new(worker, server, handle, on_error, stype == 'rep')
        f:name('zmq.serve', { truncate = true })
    end
    return server
end

---Stop serving: workers waiting for a message end now, those handling one
---end once its reply is sent. Does not close the socket. A handler may
---call it.
---@return true
function Server:stop()
    if getmetatable(self) ~= server_mt then
        usage_error(2, 'Usage: server:stop()')
    end
    if self.running then
        self.running = false
        for f in pairs(self.idle) do
            f:cancel()
        end
        self.turn:broadcast()
    end
    maybe_done(self)
    return true
end

---Whether the server serves: not stopped, and its socket is open.
---@return boolean
function Server:is_running()
    if getmetatable(self) ~= server_mt then
        usage_error(2, 'Usage: server:is_running()')
    end
    return self.running and not self.socket:is_closed()
end

-- }}}

return M

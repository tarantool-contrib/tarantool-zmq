-- Request-reply calls over ZeroMQ: zmq.rpc.server (a ROUTER) and
-- zmq.rpc.client (a DEALER that any number of fibers share).
--
--   local server = assert(zmq.rpc.server({
--       bind = 'tcp://127.0.0.1:5555',
--       methods = { add = function(a, b) return a + b end },
--   }))
--   local client = assert(zmq.rpc.client({ connect = 'tcp://127.0.0.1:5555' }))
--   client:call('add', { 1, 2 })        -- 3
--
-- Wire format. Every message is one body frame of MessagePack. On the
-- ROUTER it comes after the envelope (zmq/serve.lua): the routing id frame
-- that libzmq adds and strips, and anything up to the first empty frame,
-- so that a REQ socket, or a client behind a proxy, may call too; the
-- envelope is sent back as it came:
--
--   request  [id, method, args]       client -> server
--   reply    [id, true, results]      server -> client, the method returned
--            [id, false, error]       server -> client, it failed
--
--   id       an MP_UINT >= 1, up to UINT64_MAX, unique per client: on the
--            wire a positive fixint (0x01-0x7f) or uint 8/16/32/64 (0xcc-
--            0xcf), in an array of a fixarray, array 16 or array 32
--            header. The type is checked on the raw frame: an MP_INT or an
--            MP_FLOAT, which decode to the same Lua number, is no id. The
--            server sends it back as it came (msgpack decodes the big ones
--            as uint64_t cdata). zmq.rpc.client numbers its calls from 1;
--            a retry resends the request with its id;
--   method   a string, a key of `methods` of the server;
--   args     an MP_ARRAY, the arguments (MP_NIL for a nil);
--   results  an MP_ARRAY, every value the method returned (MP_NIL for nil);
--   error    a Tarantool error: the MP_EXT of type MP_ERROR (3) that
--            msgpack of Tarantool encodes a box.error into, which decodes
--            as a box.error of the same type, message, code and fields.
--
-- A failure is a box.error as the method raised it; another error value
-- is a ClientError ER_PROC_LUA with its tostring() as the message, an
-- unknown method ER_NO_SUCH_PROC, as with net.box.
--
-- Strictness. A message is one body frame holding one msgpack value and
-- nothing after it, an MP_ARRAY of 3 (an MP_MAP is no array, whatever its
-- keys). A request that is not one, or has no id, is dropped and logged:
-- there is no id to answer; one with an id that is not [id, string,
-- array] gets an ER_ILLEGAL_PARAMS error reply. A reply that is not [id,
-- true, array] or [id, false, MP_ERROR] is dropped and logged, and leaves
-- the call waiting for a good one.
--
-- Timeouts, retries. A call waits `timeout` seconds for its reply; then,
-- with `retries`, sends the request again (Lazy Pirate) and waits again.
-- A request may then run more than once: retries are for idempotent
-- methods only. A reply that comes after its call has given up is
-- dropped; one to an earlier send of the same call is its reply, also
-- when it comes while the resend waits for room in a full queue. The order
-- when several things happen to a call: the cancellation of the calling
-- fiber raises first (FiberIsCancelled; checked after every send and wait
-- and once more when the call ends, so it holds whatever the socket
-- reports); then a reply the reader accepted
-- wins over a failure of a resend and over the client being closed; then
-- the failure or the closing; a timeout last.

local fiber = require('fiber')
local errno = require('errno')
local log = require('log')
local ffi = require('ffi')
local clock = require('clock') --[[@as {monotonic: fun(): number}]]
local codec = require('zmq.codec')
local serve = require('zmq.serve')

---@type zmq.lib
local lib = require('zmq.lib')

local ETIMEDOUT, ECANCELED = errno.ETIMEDOUT, errno.ECANCELED

-- The msgpack codec of zmq/codec.lua: a serializer of its own, so errors
-- are MP_ERROR whatever msgpack.cfg of the application says, and a frame is
-- one value with nothing after it.
local mp = codec.msgpack

-- How long a send waits at a time when the queue of the socket is full, so
-- that a reply to an earlier attempt of the call, which may come meanwhile,
-- is seen.
local SEND_SLICE = 0.01

---Whether a decoded value is an MP_ARRAY, not an MP_MAP: the serializer
---marks the tables it decodes, arrays with `__serialize = 'seq'`, maps
---with 'map' (zmq/codec.lua keeps decode_save_metatables on).
---@param value any
---@return boolean
local function is_array(value)
    if type(value) ~= 'table' then
        return false
    end
    local mt = getmetatable(value)
    return mt ~= nil and mt.__serialize == 'seq'
end

local UINT64 = ffi.typeof('uint64_t')

---Whether a frame is, by its first bytes, an MP_ARRAY whose first element
---(the id) is an MP_UINT: a positive fixint or uint 8/16/32/64. The wire
---type is the protocol, not the Lua value: an MP_FLOAT 1.0 or an MP_INT 1
---decode as the number 1 too.
---@param frame string
---@return boolean
local function has_uint_id(frame)
    local head = frame:byte(1)
    local at
    if head == nil then
        return false
    elseif head >= 0x90 and head <= 0x9f then -- fixarray
        at = 2
    elseif head == 0xdc then -- array 16
        at = 4
    elseif head == 0xdd then -- array 32
        at = 6
    else
        return false
    end
    local marker = frame:byte(at)
    return marker ~= nil and (marker <= 0x7f or (marker >= 0xcc and marker <= 0xcf))
end

---Whether a decoded value is an id: an MP_UINT >= 1, which msgpack decodes
---as a number, or as a uint64_t cdata from about 1e14 up to UINT64_MAX.
---@param value any
---@return boolean
local function is_id(value)
    if type(value) == 'number' then
        return value >= 1 and value < math.huge and value == math.floor(value)
    end
    if not ffi.istype(UINT64, value) then
        return false
    end
    return value > 0 --[[@as boolean]]
end

-- How often the reader of a client checks whether the client was
-- garbage-collected without close().
local READER_TICK = 1

local DEFAULT_TIMEOUT = 1
local DEFAULT_WORKERS = 16

---@class zmq.rpc
local M = {}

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
---@return string[]?
local function endpoints(value, name, usage)
    if value == nil then
        return nil
    end
    if type(value) == 'string' then
        return { value }
    end
    if type(value) ~= 'table' or #value == 0 then
        usage_error(4, 'Usage: %s: %s must be a string or an array of them', usage, name)
    end
    for i, v in ipairs(value) do
        if type(v) ~= 'string' then
            usage_error(4, 'Usage: %s: %s[%d] must be a string', usage, name, i)
        end
    end
    return value
end

---The socket options of `opts.options` with bind/connect, for ctx:socket().
---@param opts table
---@param usage string
---@return table
local function socket_opts(opts, usage)
    local options = opts.options
    if options ~= nil and type(options) ~= 'table' then
        usage_error(3, 'Usage: %s: options must be a table of socket options', usage)
    end
    local sopts = {}
    for k, v in pairs(options or {}) do
        sopts[k] = v
    end
    sopts.bind = endpoints(opts.bind, 'bind', usage)
    sopts.connect = endpoints(opts.connect, 'connect', usage)
    return sopts
end

---@param ctx any
---@param usage string
---@return zmq.Context
local function context_of(ctx, usage)
    if ctx == nil then
        return require('zmq').default_context()
    end
    if type(ctx) ~= 'table' or type(ctx.socket) ~= 'function' then
        usage_error(3, 'Usage: %s: context must be a zmq context', usage)
    end
    return ctx
end

---@param value any
---@param name string
---@param usage string
local function check_timeout(value, name, usage)
    if value ~= nil and (type(value) ~= 'number' or not (value >= 0)) then
        usage_error(3, 'Usage: %s: %s must be a number >= 0', usage, name)
    end
end

---@param value any
---@param name string
---@param usage string
local function check_count(value, name, usage)
    if value ~= nil and not serve.is_integer(value, 0) then
        usage_error(3, 'Usage: %s: %s must be an integer >= 0', usage, name)
    end
end

-- {{{ Server

---@class zmq.rpc.ServerOpts
---@field bind? string|string[] endpoints to bind (bind or connect)
---@field connect? string|string[] endpoints to connect
---@field methods table<string, function> the methods by name; a live table: methods added later are served
---@field workers? integer fibers running methods at once, 16 by default
---@field context? zmq.Context the default context by default
---@field options? zmq.SocketOptions options of the ROUTER socket

---@class zmq.rpc.Server
---@field socket zmq.Socket the ROUTER
---@field endpoint string? the last endpoint bound (the port of "tcp://host:*")
---@field package server zmq.Server
local Server = {}

local server_mt = {
    __index = Server,
    __tostring = function() return 'zmq.rpc.server' end,
}

---The results of pcall(method, ...) as the frame of the reply to `id`.
---@param id integer
---@param ok boolean
---@param ... any
---@return string
local function reply_of(id, ok, ...)
    if ok then
        local n = select('#', ...)
        local results = { ... }
        for i = 1, n do
            if results[i] == nil then
                results[i] = box.NULL
            end
        end
        local encoded, frame = pcall(mp.encode, { id, true, results })
        if encoded then
            return frame
        end
        -- A result msgpack cannot encode: an error of the method.
        return mp.encode({ id, false, box.error.new(box.error.PROC_LUA,
            'zmq.rpc: a result: ' .. tostring(frame)) })
    end
    local err = ...
    if not box.error.is(err) then
        err = box.error.new(box.error.PROC_LUA, tostring(err))
    end
    return mp.encode({ id, false, err })
end

---The reply to the frame of a request, nil to drop it.
---@param methods table<string, function>
---@param frame string
---@return string?
local function handle_request(methods, frame)
    if not has_uint_id(frame) then
        log.warn('zmq.rpc: server: a request without an MP_UINT id, dropped')
        return nil
    end
    local ok, req = pcall(mp.decode, frame)
    if not ok or not is_array(req) or not is_id(req[1]) then
        log.warn('zmq.rpc: server: a request it cannot decode, dropped')
        return nil
    end
    -- The id goes back as it came: a number or a uint64_t.
    local id, method, args = req[1], req[2], req[3]
    if #req ~= 3 or type(method) ~= 'string' or not is_array(args) then
        return mp.encode({ id, false, box.error.new(box.error.ILLEGAL_PARAMS,
            'zmq.rpc: a request is [id, method, args]') })
    end
    local fn = methods[method]
    if fn == nil then
        return mp.encode({ id, false, box.error.new(box.error.NO_SUCH_PROC, method) })
    end
    local n = #args
    if n > 0 then
        ---@cast args any[]
        for i = 1, n do
            if args[i] == nil then -- box.NULL
                args[i] = nil
            end
        end
        return reply_of(id, pcall(fn, unpack(args, 1, n)))
    end
    return reply_of(id, pcall(fn))
end

local SERVER_USAGE = 'zmq.rpc.server({bind = | connect = , methods = [, workers = , context = , options = ]})'

---Serve `methods` on a ROUTER socket: requests of zmq.rpc.client. Fails,
---as context:socket(), when a bind or a connect fails.
---@param opts zmq.rpc.ServerOpts
---@return zmq.rpc.Server|nil server
---@return zmq.Error? err
function M.server(opts)
    if type(opts) ~= 'table' then
        usage_error(2, 'Usage: %s', SERVER_USAGE)
    end
    if opts.bind == nil and opts.connect == nil then
        usage_error(2, 'Usage: %s: bind or connect is required', SERVER_USAGE)
    end
    local methods = opts.methods
    if type(methods) ~= 'table' then
        usage_error(2, 'Usage: %s: methods must be a table of functions', SERVER_USAGE)
    end
    local workers = opts.workers or DEFAULT_WORKERS
    if not serve.is_integer(workers, 1) then
        usage_error(2, 'Usage: %s: workers must be an integer >= 1', SERVER_USAGE)
    end
    local ctx = context_of(opts.context, SERVER_USAGE)
    local sock, err = ctx:socket('router', socket_opts(opts, SERVER_USAGE))
    if sock == nil then
        return nil, err
    end
    local self = setmetatable({
        socket = sock,
        endpoint = opts.bind ~= nil and sock.opts.last_endpoint or nil,
    }, server_mt)
    self.server = serve.serve(sock, function(frame)
        return handle_request(methods, frame)
    end, {
        workers = workers,
        on_error = function(e) log.error('zmq.rpc: server: %s', tostring(e)) end,
    }, SERVER_USAGE, function()
        sock:close()
    end)
    return self --[[@as zmq.rpc.Server]]
end

---Stop the server and close its socket, once the methods running now
---have returned and their replies are queued (they go within the linger
---of the socket). Calls of clients sent after it get no reply.
---@return true
function Server:stop()
    if getmetatable(self) ~= server_mt then
        usage_error(2, 'Usage: server:stop()')
    end
    return self.server:stop()
end

---@return boolean
function Server:is_running()
    if getmetatable(self) ~= server_mt then
        usage_error(2, 'Usage: server:is_running()')
    end
    return self.server:is_running()
end

-- }}}

-- {{{ Client

---@class zmq.rpc.ClientOpts
---@field connect string|string[] endpoints of servers; calls go to them in turn
---@field timeout? number seconds a call waits for its reply (each attempt), 1 by default
---@field retries? integer times a call is sent again after a timeout, 0 by default: for idempotent methods only
---@field context? zmq.Context the default context by default
---@field options? zmq.SocketOptions options of the DEALER socket

---@class zmq.rpc.CallOpts
---@field timeout? number
---@field retries? integer

---A call waiting for its reply.
---@class zmq.rpc.Waiter
---@field cond zmq.Cond
---@field reply? any[] the decoded reply

---What the client and its reader fiber share: the reader holds no
---reference to the client, so that a client dropped without close() is
---collected, and its reader then closes the socket.
---@class zmq.rpc.ClientState
---@field socket zmq.Socket
---@field waiters table<integer, zmq.rpc.Waiter>
---@field closed boolean

---@class zmq.rpc.Client
---@field socket zmq.Socket the DEALER
---@field timeout number
---@field retries integer
---@field package state zmq.rpc.ClientState
---@field package seq integer the id of the last call
local Client = {}

local client_mt = {
    __index = Client,
    __tostring = function() return 'zmq.rpc.client' end,
}

---@type table<integer, true>
local ENDS = { [errno.ENOTSOCK] = true, [156384765] = true, [errno.ECANCELED] = true }

---Mark the client closed and wake its calls: they raise.
---@param state zmq.rpc.ClientState
local function close_state(state)
    state.closed = true
    if not state.socket:is_closed() then
        state.socket:close(0)
    end
    for _, w in pairs(state.waiters) do
        w.cond:signal()
    end
end

---The reply in a frame: [id, true, results] or [id, false, error], one
---msgpack value with nothing after it; nil if it is not one.
---@param frame string
---@return any[]?
local function reply_of_frame(frame)
    if not has_uint_id(frame) then
        return nil
    end
    local ok, rep = pcall(mp.decode, frame)
    if not ok or not is_array(rep) or #rep ~= 3 or not is_id(rep[1]) then
        return nil
    end
    local status = rep[2]
    if status == true then
        if not is_array(rep[3]) then
            return nil
        end
    elseif status ~= false or not box.error.is(rep[3]) then
        return nil
    end
    return rep
end

---Receive the replies and hand each to its call.
---@param state zmq.rpc.ClientState
---@param ref {client: zmq.rpc.Client?} weak
local function reader(state, ref)
    local sock, waiters = state.socket, state.waiters
    -- The weak reference is checked on each message too: a peer may send
    -- more often than the tick.
    while not state.closed and not sock:is_closed() and ref.client ~= nil do
        local parts, err = sock:recv_multipart(READER_TICK)
        if parts ~= nil then
            ---@cast parts string[]
            local rep = #parts == 1 and reply_of_frame(parts[1] --[[@as string]]) or nil
            if rep ~= nil then
                local id = rep[1]
                if type(id) ~= 'number' then
                    -- A uint64_t: an id of this client (which counts from
                    -- 1) only if a number holds it exactly.
                    id = id <= 2 ^ 53 and tonumber(id) or nil
                end
                local w = id ~= nil and waiters[id --[[@as integer]]] or nil
                if w ~= nil and w.reply == nil then
                    w.reply = rep
                    w.cond:signal()
                end
                -- No waiter: the reply of a call that timed out. Dropped.
            else
                log.warn('zmq.rpc: client: a reply that is not one, dropped')
            end
        elseif ENDS[err.code] then
            break
        elseif err.code ~= ETIMEDOUT then -- a timeout: the loop checks the client
            log.error('zmq.rpc: client: %s', tostring(err))
            fiber.sleep(0.01)
        end
    end
    close_state(state)
end

local CLIENT_USAGE = 'zmq.rpc.client({connect = [, timeout = , retries = , context = , options = ]})'

---A client of zmq.rpc.server: a DEALER socket and a reader fiber; any
---number of fibers may call through it at once. Close it when done.
---@param opts zmq.rpc.ClientOpts
---@return zmq.rpc.Client|nil client
---@return zmq.Error? err
function M.client(opts)
    if type(opts) ~= 'table' then
        usage_error(2, 'Usage: %s', CLIENT_USAGE)
    end
    if opts.connect == nil then
        usage_error(2, 'Usage: %s: connect is required', CLIENT_USAGE)
    end
    if opts.bind ~= nil then
        usage_error(2, 'Usage: %s: a client connects, bind is not an option', CLIENT_USAGE)
    end
    check_timeout(opts.timeout, 'timeout', CLIENT_USAGE)
    check_count(opts.retries, 'retries', CLIENT_USAGE)
    local ctx = context_of(opts.context, CLIENT_USAGE)
    local sopts = socket_opts(opts, CLIENT_USAGE)
    if sopts.linger == nil then
        sopts.linger = 0 -- close() drops the requests not sent yet
    end
    local sock, err = ctx:socket('dealer', sopts)
    if sock == nil then
        return nil, err
    end
    local state = { socket = sock, waiters = {}, closed = false }
    local self = setmetatable({
        socket = sock,
        timeout = opts.timeout or DEFAULT_TIMEOUT,
        retries = opts.retries or 0,
        state = state,
        seq = 0,
    }, client_mt) --[[@as zmq.rpc.Client]]
    local f = fiber.new(reader, state, setmetatable({ client = self }, { __mode = 'v' }))
    f:name('zmq.rpc.client', { truncate = true })
    return self
end

---@param method string
---@param attempts integer
---@return zmq.Error
local function timeout_error(method, attempts)
    return box.error.new({
        type = 'ZMQError',
        reason = 'zmq_recv: ' .. lib.strerror(ETIMEDOUT),
        code = ETIMEDOUT,
        op = 'zmq_recv',
        method = method,
        attempts = attempts,
    }) --[[@as zmq.Error]]
end

local CLOSED = 'zmq: rpc client is closed'

---Send the frame of a request, waiting for room in the queue of the socket
---until `deadline`, or until a reply to the call comes (from an earlier
---attempt) or the client closes: true when sent, false when not.
---Cancelling the fiber raises FiberIsCancelled, as in the wait for the
---reply.
---@param state zmq.rpc.ClientState
---@param w zmq.rpc.Waiter
---@param frame string
---@param deadline number
---@return boolean|nil sent
---@return zmq.Error|string|nil err a string: the client was closed
local function send_request(state, w, frame, deadline)
    local sock = state.socket
    while true do
        local left = deadline - clock.monotonic()
        local ok, err = sock:send(frame, math.max(0, math.min(left, SEND_SLICE)))
        -- The cancellation first, whatever the send says: when the socket
        -- closes in the same tick, the core reports ENOTSOCK, not ECANCELED.
        fiber.testcancel()
        if ok then
            return true
        end
        ---@cast err zmq.Error
        local code = err.code
        if code == ECANCELED then
            return nil, err -- not cancelled: testcancel() did not raise
        elseif ENDS[code] then
            return nil, CLOSED
        elseif code ~= ETIMEDOUT then
            return nil, err
        end
        -- A try that failed made libzmq process its commands: it may have
        -- taken the ZMQ_FD edge of a reply that came, and the core wakes
        -- the other fibers waiting on the socket only after a try that
        -- succeeds. Reading an option wakes them (lib.c: touched()), the
        -- reader among them; the senders woken fail again and wake no one.
        -- A workaround of the core's lost wake-up, issue #2: remove it
        -- when the fix there (a failed try wakes the other waiters) is
        -- merged.
        local _ = sock.opts.events
        if w.reply ~= nil or state.closed or left <= SEND_SLICE then
            return false
        end
    end
end

---Send the request and wait for its reply, resending on timeout.
---@param state zmq.rpc.ClientState
---@param w zmq.rpc.Waiter
---@param frame string
---@param timeout number
---@param attempts integer
---@return any[]|nil reply
---@return zmq.Error|string|nil err a string: the client was closed
local function exchange(state, w, frame, timeout, attempts)
    local sock = state.socket
    for _ = 1, attempts do
        -- A reply to an earlier attempt, come while this one was sent.
        if w.reply ~= nil then
            return w.reply
        end
        -- The socket closes before the reader sees it when its context
        -- terminates.
        if state.closed or sock:is_closed() then
            return nil, CLOSED
        end
        local deadline = clock.monotonic() + timeout
        local sent, err = send_request(state, w, frame, deadline)
        if err ~= nil then
            -- A reply the reader accepted (to an earlier attempt) wins
            -- over a failure of this send; only the cancellation of the
            -- calling fiber, raised in send_request(), comes first.
            if w.reply ~= nil then
                return w.reply
            end
            -- The cast: EmmyLua 0.30.0pre1 counts 3 values here otherwise.
            return nil, err --[[@as zmq.Error|string]]
        end
        if sent then
            while w.reply == nil and not state.closed do
                local left = deadline - clock.monotonic()
                if left <= 0 then
                    break
                end
                if left == 1 / 0 then
                    w.cond:wait()
                else
                    w.cond:wait(left)
                end
                fiber.testcancel()
            end
        end
        if w.reply ~= nil then
            return w.reply
        end
    end
    if state.closed then
        return nil, CLOSED
    end
    return nil, nil
end

---The results of a reply, the nils of msgpack (box.NULL) as nils.
---@param results any[]
---@return any ...
local function unpack_results(results)
    local n = #results
    for i = 1, n do
        if results[i] == nil then -- box.NULL
            results[i] = nil
        end
    end
    return unpack(results, 1, n)
end

-- The conds of the calls that ended, for the next ones: fiber.cond() costs
-- about a tenth of a call.
---@type zmq.Cond[]
local free_conds = {}

local CALL_USAGE = 'client:call(method[, args[, {timeout = , retries = }]])'

---Call a method of the server: its results. Raises on failure: the
---error of the method as a box.error (its type, message and fields as the
---server had them), a ZMQError with code ETIMEDOUT when no reply comes in
---time (after `retries` resends: only for idempotent methods), "zmq: rpc
---client is closed" when the client is or gets closed.
---@param method string
---@param args? any[] the arguments; box.NULL for a nil in the middle
---@param opts? zmq.rpc.CallOpts this call's timeout and retries
---@return any ...
function Client:call(method, args, opts)
    if getmetatable(self) ~= client_mt then
        usage_error(2, 'Usage: %s', CALL_USAGE)
    end
    if type(method) ~= 'string' then
        usage_error(2, 'Usage: %s: method must be a string', CALL_USAGE)
    end
    if args ~= nil and type(args) ~= 'table' then
        usage_error(2, 'Usage: %s: args must be an array', CALL_USAGE)
    end
    local timeout, retries = self.timeout, self.retries
    if opts ~= nil then
        if type(opts) ~= 'table' then
            usage_error(2, 'Usage: %s: options must be a table', CALL_USAGE)
        end
        check_timeout(opts.timeout, 'timeout', CALL_USAGE)
        check_count(opts.retries, 'retries', CALL_USAGE)
        timeout = opts.timeout or timeout
        retries = opts.retries or retries
    end
    local state = self.state
    if state.closed then
        error('zmq: rpc client is closed', 2)
    end
    local id = self.seq + 1
    self.seq = id
    local frame = mp.encode({ id, method, args or {} }) -- raises if it cannot
    local w = { cond = table.remove(free_conds) or serve.cond() }
    state.waiters[id] = w
    local ok, reply, err = pcall(exchange, state, w, frame, timeout, retries + 1)
    state.waiters[id] = nil
    -- Nothing signals the cond any more: no waiter has it.
    free_conds[#free_conds + 1] = w.cond
    -- The documented order, whatever happened inside: a cancelled fiber
    -- gets FiberIsCancelled, not a reply, an error or a timeout.
    fiber.testcancel()
    if not ok then
        error(reply, 0) -- the fiber was cancelled
    end
    if reply == nil then
        if type(err) == 'string' then
            error(err, 2)
        end
        error(err or timeout_error(method, retries + 1))
    end
    if reply[2] == true then
        local results = reply[3]
        if type(results) ~= 'table' then
            return
        end
        return unpack_results(results)
    end
    local rerr = reply[3]
    if not box.error.is(rerr) then
        rerr = box.error.new(box.error.PROC_LUA, tostring(rerr))
    end
    error(rerr)
end

---Close the socket; calls waiting for a reply raise "zmq: rpc client is
---closed". Requests not sent yet are dropped.
---@return true
function Client:close()
    if getmetatable(self) ~= client_mt then
        usage_error(2, 'Usage: client:close()')
    end
    close_state(self.state)
    return true
end

---@return boolean
function Client:is_closed()
    if getmetatable(self) ~= client_mt then
        usage_error(2, 'Usage: client:is_closed()')
    end
    return self.state.closed
end

-- }}}

return M

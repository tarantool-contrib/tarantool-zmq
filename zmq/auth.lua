-- zmq.auth: authentication of the connections of a context by ZAP, the
-- ZeroMQ Authentication Protocol (RFC 27), from Lua.
--
--   local auth = zmq.auth.zap(function(req)
--       if req.mechanism == 'CURVE' and known[req.public_key] then
--           return true, known[req.public_key].name, { ['X-Tenant'] = 't1' }
--       end
--       return false, 'unknown key'
--   end, { workers = 4, timeout = 1 })
--
-- libzmq asks the handler bound to inproc://zeromq.zap.01 of the context
-- of a socket about each handshake of a PLAIN or CURVE server socket, and
-- of a NULL socket whose `zap_domain` is set. What it does when nothing is
-- bound there (libzmq 4.3.5): PLAIN refuses every client, CURVE and NULL
-- admit every client. So the handler starts before the protected sockets
-- bind or connect, and stops after they are closed.
--
-- The request and the reply (RFC 27), on a ROUTER: after the envelope of
-- the session, [version, request id, domain, address, identity, mechanism,
-- credentials...] and [version, request id, status code, status text,
-- user id, metadata]. The identity frame is the routing id of the server
-- socket that runs the handshake, not anything of the client (issue #21).
--
-- Results of the handler:
--   true, user_id[, metadata]  200; user_id is required for PLAIN and CURVE
--   false[, reason]            400, a permanent refusal
--   nil[, reason]              300, a temporary failure
--   an error, a wrong result   500, logged without the request
--   no result within timeout   500, logged; the handler fiber is cancelled
--                              and a late result dropped

local fiber = require('fiber')
local errno = require('errno')
local log = require('log')
local clock = require('clock') --[[@as {monotonic: fun(): number}]]
local serve = require('zmq.serve')

---@type zmq.lib
local lib = require('zmq.lib')

local M = {}

local ZAP_ENDPOINT = 'inproc://zeromq.zap.01'
local ZAP_VERSION = '1.0'

local DEFAULT_WORKERS = 1
local DEFAULT_TIMEOUT = 5
local DEFAULT_QUEUE = 1000

local ETERM = 156384765 -- ZMQ_HAUSNUMERO + 53, not an errno of the system

-- The failures of a receive that end the handler: its socket is closed,
-- its context terminated, the fiber cancelled.
---@type table<integer, true>
local ENDS = { [errno.ENOTSOCK] = true, [ETERM] = true, [errno.ECANCELED] = true }

-- The longest metadata a reply carries, encoded, bytes.
local METADATA_MAX = 64 * 1024

-- Property names a handler cannot set: libzmq sets them, or gives them a
-- meaning of their own (Socket-Type is checked, Identity is the routing id).
local RESERVED = {
    ['user-id'] = true,
    ['socket-type'] = true,
    ['routing-id'] = true,
    ['peer-address'] = true,
    ['identity'] = true,
    -- Set by libzmq before the ZAP properties: one of this name never
    -- reaches the application.
    ['__fd'] = true,
}

local STATUS_TEXT = {
    ['200'] = 'OK',
    ['300'] = 'Temporary failure',
    ['400'] = 'Access denied',
    ['500'] = 'Internal error',
}

---@param level integer
---@param fmt string
---@param ... any
---@return never
local function usage_error(level, fmt, ...)
    error(fmt:format(...), level + 1)
end

-- {{{ Metadata

---A 4-byte big-endian length.
---@param n integer
---@return string
local function u32be(n)
    return string.char(math.floor(n / 0x1000000) % 0x100,
        math.floor(n / 0x10000) % 0x100, math.floor(n / 0x100) % 0x100, n % 0x100)
end

---The metadata frame of a reply: ZMTP properties, each a name of 1 to 255
---bytes of [A-Za-z0-9-_.+], its length in one byte before it, and a value
---of bytes without NUL (libzmq gives a property to the application as a C
---string), its length in 4 big-endian bytes before it. Raises on a table
---that is not that.
---@param metadata any
---@return string
local function encode_metadata(metadata)
    if metadata == nil then
        return ''
    end
    if type(metadata) ~= 'table' then
        error(('zmq.auth: metadata must be a table, got %s'):format(type(metadata)), 0)
    end
    local names = {} ---@type string[]
    local seen = {} ---@type table<string, true>
    for name, value in pairs(metadata) do
        if type(name) ~= 'string' or #name == 0 or #name > 255 or
                name:find('[^%w%-_%.%+]') then
            error('zmq.auth: a metadata name is not a ZMTP property name', 0)
        end
        local lower = name:lower()
        if RESERVED[lower] then
            error('zmq.auth: a metadata name is reserved', 0)
        end
        -- ZMTP names are case-insensitive: two that differ in case only
        -- are one name, whose value would depend on the lookup.
        if seen[lower] then
            error('zmq.auth: a metadata name is given twice, in different cases', 0)
        end
        seen[lower] = true
        if type(value) ~= 'string' then
            error(('zmq.auth: a metadata value must be a string, got %s'):format(
                type(value)), 0)
        end
        if value:find('\0', 1, true) then
            error('zmq.auth: a metadata value holds a NUL', 0)
        end
        names[#names + 1] = name
    end
    -- A stable order, for the same frame from the same table.
    table.sort(names)
    local parts, size = {}, 0
    for _, name in ipairs(names) do
        local value = metadata[name] --[[@as string]]
        size = size + 1 + #name + 4 + #value
        if size > METADATA_MAX then
            error(('zmq.auth: metadata is longer than %d bytes'):format(METADATA_MAX), 0)
        end
        parts[#parts + 1] = string.char(#name) .. name .. u32be(#value) .. value
    end
    return table.concat(parts)
end

-- }}}

-- The longest user id and status text: RFC 27 makes them strings of at
-- most 255 characters.
local TEXT_MAX = 255

---A status text as a reply carries it: printable ASCII, a '?' for any
---other byte, at most TEXT_MAX bytes.
---@param text string
---@return string
local function status_text(text)
    return (text:sub(1, TEXT_MAX):gsub('[^\32-\126]', '?'))
end

-- {{{ The handler

---A ZAP request, as the handler gets it.
---@class zmq.ZapRequest
---@field version string "1.0"
---@field mechanism "NULL"|"PLAIN"|"CURVE"|string
---@field domain string the zap_domain of the server socket, "" if not set
---@field address string the IP address of the peer, "" for inproc
---@field identity string the routing id of the server socket (not of the client: libzmq sends its own), "" if not set
---@field username? string PLAIN
---@field password? string PLAIN
---@field public_key? string CURVE: the client's long-term public key, Z85 (40 characters)

---@alias zmq.ZapHandler fun(req: zmq.ZapRequest): (boolean?, string?, table<string, string>?)

---@class zmq.ZapOpts
---@field context? zmq.Context the context to serve; the default context if not given
---@field workers? integer the fibers that handle requests at once, 1 by default
---@field timeout? number seconds a request has, 5 by default: then the reply is 500
---@field queue? integer the requests that may wait for a worker, 1000 by default: one more gets 500
---@field domain? string serve this ZAP domain only: requests of other domains get 400

---A ZAP handler of a context: zmq.auth.zap().
---@class zmq.Zap
---@field package socket zmq.Socket the ROUTER bound to inproc://zeromq.zap.01
---@field package timeout number
---@field package denied boolean
---@field package epoch integer the deny() calls so far
---@field package stopped boolean stop() was called
---@field package closed boolean the receiver ended: the socket is gone
---@field package queue zmq.ZapJob[] the requests that wait for a worker, oldest first
---@field package queue_max integer
---@field package ready zmq.Cond the workers wait on it for a request
---@field package queued zmq.Cond the expirer waits on it for a request or the deadline of the oldest
---@field package live table<zmq.ZapCall, true> the calls whose handler fiber has not ended
---@field package exited zmq.Cond broadcast when a handler fiber ends
local Zap = {}

local zap_mt = {
    __index = Zap,
    __tostring = function() return 'zmq.auth.zap' end,
}

---The frames of a reply after the envelope.
---@param id string the request id
---@param code string
---@param text? string
---@param user_id? string
---@param metadata? string
---@return string[]
local function reply(id, code, text, user_id, metadata)
    return { ZAP_VERSION, id, code, text and status_text(text) or STATUS_TEXT[code],
        user_id or '', metadata or '' }
end

-- The longest field of a request or an error that the log shows.
local LOG_FIELD_MAX = 64

---A field for the log: printable ASCII, at most LOG_FIELD_MAX bytes.
---@param s string
---@return string
local function log_field(s)
    return (s:sub(1, LOG_FIELD_MAX):gsub('[^\32-\126]', '?'))
end

---What the log says of a request: the mechanism, the address and the
---domain, never the credentials.
---@param req zmq.ZapRequest
---@return string
local function describe(req)
    return ('%s from %q, domain %q'):format(req.mechanism, log_field(req.address),
        log_field(req.domain))
end

---What the log says of an error of the handler: its type and code if it
---is a box.error, never its text, which may hold the credentials.
---@param err any
---@return string
local function describe_error(err)
    if box.error.is(err) then
        local e = err --[[@as {type: any, code: any}]]
        return ('a box.error of type %s, code %s'):format(
            log_field(tostring(e.type)), tostring(e.code))
    end
    return ('a Lua error (a %s)'):format(type(err))
end

---The request of the frames of a ZAP request, or nil and why it is not one.
---@param body string[]
---@return zmq.ZapRequest|nil req
---@return string? err
local function parse(body)
    if #body < 6 then
        return nil, ('too few frames (%d)'):format(#body)
    end
    local req = {
        version = body[1],
        domain = body[3],
        address = body[4],
        identity = body[5],
        mechanism = body[6],
    }
    if req.version ~= ZAP_VERSION then
        return nil, 'unsupported version'
    end
    local mechanism, n = req.mechanism, #body - 6
    if mechanism == 'NULL' then
        if n ~= 0 then
            return nil, 'NULL with credentials'
        end
    elseif mechanism == 'PLAIN' then
        if n ~= 2 then
            return nil, ('PLAIN with %d credential frames, not 2'):format(n)
        end
        req.username, req.password = body[7], body[8]
    elseif mechanism == 'CURVE' then
        if n ~= 1 or #body[7] ~= 32 then
            return nil, 'CURVE without a 32-byte key'
        end
        req.public_key = lib.z85_encode(body[7] --[[@as string]])
    else
        return nil, 'unknown mechanism'
    end
    return req
end

---The reply frames of a handler's results. Raises on results that are
---not a reply.
---@param req zmq.ZapRequest
---@param id string
---@param ok any
---@param a any
---@param b any
---@return string[]
local function reply_of(req, id, ok, a, b)
    if ok == true then
        if a ~= nil and type(a) ~= 'string' then
            error(('zmq.auth: the user id must be a string, got %s'):format(type(a)), 0)
        end
        if (a == nil or a == '') and req.mechanism ~= 'NULL' then
            error(('zmq.auth: an allow of %s needs a user id'):format(req.mechanism), 0)
        end
        -- RFC 27: a string of at most 255 ASCII characters; printable,
        -- so that what an application reads and logs is what it compares.
        if a ~= nil and (#a > TEXT_MAX or a:find('[^\32-\126]')) then
            error(('zmq.auth: the user id must be at most %d bytes of printable ASCII')
                :format(TEXT_MAX), 0)
        end
        return reply(id, '200', nil, a, encode_metadata(b))
    elseif ok == false or ok == nil then
        if a ~= nil and type(a) ~= 'string' then
            error(('zmq.auth: the reason must be a string, got %s'):format(type(a)), 0)
        end
        return reply(id, ok == false and '400' or '300', a)
    end
    error(('zmq.auth: the handler must return true, false or nil, got %s'):format(
        type(ok)), 0)
end

---A request received, waiting for a worker or handled by one.
---@class zmq.ZapJob
---@field envelope string[] the frames up to and including the delimiter
---@field id string the request id
---@field req zmq.ZapRequest
---@field deadline number clock.monotonic() by which the reply is due
---@field epoch integer the deny() calls when it was received

---A run of the handler for one request.
---@class zmq.ZapCall
---@field done boolean
---@field res? table the results of pcall(handler, req)
---@field finished? number clock.monotonic() when the handler returned
---@field fiber? table
---@field cond zmq.Cond

---Let the request of an answered job go: its credentials are not kept
---longer than needed.
---@param job zmq.ZapJob
local function release(job)
    job.req = nil --[[@as zmq.ZapRequest]]
end

---Send a reply after its envelope; a reply that cannot go is logged.
---@param self zmq.Zap
---@param envelope string[]
---@param frames string[]
local function send(self, envelope, frames)
    local sock = self.socket
    if sock:is_closed() then
        return
    end
    local parts = {}
    for i, frame in ipairs(envelope) do
        parts[i] = frame
    end
    for _, frame in ipairs(frames) do
        parts[#parts + 1] = frame
    end
    -- A ROUTER drops what it cannot route: the send does not wait.
    local ok, err = sock:send_multipart(parts, 0)
    if not ok and not ENDS[(err --[[@as zmq.Error]]).code] then
        log.error('zmq.auth: a reply not sent: %s', tostring(err))
    end
end

---Run the handler for a job in a fiber of its own, until the job's
---deadline: the reply frames, and the call if its handler fiber has not
---ended (a timeout). A result that comes after the deadline is a timeout
---as one that does not come, also when the handler never yielded.
---@param self zmq.Zap
---@param handler zmq.ZapHandler
---@param job zmq.ZapJob
---@return string[] frames
---@return zmq.ZapCall? call
local function run(self, handler, job)
    local req, id, deadline, epoch = job.req, job.id, job.deadline, job.epoch
    if clock.monotonic() >= deadline then
        log.error('zmq.auth: a request waited for a worker longer than %s s: %s',
            self.timeout, describe(req))
        return reply(id, '500')
    end
    -- deny() came while it waited, also if allow() came after it.
    if self.denied or self.epoch ~= epoch then
        return reply(id, '400')
    end
    local call = { done = false, cond = serve.cond() } ---@type zmq.ZapCall
    local f = fiber.new(function()
        local res = { pcall(handler, req) }
        call.finished = clock.monotonic()
        call.res = res
        call.done = true
        self.live[call] = nil
        call.cond:signal()
        self.exited:broadcast()
    end)
    f:name('zmq.auth.handler', { truncate = true })
    call.fiber = f
    self.live[call] = true
    while not call.done and not self.stopped do
        local left = deadline - clock.monotonic()
        if left <= 0 then
            break
        end
        call.cond:wait(left)
    end
    if not call.done or call.finished > deadline then
        if f:status() ~= 'dead' then
            f:cancel()
        end
        if not self.stopped then
            log.error('zmq.auth: the handler took longer than %s s: %s', self.timeout,
                describe(req))
        end
        return reply(id, '500'), not call.done and call or nil
    end
    local res = call.res --[[@as table]]
    if not res[1] then
        log.error('zmq.auth: the handler failed with %s (on %s)', describe_error(res[2]),
            describe(req))
        return reply(id, '500')
    end
    local ok, frames = pcall(reply_of, req, id, res[2], res[3], res[4])
    if not ok then
        log.error('%s (on %s)', tostring(frames), describe(req))
        return reply(id, '500')
    end
    ---@cast frames string[]
    -- An allow of a request that deny() overtook.
    if frames[3] == '200' and (self.denied or self.epoch ~= epoch) then
        return reply(id, '400')
    end
    return frames
end

---Whether the handler is done: stopped, or its socket gone.
---@param self zmq.Zap
---@return boolean
local function ended(self)
    return self.stopped or self.closed
end

---The fiber that receives the requests: each gets its deadline when it is
---received and waits in the queue for a worker; a request answered without
---the handler is answered here.
---@param self zmq.Zap
---@param domain? string
local function receiver(self, domain)
    local sock = self.socket
    while not ended(self) do
        local parts, err = sock:recv_multipart()
        if parts == nil then
            ---@cast err zmq.Error
            if ENDS[err.code] then
                break
            end
            log.error('zmq.auth: %s', tostring(err))
            -- Not fiber.yield(): a failure that repeats would keep the
            -- event loop from running.
            fiber.sleep(0.01)
        else
            ---@cast parts string[]
            local now = clock.monotonic()
            -- The envelope: up to the empty delimiter, or the routing id.
            local n = 1
            for i = 1, #parts do
                if parts[i] == '' then
                    n = i
                    break
                end
            end
            local envelope, body = {}, {}
            for i = 1, n do
                envelope[i] = parts[i]
            end
            for i = n + 1, #parts do
                body[i - n] = parts[i]
            end
            local id = body[2]
            if id == nil then
                log.error('zmq.auth: a ZAP request of %d frames dropped', #body)
            else
                local req, perr = parse(body)
                if req == nil then
                    log.error('zmq.auth: a ZAP request refused: %s', perr)
                    send(self, envelope, reply(id, '400'))
                elseif self.denied or (domain ~= nil and req.domain ~= domain) then
                    send(self, envelope, reply(id, '400'))
                else
                    local queue = self.queue
                    if #queue >= self.queue_max then
                        log.error('zmq.auth: the queue is full (%d requests): %s',
                            #queue, describe(req --[[@as zmq.ZapRequest]]))
                        send(self, envelope, reply(id, '500'))
                    else
                        queue[#queue + 1] = {
                            envelope = envelope, id = id, req = req,
                            deadline = now + self.timeout, epoch = self.epoch,
                        }
                        self.ready:signal()
                        self.queued:signal()
                    end
                end
            end
        end
    end
    self.closed = true
    self.ready:broadcast()
    self.queued:broadcast()
end

---The fiber that answers 500 to the requests that wait for a worker past
---their deadline, whether a worker is free or not. Every request has the
---same timeout, so the oldest has the first deadline.
---@param self zmq.Zap
local function expirer(self)
    local queue = self.queue
    while not ended(self) do
        local job = queue[1]
        local ok = true
        if job == nil then
            ok = pcall(self.queued.wait, self.queued)
        else
            local left = job.deadline - clock.monotonic()
            if left <= 0 then
                table.remove(queue, 1)
                log.error('zmq.auth: a request waited for a worker longer than %s s: %s',
                    self.timeout, describe(job.req))
                send(self, job.envelope, reply(job.id, '500'))
                release(job)
            else
                ok = pcall(self.queued.wait, self.queued, left)
            end
        end
        if not ok then
            return -- cancelled
        end
    end
end

---A worker: handle the requests of the queue, one at a time.
---@param self zmq.Zap
---@param handler zmq.ZapHandler
local function worker(self, handler)
    local queue = self.queue
    while true do
        while #queue == 0 and not ended(self) do
            if not pcall(self.ready.wait, self.ready) then
                return -- cancelled
            end
        end
        if ended(self) then
            return
        end
        local job = table.remove(queue, 1) --[[@as zmq.ZapJob]]
        local ok, frames, call = pcall(run, self, handler, job)
        if not ok then
            log.error('zmq.auth: %s', tostring(frames))
            frames = reply(job.id, '500')
        end
        send(self, job.envelope, frames --[[@as string[] ]])
        release(job)
        -- A handler fiber that did not end by the deadline keeps the
        -- worker until it does (it is cancelled): no more handlers run at
        -- once than there are workers.
        while call ~= nil and not call.done do
            if not pcall(call.cond.wait, call.cond) then
                return -- cancelled
            end
        end
    end
end

-- }}}

local ZAP_USAGE =
    'zmq.auth.zap(handler[, {context = , workers = , timeout = , queue = , domain = }])'

---Serve ZAP for a context: bind a ROUTER to inproc://zeromq.zap.01 of it
---and answer each request by `handler`, run in up to `workers` fibers at
---once, by `timeout` seconds from when the request is received. Returns
---once bound: the sockets bound or connected after it are authenticated by
---it. Raises if the context has a ZAP handler already (EADDRINUSE), of
---this thread or of another one.
---@param handler zmq.ZapHandler
---@param opts? zmq.ZapOpts
---@return zmq.Zap
function M.zap(handler, opts)
    if type(handler) ~= 'function' and
       not (type(handler) == 'table' and getmetatable(handler) ~= nil and
            getmetatable(handler).__call ~= nil) then
        usage_error(2, 'Usage: %s: handler must be a function', ZAP_USAGE)
    end
    if opts ~= nil and type(opts) ~= 'table' then
        usage_error(2, 'Usage: %s: options must be a table', ZAP_USAGE)
    end
    opts = opts or {}
    for key in pairs(opts) do
        if key ~= 'context' and key ~= 'workers' and key ~= 'timeout' and
                key ~= 'queue' and key ~= 'domain' then
            usage_error(2, "Usage: %s: unknown option '%s'", ZAP_USAGE, tostring(key))
        end
    end
    local ctx = opts.context
    if ctx == nil then
        ctx = require('zmq').default_context()
    elseif type(ctx) ~= 'table' or type(ctx.socket) ~= 'function' then
        usage_error(2, 'Usage: %s: context must be a zmq context', ZAP_USAGE)
    end
    ---@cast ctx zmq.Context
    local workers = opts.workers or DEFAULT_WORKERS
    if not serve.is_integer(workers, 1) then
        usage_error(2, 'Usage: %s: workers must be an integer >= 1', ZAP_USAGE)
    end
    local timeout = opts.timeout or DEFAULT_TIMEOUT
    if type(timeout) ~= 'number' or not (timeout > 0) or timeout == math.huge then
        usage_error(2, 'Usage: %s: timeout must be a finite number > 0', ZAP_USAGE)
    end
    local queue_max = opts.queue or DEFAULT_QUEUE
    if not serve.is_integer(queue_max, 1) then
        usage_error(2, 'Usage: %s: queue must be an integer >= 1', ZAP_USAGE)
    end
    local domain = opts.domain
    if domain ~= nil and type(domain) ~= 'string' then
        usage_error(2, 'Usage: %s: domain must be a string', ZAP_USAGE)
    end

    local sock, err = ctx:socket('router', { linger = 0 })
    if sock == nil then
        error(err, 2)
    end
    local ok, berr = sock:bind(ZAP_ENDPOINT)
    if not ok then
        sock:close(0)
        error(berr, 2)
    end

    local self = setmetatable({
        socket = sock,
        timeout = timeout,
        denied = false,
        epoch = 0,
        stopped = false,
        closed = false,
        queue = {},
        queue_max = queue_max,
        ready = serve.cond(),
        queued = serve.cond(),
        live = {},
        exited = serve.cond(),
    }, zap_mt) --[[@as zmq.Zap]]
    fiber.new(receiver, self, domain):name('zmq.auth.zap', { truncate = true })
    fiber.new(expirer, self):name('zmq.auth.zap', { truncate = true })
    for _ = 1, workers do
        fiber.new(worker, self, handler):name('zmq.auth.zap', { truncate = true })
    end
    return self
end

---@param self any
---@param usage string
local function check_zap(self, usage)
    if getmetatable(self) ~= zap_mt then
        usage_error(3, 'Usage: %s', usage)
    end
end

---Refuse (400) every handshake from now on, without asking the handler:
---the requests waiting for a worker at once, and an allow of a request in
---progress. Connections admitted before stay: closing them is the
---application's job.
---@return true
function Zap:deny()
    check_zap(self, 'zap:deny()')
    self.denied = true
    self.epoch = self.epoch + 1
    local queue = self.queue
    for i = 1, #queue do
        local job = queue[i]
        queue[i] = nil
        send(self, job.envelope, reply(job.id, '400'))
        release(job)
    end
    return true
end

---Ask the handler again, after deny().
---@return true
function Zap:allow()
    check_zap(self, 'zap:allow()')
    self.denied = false
    return true
end

---The handler fibers that have not ended, but the calling one.
---@param self zmq.Zap
---@return integer
local function live_count(self)
    local me, n = fiber.self(), 0
    for call in pairs(self.live) do
        if call.fiber ~= me then
            n = n + 1
        end
    end
    return n
end

---The handler fibers that have not ended: those of requests in progress,
---and those that a timeout or stop() cancelled and that still run.
---@return integer
function Zap:handlers()
    check_zap(self, 'zap:handlers()')
    local n = 0
    for _ in pairs(self.live) do
        n = n + 1
    end
    return n
end

local STOP_USAGE = 'zap:stop([timeout])'

---Stop serving: unbind inproc://zeromq.zap.01 and close the socket; the
---requests in progress get no reply (their handshakes fail by the
---handshake_ivl of their sockets), their handler fibers are cancelled.
---Then wait up to `timeout` seconds (the handler's timeout by default) for
---the handler fibers to end: true once none is left (but the calling
---fiber, if a handler calls it), else false and how many still run, which
---is logged. From now on the context has no handler: PLAIN refuses every
---client, CURVE admits every client, NULL with a zap_domain admits every
---client. Stop the protected sockets first. The context may get a new
---handler then.
---@param timeout? number
---@return boolean ok
---@return integer? running
function Zap:stop(timeout)
    check_zap(self, STOP_USAGE)
    if timeout ~= nil and (type(timeout) ~= 'number' or not (timeout >= 0)) then
        usage_error(2, 'Usage: %s: timeout must be a number >= 0', STOP_USAGE)
    end
    if not self.stopped then
        self.stopped = true
        local sock = self.socket
        if not sock:is_closed() then
            -- The unbind is at once: a new zap() may bind right after.
            sock:unbind(ZAP_ENDPOINT)
            sock:close(0)
        end
        local queue = self.queue
        for i = #queue, 1, -1 do
            release(queue[i])
            queue[i] = nil
        end
        self.ready:broadcast()
        self.queued:broadcast()
    end
    local me = fiber.self()
    for call in pairs(self.live) do
        local f = call.fiber
        if f ~= me and f:status() ~= 'dead' then
            f:cancel()
        end
        call.cond:signal()
    end
    local deadline = clock.monotonic() + (timeout or self.timeout)
    while live_count(self) > 0 do
        local left = deadline - clock.monotonic()
        if left <= 0 or not pcall(self.exited.wait, self.exited, left) then
            break
        end
    end
    local n = live_count(self)
    if n > 0 then
        log.warn('zmq.auth: stop: %d handler fiber(s) still running after their cancel', n)
        return false, n
    end
    return true
end

---Whether the handler serves: not stopped, and its socket open (a term of
---its context in this thread closes it).
---@return boolean
function Zap:is_running()
    check_zap(self, 'zap:is_running()')
    return not ended(self) and not self.socket:is_closed()
end

M.ENDPOINT = ZAP_ENDPOINT

return M

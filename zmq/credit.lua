-- Credit-based flow control over ROUTER/DEALER: zmq.credit.router (the
-- server, the only reader of its ROUTER) and zmq.credit.dealer (a client
-- that grants credits as it processes).
--
--   local flow = zmq.credit.router(router, { max_sessions = 1000, lease = 10 })
--   flow:send(peer, data[, timeout])     -- waits for a credit of that peer
--   local peer, data = flow:recv([timeout])
--
--   local inbox = zmq.credit.dealer(dealer, { window = 100, batch = 10 })
--   for msg in inbox:messages() do handle(msg.data); msg:done() end
--
-- Why not HWM: a ROUTER without router_mandatory drops silently at a full
-- HWM; with it a send to that peer gets EAGAIN while POLLOUT means "some
-- peer is ready", so a sender to a slow peer has nothing to wait on; and
-- neither tells a slow peer from a gone one. A credit is the receiver's
-- permission for one message more: the server never has more than
-- `window` messages of a peer that the peer has not done(). It bounds
-- work, it does not deliver: libzmq drops what is in a pipe when its
-- connection goes.
--
-- Wire format. Every message is one frame (after the routing id on the
-- ROUTER), and its first byte is its kind:
--
--   0x00 DATA    the epoch of the sender's session (8 bytes), then the
--                payload as is; both ways. The server's DATA consume
--                credit, the dealer's do not (8 zero bytes when it has no
--                session)
--   0x01 HELLO   dealer -> server: [epoch, window], starts a session;
--                server -> dealer: [epoch, lease], its acknowledgement
--                (lease 0: none)
--   0x02 CREDIT  dealer -> server: [epoch, limit]: the server may have
--                sent `limit` DATA of the session in all (cumulative, so a
--                lost or repeated CREDIT is harmless)
--   0x03 BYE     server -> dealer: [epoch, reason]: the session is over,
--                or the HELLO is refused; dealer -> server: [epoch,
--                reason], the dealer ends it
--
-- Control frames are a msgpack array after the kind byte: epoch an MP_STR
-- of 8 bytes, which the dealer draws from the random source of the system
-- for each session (they do not repeat across processes),
-- window/limit/lease numbers, reason a string. Frames that are not one of
-- these are dropped (logged); so are control frames of an epoch that is
-- not the current one of their peer.
--
-- Sessions. A session is a (routing id, epoch). The dealer starts one
-- after every successful handshake of its connection (its socket monitor),
-- with a new epoch; the server, on a HELLO of a new epoch, ends the
-- session that routing id had (its senders get ECONNRESET,
-- on_session_end is called) and starts a fresh one: `window` credits,
-- nothing inherited. A HELLO of the current epoch is acknowledged again
-- (the dealer resends it until it is). The credits of a session are the
-- server's to use only once its acknowledgement is queued: a DATA never
-- comes before it. A DATA of another epoch than the dealer's current one
-- (sent for a session before) is delivered, but its done() grants nothing.
--
-- Ends of a session: a new HELLO of its routing id ('reset'), no frame
-- from the peer for `lease` seconds ('expired'), EHOSTUNREACH of a send
-- ('unreachable': the connection is gone), a BYE of the dealer ('bye'),
-- flow:close() ('closed'), a CREDIT whose limit is past the DATA sent
-- plus the window ('protocol'). Its senders get a ZMQError of code
-- ECONNRESET with `err.session_end` the reason; the one whose send got
-- EHOSTUNREACH gets that. The server sends a BYE on 'expired', 'closed'
-- and 'protocol'. While the reader waits for room in its recv() queue,
-- the leases are paused: each keeps the time it had left.

local fiber = require('fiber')
local digest = require('digest')
local errno = require('errno')
local log = require('log')
local clock = require('clock') --[[@as {monotonic: fun(): number}]]
local codec = require('zmq.codec')
local serve = require('zmq.serve')

---@type zmq.lib
local lib = require('zmq.lib')

local ETIMEDOUT, ECANCELED = errno.ETIMEDOUT, errno.ECANCELED
local ECONNRESET, ENOTCONN = errno.ECONNRESET, errno.ENOTCONN
local EHOSTUNREACH, EPIPE = errno.EHOSTUNREACH, errno.EPIPE
local ETERM = 156384765

-- The failures that end a reader: the socket is closed, its context
-- terminated, the fiber cancelled.
---@type table<integer, true>
local ENDS = { [errno.ENOTSOCK] = true, [ETERM] = true, [ECANCELED] = true }

local KIND_DATA, KIND_HELLO, KIND_CREDIT, KIND_BYE = 0, 1, 2, 3
local DATA, HELLO, CREDIT, BYE = '\0', '\1', '\2', '\3'

local mp = codec.msgpack

-- The backoff of a send refused with EAGAIN (the HWM of that peer is
-- full), seconds: a timer, the ROUTER's POLLOUT is of any peer.
local BACKOFF_MIN, BACKOFF_MAX = 0.001, 0.05

local MAX_WINDOW = 2 ^ 31

local EPOCH_SIZE = 8
-- The kind byte and the epoch: the head of a DATA frame.
local DATA_HEAD = 1 + EPOCH_SIZE
-- The epoch of the DATA of a dealer that has no session.
local NO_EPOCH = string.rep('\0', EPOCH_SIZE)

local INFINITY = math.huge --[[@as number]]

---@class zmq.credit
local M = {}

---@param level integer
---@param fmt string
---@param ... any
---@return never
local function usage_error(level, fmt, ...)
    error(fmt:format(...), level + 1)
end

---A failure of zmq.credit: a ZMQError; `session_end` when it is the end of
---the session.
---@class zmq.credit.Error: zmq.Error
---@field session_end? string 'reset', 'expired', 'unreachable', 'bye', 'closed', 'protocol'

---@param code integer
---@param reason string
---@param fields? table
---@return zmq.credit.Error
local function credit_error(code, reason, fields)
    local e = { type = 'ZMQError', reason = reason, code = code, op = 'zmq.credit' }
    for k, v in pairs(fields or {}) do
        e[k] = v
    end
    return box.error.new(e) --[[@as zmq.credit.Error]]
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
        return INFINITY
    end
    return clock.monotonic() + timeout
end

---Wait on a cond until `deadline`; raises FiberIsCancelled.
---@param cond zmq.Cond
---@param deadline number
local function wait_until(cond, deadline)
    if deadline == INFINITY then
        cond:wait()
    else
        cond:wait(math.max(0, deadline - clock.monotonic()))
    end
    fiber.testcancel()
end

---The control frame of a kind, its fields msgpack.
---@param kind string
---@param a string the epoch
---@param b any
---@return string
local function control(kind, a, b)
    return kind .. mp.encode({ a, b })
end

---The two fields of a control frame, or nil if it is not one.
---@param frame string
---@return any, any
local function parse_control(frame)
    local ok, v = pcall(mp.decode, frame:sub(2))
    if not ok or type(v) ~= 'table' or #v ~= 2 then
        return nil
    end
    return v[1], v[2]
end

---Whether a value is an epoch: 8 bytes.
---@param v any
---@return boolean
local function is_epoch(v)
    return type(v) == 'string' and #v == EPOCH_SIZE
end

---A new epoch: 8 bytes of the random source of the system, so that no two
---processes (a dealer that starts again with its routing id) draw the same.
---@return string
local function new_epoch()
    return digest.urandom(EPOCH_SIZE)
end

---@param v any
---@return boolean
local function is_count(v)
    return serve.is_integer(v, 0) and v < 2 ^ 53
end

---@param sock any
---@param stype string
---@param usage string
local function check_socket(sock, stype, usage)
    if type(sock) ~= 'table' or type(sock.is_closed) ~= 'function' then
        usage_error(3, 'Usage: %s: a %s socket is required', usage, stype)
    end
    if sock:is_closed() then
        usage_error(3, 'Usage: %s: the socket is closed', usage)
    end
    if sock.opts.type ~= lib.socket_types[stype] then
        usage_error(3, 'Usage: %s: a %s socket is required', usage, stype)
    end
end

-- How long a reader waits at a time for room in its queue, seconds: then
-- it checks its socket.
local STALL_TICK = 0.1

---Whether a socket is closed, or its context terminated (ZMQ_EVENTS fails
---with ETERM).
---@param sock zmq.Socket
---@return boolean
local function socket_gone(sock)
    return sock:is_closed() or not pcall(function() return sock.opts.events end)
end

---Put `item` into `channel`, waiting for room while the socket the item
---came from is there: false when it is closed or terminated, or the
---channel is closed. A reader that waits here does not wait on its
---socket, so nothing else would tell it that the socket is gone.
---@param channel any fiber.channel
---@param item any
---@param sock zmq.Socket
---@param on_tick? fun() called on each turn of the wait
---@return boolean
local function put_watching(channel, item, sock, on_tick)
    while not channel:put(item, STALL_TICK) do
        if channel:is_closed() or socket_gone(sock) then
            return false
        end
        if on_tick ~= nil then
            on_tick()
        end
    end
    return true
end

-- The conds of waits that ended, for the next ones.
---@type zmq.Cond[]
local free_conds = {}

---@return zmq.Cond
local function take_cond()
    return table.remove(free_conds) or serve.cond()
end

-- {{{ Router

---A fiber waiting in flow:send() for a credit, in the queue of its
---session (a doubly linked list: one that gives up leaves at once).
---@class zmq.credit.Waiter
---@field cond zmq.Cond
---@field granted boolean a credit is its (it left the queue)
---@field prev? zmq.credit.Waiter
---@field next? zmq.credit.Waiter

---@class zmq.credit.Session
---@field peer string the routing id
---@field epoch string 8 bytes
---@field window integer
---@field limit integer the DATA the peer allows in all
---@field taken integer credits taken: sent, or being sent
---@field sent integer DATA sent
---@field seen number when the last frame of the peer came, clock.monotonic()
---@field first? zmq.credit.Waiter the queue of the waiters, oldest first
---@field last? zmq.credit.Waiter
---@field waiting integer the waiters in the queue
---@field ready boolean its acknowledgement is queued: its credits may be used
---@field ended? string why it ended

---What a session is, for flow:sessions() and on_session_end.
---@class zmq.credit.SessionInfo
---@field peer string the routing id
---@field epoch string 8 bytes
---@field window integer the credits the session started with
---@field sent integer the DATA sent to it
---@field inflight integer the DATA sent and not done() as the peer last told
---@field credits integer the DATA it may still be sent
---@field waiters integer the senders waiting for a credit
---@field reason? string why it ended: 'reset', 'expired', 'unreachable', 'bye', 'closed', 'protocol'

---@class zmq.credit.RouterOpts
---@field max_sessions? integer sessions at most; a HELLO past it is refused. 1000 by default
---@field lease? number seconds a session lives without a frame of its peer; none by default
---@field on_session_end? fun(session: zmq.credit.SessionInfo) called when a session ends
---@field queue? integer the DATA of peers that wait for flow:recv(), 1000 by default

---@class zmq.credit.RouterState
---@field sock zmq.Socket
---@field sessions table<string, zmq.credit.Session>
---@field count integer
---@field max_sessions integer
---@field lease? number
---@field on_session_end? fun(session: zmq.credit.SessionInfo)
---@field pending zmq.credit.SessionInfo[] the ended sessions on_session_end is to get
---@field notifying boolean a fiber calls on_session_end
---@field inbox any fiber.channel of {peer, data}
---@field stalled boolean the reader waits for room in `inbox`
---@field closed boolean
---@field fibers table<integer, any> the fibers of the flow

---@class zmq.credit.Flow
---@field socket zmq.Socket the ROUTER
---@field package state zmq.credit.RouterState
local Flow = {}

local flow_mt = {
    __index = Flow,
    __tostring = function() return 'zmq.credit.router' end,
}

---@param s zmq.credit.Session
---@return zmq.credit.SessionInfo
local function session_info(s)
    return {
        peer = s.peer,
        epoch = s.epoch,
        window = s.window,
        sent = s.sent,
        inflight = s.sent - (s.limit - s.window),
        credits = s.ready and math.max(0, s.limit - s.taken) or 0,
        waiters = s.waiting,
        reason = s.ended,
    }
end

---Send a control frame to a peer, without waiting: whether it is queued.
---A failure is dropped (the peer resends what it needs).
---@param state zmq.credit.RouterState
---@param peer string
---@param frame string
---@return boolean
local function send_control(state, peer, frame)
    if state.sock:is_closed() then
        return false
    end
    return state.sock:send_multipart({ peer, frame }, 0) == true
end

---@param s zmq.credit.Session
---@param w zmq.credit.Waiter
local function link(s, w)
    local last = s.last
    w.prev = last
    if last ~= nil then
        last.next = w
    else
        s.first = w
    end
    s.last = w
    s.waiting = s.waiting + 1
end

---@param s zmq.credit.Session
---@param w zmq.credit.Waiter
local function unlink(s, w)
    local prev, next = w.prev, w.next
    if prev ~= nil then
        prev.next = next
    else
        s.first = next
    end
    if next ~= nil then
        next.prev = prev
    else
        s.last = prev
    end
    w.prev, w.next = nil, nil
    s.waiting = s.waiting - 1
end

---Give the credits there are to the waiters, oldest first.
---@param s zmq.credit.Session
local function grant(s)
    if not s.ready then
        return
    end
    while s.first ~= nil and s.limit - s.taken > 0 do
        local w = s.first --[[@as zmq.credit.Waiter]]
        unlink(s, w)
        s.taken = s.taken + 1
        w.granted = true
        w.cond:signal()
    end
end

---@param s zmq.credit.Session
local function release(s)
    s.taken = s.taken - 1
    grant(s)
end

---@param s zmq.credit.Session
---@return zmq.credit.Error
local function ended_error(s)
    return credit_error(ECONNRESET, ('zmq.credit: the session ended (%s)'):format(s.ended),
        { session_end = s.ended })
end

---Call on_session_end for the sessions that ended, once the transition
---that ended them is complete: a callback that closes the flow, or yields
---while another fiber changes it, finds a consistent state. One fiber at
---a time calls them, in the order the sessions ended.
---@param state zmq.credit.RouterState
local function notify(state)
    local pending = state.pending
    if state.notifying or #pending == 0 then
        return
    end
    state.notifying = true
    while #pending > 0 do
        local info = table.remove(pending, 1)
        local ok, err = pcall(state.on_session_end, info)
        if not ok then
            log.error('zmq.credit: on_session_end: %s', tostring(err))
        end
    end
    state.notifying = false
end

---End a session: wake its waiters; on_session_end is called by notify().
---@param state zmq.credit.RouterState
---@param s zmq.credit.Session
---@param why string
local function end_session(state, s, why)
    if s.ended ~= nil then
        return
    end
    s.ended = why
    if state.sessions[s.peer] == s then
        state.sessions[s.peer] = nil
        state.count = state.count - 1
    end
    -- Each leaves the queue itself when it runs.
    local w = s.first
    while w ~= nil do
        w.cond:signal()
        w = w.next
    end
    if why == 'expired' or why == 'closed' or why == 'protocol' then
        send_control(state, s.peer, control(BYE, s.epoch, why))
    end
    if state.on_session_end ~= nil then
        table.insert(state.pending, session_info(s))
    end
end

---@param state zmq.credit.RouterState
---@param peer string
---@param epoch any
---@param window any
local function on_hello(state, peer, epoch, window)
    if not is_epoch(epoch) or not serve.is_integer(window, 1) or window > MAX_WINDOW then
        log.warn('zmq.credit: a HELLO that is not [epoch, window], dropped')
        return
    end
    local s = state.sessions[peer]
    if s ~= nil and s.epoch == epoch then
        -- A resend: the dealer has not seen the acknowledgement.
        s.seen = clock.monotonic()
        if send_control(state, peer, control(HELLO, epoch, state.lease or 0)) and
                not s.ready then
            s.ready = true
            grant(s)
        end
        return
    end
    if s ~= nil then
        end_session(state, s, 'reset')
    end
    if state.count >= state.max_sessions then
        send_control(state, peer, control(BYE, epoch, 'max_sessions'))
        return
    end
    ---@type zmq.credit.Session
    local new = {
        peer = peer,
        epoch = epoch,
        window = window,
        limit = window,
        taken = 0,
        sent = 0,
        seen = clock.monotonic(),
        waiting = 0,
        ready = false,
    }
    state.sessions[peer] = new
    state.count = state.count + 1
    -- No DATA before the acknowledgement: until one is queued (a resend
    -- of the HELLO asks again), the credits wait.
    new.ready = send_control(state, peer, control(HELLO, epoch, state.lease or 0))
end

---@param state zmq.credit.RouterState
---@param peer string
---@param epoch any
---@param limit any
local function on_credit(state, peer, epoch, limit)
    if not is_epoch(epoch) or not is_count(limit) then
        log.warn('zmq.credit: a CREDIT that is not [epoch, limit], dropped')
        return
    end
    local s = state.sessions[peer]
    if s == nil then
        -- The dealer thinks it has a session: tell it it has none.
        send_control(state, peer, control(BYE, epoch, 'no session'))
        return
    end
    if s.epoch ~= epoch then
        return -- of a session before
    end
    s.seen = clock.monotonic()
    -- The peer has done no more than it got: a limit past what was sent
    -- plus the window breaks the bound, and the protocol.
    if limit > s.sent + s.window then
        log.warn('zmq.credit: a CREDIT past the window, the session ends')
        end_session(state, s, 'protocol')
        return
    end
    if limit > s.limit then
        s.limit = limit
        grant(s)
    end
end

---End every session, stop the fibers; the socket stays open.
---@param state zmq.credit.RouterState
local function close_router(state)
    if state.closed then
        return
    end
    state.closed = true
    local self = fiber.self()
    for _, f in pairs(state.fibers) do
        if f ~= self and f:status() ~= 'dead' then
            f:cancel()
        end
    end
    for _, s in pairs(state.sessions) do
        end_session(state, s, 'closed')
    end
    state.inbox:close()
    notify(state)
end

---@param state zmq.credit.RouterState
---@param parts string[]
local function on_message(state, parts)
    local peer, frame = parts[1], parts[2]
    if #parts ~= 2 or frame == '' then
        log.warn('zmq.credit: a message of %d frames, dropped', #parts)
        return
    end
    ---@cast peer string
    ---@cast frame string
    local kind = frame:byte(1)
    if kind == KIND_DATA then
        if #frame < DATA_HEAD then
            log.warn('zmq.credit: a DATA without an epoch, dropped')
            return
        end
        local s = state.sessions[peer]
        if s ~= nil and s.epoch == frame:sub(2, DATA_HEAD) then
            s.seen = clock.monotonic()
        end
        local item = { peer, frame:sub(DATA_HEAD + 1) }
        if not state.inbox:put(item, 0) then
            -- Stalled: nothing of the peers is read, so their leases are
            -- paused, each keeping the time it has left.
            state.stalled = true
            local last = clock.monotonic()
            local function pause_leases()
                local now = clock.monotonic()
                for _, ss in pairs(state.sessions) do
                    ss.seen = ss.seen + (now - last)
                end
                last = now
            end
            local put = put_watching(state.inbox, item, state.sock, pause_leases)
            pause_leases()
            state.stalled = false
            if not put then
                close_router(state)
            end
        end
        return
    end
    local a, b = parse_control(frame)
    if kind == KIND_HELLO then
        on_hello(state, peer, a, b)
    elseif kind == KIND_CREDIT then
        on_credit(state, peer, a, b)
    elseif kind == KIND_BYE then
        local s = state.sessions[peer]
        if s ~= nil and s.epoch == a then
            end_session(state, s, 'bye')
        end
    else
        log.warn('zmq.credit: a frame of an unknown kind %d, dropped', kind)
    end
end

---The only reader of the ROUTER.
---@param state zmq.credit.RouterState
local function router_reader(state)
    local sock = state.sock
    while not state.closed and not sock:is_closed() do
        local parts, err = sock:recv_multipart()
        if parts ~= nil then
            ---@cast parts string[]
            local ok, e = pcall(on_message, state, parts)
            notify(state)
            if not ok then
                if state.closed then
                    break
                end
                log.error('zmq.credit: %s', tostring(e))
            end
        elseif ENDS[err.code] then
            break
        else
            log.error('zmq.credit: %s', tostring(err))
            fiber.sleep(0.01)
        end
    end
    close_router(state)
end

---Expire the sessions that have been silent for `lease` seconds.
---@param state zmq.credit.RouterState
local function lease_keeper(state)
    local lease = state.lease --[[@as number]]
    local tick = math.min(1, math.max(0.005, lease / 4))
    while not state.closed do
        fiber.sleep(tick)
        -- While the reader waits for room for a DATA (the application does
        -- not recv()), nothing of the peers is read: the reader pauses the
        -- leases, no lease runs out.
        if not state.stalled then
            local now = clock.monotonic()
            for _, s in pairs(state.sessions) do
                if now - s.seen > lease then
                    end_session(state, s, 'expired')
                end
            end
            notify(state)
        end
    end
end

local ROUTER_USAGE = 'zmq.credit.router(router[, {max_sessions = , lease = , on_session_end = , queue = }])'

---Credit-based flow control on a ROUTER socket: the flow is from then on
---the only reader of the socket (do not recv() on it). Sets
---`router_mandatory` and `router_handover` on it. Close the flow when done
---with it; the socket stays the caller's.
---@param sock zmq.Socket a ROUTER
---@param opts? zmq.credit.RouterOpts
---@return zmq.credit.Flow
function M.router(sock, opts)
    check_socket(sock, 'router', ROUTER_USAGE)
    if opts ~= nil and type(opts) ~= 'table' then
        usage_error(2, 'Usage: %s: options must be a table', ROUTER_USAGE)
    end
    opts = opts or {}
    local max_sessions = opts.max_sessions or 1000
    if not serve.is_integer(max_sessions, 1) then
        usage_error(2, 'Usage: %s: max_sessions must be an integer >= 1', ROUTER_USAGE)
    end
    local lease = opts.lease
    if lease ~= nil and (type(lease) ~= 'number' or not (lease > 0) or lease == math.huge) then
        usage_error(2, 'Usage: %s: lease must be a number > 0', ROUTER_USAGE)
    end
    if opts.on_session_end ~= nil and type(opts.on_session_end) ~= 'function' then
        usage_error(2, 'Usage: %s: on_session_end must be a function', ROUTER_USAGE)
    end
    local qsize = opts.queue or 1000
    if not serve.is_integer(qsize, 1) then
        usage_error(2, 'Usage: %s: queue must be an integer >= 1', ROUTER_USAGE)
    end
    -- EHOSTUNREACH, not a silent drop, for a peer that is gone; EAGAIN for
    -- a full one. A reconnect with the same routing id takes it over (a new
    -- session follows); without handover libzmq 4.3.5 ignores that peer.
    sock.opts.router_mandatory = true
    sock.opts.router_handover = true
    local state = {
        sock = sock,
        sessions = {},
        count = 0,
        max_sessions = max_sessions,
        lease = lease,
        on_session_end = opts.on_session_end,
        pending = {},
        notifying = false,
        inbox = fiber.channel(qsize),
        stalled = false,
        closed = false,
        fibers = {},
    }
    local f = fiber.new(router_reader, state)
    f:name('zmq.credit.router', { truncate = true })
    state.fibers[1] = f
    if lease ~= nil then
        f = fiber.new(lease_keeper, state)
        f:name('zmq.credit.lease', { truncate = true })
        state.fibers[2] = f
    end
    return setmetatable({ socket = sock, state = state }, flow_mt) --[[@as zmq.credit.Flow]]
end

---@param self any
---@param usage string
---@return zmq.credit.RouterState
local function router_state(self, usage)
    if getmetatable(self) ~= flow_mt then
        usage_error(3, 'Usage: %s', usage)
    end
    return self.state
end

---Wait for a credit of the session until `deadline`: true, or nil and the
---error. Raises FiberIsCancelled, the credit returned.
---@param s zmq.credit.Session
---@param deadline number
---@return true|nil
---@return zmq.credit.Error?
local function acquire(s, deadline)
    if s.ready and s.first == nil and s.limit - s.taken > 0 then
        s.taken = s.taken + 1
        return true
    end
    if deadline <= clock.monotonic() then
        return nil, credit_error(ETIMEDOUT, 'zmq.credit: no credit: ' .. lib.strerror(ETIMEDOUT))
    end
    ---@type zmq.credit.Waiter
    local w = { cond = take_cond(), granted = false }
    link(s, w)
    local ok, err = pcall(function()
        while not w.granted and s.ended == nil and clock.monotonic() < deadline do
            wait_until(w.cond, deadline)
        end
    end)
    if not w.granted then
        unlink(s, w)
    end
    free_conds[#free_conds + 1] = w.cond
    if not ok then
        if w.granted then
            release(s)
        end
        error(err, 0)
    end
    if s.ended ~= nil then
        return nil, ended_error(s)
    end
    if w.granted then
        return true
    end
    return nil, credit_error(ETIMEDOUT, 'zmq.credit: no credit: ' .. lib.strerror(ETIMEDOUT))
end

---Hand the frame to libzmq: a credit is taken. EAGAIN (the HWM of that
---peer is full) is tried again after a backoff until the deadline.
---@param state zmq.credit.RouterState
---@param s zmq.credit.Session
---@param frame string
---@param deadline number
---@return true|nil
---@return zmq.credit.Error?
local function send_data(state, s, frame, deadline)
    local sock = state.sock
    local backoff = BACKOFF_MIN
    local parts = { s.peer, frame }
    while true do
        if s.ended ~= nil then
            return nil, ended_error(s)
        end
        -- A cancelled fiber hands nothing over: the credit goes back.
        local alive, e = pcall(fiber.testcancel)
        if not alive then
            release(s)
            error(e, 0)
        end
        if sock:is_closed() then
            release(s)
            return nil, credit_error(errno.ENOTSOCK, 'zmq.credit: the socket is closed')
        end
        local ok, err = sock:send_multipart(parts, 0)
        if ok then
            s.sent = s.sent + 1
            return true
        end
        ---@cast err zmq.Error
        if err.code == EHOSTUNREACH then
            end_session(state, s, 'unreachable')
            notify(state)
            return nil, err
        end
        local left = deadline - clock.monotonic()
        if err.code ~= ETIMEDOUT or left <= 0 then
            release(s)
            return nil, err
        end
        local slept, serr = pcall(fiber.sleep, math.min(backoff, left))
        if not slept then
            release(s)
            error(serr, 0)
        end
        backoff = math.min(backoff * 2, BACKOFF_MAX)
    end
end

local SEND_USAGE = 'flow:send(peer, data[, timeout])'

---Send one DATA frame to the session of `peer`, waiting for a credit of
---that session only (never for the socket). `nil, err` on failure: ENOTCONN
---(no session of that peer), ETIMEDOUT (no credit in time, or the HWM of
---the peer stayed full: the credit is returned), ECONNRESET (the session
---ended meanwhile, `err.session_end` says why), EHOSTUNREACH (the peer is
---gone; its session ends). Raises FiberIsCancelled when the fiber is
---cancelled before the frame is handed to libzmq (the credit is returned).
---@param peer string the routing id
---@param data string
---@param timeout? number seconds; nil waits forever
---@return true|nil ok
---@return zmq.credit.Error? err
function Flow:send(peer, data, timeout)
    local state = router_state(self, SEND_USAGE)
    if type(peer) ~= 'string' then
        usage_error(2, 'Usage: %s: peer must be a string', SEND_USAGE)
    end
    if type(data) ~= 'string' then
        usage_error(2, 'Usage: %s: data must be a string', SEND_USAGE)
    end
    check_timeout(timeout, SEND_USAGE)
    if state.closed then
        error('zmq: credit flow is closed', 2)
    end
    -- Before a credit is taken, whatever there are.
    fiber.testcancel()
    local s = state.sessions[peer]
    if s == nil then
        return nil, credit_error(ENOTCONN, 'zmq.credit: no session of the peer')
    end
    local deadline = deadline_of(timeout)
    local ok, err = acquire(s, deadline)
    if not ok then
        return nil, err
    end
    return send_data(state, s, DATA .. s.epoch .. data, deadline)
end

local RECV_USAGE = 'flow:recv([timeout])'

---The next DATA of a peer: its routing id and the payload, or nil and an
---error: ETIMEDOUT, EPIPE once the flow is closed.
---@param timeout? number
---@return string|nil peer
---@return string|zmq.credit.Error data_or_err
function Flow:recv(timeout)
    local state = router_state(self, RECV_USAGE)
    check_timeout(timeout, RECV_USAGE)
    local item = state.inbox:get(timeout)
    if item == nil then
        if state.inbox:is_closed() then
            return nil, credit_error(EPIPE, 'zmq.credit: the flow is closed')
        end
        return nil, credit_error(ETIMEDOUT, 'zmq.credit: ' .. lib.strerror(ETIMEDOUT))
    end
    return item[1], item[2]
end

---The DATA sent to the session of `peer` that it has not done(), as it
---last told; nil when it has no session.
---@param peer string
---@return integer?
function Flow:inflight(peer)
    local state = router_state(self, 'flow:inflight(peer)')
    local s = state.sessions[peer]
    if s == nil then
        return nil
    end
    return s.sent - (s.limit - s.window)
end

---The session of `peer` as flow:sessions() gives each, nil when it has
---none: its `epoch` tells a session of that routing id from the one
---before.
---@param peer string
---@return zmq.credit.SessionInfo?
function Flow:session(peer)
    local state = router_state(self, 'flow:session(peer)')
    local s = state.sessions[peer]
    if s == nil then
        return nil
    end
    return session_info(s)
end

---The sessions there are.
---@return zmq.credit.SessionInfo[]
function Flow:sessions()
    local state = router_state(self, 'flow:sessions()')
    local list = {}
    for _, s in pairs(state.sessions) do
        list[#list + 1] = session_info(s)
    end
    return list
end

---End every session (their senders get ECONNRESET, the peers a BYE) and
---stop reading the socket; flow:recv() then fails with EPIPE. The socket
---stays open.
---@return true
function Flow:close()
    close_router(router_state(self, 'flow:close()'))
    return true
end

---@return boolean
function Flow:is_closed()
    return router_state(self, 'flow:is_closed()').closed
end

-- }}}

-- {{{ Dealer

---@class zmq.credit.DealerOpts
---@field window? integer the DATA the server may have sent and not done(), 100 by default
---@field batch? integer done() of that many grant credits again, at most `window`; window / 10 by default (at least 1)
---@field interval? number seconds between resends of the current HELLO or CREDIT, 1 by default (a third of the lease of the server at most)

---@class zmq.credit.DealerState
---@field sock zmq.Socket
---@field monitor zmq.Monitor
---@field window integer
---@field batch integer
---@field interval number
---@field tick number the interval in effect
---@field epoch? string the current session (8 bytes); nil: none
---@field acked boolean the server acknowledged the session
---@field done integer the DATA of the session done()
---@field limit integer the limit granted last
---@field base integer `done` at the last grant
---@field connected? boolean as the monitor says; nil: not known yet
---@field bye? string the reason of the last BYE of the server
---@field inbox any fiber.channel of messages
---@field wake zmq.Cond signalled when the tick changes
---@field closed boolean
---@field fibers table<integer, any>

---A message of the server.
---@class zmq.credit.Message
---@field data string
---@field package state zmq.credit.DealerState
---@field package credited? string the epoch of the session it was credited by; nil: none
---@field package finished boolean
local Message = {}

local message_mt = {
    __index = Message,
    __tostring = function() return 'zmq.credit.message' end,
}

---@class zmq.credit.Inbox
---@field socket zmq.Socket the DEALER
---@field package state zmq.credit.DealerState
local Inbox = {}

local inbox_mt = {
    __index = Inbox,
    __tostring = function() return 'zmq.credit.dealer' end,
}

---@param state zmq.credit.DealerState
---@param frame string
local function dealer_send(state, frame)
    if state.closed or state.sock:is_closed() then
        return
    end
    state.sock:send(frame, 0) -- a failure: the next tick resends
end

---Start a new session: a new epoch, `window` credits.
---@param state zmq.credit.DealerState
local function new_session(state)
    local epoch = new_epoch()
    state.epoch = epoch
    state.acked = false
    state.done = 0
    state.base = 0
    state.limit = state.window
    dealer_send(state, control(HELLO, epoch, state.window))
end

---What the next tick resends.
---@param state zmq.credit.DealerState
local function resend(state)
    if state.connected == false then
        return
    end
    if state.epoch == nil then
        new_session(state)
    elseif not state.acked then
        dealer_send(state, control(HELLO, state.epoch, state.window))
    else
        dealer_send(state, control(CREDIT, state.epoch, state.limit))
    end
end

---@param state zmq.credit.DealerState
local function close_dealer(state)
    if state.closed then
        return
    end
    -- Acknowledged or not: the server may have the session already (its
    -- HELLO went at creation). A BYE of a session it has not is dropped.
    if state.epoch ~= nil then
        dealer_send(state, control(BYE, state.epoch, 'closed'))
    end
    state.closed = true
    local self = fiber.self()
    for _, f in pairs(state.fibers) do
        if f ~= self and f:status() ~= 'dead' then
            f:cancel()
        end
    end
    if state.monitor ~= nil then
        state.monitor:close()
    end
    state.inbox:close()
end

---@param state zmq.credit.DealerState
---@param frame string
local function on_dealer_frame(state, frame)
    local kind = frame:byte(1)
    if kind == KIND_DATA then
        if #frame < DATA_HEAD then
            log.warn('zmq.credit: a DATA without an epoch, dropped')
            return
        end
        -- Credited by the current session only: one of a session before
        -- grants nothing when done.
        local msg = setmetatable({
            data = frame:sub(DATA_HEAD + 1),
            state = state,
            credited = frame:sub(2, DATA_HEAD),
            finished = false,
        }, message_mt)
        if not state.inbox:put(msg, 0) and not put_watching(state.inbox, msg, state.sock) then
            close_dealer(state)
        end
        return
    end
    local epoch, value = parse_control(frame)
    if epoch == nil or epoch ~= state.epoch then
        return -- of another session, or not one
    end
    if kind == KIND_HELLO then
        if not state.acked then
            state.acked = true
            local tick = state.interval
            if type(value) == 'number' and value > 0 then
                tick = math.min(tick, value / 3)
            end
            if tick ~= state.tick then
                state.tick = tick
                state.wake:signal()
            end
        end
    elseif kind == KIND_BYE then
        state.epoch = nil
        state.acked = false
        state.bye = type(value) == 'string' and value or 'bye'
    end
end

---@param state zmq.credit.DealerState
local function dealer_reader(state)
    local sock = state.sock
    while not state.closed and not sock:is_closed() do
        local frame, err = sock:recv()
        if frame ~= nil then
            ---@cast frame string
            if frame ~= '' then
                on_dealer_frame(state, frame)
            end
        elseif ENDS[err.code] then
            break
        else
            log.error('zmq.credit: %s', tostring(err))
            fiber.sleep(0.01)
        end
    end
    close_dealer(state)
end

---Follow the connection: a session per handshake.
---@param state zmq.credit.DealerState
local function dealer_monitor(state)
    while not state.closed do
        local ev, err = state.monitor:recv()
        if ev ~= nil then
            if ev.event == 'handshake_succeeded' then
                if state.connected == nil and state.epoch ~= nil and not state.acked then
                    -- The first connection the monitor sees: the HELLO
                    -- sent at creation goes over it (or failed). Again,
                    -- of the same epoch, rather than a session more.
                    dealer_send(state, control(HELLO, state.epoch, state.window))
                else
                    new_session(state)
                end
                state.connected = true
            elseif ev.event == 'disconnected' then
                state.connected = false
            end
        elseif ENDS[err.code] then
            break
        else
            log.error('zmq.credit: monitor: %s', tostring(err))
            fiber.sleep(0.01)
        end
    end
end

---Resend the HELLO or the CREDIT every tick.
---@param state zmq.credit.DealerState
local function dealer_ticker(state)
    local last = clock.monotonic()
    while not state.closed do
        -- The tick may shrink meanwhile (the lease of an acknowledgement):
        -- state.wake is signalled then.
        local left = last + state.tick - clock.monotonic()
        if left > 0 then
            state.wake:wait(left)
            fiber.testcancel()
        else
            resend(state)
            last = clock.monotonic()
        end
    end
end

local DEALER_USAGE = 'zmq.credit.dealer(dealer[, {window = , batch = , interval = }])'

---The receiving side: a DEALER whose DATA come as messages to done(). It
---starts a session after each handshake of its connection (tcp:// or
---ipc://: inproc:// has none, so only the session started at creation),
---connected to one ROUTER of zmq.credit.router. The inbox is then the
---only reader of the socket. Close it when done; the socket stays the
---caller's.
---@param sock zmq.Socket a DEALER
---@param opts? zmq.credit.DealerOpts
---@return zmq.credit.Inbox|nil inbox
---@return zmq.Error? err the monitor of the socket failed
function M.dealer(sock, opts)
    check_socket(sock, 'dealer', DEALER_USAGE)
    if opts ~= nil and type(opts) ~= 'table' then
        usage_error(2, 'Usage: %s: options must be a table', DEALER_USAGE)
    end
    opts = opts or {}
    local window = opts.window or 100
    if not serve.is_integer(window, 1) or window > MAX_WINDOW then
        usage_error(2, 'Usage: %s: window must be an integer from 1 to 2^31', DEALER_USAGE)
    end
    local batch = opts.batch or math.max(1, math.floor(window / 10))
    if not serve.is_integer(batch, 1) then
        usage_error(2, 'Usage: %s: batch must be an integer >= 1', DEALER_USAGE)
    end
    if batch > window then
        -- The server would wait for credits the dealer grants only after
        -- more messages than the server may send.
        usage_error(2, 'Usage: %s: batch must not exceed window', DEALER_USAGE)
    end
    local interval = opts.interval or 1
    if type(interval) ~= 'number' or not (interval > 0) or interval == math.huge then
        usage_error(2, 'Usage: %s: interval must be a number > 0', DEALER_USAGE)
    end
    local mon, err = sock:monitor({ 'handshake_succeeded', 'disconnected' })
    if mon == nil then
        return nil, err
    end
    local state = {
        sock = sock,
        monitor = mon,
        window = window,
        batch = batch,
        interval = interval,
        tick = interval,
        acked = false,
        done = 0,
        limit = window,
        base = 0,
        inbox = fiber.channel(window),
        wake = serve.cond(),
        closed = false,
        fibers = {},
    } --[[@as zmq.credit.DealerState]]
    -- The handshake may be over already: a session now (one more follows
    -- if the monitor sees the handshake).
    new_session(state)
    local f = fiber.new(dealer_reader, state)
    f:name('zmq.credit.dealer', { truncate = true })
    state.fibers[1] = f
    f = fiber.new(dealer_monitor, state)
    f:name('zmq.credit.monitor', { truncate = true })
    state.fibers[2] = f
    f = fiber.new(dealer_ticker, state)
    f:name('zmq.credit.ticker', { truncate = true })
    state.fibers[3] = f
    return setmetatable({ socket = sock, state = state }, inbox_mt) --[[@as zmq.credit.Inbox]]
end

---@param self any
---@param usage string
---@return zmq.credit.DealerState
local function dealer_state(self, usage)
    if getmetatable(self) ~= inbox_mt then
        usage_error(3, 'Usage: %s', usage)
    end
    return self.state
end

local INBOX_RECV_USAGE = 'inbox:recv([timeout])'

---The next message, or nil and an error: ETIMEDOUT, EPIPE once the inbox
---is closed.
---@param timeout? number
---@return zmq.credit.Message|nil msg
---@return zmq.credit.Error? err
function Inbox:recv(timeout)
    local state = dealer_state(self, INBOX_RECV_USAGE)
    check_timeout(timeout, INBOX_RECV_USAGE)
    local msg = state.inbox:get(timeout)
    if msg == nil then
        if state.inbox:is_closed() then
            return nil, credit_error(EPIPE, 'zmq.credit: the inbox is closed')
        end
        return nil, credit_error(ETIMEDOUT, 'zmq.credit: ' .. lib.strerror(ETIMEDOUT))
    end
    return msg
end

---An iterator of the messages: `for msg in inbox:messages() do`. It ends
---when the inbox is closed, or when `timeout` passes with no message.
---@param timeout? number
---@return fun(): zmq.credit.Message?
function Inbox:messages(timeout)
    local state = dealer_state(self, 'inbox:messages([timeout])')
    check_timeout(timeout, 'inbox:messages([timeout])')
    return function()
        return state.inbox:get(timeout)
    end
end

local INBOX_SEND_USAGE = 'inbox:send(data[, timeout])'

---Send one DATA frame to the server (it gets it from flow:recv()); no
---credit is involved.
---@param data string
---@param timeout? number
---@return true|nil ok
---@return zmq.Error? err
function Inbox:send(data, timeout)
    local state = dealer_state(self, INBOX_SEND_USAGE)
    if type(data) ~= 'string' then
        usage_error(2, 'Usage: %s: data must be a string', INBOX_SEND_USAGE)
    end
    check_timeout(timeout, INBOX_SEND_USAGE)
    if state.closed then
        error('zmq: credit inbox is closed', 2)
    end
    return state.sock:send(DATA .. (state.epoch or NO_EPOCH) .. data, timeout)
end

---What the inbox knows of its session.
---@return {epoch: string?, acked: boolean, window: integer, done: integer, limit: integer, connected: boolean?, bye: string?}
function Inbox:status()
    local state = dealer_state(self, 'inbox:status()')
    return {
        epoch = state.epoch,
        acked = state.acked,
        window = state.window,
        done = state.done,
        limit = state.limit,
        connected = state.connected,
        bye = state.bye,
    }
end

---Stop: a BYE ends the session on the server, the iterators end. The
---socket stays open.
---@return true
function Inbox:close()
    close_dealer(dealer_state(self, 'inbox:close()'))
    return true
end

---@return boolean
function Inbox:is_closed()
    return dealer_state(self, 'inbox:is_closed()').closed
end

---The message is handled: once `batch` of them are, the server gets
---`batch` credits more. A second done() raises.
---@return true
function Message:done()
    if getmetatable(self) ~= message_mt then
        usage_error(2, 'Usage: msg:done()')
    end
    if self.finished then
        error('zmq.credit: msg:done() called twice', 2)
    end
    self.finished = true
    local state = self.state
    local epoch = state.epoch
    if self.credited == nil or self.credited ~= epoch or epoch == nil or state.closed then
        return true -- not credited, or of a session before
    end
    local done = state.done + 1 --[[@as integer]]
    state.done = done
    if done - state.base >= state.batch then
        local limit = done + state.window --[[@as integer]]
        state.base = done
        state.limit = limit
        dealer_send(state, control(CREDIT, epoch, limit))
    end
    return true
end

-- }}}

return M

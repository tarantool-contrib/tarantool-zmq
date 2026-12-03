-- The broker: a single node, memtx streams (stage 1), CURVE and
-- authorisation by principal (stage 4).
--
-- It is the Tarantool 3 role roles.zmq-broker (validate, apply, stop: the
-- schema, the retention fiber, the ZAP handler and the fibers that serve)
-- that serves ROUTER sockets which zmq.role opens
-- (examples/broker/config.yaml). Its fibers receive each request with its
-- metadata, whose User-Id is the principal that ZAP gave the connection;
-- `handle(request, meta)` checks the principal and its rights (authz.lua)
-- and returns the reply, which is sent once it returns, so no transaction
-- is ever open across a send or a recv. README.md states the protocol and
-- every guarantee; this file is the implementation of them.
local ffi = require('ffi')
local fiber = require('fiber')
local log = require('log')
local msgpack = require('msgpack')
local errno = require('errno')
local zmq = require('zmq')
local authz = require('zmq_broker.authz')
-- Stage 3 (README-ha.md): the codes of a failed commit, and whether the
-- spaces are synchronous (the role roles.zmq-broker-ha is in the config).
local ha = require('zmq_broker.ha')
local flow = require('zmq_broker.flow')

local MAX_NAME = 255    -- bytes of a topic, a group, a producer id
local MAX_FETCH = 1000  -- messages of one FETCH
local MAX_BATCH = 1000  -- messages of one PUBLISH_BATCH
local TRIM_BATCH = 1000 -- messages that retention deletes per transaction
local MAX_INT = 2 ^ 53  -- integers above are not exact in a Lua number

---@class broker.Reply
---@field ok boolean
---@field id? any the id of the request, as it came
---@field code? string the error code when not ok
---@field message? string
---@field [string] any

---@class broker.Retention
---@field ttl? number seconds a message is kept after it is published
---@field max_messages? integer messages kept per partition
---@field interval? number seconds between two passes, 1 by default

---@class broker.ZapConfig
---@field workers? integer handshakes checked at once, 1 by default
---@field timeout? number seconds a handshake's check has, 5 by default

---@class broker.Config
---@field retention? broker.Retention
---@field context? string the name of the context of zmq.role (its `context.name`), "broker" by default: ZAP runs on it
---@field sockets? string[] the sockets of zmq.role the broker serves, {"broker"} by default; none with {} (the bench serves a socket of its own with serve())
---@field workers? integer fibers that serve each socket, 64 by default
---@field zap? broker.ZapConfig
---@field flow? flow.Config push delivery and the bounds of producers (flow.lua, stage 5)

---What is used of fiber.cond() and of a fiber: Tarantool ships no
---EmmyLua types of them.
---@class broker.Cond
---@field wait fun(self: broker.Cond, timeout?: number): boolean
---@field signal fun(self: broker.Cond)
---@field broadcast fun(self: broker.Cond)

---@class broker.Fiber
---@field status fun(self: broker.Fiber): string
---@field cancel fun(self: broker.Fiber)

---@class broker.Latch
---@field cond broker.Cond
---@field busy boolean
---@field waiters integer

local M = {}

---Test hooks, nil in production.
---@class broker.TestHooks
---@field drop_reply? fun(request: table, reply: broker.Reply): boolean true: handle() sends no reply, as if it were lost after the work is done
---@field before_commit? fun() runs in a publish just before box.commit(); may yield

---@type broker.TestHooks
M.test_hooks = {}

---@type broker.Retention
local retention = { interval = 1 }
---@type broker.Fiber?
local retention_fiber
-- Signalled by apply(): a new config takes effect now, not after the
-- interval of the old one.
local retention_wakeup = fiber.cond() --[[@as broker.Cond]]

---@type table<string, broker.Latch>
local latches = {}

---@param ... any
---@return table
local function pack(...)
    return { n = select('#', ...), ... }
end

---Run fn(...) holding the latch of `key`: the callers of one key run one at
---a time, in the order they came, whether or not fn yields. The latch of
---a key no one holds or waits for is forgotten.
---@param key string
---@param fn fun(...): ...
---@return ...
local function with_latch(key, fn, ...)
    local l = latches[key]
    if l == nil then
        l = { cond = fiber.cond() --[[@as broker.Cond]], busy = false, waiters = 0 }
        latches[key] = l
    end
    while l.busy do
        l.waiters = l.waiters + 1
        local ok, err = pcall(l.cond.wait, l.cond)
        l.waiters = l.waiters - 1
        if not ok then
            l.cond:signal() -- the signal may have been ours: pass it on
            error(err, 0)
        end
    end
    l.busy = true
    local res = pack(pcall(fn, ...))
    l.busy = false
    if l.waiters > 0 then
        l.cond:signal()
    elseif latches[key] == l then
        latches[key] = nil
    end
    if not res[1] then
        error(res[2], 0)
    end
    return unpack(res, 2, res.n)
end

---@param code string
---@param message string
---@param extra? table
---@return broker.Reply
local function failure(code, message, extra)
    local reply = { ok = false, code = code, message = message }
    for k, v in pairs(extra or {}) do
        reply[k] = v
    end
    return reply
end

---@param earliest integer
---@return broker.Reply
local function expired(earliest)
    return failure('OFFSET_EXPIRED', 'the offset is gone by retention',
        { earliest = earliest })
end

---@param next_offset integer
---@return broker.Reply
local function out_of_range(next_offset)
    return failure('OFFSET_OUT_OF_RANGE', 'the offset is not published yet',
        { next = next_offset })
end

---The earliest offset still kept and the next offset to assign. Called in
---a read-confirmed transaction, or under the latch of the partition.
---@param topic string
---@param partition integer
---@return integer earliest
---@return integer next
local function bounds(topic, partition)
    local p = box.space.broker_partitions:get({ topic, partition })
    if p == nil then
        return 0, 0
    end
    return p.earliest, p.next
end

---fn(...) in a read-only transaction that sees only what is written to
---the WAL (read-confirmed): never a change whose commit is still going on,
---which could yet be rolled back. Such a transaction does not yield.
---@param fn function
---@return ...
local function read_confirmed(fn, ...)
    box.begin({ txn_isolation = 'read-confirmed' })
    local res = pack(pcall(fn, ...))
    box.commit()
    if not res[1] then
        error(res[2], 0)
    end
    return unpack(res, 2, res.n)
end

-- The keys of the latches: a kind, then names, which hold no NUL.

---@param topic string
---@param partition integer
---@return string
local function partition_key(topic, partition)
    -- %.0f: every integer below 2^53 exactly, whether a number or the
    -- uint64_t cdata of a tuple field (converted first).
    return ('partition\0%s\0%.0f'):format(topic, tonumber(partition))
end

---@param principal string the incarnation of the principal (broker.Principal.id)
---@param producer_id string
---@return string
local function producer_key(principal, producer_id)
    return 'producer\0' .. principal .. '\0' .. producer_id
end

---The new messages of a publish, in the transaction of the caller: each
---(principal, producer_id, seq) already kept gives its offset back, a new
---one is appended at the next offset. A seq kept with another topic,
---partition or payload refuses the whole publish.
---@return broker.Reply
local function append(principal, topic, partition, producer_id, first_seq, payloads)
    local messages = box.space.broker_messages
    local earliest, first_offset = bounds(topic, partition)
    local next_offset = first_offset
    local offsets = {}
    for i, payload in ipairs(payloads) do
        local seq = first_seq + i - 1
        local old = messages.index.dedup:get({ principal, producer_id, seq })
        if old ~= nil then
            if old.topic ~= topic or old.partition ~= partition or
                old.payload ~= payload then
                return failure('SEQ_CONFLICT',
                    'the seq is taken by another message', { seq = seq })
            end
            offsets[i] = old.offset
        else
            messages:insert({ topic, partition, next_offset, fiber.time(),
                principal, producer_id, seq, payload })
            offsets[i] = next_offset
            next_offset = next_offset + 1
        end
    end
    local duplicate = next_offset == first_offset
    if not duplicate then
        box.space.broker_partitions:replace({ topic, partition, next_offset, earliest })
    end
    return { ok = true, offsets = offsets, duplicate = duplicate }
end

---One try of a publish: its transaction, committed or rolled back. The
---reply, or nil and the error that rolled it back. It reads at
---read-confirmed, whatever the global txn_isolation: a dedup key whose
---commit is still going on is never taken for a duplicate (it may yet be
---rolled back); the insert meets it instead (ha.is_pending).
---@return broker.Reply?
---@return any err
local function try_publish(principal, topic, partition, producer_id, first_seq, payloads)
    local ok, res = pcall(function()
        box.begin({ txn_isolation = 'read-confirmed' })
        local reply = append(principal, topic, partition, producer_id, first_seq, payloads)
        if not reply.ok then
            box.rollback()
            return reply
        end
        local hook = M.test_hooks.before_commit
        if hook ~= nil then
            hook()
        end
        box.commit()
        return reply
    end)
    if ok then
        return res
    end
    if box.is_in_txn() then
        box.rollback()
    end
    return nil, res
end

---Publish under two latches, always taken in this order: that of the
---producer, then that of the partition (retention takes only the latter;
---nothing takes them the other way round, so they cannot deadlock).
---
---The latch of the partition covers the offsets, the insert and
---box.commit(): offsets are assigned, written and made visible in one
---order, whatever yields in between. The latch of the producer covers the
---lookup of its dedup keys up to the commit: the dedup index is global, so
---without it two publishes of one (principal, producer_id, seq) to two
---partitions could both find the key free, and the loser fail with a
---conflict. The producer is that of the principal: the producer ids of two
---principals are apart, and so are their latches.
---
---Any failure rolls everything back: an error reply means that nothing of
---this attempt is published. A key taken by a commit that the lookup did
---not see is one still going on, whose commit stopped waiting for the
---quorum (the latches cover the others): PENDING with `unknown`, as it
---may be an earlier attempt of this very publish.
---@return broker.Reply
local function publish(principal, topic, partition, producer_id, first_seq, payloads)
    local function locked()
        local reply, err = try_publish(principal, topic, partition, producer_id,
            first_seq, payloads)
        if err ~= nil and ha.is_pending(err) then
            return ha.pending_reply(err)
        elseif err ~= nil then
            return ha.error_reply(err)
        end
        return reply
    end
    -- Unconfirmed from here, before the latch, until the commit returns:
    -- past the bounds, RETRY_LATER and nothing written (flow.lua).
    return flow.bounded('stream', principal, producer_id, with_latch,
        producer_key(principal, producer_id), function()
            return with_latch(partition_key(topic, partition), locked)
        end)
end

---@return broker.Reply
local function fetch(topic, partition, offset, limit)
    return read_confirmed(function()
        local earliest, next_offset = bounds(topic, partition)
        if offset < earliest then
            return expired(earliest)
        elseif offset > next_offset then
            return out_of_range(next_offset)
        end
        local messages = {}
        for _, t in box.space.broker_messages:pairs({ topic, partition, offset },
            { iterator = 'GE' }) do
            if t.topic ~= topic or t.partition ~= partition or #messages == limit then
                break
            end
            messages[#messages + 1] = { t.offset, t.payload }
        end
        return { ok = true, messages = messages }
    end)
end

---The cursor of a group: the first offset it has not acknowledged. A group
---not seen yet starts at the earliest offset kept.
---@return integer
local function cursor_of(group, topic, partition, earliest)
    local c = box.space.broker_cursors:get({ group, topic, partition })
    return c ~= nil and c.cursor or earliest
end

---Move the cursor `cur` over the acknowledgements that follow it with no
---gap, and store it; in the transaction of the caller.
---@return integer
local function advance(group, topic, partition, cur)
    local acks = box.space.broker_acks
    while acks:get({ group, topic, partition, cur }) ~= nil do
        acks:delete({ group, topic, partition, cur })
        cur = cur + 1
    end
    box.space.broker_cursors:replace({ group, topic, partition, cur })
    return cur
end

---fn(earliest, next, cursor) under the latch of the group's partition,
---in one transaction that reads at read-confirmed, whatever the global
---txn_isolation, and that fn's changes commit: the operations of one group
---on one partition run one at a time, and a reply never rests on a cursor
---whose commit is still going on (it may yet be rolled back). A change of
---a row whose commit is still going on conflicts: PENDING with `unknown`.
---@param fn fun(earliest: integer, next: integer, cur: integer): broker.Reply
---@return broker.Reply
local function with_group(group, topic, partition, fn)
    local key = 'group\0' .. group .. '\0' .. partition_key(topic, partition)
    return with_latch(key, function()
        local ok, reply = pcall(function()
            box.begin({ txn_isolation = 'read-confirmed' })
            local earliest, next_offset = bounds(topic, partition)
            local cur = cursor_of(group, topic, partition, earliest)
            local res = fn(earliest, next_offset, cur)
            box.commit()
            return res
        end)
        if box.is_in_txn() then
            box.rollback()
        end
        if not ok and ha.is_pending(reply) then
            return ha.pending_reply(reply)
        elseif not ok then
            return ha.error_reply(reply)
        end
        return reply
    end)
end

---Acknowledge one message: the cursor moves only over the contiguous
---prefix of acknowledged offsets, never to the greatest of them.
---@return broker.Reply
local function commit(group, topic, partition, offset)
    return with_group(group, topic, partition, function(earliest, next_offset, cur)
        if cur < earliest then
            return expired(earliest)
        elseif offset >= next_offset then
            return out_of_range(next_offset)
        elseif offset < cur then
            return { ok = true, cursor = cur }
        end
        if offset == cur then
            cur = advance(group, topic, partition, cur + 1)
        else
            -- The cursor is stored too: a new group stays where it starts,
            -- not at the earliest offset of the moment.
            box.space.broker_acks:replace({ group, topic, partition, offset })
            box.space.broker_cursors:replace({ group, topic, partition, cur })
        end
        return { ok = true, cursor = cur }
    end)
end

---@return broker.Reply
local function get_cursor(group, topic, partition)
    return with_group(group, topic, partition, function(earliest, _, cur)
        if cur < earliest then
            return expired(earliest)
        end
        return { ok = true, cursor = cur }
    end)
end

---Set the cursor of a group, forgetting its acknowledgements below it, and
---move it over those recorded from there with no gap.
---@return broker.Reply
local function seek(group, topic, partition, offset)
    return with_group(group, topic, partition, function(earliest, next_offset)
        if offset < earliest then
            return expired(earliest)
        elseif offset > next_offset then
            return out_of_range(next_offset)
        end
        local acks = box.space.broker_acks
        local below = {}
        for _, t in acks:pairs({ group, topic, partition }, { iterator = 'GE' }) do
            if t.group ~= group or t.topic ~= topic or t.partition ~= partition or
                t.offset >= offset then
                break
            end
            below[#below + 1] = t.offset
        end
        for _, o in ipairs(below) do
            acks:delete({ group, topic, partition, o })
        end
        local cur = advance(group, topic, partition, offset)
        return { ok = true, cursor = cur }
    end)
end

---Checks of the arguments of the requests, by name: the value to use, or
---nil and what is wrong.
---@type table<string, fun(v: any): any, string?>
local CHECKS = {}

---@param v any
---@return string?
---@return string? wrong
local function check_name(v)
    if type(v) ~= 'string' or #v == 0 or #v > MAX_NAME or v:find('\0', 1, true) then
        return nil, ('a string of 1 to %d bytes with no NUL'):format(MAX_NAME)
    end
    return v
end

---An integer from 0 to 2^53 - 1 as a Lua number. msgpack decodes large
---ones (from about 2^47) to uint64_t cdata: those in range convert exactly.
---@param v any
---@return number?
---@return string? wrong
local function check_uint(v)
    local n
    if type(v) == 'cdata' and (ffi.istype('uint64_t', v) or ffi.istype('int64_t', v)) then
        if v >= 0 and v < MAX_INT then
            n = tonumber(v)
        end
    elseif type(v) == 'number' and v >= 0 and v < MAX_INT and v == math.floor(v) then
        n = v
    end
    if n == nil then
        return nil, 'an integer >= 0 and < 2^53'
    end
    -- The one canonical value, whatever the wire type (MP_UINT, MP_INT,
    -- an integral MP_FLOAT/MP_DOUBLE): -0.0 becomes 0, whose latch key is
    -- that of 0 ('%.0f' of -0.0 is "-0"). -0.0 == 0, so the literal 0 is
    -- returned for both zeros.
    if n == 0 then
        return 0
    end
    return n
end

-- flow.lua checks its arguments with these too.
M.check_name, M.check_uint = check_name, check_uint

CHECKS.topic, CHECKS.group, CHECKS.producer_id = check_name, check_name, check_name
CHECKS.partition, CHECKS.seq, CHECKS.offset = check_uint, check_uint, check_uint
CHECKS.first_seq = check_uint
CHECKS.payload = function(v)
    if type(v) ~= 'string' then
        return nil, 'a string'
    end
    return v
end
CHECKS.limit = function(v)
    local n = check_uint(v)
    if n == nil or n < 1 or n > MAX_FETCH then
        return nil, ('an integer from 1 to %d'):format(MAX_FETCH)
    end
    return n
end
CHECKS.payloads = function(v)
    local wrong = ('an array of 1 to %d strings'):format(MAX_BATCH)
    if type(v) ~= 'table' or #v < 1 or #v > MAX_BATCH then
        return nil, wrong
    end
    for _, p in ipairs(v) do
        if type(p) ~= 'string' then
            return nil, wrong
        end
    end
    return v
end

---An operation: the names of its arguments, in order, a check of them
---together, the rights it needs, and the function, which gets the
---principal before the arguments.
---@class broker.Op
---@field args string[]
---@field check? fun(...): string?
---@field rights {[1]: 'produce'|'consume'|'groups', [2]: string}[] each a right and the argument it is a right to
---@field fn fun(p: broker.Principal, ...): broker.Reply

local PRODUCE = { { 'produce', 'topic' } }
local CONSUME = { { 'consume', 'topic' } }
-- The cursor of a group on a topic: the group's right, and consume on the
-- topic, whose messages the cursor stands for.
local GROUP = { { 'consume', 'topic' }, { 'groups', 'group' } }

---@type table<string, broker.Op>
local OPS = {
    PUBLISH = {
        args = { 'topic', 'partition', 'producer_id', 'seq', 'payload' },
        rights = PRODUCE,
        fn = function(p, topic, partition, producer_id, seq, payload)
            local reply = publish(p.id, topic, partition, producer_id, seq, { payload })
            if reply.ok then
                local offsets = reply.offsets --[[@as integer[] ]]
                reply.offset, reply.offsets = offsets[1], nil
            end
            return reply
        end,
    },
    PUBLISH_BATCH = {
        args = { 'topic', 'partition', 'producer_id', 'first_seq', 'payloads' },
        -- Every seq of the batch, up to first_seq + #payloads - 1, is in range.
        check = function(_, _, _, first_seq, payloads)
            -- Not first_seq + #payloads - 1, which rounds near 2^53.
            if first_seq > MAX_INT - #payloads then
                return 'first_seq + #payloads - 1 must be < 2^53'
            end
        end,
        rights = PRODUCE,
        fn = function(p, ...) return publish(p.id, ...) end,
    },
    FETCH = {
        args = { 'topic', 'partition', 'offset', 'limit' },
        rights = CONSUME,
        fn = function(_, ...) return fetch(...) end,
    },
    COMMIT = {
        args = { 'group', 'topic', 'partition', 'offset' },
        rights = GROUP,
        fn = function(_, ...) return commit(...) end,
    },
    CURSOR = {
        args = { 'group', 'topic', 'partition' },
        rights = GROUP,
        fn = function(_, ...) return get_cursor(...) end,
    },
    SEEK = {
        args = { 'group', 'topic', 'partition', 'offset' },
        rights = GROUP,
        fn = function(_, ...) return seek(...) end,
    },
}

---@param id any
---@param message string
---@return broker.Reply
local function bad_request(id, message)
    local reply = failure('BAD_REQUEST', message)
    reply.id = id
    return reply
end

---The reply to a request of an op, of the message metadata `meta`: first
---who asks, then what is asked, then whether the principal may.
---@param id any
---@param name string
---@param op broker.Op
---@param request table
---@param meta? table<string, string>
---@return broker.Reply
local function run_op(id, name, op, request, meta)
    local p, err = authz.principal(meta)
    if p == nil then
        return err --[[@as broker.Reply]]
    end
    if request[#op.args + 3] ~= nil then
        return bad_request(id, ('%s takes %d arguments'):format(name, #op.args))
    end
    local args, by_name = {}, {}
    for i, arg in ipairs(op.args) do
        local value, wrong = CHECKS[arg](request[i + 2])
        if wrong ~= nil then
            return bad_request(id, ('%s: %s must be %s'):format(name, arg, wrong))
        end
        args[i], by_name[arg] = value, value
    end
    local wrong = op.check and op.check(unpack(args, 1, #op.args))
    if wrong ~= nil then
        return bad_request(id, ('%s: %s'):format(name, wrong))
    end
    for _, right in ipairs(op.rights) do
        local forbidden = authz.check(p, right[1], by_name[right[2]])
        if forbidden ~= nil then
            return forbidden
        end
    end
    return op.fn(p, unpack(args, 1, #op.args))
end

---The handlers of the ops of other modules, by op: queue.lua routes its
---ops here while its role runs, so streams and queues share the
---broker's endpoints and its fibers.
---@type table<string, fun(request: table, meta?: table<string, string>): broker.Reply?>
local routes = {}

---Hand the requests of the ops `names` to `handler(request, meta)`,
---which checks the principal and its rights itself and never raises; nil
---takes them back. An op of the broker's own cannot be routed.
---@param names string[]
---@param handler? fun(request: table, meta?: table<string, string>): broker.Reply?
function M.route(names, handler)
    for _, name in ipairs(names) do
        if OPS[name] ~= nil then
            error(('broker: %s is an op of the broker'):format(name), 2)
        end
        routes[name] = handler
    end
end

---The fencing of a replicaset (ha.lua sets it while its role runs; nil
---without): the serving fibers ask `admit(request)` before they handle a
---request, a reply that refuses it or nil, and `release(request, reply)`
---after, the reply to send in place of `reply`, which they send at once:
---nothing yields from the last check of release() to the send. Pushes
---(flow.lua) ask `serves()` right before each hand-over, and
---`serves(write)` before each section that touches the spaces, which
---does not yield: they go only while it is true.
---@class broker.Fence
---@field admit fun(request: any): broker.Reply?
---@field release fun(request: any, reply: broker.Reply): broker.Reply
---@field serves? fun(write?: boolean): boolean

---@type broker.Fence?
M.fence = nil

---A request `[id, op, args...]` (decoded), whose message has the metadata
---`meta` (recv_multipart({meta = authz.PROPERTIES}); authz.metadata() in
---the process), to its reply: a map with the same `id`. Without a principal
---that the broker's ZAP handler admitted, UNAUTHENTICATED; without the
---rights of the op, FORBIDDEN. It never raises.
---@param request any
---@param meta? table<string, string>
---@return broker.Reply?
function M.handle(request, meta)
    if type(request) ~= 'table' then
        return bad_request(nil, 'a request is an array [id, op, args...]')
    end
    local id, name = request[1], request[2]
    local op = OPS[name]
    if op == nil then
        local route = routes[name]
        if route ~= nil then
            return route(request, meta)
        end
        return bad_request(id, 'unknown op ' .. tostring(name))
    end
    local ok, reply = pcall(run_op, id, name, op, request, meta)
    if not ok then
        log.error('broker: %s: %s', name, tostring(reply))
        reply = failure('INTERNAL', tostring(reply))
    end
    reply.id = id
    local drop = M.test_hooks.drop_reply
    if drop ~= nil and drop(request, reply) then
        return nil
    end
    return reply
end

-- {{{ Serving

-- The serializer of the broker's frames: msgpack.cfg of the application
-- does not change them.
local mp = msgpack.new()

local ETERM = 156384765 -- ZMQ_HAUSNUMERO + 53, not an errno of the system

-- The failures of a receive or a send that end a wait on a socket: it is
-- closed (zmq.role reopened it, or stopped), its context terminated, the
-- fiber cancelled.
---@type table<integer, true>
local ENDS = { [errno.ENOTSOCK] = true, [ETERM] = true, [errno.ECANCELED] = true }

-- Seconds between two looks for a socket that zmq.role has not opened (yet,
-- or again after a reopen).
local SOCKET_POLL = 0.05

---The reply to the frames of a request after the envelope; a frame that
---is not one msgpack value, or a request of more than one frame, gets a
---BAD_REQUEST with no id.
---@param frames string[]
---@param meta table<string, string>
---@return broker.Reply?
local function on_message(frames, meta)
    if #frames ~= 1 then
        return bad_request(nil, ('a request is one frame, not %d'):format(#frames))
    end
    local frame = frames[1]
    local ok, request, pos = pcall(mp.decode, frame)
    if not ok then
        return bad_request(nil, 'msgpack decode: ' .. tostring(request))
    elseif pos ~= #frame + 1 then
        return bad_request(nil, 'msgpack decode: bytes after the value')
    end
    local fence = M.fence
    if fence ~= nil then
        local refused = fence.admit(request)
        if refused ~= nil then
            return refused
        end
    end
    local reply = M.handle(request, meta)
    -- The fence of now, not of the dispatch: one installed while the
    -- request was handled (the role roles.zmq-broker-ha applied live) makes
    -- its last check too.
    fence = M.fence
    if reply ~= nil and fence ~= nil then
        reply = fence.release(request, reply)
    end
    return reply
end

-- The requests in flight in the serving fibers (received, their reply not
-- sent yet), and the sections of the fibers of flow.lua that touch the
-- spaces. `idle` is broadcast when the count drops to zero.
local inflight = 0
local idle = fiber.cond() --[[@as broker.Cond]]

---Run fn(...) counted in flight: drain() waits for it. Its results; it
---raises what fn raises. Nothing yields before the count.
---@param fn function
---@return any ...
function M.in_flight(fn, ...)
    inflight = inflight + 1
    local res = pack(pcall(fn, ...))
    inflight = inflight - 1
    if inflight == 0 then
        idle:broadcast()
    end
    if not res[1] then
        error(res[2], 0)
    end
    return unpack(res, 2, res.n)
end

---Wait, `timeout` seconds at most, until no request is in flight in the
---serving fibers and no section of flow.lua touches the spaces: true if
---none does. The role roles.zmq-broker-ha drains so before it makes the
---spaces synchronous, its fence closed (README-ha.md, Activation); flow.lua
---enters no new section while the fence is closed.
---@param timeout number
---@return boolean
function M.drain(timeout)
    local deadline = fiber.clock() + timeout
    while inflight > 0 do
        local left = deadline - fiber.clock()
        if left <= 0 then
            return false
        end
        idle:wait(left)
    end
    return true
end

---Send `reply` back after the envelope of its request.
---@param sock zmq.Socket
---@param envelope string[]
---@param reply broker.Reply
local function send_reply(sock, envelope, reply)
    local out = {}
    for i, frame in ipairs(envelope) do
        out[i] = frame
    end
    out[#out + 1] = mp.encode(reply)
    -- A ROUTER drops what it cannot route: the send does not wait. A send
    -- on a socket closed while the request was handled (zmq.role reopened
    -- it) raises: the reply is dropped, the client retries. It never ends
    -- the fiber.
    local ok, sent, err = pcall(sock.send_multipart, sock, out, 0)
    if ok and sent then
        return
    end
    if sock:is_closed() then
        ---@diagnostic disable-next-line: undefined-field
        log.verbose('broker: a reply dropped: its socket was closed')
    elseif not ok then
        log.error('broker: a reply not sent: %s', tostring(sent))
    elseif not ENDS[(err or {}).code] then
        log.error('broker: a reply not sent: %s', tostring(err))
    end
end

---The fibers of one serve(): one of them at a time receives, as in
---sock:serve(); the others wait for the turn. So a message wakes one fiber,
---not every one waiting on the socket (each wake-up costs a try of recv,
---which with 64 fibers made every request cost milliseconds).
---@class broker.Serving
---@field get_socket fun(): zmq.Socket?
---@field handover_off? zmq.Socket the socket whose router_handover was set off last
---@field receiving boolean a fiber has the turn
---@field turn broker.Cond signalled when the turn is free

---The socket of `s` and its next message with the metadata, or its
---failure; the socket is taken anew for each message (a reopen closes the
---object given before) and looked for again while there is none.
---@param s broker.Serving
---@return zmq.Socket sock
---@return string[]? parts
---@return zmq.Error|table<string, string>|nil meta_or_err
local function receive(s)
    while true do
        local sock = s.get_socket()
        if sock ~= nil and not sock:is_closed() then
            if s.handover_off ~= sock then
                -- Off by default; hardening, not a guarantee
                -- (is_own_route()).
                sock.opts.router_handover = false
                s.handover_off = sock
            end
            return sock, sock:recv_multipart({ meta = authz.PROPERTIES })
        end
        fiber.sleep(SOCKET_POLL)
    end
end

---Whether `routing_id` starts with 0x00, as the ids that the ROUTER
---makes do. Hardening that narrows accidents (a client that sets a
---readable `routing_id`, which the next client of that id would inherit
---the replies of), not a guarantee of who gets a reply: the check is of a
---prefix, not of who assigned the id, and is made on the request, while
---libzmq picks the reply's peer from its routing table at send time.
---README.md, Threat model, states what the example assumes. In the
---vendored libzmq 4.3.5:
---
--- * router.cpp:452-458 (identify_peer): a peer that sends no routing id
---   gets 0x00 and the next value of a counter of the socket, whose start
---   is random (router.cpp:21);
--- * router.cpp:466-473: a peer whose id has a route already is ignored
---   unless router_handover is on (router.cpp:110-112), which the broker
---   keeps off (receive(), check_role_cfg()); that protects a route in
---   use, not one whose peer went away;
--- * options.cpp:324-330 and mechanism.cpp:240-241: a peer may send any id
---   of 1 to 255 bytes, which the ROUTER takes as it is, one that starts
---   with 0x00 too, though the docs reserve those
---   (doc/zmq_setsockopt.txt:917-918).
---@param routing_id string
---@return boolean
local function is_own_route(routing_id)
    return routing_id:byte(1) == 0
end

---A fiber of serve(): it takes the turn, receives a message with its
---metadata, whose User-Id is the principal, hands the turn over, handles
---the message and sends its reply once handle() has returned.
---@param s broker.Serving
local function serve_loop(s)
    while true do
        if s.receiving then
            s.turn:wait()
            fiber.testcancel()
        else
            s.receiving = true
            local ok, sock, parts, meta = pcall(receive, s)
            s.receiving = false
            s.turn:signal()
            if not ok then
                error(sock, 0) -- cancelled while it looked for the socket
            end
            ---@cast sock zmq.Socket
            if parts == nil then
                fiber.testcancel()
                local err = meta --[[@as zmq.Error]]
                if not ENDS[err.code] then
                    log.error('broker: recv: %s', tostring(err))
                    fiber.sleep(0.01)
                end
                -- The socket closed, or its context ends (ETERM, which a
                -- socket still open gives again at once): wait for the
                -- one that replaces it.
                while s.get_socket() == sock and (sock:is_closed() or err.code == ETERM) do
                    fiber.sleep(SOCKET_POLL)
                end
            else
                ---@cast meta table<string, string>
                -- The envelope: the routing id, up to the empty delimiter
                -- if there is one (a REQ, a DEALER that sends one).
                local n = 1
                for i = 1, #parts do
                    if parts[i] == '' then
                        n = i
                        break
                    end
                end
                local envelope, frames = {}, {}
                for i = 1, #parts do
                    if i <= n then
                        envelope[i] = parts[i]
                    else
                        frames[i - n] = parts[i]
                    end
                end
                if not is_own_route(parts[1] or '') then
                    ---@diagnostic disable-next-line: undefined-field
                    log.verbose('broker: a request dropped: its client set its routing id')
                else
                    -- Sent as soon as on_message() returns: under the role
                    -- ha, nothing yields from its last check of the leader
                    -- to the send (a send that does not wait).
                    M.in_flight(function()
                        local reply = on_message(frames, meta)
                        if reply ~= nil then
                            send_reply(sock, envelope, reply)
                        end
                    end)
                end
            end
        end
    end
end

---Serve the socket that `get_socket()` gives with `workers` fibers: the
---fibers, to cancel. apply() serves the sockets of zmq.role so; the bench
---serves one of its own.
---@param get_socket fun(): zmq.Socket?
---@param workers integer
---@return broker.Fiber[]
function M.serve(get_socket, workers)
    ---@type broker.Serving
    local s = { get_socket = get_socket, receiving = false, turn = fiber.cond() --[[@as broker.Cond]] }
    local fibers = {}
    for i = 1, workers do
        local f = fiber.new(serve_loop, s)
        f:name('broker.serve', { truncate = true })
        fibers[i] = f --[[@as broker.Fiber]]
    end
    return fibers
end

-- }}}

---One pass of retention over one partition, at most TRIM_BATCH messages,
---under the latch of the partition: true if there is more to delete.
---@param topic string
---@param partition integer
---@param now number
---@return boolean
local function trim(topic, partition, now)
    return with_latch(partition_key(topic, partition), function()
        local earliest, next_offset = bounds(topic, partition)
        local target = earliest
        if retention.max_messages ~= nil then
            target = math.max(target, next_offset - retention.max_messages)
        end
        if retention.ttl ~= nil then
            for _, t in box.space.broker_messages:pairs({ topic, partition, target },
                { iterator = 'GE' }) do
                if t.topic ~= topic or t.partition ~= partition or
                    t.created > now - retention.ttl or t.offset >= earliest + TRIM_BATCH then
                    break
                end
                target = t.offset + 1
            end
        end
        local limit = earliest + TRIM_BATCH
        target = math.min(target, limit)
        if target == earliest then
            return false
        end
        box.begin()
        local messages = box.space.broker_messages
        for offset = earliest, target - 1 do
            messages:delete({ topic, partition, offset })
        end
        box.space.broker_partitions:update({ topic, partition }, { { '=', 'earliest', target } })
        box.commit()
        return target == limit
    end)
end

local function retention_loop()
    fiber.name('broker.retention')
    while true do
        -- Not on a replica: only the leader writes.
        if (retention.ttl ~= nil or retention.max_messages ~= nil) and not box.info.ro then
            local parts = {}
            for _, p in box.space.broker_partitions:pairs() do
                -- A large partition comes as uint64_t cdata: as a number,
                -- it gets the same latch as the publishes to it.
                parts[#parts + 1] = { p.topic, tonumber(p.partition) }
            end
            for _, p in ipairs(parts) do
                local ok, err = pcall(function()
                    while trim(p[1], p[2], fiber.time()) do
                        fiber.yield()
                    end
                end)
                fiber.testcancel()
                if not ok then
                    log.error('broker: retention of %s/%.0f: %s', p[1], p[2], tostring(err))
                end
            end
        end
        retention_wakeup:wait(retention.interval)
        fiber.testcancel()
    end
end

---@param v any
---@param path string
---@param int boolean
local function check_positive(v, path, int)
    -- Written so that NaN fails it: every comparison with NaN is false.
    if v ~= nil and not (type(v) == 'number' and v > 0 and v < math.huge and
        (not int or v == math.floor(v))) then
        error(('broker: %s must be a positive finite %s'):format(path,
            int and 'integer' or 'number'), 0)
    end
end

---Raise on a key of `t` not in `known`.
---@param t table
---@param known table<string, true>
---@param path string
local function check_keys(t, known, path)
    for k in pairs(t) do
        if not known[k] then
            error(('broker: unknown option %s%s'):format(path, tostring(k)), 0)
        end
    end
end

local CONFIG_KEYS = { retention = true, context = true, sockets = true, workers = true, zap = true,
    flow = true }
local RETENTION_KEYS = { ttl = true, max_messages = true, interval = true }
local ZAP_KEYS = { workers = true, timeout = true }

---Role: check the config of the role.
---@param cfg? broker.Config
function M.validate(cfg)
    cfg = cfg or {}
    if type(cfg) ~= 'table' then
        error('broker: the config must be a table', 0)
    end
    check_keys(cfg, CONFIG_KEYS, '')
    for _, k in ipairs({ 'retention', 'zap' }) do
        if cfg[k] ~= nil and type(cfg[k]) ~= 'table' then
            error(('broker: %s must be a table'):format(k), 0)
        end
    end
    local r = cfg.retention or {}
    check_keys(r, RETENTION_KEYS, 'retention.')
    check_positive(r.ttl, 'retention.ttl', false)
    check_positive(r.max_messages, 'retention.max_messages', true)
    check_positive(r.interval, 'retention.interval', false)
    if cfg.context ~= nil and (type(cfg.context) ~= 'string' or cfg.context == '' or
        cfg.context:find('\0', 1, true)) then
        error('broker: context must be a non-empty string without NUL', 0)
    end
    local sockets = cfg.sockets
    if sockets ~= nil then
        local wrong = 'broker: sockets must be an array of socket names'
        if type(sockets) ~= 'table' then
            error(wrong, 0)
        end
        local n = 0
        for _ in pairs(sockets) do
            n = n + 1
        end
        if n ~= #sockets then
            error(wrong, 0)
        end
        for _, name in ipairs(sockets) do
            if type(name) ~= 'string' or name == '' then
                error(wrong, 0)
            end
        end
    end
    check_positive(cfg.workers, 'workers', true)
    local z = cfg.zap or {}
    check_keys(z, ZAP_KEYS, 'zap.')
    check_positive(z.workers, 'zap.workers', true)
    check_positive(z.timeout, 'zap.timeout', false)
    flow.validate(cfg.flow)
end

---The ZAP handler of the broker: on the context of zmq.role, which the
---broker opens by its name, and the settings it was started with.
---@class broker.ZapState
---@field ctx zmq.Context the broker's reference to the context
---@field zap zmq.Zap
---@field key string the context name and the settings
---@field name string the context name
---@field opts table the options of zmq.auth.zap()

---@type broker.ZapState?
local zap_state

---The fibers that serve the sockets of zmq.role, and their settings.
---@type {key: string, fibers: broker.Fiber[]}?
local serving

local function stop_zap()
    local z = zap_state
    if z == nil then
        return
    end
    zap_state = nil
    z.zap:stop()
    z.ctx:term()
end

---Start the ZAP handler (authz.zap_handler) on the context of zmq.role
---before zmq.role opens a socket in it: libzmq 4.3.5 admits every CURVE
---key while a context has no handler. The context is opened here by its
---name (zmq.role's `context.name`), so the handler is up whether or not
---zmq.role has applied yet.
---
---This moves to the `zap` setting of zmq.role once it has one (#38).
---Until then the order is that of `roles`: broker before zmq.role, which
---is checked here. Roles stop in the reverse order, so zmq.role closes its
---sockets before stop() stops the handler.
---@param cfg broker.Config
local function start_zap(cfg)
    local name = cfg.context or 'broker'
    local z = cfg.zap or {}
    local key = ('%s\0%s\0%s'):format(name, tostring(z.workers), tostring(z.timeout))
    if zap_state ~= nil and zap_state.key == key and zap_state.zap:is_running() then
        return
    end
    if zap_state == nil then
        local zrole = package.loaded['zmq.role']
        if zrole ~= nil and zrole.context() ~= nil then
            error('broker: zmq.role applied before the broker, so its sockets opened ' ..
                'without the ZAP handler: put broker before zmq.role in roles', 0)
        end
    end
    local old = zap_state
    if old ~= nil and old.name == name then
        -- New settings: the old handler goes first, as a context has one
        -- at most. A handshake in between is admitted without the
        -- broker's properties, and every request on that connection
        -- refused. If the new one fails to start, the old one starts
        -- again, and a corrected apply replaces it as this one would.
        local opts = { context = old.ctx, workers = z.workers, timeout = z.timeout }
        old.zap:stop()
        local ok, res = pcall(zmq.auth.zap, authz.zap_handler, opts)
        if not ok then
            local restarted, again = pcall(zmq.auth.zap, authz.zap_handler, old.opts)
            if restarted then
                old.zap = again --[[@as zmq.Zap]]
            else
                log.error('broker: the ZAP handler not started again: %s', tostring(again))
            end
            error(res, 0)
        end
        zap_state = { ctx = old.ctx, zap = res --[[@as zmq.Zap]], key = key, name = name,
            opts = opts }
        return
    end
    -- Another context: the new handler starts first, so the old one runs
    -- on if it fails.
    local ctx = zmq.context({ name = name })
    local opts = { context = ctx, workers = z.workers, timeout = z.timeout }
    local ok, res = pcall(zmq.auth.zap, authz.zap_handler, opts)
    if not ok then
        ctx:term()
        error(res, 0)
    end
    stop_zap()
    zap_state = { ctx = ctx, zap = res --[[@as zmq.Zap]], key = key, name = name, opts = opts }
end

---Raise if zmq.role's config sets router_handover on a socket of
---`sockets`: a new peer could take a route in use. Hardening, as
---is_own_route().
---@param role_cfg table
---@param sockets string[]
local function check_handover(role_cfg, sockets)
    local specs = type(role_cfg.sockets) == 'table' and role_cfg.sockets or {}
    for _, name in ipairs(sockets) do
        local spec = specs[name]
        local opts = type(spec) == 'table' and spec.options or nil
        for k, v in pairs(type(opts) == 'table' and opts or {}) do
            if type(k) == 'string' and k:lower() == 'router_handover' and v then
                error(('broker: router_handover of the socket %s of zmq.role must be ' ..
                    'off: a reply would go to whichever peer took the route'):format(name), 0)
            end
        end
    end
end

---Raise unless the sockets to serve are in the context that start_zap()
---starts the handler on: zmq.role's `context.name` as configured (its
---context if it runs outside the config) must be the broker's `context`.
---A socket of another context has no handler of the broker's: its
---requests would all be UNAUTHENTICATED. Nor may the config set
---router_handover on them.
---@param cfg broker.Config
local function check_role_cfg(cfg)
    local sockets = cfg.sockets or { 'broker' }
    if #sockets == 0 then
        return
    end
    local name = cfg.context or 'broker'
    local ok, roles_cfg = pcall(function() return require('config'):get('roles_cfg') end)
    local role_cfg = ok and type(roles_cfg) == 'table' and roles_cfg['zmq.role'] or nil
    local theirs
    if type(role_cfg) == 'table' then
        check_handover(role_cfg, sockets)
        theirs = type(role_cfg.context) == 'table' and role_cfg.context.name or nil
    else
        local zrole = package.loaded['zmq.role']
        local ctx = zrole ~= nil and zrole.context() or nil
        if ctx == nil then
            return -- no zmq.role yet: nothing to compare with
        end
        theirs = ctx.name
    end
    if theirs ~= name then
        error(('broker: the ZAP handler is in the context %q (context), the sockets ' ..
            'of zmq.role in %s (its context.name): they must be one'):format(name,
            theirs == nil and 'one with no name' or ('%q'):format(theirs)), 0)
    end
end

local function stop_serving()
    local s = serving
    serving = nil
    for _, f in ipairs(s and s.fibers or {}) do
        if f:status() ~= 'dead' then
            f:cancel()
        end
    end
end

---How many of `fibers` are dead.
---@param fibers broker.Fiber[]
---@return integer
local function dead_count(fibers)
    local n = 0
    for _, f in ipairs(fibers) do
        if f:status() == 'dead' then
            n = n + 1
        end
    end
    return n
end

---Serve the sockets of zmq.role named in the config, `workers` fibers each;
---the same again starts them anew if one of them died.
---@param cfg broker.Config
local function start_serving(cfg)
    local sockets = cfg.sockets or { 'broker' }
    local workers = cfg.workers or 64
    local key = table.concat(sockets, '\0') .. '\0' .. workers
    if serving ~= nil and serving.key == key then
        local dead = dead_count(serving.fibers)
        if dead == 0 then
            return
        end
        log.warn('broker: %d fiber(s) that serve died: they all start again', dead)
    end
    stop_serving()
    local fibers = {}
    -- Loaded only for sockets to serve: the bench has none, and no zmq.role.
    local zrole = #sockets > 0 and require('zmq.role') or nil
    for _, name in ipairs(sockets) do
        ---@cast zrole -nil
        for _, f in ipairs(M.serve(function() return zrole.socket(name) end, workers)) do
            fibers[#fibers + 1] = f
        end
    end
    serving = { key = key, fibers = fibers }
end

---Role: create the schema (once, on a writable instance), start the ZAP
---handler and the fibers that serve, and start or reconfigure retention.
---MVCC must be on: FETCH, and the reads of principals, see only what is
---written to the WAL.
---@param cfg? broker.Config
function M.apply(cfg)
    M.validate(cfg)
    if not box.cfg.memtx_use_mvcc_engine then
        error('broker: needs database.use_mvcc_engine = true', 0)
    end
    -- An OK of PUBLISH means "in the WAL": there must be one.
    if box.cfg.wal_mode == 'none' then
        error('broker: needs wal.mode write or fsync, not none', 0)
    end
    if not box.info.ro then
        local sync = ha.enabled()
        local s = box.schema.space.create('broker_messages', {
            if_not_exists = true,
            is_sync = sync,
            format = {
                { name = 'topic', type = 'string' },
                { name = 'partition', type = 'unsigned' },
                { name = 'offset', type = 'unsigned' },
                { name = 'created', type = 'number' },
                -- The incarnation of the principal (broker.Principal.id).
                { name = 'principal', type = 'string' },
                { name = 'producer_id', type = 'string' },
                { name = 'seq', type = 'unsigned' },
                { name = 'payload', type = 'string' },
            },
        })
        s:create_index('primary', { parts = { 'topic', 'partition', 'offset' },
            if_not_exists = true })
        s:create_index('dedup', { parts = { 'principal', 'producer_id', 'seq' },
            if_not_exists = true })
        s = box.schema.space.create('broker_partitions', {
            if_not_exists = true,
            is_sync = sync,
            format = {
                { name = 'topic', type = 'string' },
                { name = 'partition', type = 'unsigned' },
                { name = 'next', type = 'unsigned' },
                { name = 'earliest', type = 'unsigned' },
            },
        })
        s:create_index('primary', { parts = { 'topic', 'partition' }, if_not_exists = true })
        s = box.schema.space.create('broker_cursors', {
            if_not_exists = true,
            is_sync = sync,
            format = {
                { name = 'group', type = 'string' },
                { name = 'topic', type = 'string' },
                { name = 'partition', type = 'unsigned' },
                { name = 'cursor', type = 'unsigned' },
            },
        })
        s:create_index('primary', { parts = { 'group', 'topic', 'partition' },
            if_not_exists = true })
        s = box.schema.space.create('broker_acks', {
            if_not_exists = true,
            is_sync = sync,
            format = {
                { name = 'group', type = 'string' },
                { name = 'topic', type = 'string' },
                { name = 'partition', type = 'unsigned' },
                { name = 'offset', type = 'unsigned' },
            },
        })
        s:create_index('primary', { parts = { 'group', 'topic', 'partition', 'offset' },
            if_not_exists = true })
        authz.create_schema()
    end
    cfg = cfg or {}
    check_role_cfg(cfg)
    start_zap(cfg)
    start_serving(cfg)
    flow.apply(cfg.flow)
    local r = cfg.retention or {}
    retention = { ttl = r.ttl, max_messages = r.max_messages, interval = r.interval or 1 }
    if retention_fiber == nil then
        retention_fiber = fiber.new(retention_loop)
    else
        retention_wakeup:signal()
    end
end

---Role: stop serving, then the ZAP handler (zmq.role, after the broker in
---`roles`, has closed its sockets by then), then retention. The data
---stays.
function M.stop()
    flow.stop()
    stop_serving()
    stop_zap()
    if retention_fiber ~= nil and retention_fiber:status() ~= 'dead' then
        retention_fiber:cancel()
    end
    retention_fiber = nil
end

return M

-- The broker of examples/broker, stage 1: a single node, memtx streams.
--
-- It is a Tarantool 3 role (validate, apply, stop: the schema and the
-- retention fiber) and the handler of a ROUTER socket that zmq.role serves
-- (config.yaml): `handle(request)` gets a decoded request and returns its
-- reply, which serve() sends back to the peer once the handler returns, so
-- no transaction is ever open across a send or a recv. README.md states the
-- protocol and every guarantee; this file is the implementation of them.
local ffi = require('ffi')
local fiber = require('fiber')
local log = require('log')

-- The principal of every request: a placeholder until #7 (ZAP), when it
-- becomes the identity of the client's CURVE key. Until then every client
-- is this one principal, so producer ids are shared by all clients.
local PRINCIPAL = 'anonymous'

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

---@class broker.Config
---@field retention? broker.Retention

---What is used of fiber.cond() and of a fiber: Tarantool ships no
---EmmyLua types of them.
---@class broker.Cond
---@field wait fun(self: broker.Cond, timeout?: number): boolean
---@field signal fun(self: broker.Cond)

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

---@param producer_id string
---@return string
local function producer_key(producer_id)
    return 'producer\0' .. producer_id
end

---The new messages of a publish, in the transaction of the caller: each
---(producer_id, seq) already kept gives its offset back, a new one is
---appended at the next offset. A seq kept with another topic, partition
---or payload refuses the whole publish.
---@return broker.Reply
local function append(topic, partition, producer_id, first_seq, payloads)
    local messages = box.space.broker_messages
    local earliest, first_offset = bounds(topic, partition)
    local next_offset = first_offset
    local offsets = {}
    for i, payload in ipairs(payloads) do
        local seq = first_seq + i - 1
        local old = messages.index.dedup:get({ PRINCIPAL, producer_id, seq })
        if old ~= nil then
            if old.topic ~= topic or old.partition ~= partition or
                old.payload ~= payload then
                return failure('SEQ_CONFLICT',
                    'the seq is taken by another message', { seq = seq })
            end
            offsets[i] = old.offset
        else
            messages:insert({ topic, partition, next_offset, fiber.time(),
                PRINCIPAL, producer_id, seq, payload })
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
---reply, or nil and the error that rolled it back.
---@return broker.Reply?
---@return any err
local function try_publish(topic, partition, producer_id, first_seq, payloads)
    local ok, res = pcall(function()
        box.begin()
        local reply = append(topic, partition, producer_id, first_seq, payloads)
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
---without it two publishes of one (producer_id, seq) to two partitions
---could both find the key free, and the loser fail with a conflict.
---
---Any failure rolls everything back: an error reply means that nothing of
---the request is published.
---@return broker.Reply
local function publish(topic, partition, producer_id, first_seq, payloads)
    local function locked()
        local reply, err = try_publish(topic, partition, producer_id,
            first_seq, payloads)
        if err ~= nil and type(err) == 'cdata' and
            err.code == box.error.TUPLE_FOUND then
            -- A dedup key taken by a commit that the lookup did not see
            -- (the latches leave no such case known): look again, now that
            -- it is rolled back, which gives the original offset or
            -- SEQ_CONFLICT with its seq.
            reply, err = try_publish(topic, partition, producer_id,
                first_seq, payloads)
        end
        if err ~= nil then
            log.error('broker: publish: %s', tostring(err))
            return failure('INTERNAL', tostring(err))
        end
        return reply
    end
    return with_latch(producer_key(producer_id), function()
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

---fn(earliest, next, cursor) under the latch of the group's partition:
---the operations of one group on one partition run one at a time.
---@param fn fun(earliest: integer, next: integer, cur: integer): broker.Reply
---@return broker.Reply
local function with_group(group, topic, partition, fn)
    local key = 'group\0' .. group .. '\0' .. partition_key(topic, partition)
    return with_latch(key, function()
        local earliest, next_offset = read_confirmed(bounds, topic, partition)
        local cur = cursor_of(group, topic, partition, earliest)
        local ok, reply = pcall(fn, earliest, next_offset, cur)
        if box.is_in_txn() then
            box.rollback()
        end
        if not ok then
            log.error('broker: %s', tostring(reply))
            return failure('INTERNAL', tostring(reply))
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
        box.begin()
        if offset == cur then
            cur = advance(group, topic, partition, cur + 1)
        else
            -- The cursor is stored too: a new group stays where it starts,
            -- not at the earliest offset of the moment.
            box.space.broker_acks:replace({ group, topic, partition, offset })
            box.space.broker_cursors:replace({ group, topic, partition, cur })
        end
        box.commit()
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
        box.begin()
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
        box.commit()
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
---together, and the function.
---@class broker.Op
---@field args string[]
---@field check? fun(...): string?
---@field fn fun(...): broker.Reply

---@type table<string, broker.Op>
local OPS = {
    PUBLISH = {
        args = { 'topic', 'partition', 'producer_id', 'seq', 'payload' },
        fn = function(topic, partition, producer_id, seq, payload)
            local reply = publish(topic, partition, producer_id, seq, { payload })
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
        fn = publish,
    },
    FETCH = { args = { 'topic', 'partition', 'offset', 'limit' }, fn = fetch },
    COMMIT = { args = { 'group', 'topic', 'partition', 'offset' }, fn = commit },
    CURSOR = { args = { 'group', 'topic', 'partition' }, fn = get_cursor },
    SEEK = { args = { 'group', 'topic', 'partition', 'offset' }, fn = seek },
}

---@param id any
---@param message string
---@return broker.Reply
local function bad_request(id, message)
    local reply = failure('BAD_REQUEST', message)
    reply.id = id
    return reply
end

---The handler of the broker's ROUTER socket, served by sock:serve() with
---`decode = true`: a request `[id, op, args...]` (one msgpack frame) to
---its reply, a map with the same `id`. It never raises.
---@param request any
---@return broker.Reply?
function M.handle(request)
    if type(request) ~= 'table' then
        return bad_request(nil, 'a request is an array [id, op, args...]')
    end
    local id, name = request[1], request[2]
    local op = OPS[name]
    if op == nil then
        return bad_request(id, 'unknown op ' .. tostring(name))
    end
    if request[#op.args + 3] ~= nil then
        return bad_request(id, ('%s takes %d arguments'):format(name, #op.args))
    end
    local args = {}
    for i, arg in ipairs(op.args) do
        local value, wrong = CHECKS[arg](request[i + 2])
        if wrong ~= nil then
            return bad_request(id, ('%s: %s must be %s'):format(name, arg, wrong))
        end
        args[i] = value
    end
    local wrong = op.check and op.check(unpack(args, 1, #op.args))
    if wrong ~= nil then
        return bad_request(id, ('%s: %s'):format(name, wrong))
    end
    local ok, reply = pcall(op.fn, unpack(args, 1, #op.args))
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

---The on_error of the server: a request that cannot be decoded, or of more
---than one frame, gets a BAD_REQUEST with no id.
---@param err any
---@return broker.Reply
function M.on_error(err)
    return bad_request(nil, tostring(err))
end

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
        if retention.ttl ~= nil or retention.max_messages ~= nil then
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

---Role: check the config of the role.
---@param cfg? broker.Config
function M.validate(cfg)
    cfg = cfg or {}
    if type(cfg) ~= 'table' or (cfg.retention ~= nil and type(cfg.retention) ~= 'table') then
        error('broker: the config must be {retention = {ttl =, max_messages =, interval =}}', 0)
    end
    local r = cfg.retention or {}
    check_positive(r.ttl, 'retention.ttl', false)
    check_positive(r.max_messages, 'retention.max_messages', true)
    check_positive(r.interval, 'retention.interval', false)
end

---Role: create the schema (once, on a writable instance) and start or
---reconfigure retention. MVCC must be on: FETCH reads only what is written
---to the WAL.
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
        local s = box.schema.space.create('broker_messages', {
            if_not_exists = true,
            format = {
                { name = 'topic', type = 'string' },
                { name = 'partition', type = 'unsigned' },
                { name = 'offset', type = 'unsigned' },
                { name = 'created', type = 'number' },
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
            format = {
                { name = 'group', type = 'string' },
                { name = 'topic', type = 'string' },
                { name = 'partition', type = 'unsigned' },
                { name = 'offset', type = 'unsigned' },
            },
        })
        s:create_index('primary', { parts = { 'group', 'topic', 'partition', 'offset' },
            if_not_exists = true })
    end
    local r = (cfg or {}).retention or {}
    retention = { ttl = r.ttl, max_messages = r.max_messages, interval = r.interval or 1 }
    if retention_fiber == nil then
        retention_fiber = fiber.new(retention_loop)
    else
        retention_wakeup:signal()
    end
end

---Role: stop retention. The data stays.
function M.stop()
    if retention_fiber ~= nil and retention_fiber:status() ~= 'dead' then
        retention_fiber:cancel()
    end
    retention_fiber = nil
end

return M

-- Flow control of the broker, stage 5: push delivery with per-consumer
-- credits (zmq.credit), and "retry later" to producers.
-- README-flow.md states the protocol and every guarantee; this file is the
-- implementation of them.
--
-- Consumers. A consumer opens a DEALER to the flow socket, a ROUTER of
-- zmq.role that this module serves with zmq.credit.router, and starts a
-- credit session there (zmq.credit.dealer). It then asks, on the broker's
-- request socket, to SUBSCRIBE a group to a partition of a topic, or to
-- CONSUME a queue, naming the epoch of its session: the broker pushes the
-- messages to that session, at most `window` of them not done. Every push
-- is authorised against the principal of the SUBSCRIBE (its metadata, kept)
-- and its rights as they are when the push is sent; a refusal ends the
-- subscription with an END frame. A session that ends (gone, expired,
-- reset, closed) ends its subscription.
--
-- Producers. A publish (PUBLISH, PUBLISH_BATCH, PUT) is unconfirmed from
-- the moment it asks for the latch of its producer until its commit
-- returns; past a bound per producer (principal incarnation, producer_id)
-- or in total, it is refused with RETRY_LATER at once, before it takes any
-- latch or writes anything.
--
-- broker.lua calls validate(), apply() and stop() with its own, and wraps
-- its publishes in bounded(); queue.lua wraps its PUTs. The ops SUBSCRIBE,
-- CONSUME and UNSUBSCRIBE are routed here (broker.route()).
local clock = require('clock') --[[@as {monotonic: fun(): number}]]
local errno = require('errno')
local fiber = require('fiber')
local log = require('log')
local msgpack = require('msgpack')
local trigger = require('trigger')
local zmq = require('zmq')
local authz = require('zmq_broker.authz')

local EPOCH_SIZE = 8          -- bytes of an epoch of zmq.credit
local READ_AHEAD = 100        -- stream messages read per transaction at most
local CREDIT_POLL_MIN = 0.001 -- seconds between looks for a credit, doubling...
local CREDIT_POLL_MAX = 0.02  -- ...up to this
local HANDOFF_WAIT_MAX = 0.05 -- seconds between tries of a hand-over at most (a full HWM)
local SOCKET_POLL = 0.05      -- seconds between looks for the flow socket
local HINT_MIN, HINT_MAX = 0.001, 1 -- the bounds of retry_after, seconds
local TRIGGER = 'broker.flow' -- the name of the triggers of this module

---@class flow.Config
---@field socket? string the socket of zmq.role to push through; none: no push delivery
---@field max_sessions? integer credit sessions at most (one subscription each), 1000 by default
---@field lease? number seconds a session lives without a frame of its consumer, 10 by default
---@field max_window? integer the largest window a subscription may have, 1000 by default
---@field poll? number seconds between looks at a source with nothing to push, 0.1 by default
---@field producer_inflight? integer unconfirmed publishes per producer, 16 by default
---@field total_inflight? integer unconfirmed publishes in all, 256 by default

---@class flow.Settings
---@field socket? string
---@field max_sessions integer
---@field lease number
---@field max_window integer
---@field poll number
---@field producer_inflight integer
---@field total_inflight integer

---What is used of fiber.cond() and of a fiber: Tarantool ships no
---EmmyLua types of them.
---@class flow.Cond
---@field wait fun(self: flow.Cond, timeout?: number): boolean
---@field signal fun(self: flow.Cond)
---@field broadcast fun(self: flow.Cond)

---@class flow.Fiber
---@field status fun(self: flow.Fiber): string
---@field cancel fun(self: flow.Fiber)
---@field name fun(self: flow.Fiber, name: string, opts?: table)

---A subscription: the pushes of one source to one credit session.
---@class flow.Sub
---@field id integer
---@field kind 'stream'|'queue'
---@field key string the key of its source in `watching`
---@field flow zmq.credit.Flow the flow of its session
---@field peer string the routing id of its session
---@field epoch string the epoch of its session
---@field window integer
---@field principal string the incarnation of the principal of the SUBSCRIBE
---@field meta table<string, string> the metadata of the SUBSCRIBE: the principal of every push
---@field rights {[1]: broker.RightKind, [2]: string}[] what every push needs
---@field group? string
---@field topic? string
---@field partition? integer
---@field queue? string
---@field position? number stream: the next offset to read
---@field wake flow.Cond
---@field dirty boolean its source changed since it last read it
---@field ended? string why it ended
---@field final? table the END frame to push: nothing else is pushed then
---@field claim? {msg_id: integer, token: string, payload: string, attempt: integer} queue: the delivery claimed and not pushed yet, one at most
---@field backoff? number seconds to wait after the next hand-over to try again
---@field pushed integer messages pushed

local M = {}

---@type flow.Settings
local DEFAULTS = {
    max_sessions = 1000, lease = 10, max_window = 1000, poll = 0.1,
    producer_inflight = 16, total_inflight = 256,
}

---@type flow.Settings
local settings = DEFAULTS

-- The serializer of the pushes: msgpack.cfg of the application does not
-- change them.
local mp = msgpack.new()

---@param ... any
---@return table
local function pack(...)
    return { n = select('#', ...), ... }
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

-- {{{ Producers

-- Unconfirmed publishes, by producer and in all.
---@type table<string, integer>
local unconfirmed = {}
local total = 0
-- How long a publish stays unconfirmed, seconds: a moving average, the
-- base of the hint of RETRY_LATER.
---@type number
local average = 0
-- RETRY_LATER replies given: tests read it.
local refused = 0

---The hint of RETRY_LATER: the average time a publish was unconfirmed,
---rounded to milliseconds, within HINT_MIN and HINT_MAX.
---@return number
local function retry_after()
    local hint = math.min(HINT_MAX, math.max(HINT_MIN, average))
    return math.floor(hint * 1000 + 0.5) / 1000
end

---Run fn(...), a publish of the producer `producer_id` of the principal
---incarnation `principal`, as one unconfirmed publish: counted from now
---(before it asks for its latch) until fn returns (its commit returned, or
---it failed). Past `producer_inflight` of that producer, or
---`total_inflight` in all, fn is not run: the reply is RETRY_LATER, with
---`retry_after` (seconds, a hint) and `unknown = false`, as nothing was
---written. `kind` keeps the producers of streams and of queues apart, as
---their dedup keys are.
---@param kind 'stream'|'queue'
---@param principal string
---@param producer_id string
---@param fn function
---@return ...
function M.bounded(kind, principal, producer_id, fn, ...)
    local key = kind .. '\0' .. principal .. '\0' .. producer_id
    local n = unconfirmed[key] or 0
    if n >= settings.producer_inflight or total >= settings.total_inflight then
        refused = refused + 1
        local scope = n >= settings.producer_inflight and 'of the producer' or 'in all'
        return failure('RETRY_LATER', ('too many unconfirmed publishes %s; nothing was written')
            :format(scope), { retry_after = retry_after(), unknown = false })
    end
    unconfirmed[key] = n + 1
    total = total + 1
    local started = clock.monotonic()
    local res = pack(pcall(fn, ...))
    n = unconfirmed[key] - 1
    unconfirmed[key] = n > 0 and n or nil
    total = total - 1
    average = average + 0.2 * (clock.monotonic() - started - average)
    if not res[1] then
        error(res[2], 0)
    end
    return unpack(res, 2, res.n)
end

-- }}}

-- {{{ Sources and their changes

-- The subscriptions that wait for a change of a source, by its key.
---@type table<string, table<flow.Sub, true>>
local watching = {}

---@param topic string
---@param partition integer|ffi.cdata*
---@return string
local function stream_key(topic, partition)
    -- As partition_key() of broker.lua: a tuple field may be cdata.
    return ('s\0%s\0%.0f'):format(topic, tonumber(partition))
end

---@param queue string
---@return string
local function queue_key(queue)
    return 'q\0' .. queue
end

---Wake the subscriptions of the source `key`: it changed.
---@param key string
local function changed(key)
    for sub in pairs(watching[key] or {}) do
        sub.dirty = true
        sub.wake:signal()
    end
end

---Wake, once the transaction commits, the subscriptions of `key`: a commit
---trigger, so that a read-confirmed read sees the change.
---@param key string
local function on_commit(key)
    box.on_commit(function() changed(key) end)
end

---Triggers of the spaces of the sources: a publish replaces the row of its
---partition, a PUT, a NACK or an expiry makes a message ready.
local function set_triggers()
    trigger.set('box.space.broker_partitions.on_replace', TRIGGER, function(_, new)
        if new ~= nil then
            on_commit(stream_key(new.topic, new.partition))
        end
    end)
    trigger.set('box.space.broker_queue.on_replace', TRIGGER, function(_, new)
        if new ~= nil and new.state == 'ready' then
            on_commit(queue_key(new.queue))
        end
    end)
end

local function del_triggers()
    trigger.del('box.space.broker_partitions.on_replace', TRIGGER)
    trigger.del('box.space.broker_queue.on_replace', TRIGGER)
end

---fn(...) in a read-only transaction that sees only what is written to
---the WAL (read-confirmed); it does not yield.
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

---The earliest offset kept of a partition and the cursor of a group, read
---confirmed: where a subscription of the group starts.
---@param group string
---@param topic string
---@param partition integer
---@return integer earliest
---@return integer cursor
local function start_of(group, topic, partition)
    local earliest, cursor = read_confirmed(function()
        local p = box.space.broker_partitions:get({ topic, partition })
        local first = p ~= nil and tonumber(p.earliest) or 0
        local c = box.space.broker_cursors:get({ group, topic, partition })
        return first, c ~= nil and tonumber(c.cursor) or first
    end)
    return earliest --[[@as integer]], cursor --[[@as integer]]
end

---Up to `limit` messages of the stream subscription `sub` from its
---position on, `{offset, payload}` each, skipping those its group has
---acknowledged above its cursor; or nil and the earliest offset, when the
---position is below it (retention passed it).
---@param sub flow.Sub
---@param limit integer
---@return {[1]: integer, [2]: string}[]?
---@return integer? earliest
local function read_stream(sub, limit)
    local group, topic, partition = sub.group, sub.topic, sub.partition
    return read_confirmed(function()
        local p = box.space.broker_partitions:get({ topic, partition })
        local earliest = p ~= nil and tonumber(p.earliest) or 0
        if sub.position < earliest then
            return nil, earliest
        end
        local acks = box.space.broker_acks
        local messages = {}
        for _, t in box.space.broker_messages:pairs({ topic, partition, sub.position },
            { iterator = 'GE' }) do
            if t.topic ~= topic or t.partition ~= partition or #messages == limit then
                break
            end
            if acks:get({ group, topic, partition, t.offset }) == nil then
                messages[#messages + 1] = { tonumber(t.offset), t.payload }
            end
            sub.position = tonumber(t.offset) + 1
        end
        return messages
    end)
end

-- }}}

-- {{{ Subscriptions

---The flow socket served now, and its flow.
---@class flow.Serving
---@field sock zmq.Socket
---@field flow zmq.credit.Flow

---@type flow.Serving?
local current

-- The subscriptions, by the routing id of their session: one a session.
---@type table<string, flow.Sub>
local subs = {}
local last_sub = 0

---End `sub`: its fiber stops at its next turn.
---@param sub flow.Sub
---@param why string
local function end_sub(sub, why)
    if sub.ended ~= nil then
        return
    end
    sub.ended = why
    if subs[sub.peer] == sub then
        subs[sub.peer] = nil
    end
    local w = watching[sub.key]
    if w ~= nil then
        w[sub] = nil
        if next(w) == nil then
            watching[sub.key] = nil
        end
    end
    sub.wake:signal()
    ---@diagnostic disable-next-line: undefined-field
    log.verbose('broker.flow: subscription %d ended: %s', sub.id, why)
end

---zmq.credit: a session ended, and its subscription with it.
---@param info zmq.credit.SessionInfo
local function on_session_end(info)
    local sub = subs[info.peer]
    if sub ~= nil and sub.epoch == info.epoch then
        end_sub(sub, 'session ' .. tostring(info.reason))
    end
end

---The credits `sub` may use now, or nil when its session is gone. The
---subscription is the only sender to its session, so its credits are the
---window less what it sent and the consumer has not done.
---@param sub flow.Sub
---@return integer?
local function credits_of(sub)
    if sub.flow:is_closed() then
        return nil
    end
    local inflight = sub.flow:inflight(sub.peer)
    if inflight == nil then
        return nil
    end
    return sub.window - inflight
end

---Wait until `sub` has a credit: true, or false when it ended or its
---session is gone. zmq.credit has no wait for a credit without a message
---to send; this looks again, from 1 ms doubling to 20 ms.
---@param sub flow.Sub
---@return boolean
local function wait_credit(sub)
    local delay = CREDIT_POLL_MIN
    while sub.ended == nil do
        local credits = credits_of(sub)
        if credits == nil then
            end_sub(sub, 'session gone')
            return false
        elseif credits > 0 then
            return true
        end
        sub.wake:wait(delay)
        fiber.testcancel()
        delay = math.min(delay * 2, CREDIT_POLL_MAX)
    end
    return false
end

---Nil if the principal of `sub` may have the next push now, else the
---reply that refuses it: the principal of the SUBSCRIBE, read again (as
---written to the WAL), with the rights it has now.
---@param sub flow.Sub
---@return broker.Reply?
local function authorize(sub)
    local p, err = authz.principal(sub.meta)
    if p == nil then
        return err
    end
    for _, right in ipairs(sub.rights) do
        local forbidden = authz.check(p, right[1], right[2])
        if forbidden ~= nil then
            return forbidden
        end
    end
    return nil
end

-- The failures of a send that end a subscription: its session is gone.
---@type table<integer, true>
local GONE = {
    [errno.ECONNRESET] = true, [errno.EHOSTUNREACH] = true, [errno.ENOTCONN] = true,
    [errno.ENOTSOCK] = true, [errno.EPIPE] = true,
}

---Whether `sub` still pushes to its own session: it has not ended, it is
---the subscription of its routing id, and the session of that routing id
---is still the one of its epoch. Checked after anything that yields, just
---before a hand-over: an UNSUBSCRIBE, or a new session of the routing id
---(which flow:send() would pick by the routing id alone), may come during
---a yield.
---@param sub flow.Sub
---@return boolean
local function owns(sub)
    if sub.ended ~= nil or subs[sub.peer] ~= sub or sub.flow:is_closed() then
        return false
    end
    local s = sub.flow:session(sub.peer)
    return s ~= nil and s.epoch == sub.epoch
end

---Whether this instance may push now, or (`write`) claim or give a claim
---back: always without the role roles.zmq-broker-ha (no fence of the
---broker); under it, only while it may serve, as a request (README-ha.md):
---the serving leader, with the runtime the guarantees need. So a demoted
---leader, or one that lost a prerequisite, pushes nothing. It does not
---yield, and is asked right before each hand-over and before each section
---of storage().
---@param write? boolean
---@return boolean
local function may_push(write)
    local broker = package.loaded['zmq_broker.broker']
    local fence = broker ~= nil and broker.fence or nil
    return fence == nil or fence.serves == nil or fence.serves(write)
end

---Run fn(...), a section of a subscription's fiber that touches the spaces,
---counted with the broker's requests in flight, so that broker.drain()
---waits for it (the activation of the role roles.zmq-broker-ha does before
---it changes the spaces); entered only while may_push(write), with no yield
---from that check to the count: a closed fence lets no new section in. True
---and the results of fn; or false, and fn did not run.
---@param write boolean
---@param fn function
---@return boolean entered
---@return any ...
local function storage(write, fn, ...)
    if not may_push(write) then
        return false
    end
    local broker = package.loaded['zmq_broker.broker']
    if broker == nil then
        return true, fn(...)
    end
    return true, broker.in_flight(fn, ...)
end

---Give back a delivery that a subscription claimed and will not push: the
---message is ready again at once, as a NACK with no delay makes it, in a
---transaction of its own, and the attempt it never delivered is taken
---back. Only while its token is still the delivery and its deadline has
---not passed; past it, expiry releases the message as any other.
---@param token string
local function give_back(token)
    local ok, err = pcall(function()
        box.begin()
        local s = box.space.broker_queue
        local t = s.index.token:get({ token })
        local now = fiber.time()
        if t ~= nil and t.state == 'taken' and t.token == token and t.at > now then
            s:update(t.id, { { '=', 'state', 'ready' }, { '=', 'at', now },
                { '-', 'attempt', 1 } })
        end
        box.commit()
    end)
    if box.is_in_txn() then
        box.rollback()
    end
    if not ok then
        log.warn('broker.flow: a claim not given back, expiry will: %s', tostring(err))
    end
end

---give_back() as a section of storage(); while the fence is closed, the
---claim is left to expiry.
---@param token string
local function release_claim(token)
    if not storage(true, give_back, token) then
        log.warn('broker.flow: a claim not given back while the instance does not serve; ' ..
            'expiry will')
    end
end

---Whether the delivery `token` is still a claim to push: its row, as
---written to the WAL, is taken under that token and its deadline has not
---passed.
---@param token string
---@return boolean
local function claim_valid(token)
    return read_confirmed(function()
        local t = box.space.broker_queue.index.token:get({ token })
        return t ~= nil and t.state == 'taken' and t.token == token and t.at > fiber.time()
    end)
end

---Hand `value` over to libzmq for the session of `sub`, without waiting
---for anything: flow:send() with a timeout of 0 waits neither for a
---credit nor for room in the HWM of the peer, so nothing yields between
---the checks of the caller and the hand-over, the last of them that of
---the fence of the role roles.zmq-broker-ha. 'sent'; 'gone' (the session is
---gone: the subscription ends); or 'retry' (no credit, the HWM is full, or
---this instance is not the serving leader: the caller waits outside, with
---handoff_wait(), and checks everything again before the next try).
---@param sub flow.Sub
---@param value table
---@return 'sent'|'gone'|'retry'
local function handoff(sub, value)
    if not may_push() then
        return 'retry'
    end
    local ok, sent, err = pcall(sub.flow.send, sub.flow, sub.peer, mp.encode(value), 0)
    if ok and sent then
        sub.pushed = sub.pushed + 1
        sub.backoff = nil
        return 'sent'
    end
    if not ok then
        -- The flow closed meanwhile (send raises then), or the fiber is
        -- cancelled.
        fiber.testcancel()
        end_sub(sub, 'flow closed')
        return 'gone'
    elseif GONE[(err or {}).code] then
        end_sub(sub, 'session gone: ' .. tostring(err))
        return 'gone'
    end
    return 'retry'
end

---Wait after a hand-over that is to be tried again: from 1 ms doubling to
---HANDOFF_WAIT_MAX, or until the subscription ends.
---@param sub flow.Sub
local function handoff_wait(sub)
    local delay = sub.backoff or CREDIT_POLL_MIN
    sub.backoff = math.min(delay * 2, HANDOFF_WAIT_MAX)
    if sub.ended == nil then
        sub.wake:wait(delay)
        fiber.testcancel()
    end
end

---End `sub` with an END frame of the reply that ends it (a refusal,
---OFFSET_EXPIRED): it is pushed as a message is, each try with a credit
---and without waiting, until it is sent or the session is gone; nothing
---else is pushed meanwhile.
---@param sub flow.Sub
---@param reply broker.Reply
local function finish(sub, reply)
    sub.final = { sub = sub.id, epoch = sub.epoch, ended = true, code = reply.code,
        message = reply.message, earliest = reply.earliest }
end

---One try of the END of `sub`, a credit being there.
---@param sub flow.Sub
local function final_turn(sub)
    local final = sub.final --[[@as table]]
    if not owns(sub) then
        end_sub(sub, 'stale')
        return
    end
    local res = handoff(sub, final)
    if res == 'sent' then
        end_sub(sub, tostring(final.code))
    elseif res == 'retry' then
        handoff_wait(sub)
    end
end

---Wait for a change of the source of `sub`, `poll` seconds at most: a
---message can become ready by time alone (a NACK delay).
---@param sub flow.Sub
local function wait_source(sub)
    if not sub.dirty and sub.ended == nil then
        sub.wake:wait(settings.poll)
        fiber.testcancel()
    end
end

---One turn of a stream subscription, a credit being there: read ahead,
---authorise, hand over. The messages read and not pushed yet are in
---`ahead`; one whose hand-over is to be tried again stays first there,
---and is authorised again before the next try.
---@param sub flow.Sub
---@param ahead {list: {[1]: integer, [2]: string}[], head: integer}
---@param credits integer
local function stream_turn(sub, ahead, credits)
    if ahead.head > #ahead.list then
        sub.dirty = false
        local list, earliest = read_stream(sub, math.min(credits, READ_AHEAD))
        if list == nil then
            finish(sub, authorize(sub) or failure('OFFSET_EXPIRED',
                'the position of the subscription is gone by retention', { earliest = earliest }))
            return
        end
        ahead.list, ahead.head = list, 1
        if #list == 0 then
            wait_source(sub)
            return
        end
    end
    local m = (ahead.list or {})[ahead.head]
    if m == nil then
        return
    end
    -- No yield from here to the hand-over to libzmq: the rights checked
    -- are those of the moment of the push.
    if not owns(sub) then
        end_sub(sub, 'stale')
        return
    end
    local forbidden = authorize(sub)
    if forbidden ~= nil then
        finish(sub, forbidden)
        return
    end
    local res = handoff(sub, { sub = sub.id, topic = sub.topic, partition = sub.partition,
        offset = m[1], payload = m[2] })
    if res == 'sent' then
        ahead.head = ahead.head + 1
    elseif res == 'retry' then
        handoff_wait(sub)
    end
end

-- The refusals of a TAKE that end a queue subscription; any other failure
-- (CONFLICT, INTERNAL) is tried again.
---@type table<string, true>
local FINAL = { FORBIDDEN = true, UNAUTHENTICATED = true, BAD_REQUEST = true }

---One turn of a queue subscription, a credit being there: TAKE (as the
---principal of the subscription, so with its rights), authorise again
---after the TAKE's commit, hand over.
---@param sub flow.Sub
local function queue_turn(sub)
    local queue = package.loaded['zmq_broker.queue']
    if queue == nil then
        finish(sub, failure('BAD_REQUEST', 'the queues are not served'))
        return
    end
    local claim = sub.claim
    if claim == nil then
        local dirty = sub.dirty
        sub.dirty = false
        local entered, reply = storage(true, queue.handle, { 0, 'TAKE', sub.queue }, sub.meta)
        if not entered then
            -- The instance may not serve: nothing to claim for a push. It
            -- waits as a hand-over to be tried again does, the change of
            -- the source kept for when it serves again.
            sub.dirty = dirty
            handoff_wait(sub)
            return
        end
        if reply == nil then
            wait_source(sub) -- a test hook dropped it
            return
        elseif not reply.ok then
            if FINAL[reply.code] then
                finish(sub, reply)
            else
                log.warn('broker.flow: TAKE of subscription %d: %s', sub.id,
                    tostring(reply.message))
                wait_source(sub)
            end
            return
        elseif reply.msg_id == nil then
            wait_source(sub)
            return
        end
        claim = { msg_id = reply.msg_id, token = reply.token, payload = reply.payload,
            attempt = reply.attempt }
        sub.claim = claim
    end
    -- The TAKE yielded for its commit, a hand-over tried before waited:
    -- the subscription and its session may be gone, the claim may be over,
    -- and the rights are checked again, with no yield from here to the
    -- hand-over to libzmq. A claim not pushed for the first or the last is
    -- given back at once; one that is over is left to expiry; one whose
    -- hand-over is to be tried again is kept, and nothing more is claimed
    -- meanwhile.
    if not owns(sub) then
        end_sub(sub, 'stale') -- sub_loop gives the claim back
        return
    end
    local entered, valid = storage(false, claim_valid, claim.token)
    if not entered then
        handoff_wait(sub) -- the claim is kept
        return
    elseif not valid then
        sub.claim = nil
        return
    end
    local forbidden = authorize(sub)
    if forbidden ~= nil then
        sub.claim = nil
        release_claim(claim.token)
        finish(sub, forbidden)
        return
    end
    local res = handoff(sub, { sub = sub.id, queue = sub.queue, msg_id = claim.msg_id,
        token = claim.token, payload = claim.payload, attempt = claim.attempt })
    if res == 'sent' then
        sub.claim = nil
    elseif res == 'retry' then
        handoff_wait(sub)
    end
end

---The fiber of a subscription: one push per credit, until it ends. It
---never raises but when cancelled.
---@param sub flow.Sub
local function sub_loop(sub)
    local ahead = { list = {}, head = 1 }
    while sub.ended == nil do
        if wait_credit(sub) then
            local credits = credits_of(sub) or 0
            local ok, err = pcall(function()
                if sub.final ~= nil then
                    final_turn(sub)
                elseif sub.kind == 'stream' then
                    stream_turn(sub, ahead, credits)
                else
                    queue_turn(sub)
                end
            end)
            if box.is_in_txn() then
                box.rollback()
            end
            fiber.testcancel()
            if not ok then
                log.error('broker.flow: subscription %d: %s', sub.id, tostring(err))
                wait_source(sub)
            end
        end
    end
    -- A claim never handed over: ready again at once.
    local claim = sub.claim
    if claim ~= nil then
        sub.claim = nil
        release_claim(claim.token)
    end
end

---The session of `epoch` on the flow served now, or nil and the failure.
---@param epoch string
---@return zmq.credit.SessionInfo?
---@return zmq.credit.Flow|broker.Reply
local function session_of(epoch)
    local c = current
    if c == nil or c.flow:is_closed() then
        return nil, failure('NO_SESSION', 'push delivery is not served')
    end
    for _, s in ipairs(c.flow:sessions()) do
        if s.epoch == epoch then
            return s, c.flow
        end
    end
    return nil, failure('NO_SESSION',
        'no credit session of that epoch: start one on the flow socket first')
end

---Subscribe the session of `epoch` to a source: `src` holds the kind, the
---key, the rights and the fields of the source. A retry of the same
---subscription (same session, principal, source) gets it back with
---`duplicate = true`.
---@param p broker.Principal
---@param meta table<string, string>
---@param epoch string
---@param src table
---@return broker.Reply
local function subscribe(p, meta, epoch, src)
    local info, flow = session_of(epoch)
    if info == nil then
        return flow --[[@as broker.Reply]]
    end
    ---@cast flow zmq.credit.Flow
    local old = subs[info.peer]
    if old ~= nil and old.ended == nil then
        if old.epoch == epoch and old.principal == p.id and old.key == src.key and
            old.group == src.group then
            return { ok = true, sub = old.id, duplicate = true }
        end
        return failure('BUSY', 'the session has a subscription already')
    end
    if info.window > settings.max_window then
        return failure('BAD_REQUEST', ('the window of the session is above max_window, %d')
            :format(settings.max_window))
    end
    ---@type number?
    local position = nil
    if src.kind == 'stream' then
        local earliest, cursor = start_of(src.group, src.topic, src.partition)
        if cursor < earliest then
            return failure('OFFSET_EXPIRED', 'the cursor of the group is gone by retention',
                { earliest = earliest })
        end
        position = cursor
    end
    ---@type broker.Reply
    local reply = { ok = true, duplicate = false, cursor = position }
    last_sub = last_sub + 1
    local copy = {}
    for k, v in pairs(meta) do
        copy[k] = v
    end
    ---@type flow.Sub
    local sub = {
        id = last_sub, kind = src.kind, key = src.key, flow = flow, peer = info.peer,
        epoch = epoch, window = info.window, principal = p.id, meta = copy,
        rights = src.rights, group = src.group, topic = src.topic, partition = src.partition,
        queue = src.queue, position = position, wake = fiber.cond() --[[@as flow.Cond]],
        dirty = true, pushed = 0,
    }
    subs[info.peer] = sub
    watching[sub.key] = watching[sub.key] or {}
    watching[sub.key][sub] = true
    local f = fiber.new(sub_loop, sub) --[[@as flow.Fiber]]
    f:name('broker.flow.sub', { truncate = true })
    reply.sub = sub.id
    return reply
end

---@param p broker.Principal
---@param epoch string
---@return broker.Reply
local function unsubscribe(p, epoch)
    for _, sub in pairs(subs) do
        if sub.epoch == epoch and sub.principal == p.id then
            end_sub(sub, 'unsubscribed')
            return { ok = true, sub = sub.id }
        end
    end
    return { ok = true }
end

-- }}}

-- {{{ Requests

---@param v any
---@return string?
---@return string? wrong
local function check_epoch(v)
    if type(v) ~= 'string' or #v ~= EPOCH_SIZE then
        return nil, ('a string of %d bytes, the epoch of a credit session'):format(EPOCH_SIZE)
    end
    return v
end

---The checks of the arguments, by name: those of broker.lua (one
---conversion of wire integers for both), and the epoch.
---@param name string
---@return fun(v: any): any, string?
local function check_of(name)
    local broker = require('zmq_broker.broker')
    if name == 'epoch' then
        return check_epoch
    elseif name == 'partition' then
        return broker.check_uint
    end
    return broker.check_name -- topic, group, queue: queue.lua checks a queue further
end

---@class flow.Op
---@field args string[]
---@field rights fun(args: table<string, any>): {[1]: broker.RightKind, [2]: string}[]
---@field fn fun(p: broker.Principal, meta: table<string, string>, args: table<string, any>): broker.Reply

---@type table<string, flow.Op>
local OPS = {
    SUBSCRIBE = {
        args = { 'group', 'topic', 'partition', 'epoch' },
        rights = function(a) return { { 'consume', a.topic }, { 'groups', a.group } } end,
        fn = function(p, meta, a)
            return subscribe(p, meta, a.epoch, {
                kind = 'stream', key = stream_key(a.topic, a.partition),
                rights = { { 'consume', a.topic }, { 'groups', a.group } },
                group = a.group, topic = a.topic, partition = a.partition,
            })
        end,
    },
    CONSUME = {
        args = { 'queue', 'epoch' },
        rights = function(a) return { { 'queue_consume', a.queue } } end,
        fn = function(p, meta, a)
            if package.loaded['zmq_broker.queue'] == nil then
                return failure('BAD_REQUEST', 'the queues are not served')
            end
            return subscribe(p, meta, a.epoch, {
                kind = 'queue', key = queue_key(a.queue),
                rights = { { 'queue_consume', a.queue } }, queue = a.queue,
            })
        end,
    },
    UNSUBSCRIBE = {
        args = { 'epoch' },
        rights = function() return {} end,
        fn = function(p, _, a) return unsubscribe(p, a.epoch) end,
    },
}

local OP_NAMES = { 'SUBSCRIBE', 'CONSUME', 'UNSUBSCRIBE' }

---@param name string
---@param op flow.Op
---@param request table
---@param meta? table<string, string>
---@return broker.Reply
local function run_op(name, op, request, meta)
    local p, err = authz.principal(meta)
    if p == nil then
        return err --[[@as broker.Reply]]
    end
    ---@cast meta table<string, string>
    if request[#op.args + 3] ~= nil then
        return failure('BAD_REQUEST', ('%s takes %d arguments'):format(name, #op.args))
    end
    local args = {}
    for i, arg in ipairs(op.args) do
        local value, wrong = check_of(arg)(request[i + 2])
        if wrong ~= nil then
            return failure('BAD_REQUEST', ('%s: %s must be %s'):format(name, arg, wrong))
        end
        args[arg] = value
    end
    for _, right in ipairs(op.rights(args)) do
        local forbidden = authz.check(p, right[1], right[2])
        if forbidden ~= nil then
            return forbidden
        end
    end
    return op.fn(p, meta, args)
end

---The reply to a request of a flow op, as broker.handle() gives those of
---its own: first who asks (the metadata of the request), then what is
---asked, then whether the principal may. It never raises.
---@param request any
---@param meta? table<string, string>
---@return broker.Reply
function M.handle(request, meta)
    if type(request) ~= 'table' then
        return failure('BAD_REQUEST', 'a request is an array [id, op, args...]')
    end
    local id, name = request[1], request[2]
    local op = OPS[name]
    ---@type broker.Reply
    local reply
    if op == nil then
        reply = failure('BAD_REQUEST', 'unknown op ' .. tostring(name))
    else
        local ok, res = pcall(run_op, name, op, request, meta)
        if ok then
            reply = res
        else
            log.error('broker.flow: %s: %s', tostring(name), tostring(res))
            reply = failure('INTERNAL', tostring(res))
        end
    end
    reply.id = id
    return reply
end

-- }}}

-- {{{ Serving

---@type flow.Fiber?
local keeper
---@type string? what the keeper serves: a socket of zmq.role and the settings
local keeper_key

local function stop_current()
    local c = current
    current = nil
    if c ~= nil and not c.flow:is_closed() then
        c.flow:close() -- ends every session, and so every subscription
    end
end

---Take the DATA of the consumers out of the flow, so that its reader is
---never stalled: the consumers send none (their requests go to the
---request socket, with their principal).
---@param flow zmq.credit.Flow
local function drain(flow)
    while true do
        local peer, err = flow:recv()
        if peer == nil and (err --[[@as zmq.Error]]).code == errno.EPIPE then
            break
        end
    end
end

---Serve the socket that `get_socket()` gives: a credit flow on it, made
---anew when the socket is reopened (zmq.role closes the old one) or the
---flow closes. It never ends but when cancelled.
---@param get_socket fun(): zmq.Socket?
local function keeper_loop(get_socket)
    while true do
        local ok, err = pcall(function()
            local sock = get_socket()
            if sock ~= nil and not sock:is_closed() then
                local c = current
                if c == nil or c.sock ~= sock or c.flow:is_closed() then
                    stop_current()
                    local flow = zmq.credit.router(sock, {
                        max_sessions = settings.max_sessions, lease = settings.lease,
                        on_session_end = on_session_end,
                    })
                    current = { sock = sock, flow = flow }
                    local f = fiber.new(drain, flow) --[[@as flow.Fiber]]
                    f:name('broker.flow.drain', { truncate = true })
                end
            elseif current ~= nil then
                stop_current()
            end
        end)
        fiber.testcancel()
        if not ok then
            log.error('broker.flow: %s', tostring(err))
        end
        fiber.sleep(SOCKET_POLL)
    end
end

local function stop_serving()
    if keeper ~= nil and keeper:status() ~= 'dead' then
        keeper:cancel()
    end
    keeper, keeper_key = nil, nil
    stop_current()
end

---Push through the socket that `get_socket()` gives, a ROUTER of the
---caller's: apply() serves the socket of zmq.role of its config so; the
---bench serves one of its own.
---@param get_socket fun(): zmq.Socket?
---@param key? string what it serves: the same again, with the keeper alive, changes nothing
function M.serve(get_socket, key)
    if key ~= nil and keeper_key == key and keeper ~= nil and keeper:status() ~= 'dead' then
        return
    end
    stop_serving()
    local f = fiber.new(keeper_loop, get_socket) --[[@as flow.Fiber]]
    f:name('broker.flow', { truncate = true })
    keeper, keeper_key = f, key
end

-- }}}

-- {{{ Config

---@param v any
---@param path string
---@param int boolean
local function check_positive(v, path, int)
    -- Written so that NaN fails it: every comparison with NaN is false.
    if v ~= nil and not (type(v) == 'number' and v > 0 and v < math.huge and
        (not int or (v == math.floor(v) and v < 2 ^ 31))) then
        error(('broker: flow.%s must be a positive finite %s'):format(path,
            int and 'integer below 2^31' or 'number'), 0)
    end
end

---@type table<string, boolean> option: an integer
local KEYS = {
    max_sessions = true, lease = false, max_window = true, poll = false,
    producer_inflight = true, total_inflight = true,
}

---The settings of `cfg` (broker's `flow`), or an error.
---@param cfg? flow.Config
---@return flow.Settings
local function parse(cfg)
    cfg = cfg or {}
    if type(cfg) ~= 'table' then
        error('broker: flow must be a table', 0)
    end
    for k in pairs(cfg) do
        if KEYS[k] == nil and k ~= 'socket' then
            error(('broker: unknown option flow.%s'):format(tostring(k)), 0)
        end
    end
    if cfg.socket ~= nil and (type(cfg.socket) ~= 'string' or cfg.socket == '') then
        error('broker: flow.socket must be the name of a socket of zmq.role', 0)
    end
    local s = { socket = cfg.socket }
    for k, int in pairs(KEYS) do
        check_positive(cfg[k], k, int)
        s[k] = cfg[k] or DEFAULTS[k]
    end
    if s.max_window > 2 ^ 31 then
        error('broker: flow.max_window must be at most 2^31, the largest window of zmq.credit', 0)
    end
    return s --[[@as flow.Settings]]
end

---Check broker's `flow` config.
---@param cfg? flow.Config
function M.validate(cfg)
    parse(cfg)
end

---Apply broker's `flow` config: the bounds of producers at once, the
---triggers, the routes of the ops; the flow socket served anew when it or
---the settings of its sessions changed (every session ends then, and the
---consumers subscribe again on their new ones).
---@param cfg? flow.Config
function M.apply(cfg)
    local s = parse(cfg)
    settings = s
    set_triggers()
    require('zmq_broker.broker').route(OP_NAMES, M.handle)
    if s.socket ~= nil then
        local name = s.socket
        local zrole = require('zmq.role')
        M.serve(function() return zrole.socket(name) end,
            ('%s\0%d\0%s'):format(name, s.max_sessions, tostring(s.lease)))
    elseif keeper_key ~= nil then
        stop_serving() -- the socket of an earlier config
    end
end

---Stop pushing: every subscription ends; the routes and triggers go.
function M.stop()
    stop_serving()
    require('zmq_broker.broker').route(OP_NAMES, nil)
    del_triggers()
end

---What tests and benches read.
---@return {unconfirmed: integer, retry_later: integer, subscriptions: table[], sessions: table[]}
function M.stats()
    local list = {}
    for _, sub in pairs(subs) do
        list[#list + 1] = { id = sub.id, kind = sub.kind, pushed = sub.pushed,
            window = sub.window, principal = sub.principal }
    end
    table.sort(list, function(a, b) return a.id < b.id end)
    local sessions = {}
    local c = current
    if c ~= nil and not c.flow:is_closed() then
        for _, info in ipairs(c.flow:sessions()) do
            sessions[#sessions + 1] = { epoch = info.epoch, sent = info.sent }
        end
    end
    return { unconfirmed = total, retry_later = refused, subscriptions = list,
        sessions = sessions }
end

-- }}}

return M

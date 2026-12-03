-- The queues of the broker, stage 2: delivery tokens, a visibility
-- timeout, redelivery and a dead-letter queue, on the one node of stage 1;
-- authorised by principal as the streams are (stage 4).
--
-- It is the Tarantool 3 role roles.zmq-broker-queue (validate, apply, stop:
-- the schema, the policies of the queues and the expiry fiber). While it
-- runs, the broker routes the queue operations to `handle(request, meta)`
-- (broker.route()), so streams and queues share the broker's endpoints, its
-- fibers and its principals: every request is checked against the rights of
-- the principal of its connection (authz.lua). As in broker.lua, every
-- transaction is done, and committed, before the handler returns its reply:
-- none is open across a send or a recv. README-queues.md states the
-- protocol and every guarantee; this file is the implementation of them.
local digest = require('digest')
local ffi = require('ffi')
local fiber = require('fiber')
local log = require('log')
local authz = require('zmq_broker.authz')
-- Stage 3 (README-ha.md): the codes of a failed commit, and whether the
-- spaces are synchronous (the role roles.zmq-broker-ha is in the config).
local ha = require('zmq_broker.ha')
local flow = require('zmq_broker.flow')

local DLQ_SUFFIX = '.dlq'
local MAX_NAME = 255                 -- bytes of a producer id
local MAX_QUEUE = MAX_NAME - #DLQ_SUFFIX -- bytes of a base queue, so that its DLQ's name fits
local BATCH = 1000                   -- messages the expiry fiber handles per read
local MAX_TRIES = 32                 -- runs of a transaction that conflicts
local MAX_INT = 2 ^ 53               -- integers above are not exact in a Lua number

---@class queue.Policy
---@field visibility_timeout number seconds a delivery lasts before the message is ready again
---@field max_attempts integer deliveries before the message moves to the DLQ
---@field acked_retention number seconds an acknowledged message is kept

---@class queue.PolicyCfg
---@field visibility_timeout? number
---@field max_attempts? integer
---@field acked_retention? number

---@class queue.Config
---@field expiry_interval? number seconds between two passes of the expiry fiber, 1 by default
---@field default? queue.PolicyCfg the policy of the queues not in `queues`
---@field queues? table<string, queue.PolicyCfg> policies by queue; a field not set is the default's

---@class queue.Reply
---@field ok boolean
---@field id? any
---@field code? string
---@field message? string
---@field [string] any

---What is used of fiber.cond() and of a fiber: Tarantool ships no
---EmmyLua types of them.
---@class queue.Cond
---@field wait fun(self: queue.Cond, timeout?: number): boolean
---@field signal fun(self: queue.Cond)

---@class queue.Fiber
---@field status fun(self: queue.Fiber): string
---@field cancel fun(self: queue.Fiber)

---A message: a tuple of broker_queue.
---@class queue.Row
---@field id integer
---@field queue string
---@field state string
---@field at number
---@field token? string
---@field attempt integer
---@field origin string
---@field payload string
---@field max_attempts? integer the policy of the queue at the TAKE of the delivery
---@field acked_retention? number the policy of the queue at the TAKE of the delivery

---@class queue.Latch
---@field cond queue.Cond
---@field busy boolean
---@field waiters integer

local M = {}

---Test hooks, nil in production.
---@class queue.TestHooks
---@field drop_reply? fun(request: table, reply: queue.Reply): boolean true: handle() sends no reply, as if it were lost after the work is done
---@field before_commit? fun(op: string, reply: queue.Reply) runs in a transaction just before box.commit(), with the reply it will give; may yield

---@type queue.TestHooks
M.test_hooks = {}

---Transactions aborted by a conflict and run again: tests read it.
M.conflicts = 0

---@type queue.Policy
local BUILTIN = { visibility_timeout = 30, max_attempts = 5, acked_retention = 3600 }

---The policies in force: replaced as a whole by apply().
---@type {interval: number, default: queue.Policy, queues: table<string, queue.Policy>}
local policies = { interval = 1, default = BUILTIN, queues = {} }

---@type queue.Fiber?
local expiry_fiber
local expiry_wakeup = fiber.cond() --[[@as queue.Cond]]

---@type table<string, queue.Latch>
local latches = {}

---@param ... any
---@return table
local function pack(...)
    return { n = select('#', ...), ... }
end

---Run fn(...) holding the latch of `key`, as with_latch() of broker.lua:
---the callers of one key run one at a time, in the order they came.
---@param key string
---@param fn function
---@return ...
local function with_latch(key, fn, ...)
    local l = latches[key]
    if l == nil then
        l = { cond = fiber.cond() --[[@as queue.Cond]], busy = false, waiters = 0 }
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
---@return queue.Reply
local function failure(code, message, extra)
    local reply = { ok = false, code = code, message = message }
    for k, v in pairs(extra or {}) do
        reply[k] = v
    end
    return reply
end

---@param err any
---@return boolean
local function is_conflict(err)
    return type(err) == 'cdata' and err.code == box.error.TRANSACTION_CONFLICT
end

---fn(...) in one transaction, committed before it returns. fn makes no
---change when it returns a failure, so a failure commits nothing. A TAKE
---reads at read-committed: it sees the changes whose commit is in progress
---(a claim of another TAKE, say) and commits after them, and is rolled
---back with them if they are. The others read at read-confirmed, so that a
---reply that rests on a read alone (the duplicate of an ACK) never rests
---on a change that may yet be rolled back (README-ha.md), whatever the
---global txn_isolation; one that would change a row whose change is in
---progress conflicts and runs again. One that MVCC aborts by a conflict
---changed nothing and is run again, MAX_TRIES times at most (in 1.3 s at
---most). A PUT whose dedup key is taken by a commit still going on, and a
---PUT or ACK that still conflicts after MAX_TRIES, may have met an earlier
---attempt of its own whose commit stopped waiting for the quorum: PENDING
---with `unknown` (ha.pending_reply). Any other error is the failure of
---ha.error_reply().
---@param op string
---@param fn fun(...): queue.Reply
---@return queue.Reply
local function transaction(op, fn, ...)
    local isolation = op == 'TAKE' and 'read-committed' or 'read-confirmed'
    local last
    for try = 1, MAX_TRIES do
        local res = pack(pcall(function(...)
            box.begin({ txn_isolation = isolation })
            local reply = fn(...)
            local hook = M.test_hooks.before_commit
            if hook ~= nil then
                hook(op, reply)
            end
            box.commit()
            return reply
        end, ...))
        if box.is_in_txn() then
            box.rollback()
        end
        if res[1] then
            return res[2]
        end
        if not is_conflict(res[2]) then
            if isolation == 'read-confirmed' and ha.is_pending(res[2]) then
                return ha.pending_reply(res[2])
            end
            return ha.error_reply(res[2])
        end
        last = res[2]
        M.conflicts = M.conflicts + 1
        -- Again at once the first time, then after a pause that doubles:
        -- the change it conflicted with may wait for the quorum of a
        -- replicaset (README-ha.md), for milliseconds.
        if try == 1 then
            fiber.yield()
        else
            fiber.sleep(math.min(0.0005 * 2 ^ (try - 2), 0.05))
        end
    end
    if op == 'PUT' or op == 'ACK' then
        return ha.pending_reply(last)
    end
    return failure('CONFLICT', ('%s conflicted %d times; nothing changed'):format(op, MAX_TRIES))
end

---@param queue string
---@return queue.Policy
local function policy(queue)
    return policies.queues[queue] or policies.default
end

---@param queue string
---@return boolean
local function is_dlq(queue)
    return queue:sub(-#DLQ_SUFFIX) == DLQ_SUFFIX
end

---A token: 128 random bits, in hex.
---@return string
local function new_token()
    return ('%02x'):rep(16):format(digest.urandom(16):byte(1, 16))
end

---PUT under the latch of the producer: a retry of (principal, producer_id,
---seq) that comes while the first attempt is still committing waits for
---it, and so finds it committed. The latch spans one producer of one
---principal, so PUTs of different producers commit at the same time.
---@param p broker.Principal
---@return queue.Reply
local function put(p, queue, producer_id, seq, payload)
    -- A uuid and a name with no NUL: the key is that of one producer of
    -- one incarnation of a principal.
    local key = p.id .. '\0' .. producer_id
    -- Unconfirmed from here until the commit returns: past the bounds,
    -- RETRY_LATER and nothing written (flow.lua).
    return flow.bounded('queue', p.id, producer_id, with_latch, key, transaction, 'PUT', function()
        local s = box.space.broker_queue
        local old = s.index.dedup:get({ p.id, producer_id, seq }) --[[@as queue.Row?]]
        if old ~= nil then
            if old.origin ~= queue or old.payload ~= payload then
                return failure('SEQ_CONFLICT', 'the seq is taken by another message',
                    { seq = seq })
            end
            return { ok = true, msg_id = old.id, duplicate = true }
        end
        local now = fiber.time()
        local t = s:insert({ box.NULL, queue, 'ready', now, box.NULL, 0, now, queue,
            p.id, producer_id, seq, payload, box.NULL, box.NULL })
        return { ok = true, msg_id = t.id, duplicate = false }
    end)
end

---Claim the first message of `queue` that is ready (its `at` passed), under
---the policy of the queue now, which the row keeps for this delivery.
---@return queue.Reply
local function take(_, queue)
    local pol = policy(queue)
    return transaction('TAKE', function()
        local s = box.space.broker_queue
        local now = fiber.time()
        local t = s.index.take:select({ queue, 'ready' }, { iterator = 'EQ', limit = 1 })[1] --[[@as queue.Row?]]
        if t == nil or t.at > now then
            return { ok = true }
        end
        local token, attempt = new_token(), t.attempt + 1
        s:update(t.id, { { '=', 'state', 'taken' }, { '=', 'at', now + pol.visibility_timeout },
            { '=', 'token', token }, { '=', 'attempt', attempt },
            { '=', 'max_attempts', pol.max_attempts },
            { '=', 'acked_retention', pol.acked_retention } })
        return { ok = true, msg_id = t.id, token = token, payload = t.payload,
            attempt = attempt }
    end)
end

---End the delivery of `t`, in the transaction of the caller: the message
---is ready again `delay` seconds from now, or, after the last attempt the
---policy of its TAKE allows, ready in the DLQ. True if it moved to the DLQ.
---@param t queue.Row
---@param now number
---@param delay number
---@return boolean
local function release(t, now, delay)
    local s = box.space.broker_queue
    local max_attempts = t.max_attempts or policy(t.queue).max_attempts
    if t.attempt >= max_attempts and not is_dlq(t.queue) then
        s:update(t.id, { { '=', 'queue', t.queue .. DLQ_SUFFIX }, { '=', 'state', 'ready' },
            { '=', 'at', now }, { '=', 'attempt', 0 } })
        return true
    end
    s:update(t.id, { { '=', 'state', 'ready' }, { '=', 'at', now + delay } })
    return false
end

---The message whose current delivery is `token`, or nil: taken under that
---token, and its deadline not passed at `now`. Past the deadline the
---delivery is over, whether or not the expiry fiber has released the row
---yet. The token of the last delivery stays on the message until the next
---one replaces it.
---@param token string
---@param now number
---@return queue.Row?
local function delivery(token, now)
    local t = box.space.broker_queue.index.token:get({ token }) --[[@as queue.Row?]]
    if t ~= nil and t.state == 'taken' and now < t.at then
        return t
    end
    return nil
end

---@return queue.Reply
local function stale()
    return failure('STALE_TOKEN',
        'the token is not the current delivery of a taken message, or its deadline has passed')
end

---Whether `p` may end a delivery of `t`: consume on the queue of the
---message. Whoever holds the token may, within that right: the token is a
---bearer capability. False, or a FORBIDDEN reply.
---@param p broker.Principal
---@param t queue.Row
---@return queue.Reply|false
local function forbidden(p, t)
    return authz.check(p, 'queue_consume', t.queue) --[[@as queue.Reply?]] or false
end

---An ACK. Its transaction reads at read-confirmed: the duplicate of an ACK
---rests on a confirmed ACK alone. A STALE_TOKEN is checked again at
---read-committed: an ACK of this token whose commit is still going on (an
---earlier attempt whose commit stopped waiting for the quorum, maybe past
---the deadline of the delivery by now) makes it PENDING with `unknown`.
---@param p broker.Principal
---@return queue.Reply
local function ack(p, token)
    ---@return queue.Reply
    local function run()
        local s = box.space.broker_queue
        local t = s.index.token:get({ token }) --[[@as queue.Row?]]
        if t ~= nil then
            local refused = forbidden(p, t)
            if refused then
                return refused
            end
            if t.state == 'acked' then
                -- Acknowledged by this very token: a retry of the ACK.
                return { ok = true, msg_id = t.id, duplicate = true }
            end
        end
        local now = fiber.time()
        local d = delivery(token, now)
        if d == nil then
            return stale()
        end
        s:update(d.id, { { '=', 'state', 'acked' },
            { '=', 'at', now + (d.acked_retention or policy(d.queue).acked_retention) } })
        return { ok = true, msg_id = d.id, duplicate = false }
    end
    local reply = transaction('ACK', run)
    if reply.code == 'STALE_TOKEN' then
        box.begin({ txn_isolation = 'read-committed' })
        local t = box.space.broker_queue.index.token:get({ token }) --[[@as queue.Row?]]
        box.commit()
        if t ~= nil and t.state == 'acked' then
            return forbidden(p, t) or ha.pending_reply('the ACK of this token waits for its commit')
        end
    end
    return reply
end

---@param p broker.Principal
---@return queue.Reply
local function nack(p, token, delay)
    ---@return queue.Reply
    local function run()
        local now = fiber.time()
        local t = delivery(token, now)
        if t == nil then
            return stale()
        end
        local refused = forbidden(p, t)
        if refused then
            return refused
        end
        local dlq = release(t, now, delay or 0)
        return { ok = true, msg_id = t.id, dlq = dlq }
    end
    return transaction('NACK', run)
end

---Up to BATCH ids of the messages in `state` whose `at` is passed, read at
---read-confirmed (a read-only transaction, which does not yield).
---@param state string
---@param now number
---@return integer[]
local function due(state, now)
    box.begin({ txn_isolation = 'read-confirmed' })
    local ids = {}
    for _, t in box.space.broker_queue.index.due:pairs({ state }, { iterator = 'EQ' }) do
        if t.at > now or #ids == BATCH then
            break
        end
        ids[#ids + 1] = t.id
    end
    box.commit()
    return ids
end

---One pass of expiry: deliveries past their visibility timeout are
---released, one transaction each; acknowledged messages past their
---retention are deleted, BATCH per transaction.
---@param now number
local function expire(now)
    local s = box.space.broker_queue
    repeat
        local ids = due('taken', now)
        local failed = false
        for _, id in ipairs(ids) do
            local ok, res = pcall(transaction, 'EXPIRE', function()
                local t = s:get({ id }) --[[@as queue.Row?]]
                -- Checked again: it may have been ACKed meanwhile.
                if t ~= nil and t.state == 'taken' and t.at <= now then
                    release(t, now, 0)
                end
                return { ok = true, msg_id = id }
            end)
            -- A failure (a conflict MAX_TRIES times too) ends the pass:
            -- the next one tries again.
            failed = failed or not ok or not res.ok
            if not ok then
                log.error('queue: expiry of %d: %s', id, tostring(res))
            end
            fiber.testcancel()
        end
    until #ids < BATCH or failed
    repeat
        local acked = due('acked', now)
        if #acked > 0 then
            box.begin()
            for _, id in ipairs(acked) do
                s:delete({ id })
            end
            box.commit()
        end
        fiber.testcancel()
    until #acked < BATCH
end

local function expiry_loop()
    fiber.name('queue.expiry')
    while true do
        -- Not on a replica: only the leader writes.
        if box.space.broker_queue ~= nil and not box.info.ro then
            local ok, err = pcall(expire, fiber.time())
            fiber.testcancel()
            if not ok then
                if box.is_in_txn() then
                    box.rollback()
                end
                log.error('queue: expiry: %s', tostring(err))
            end
        end
        expiry_wakeup:wait(policies.interval)
        fiber.testcancel()
    end
end

---A Lua number of `v`, a number or an integer cdata (msgpack decodes a
---large unsigned integer to uint64_t), or nil if it is neither.
---@param v any
---@return number?
local function to_number(v)
    if type(v) == 'number' then
        return v
    end
    if type(v) == 'cdata' and (ffi.istype('uint64_t', v) or ffi.istype('int64_t', v)) then
        if v < 0 or v >= MAX_INT then
            return nil
        end
        return tonumber(v)
    end
    return nil
end

---@param v number
---@return boolean
local function is_finite(v)
    return v == v and v ~= math.huge and v ~= -math.huge
end

---The checks and normalisations of the arguments of the requests, by name:
---the value to use, or nil and what is wrong.
---@type table<string, fun(v: any): any, string?>
local ARGS = {}

-- A queue name: a base queue of up to MAX_QUEUE bytes, or a DLQ (a name
-- ending with DLQ_SUFFIX) of up to MAX_NAME, so that the DLQ of every base
-- queue can be named. The same rule in requests and in the config.
ARGS.queue = function(v)
    if type(v) ~= 'string' or #v == 0 or v:find('\0', 1, true) or
        #v > (is_dlq(v) and MAX_NAME or MAX_QUEUE) then
        return nil, ('a string with no NUL of 1 to %d bytes, or to %d if it ends with %s')
            :format(MAX_QUEUE, MAX_NAME, DLQ_SUFFIX)
    end
    return v
end
ARGS.producer_id = function(v)
    if type(v) ~= 'string' or #v == 0 or #v > MAX_NAME or v:find('\0', 1, true) then
        return nil, ('a string of 1 to %d bytes with no NUL'):format(MAX_NAME)
    end
    return v
end
ARGS.seq = function(v)
    local n = to_number(v)
    if n == nil or n < 0 or n >= MAX_INT or n ~= math.floor(n) then
        return nil, 'an integer >= 0 and < 2^53'
    end
    return n
end
ARGS.payload = function(v)
    if type(v) ~= 'string' then
        return nil, 'a string'
    end
    return v
end
ARGS.token = function(v)
    if type(v) ~= 'string' or not v:match('^%x+$') or #v ~= 32 then
        return nil, 'a string of 32 hex digits'
    end
    return v:lower()
end
ARGS.delay = function(v)
    local n = to_number(v)
    if n == nil or not is_finite(n) or n < 0 then
        return nil, 'a finite number of seconds >= 0'
    end
    return n
end

---The operations: the names of their arguments, in order (those after
---`optional` may be left out), the right they need to the queue of their
---first argument (ACK and NACK check theirs on the queue of the message of
---the token), and the function, which gets the principal first.
---@type table<string, {args: string[], optional?: integer, right?: broker.RightKind, fn: fun(p: broker.Principal, ...): queue.Reply}>
local OPS = {
    PUT = { args = { 'queue', 'producer_id', 'seq', 'payload' }, right = 'queue_produce',
        fn = put },
    TAKE = { args = { 'queue' }, right = 'queue_consume', fn = take },
    ACK = { args = { 'token' }, fn = ack },
    NACK = { args = { 'token', 'delay' }, optional = 2, fn = nack },
}

-- The names of the operations, which the broker routes here.
local OP_NAMES = { 'PUT', 'TAKE', 'ACK', 'NACK' }

---@param id any
---@param message string
---@return queue.Reply
local function bad_request(id, message)
    local reply = failure('BAD_REQUEST', message)
    reply.id = id
    return reply
end

---The reply to a request of a queue op, of the message metadata `meta`:
---first who asks, then what is asked, then whether the principal may.
---@param id any
---@param name string
---@param request table
---@param meta? table<string, string>
---@return queue.Reply
local function run_op(id, name, request, meta)
    local op = OPS[name]
    local p, err = authz.principal(meta)
    if p == nil then
        return err --[[@as queue.Reply]]
    end
    local nargs = #op.args
    if request[nargs + 3] ~= nil then
        return bad_request(id, ('%s takes %d arguments at most'):format(name, nargs))
    end
    local args = {}
    for i, arg in ipairs(op.args) do
        local v = request[i + 2]
        if v == nil and op.optional ~= nil and i >= op.optional then
            break
        end
        local value, wrong = ARGS[arg](v)
        if value == nil then
            return bad_request(id, ('%s: %s must be %s'):format(name, arg, wrong))
        end
        args[i] = value
    end
    if op.right ~= nil then
        local refused = authz.check(p, op.right, args[1])
        if refused ~= nil then
            return refused
        end
    end
    return op.fn(p, unpack(args, 1, nargs))
end

---A request `[id, op, args...]` of a queue op (decoded), whose message has
---the metadata `meta` (as broker.handle() takes it), to its reply: a map
---with the same `id`. The broker routes the queue ops here; any other op is a
---BAD_REQUEST. Without a known principal, UNAUTHENTICATED; without the
---right to the queue, FORBIDDEN. It never raises.
---@param request any
---@param meta? table<string, string>
---@return queue.Reply?
function M.handle(request, meta)
    if type(request) ~= 'table' then
        return bad_request(nil, 'a request is an array [id, op, args...]')
    end
    local id, name = request[1], request[2]
    if OPS[name] == nil then
        return bad_request(id, 'unknown op ' .. tostring(name))
    end
    local ok, reply = pcall(run_op, id, name, request, meta)
    if not ok then
        log.error('queue: %s: %s', name, tostring(reply))
        reply = failure('INTERNAL', tostring(reply))
    end
    reply.id = id
    local drop = M.test_hooks.drop_reply
    if drop ~= nil and drop(request, reply) then
        return nil
    end
    return reply
end

---@param v any
---@param path string
---@param int boolean
---@return number?
local function check_positive(v, path, int)
    if v == nil then
        return nil
    end
    local n = to_number(v)
    if n == nil or not is_finite(n) or n <= 0 or (int and (n ~= math.floor(n) or n >= MAX_INT)) then
        error(('queue: %s must be a finite positive %s'):format(path,
            int and 'integer' or 'number'), 0)
    end
    return n
end

---@param v any
---@param path string
---@param base queue.Policy
---@return queue.Policy
local function check_policy(v, path, base)
    if v == nil then
        return base
    end
    if type(v) ~= 'table' then
        error(('queue: %s must be a map'):format(path), 0)
    end
    for k in pairs(v) do
        if BUILTIN[k] == nil then
            error(('queue: %s.%s is not an option'):format(path, tostring(k)), 0)
        end
    end
    local function field(name, int)
        local n = check_positive(v[name], path .. '.' .. name, int)
        if n == nil then
            return base[name]
        end
        return n
    end
    return {
        visibility_timeout = field('visibility_timeout', false),
        max_attempts = field('max_attempts', true),
        acked_retention = field('acked_retention', false),
    }
end

---The policies of `cfg`, or an error: nothing is changed until the whole
---config is checked.
---@param cfg? queue.Config
---@return {interval: number, default: queue.Policy, queues: table<string, queue.Policy>}
local function parse(cfg)
    cfg = cfg or {}
    if type(cfg) ~= 'table' then
        error('queue: the config must be {expiry_interval =, default =, queues =}', 0)
    end
    for k in pairs(cfg) do
        if k ~= 'expiry_interval' and k ~= 'default' and k ~= 'queues' then
            error(('queue: %s is not an option'):format(tostring(k)), 0)
        end
    end
    local interval = check_positive(cfg.expiry_interval, 'expiry_interval', false) or 1
    local default = check_policy(cfg.default, 'default', BUILTIN)
    local queues = {}
    if cfg.queues ~= nil and type(cfg.queues) ~= 'table' then
        error('queue: queues must be a map of queue names to policies', 0)
    end
    for name, p in pairs(cfg.queues or {}) do
        if ARGS.queue(name) == nil then
            error(('queue: queues: %s is not a queue name'):format(tostring(name)), 0)
        end
        queues[name] = check_policy(p, 'queues.' .. name, default)
    end
    return { interval = interval, default = default, queues = queues }
end

---Role: check the config of the role.
---@param cfg? queue.Config
function M.validate(cfg)
    parse(cfg)
end

---Role: create the schema (once, on a writable instance), set the
---policies and start or wake the expiry fiber.
---@param cfg? queue.Config
function M.apply(cfg)
    local parsed = parse(cfg)
    if not box.cfg.memtx_use_mvcc_engine then
        error('queue: needs database.use_mvcc_engine = true', 0)
    end
    if box.cfg.wal_mode == 'none' then
        error('queue: needs a WAL: wal.mode = none would lose every claim and ACK', 0)
    end
    if not box.info.ro then
        local format = {
            { name = 'id', type = 'unsigned' },
            { name = 'queue', type = 'string' },
            { name = 'state', type = 'string' }, -- ready, taken, acked
            { name = 'at', type = 'number' },    -- ready from, taken until, acked: kept until
            { name = 'token', type = 'string', is_nullable = true },
            { name = 'attempt', type = 'unsigned' },
            { name = 'created', type = 'number' },
            { name = 'origin', type = 'string' }, -- the queue of the PUT
            -- The incarnation of the principal (broker.Principal.id).
            { name = 'principal', type = 'string' },
            { name = 'producer_id', type = 'string' },
            { name = 'seq', type = 'unsigned' },
            { name = 'payload', type = 'string' },
            -- The policy of the delivery, copied by TAKE, as `at`
            -- holds its visibility timeout: a change of the policy
            -- applies from the next TAKE on.
            { name = 'max_attempts', type = 'unsigned', is_nullable = true },
            { name = 'acked_retention', type = 'number', is_nullable = true },
        }
        local s = box.schema.space.create('broker_queue', { if_not_exists = true,
            is_sync = ha.enabled(), format = format })
        -- A space made by an earlier version of this file: the fields it
        -- lacks are nullable, at the end, so the format can grow.
        if #s:format() < #format then
            s:format(format)
        end
        s:create_index('primary', { parts = { 'id' }, sequence = true, if_not_exists = true })
        s:create_index('take', { parts = { 'queue', 'state', 'at', 'id' }, if_not_exists = true })
        s:create_index('due', { parts = { 'state', 'at', 'id' }, if_not_exists = true })
        s:create_index('token', { parts = { { 'token', 'string', is_nullable = true } },
            if_not_exists = true })
        s:create_index('dedup', { parts = { 'principal', 'producer_id', 'seq' },
            if_not_exists = true })
    end
    policies = parsed
    require('zmq_broker.broker').route(OP_NAMES, M.handle)
    if expiry_fiber == nil then
        expiry_fiber = fiber.new(expiry_loop)
    else
        expiry_wakeup:signal()
    end
end

---Role: take the queue ops back from the broker, stop the expiry fiber.
---The data stays.
function M.stop()
    require('zmq_broker.broker').route(OP_NAMES, nil)
    if expiry_fiber ~= nil and expiry_fiber:status() ~= 'dead' then
        expiry_fiber:cancel()
    end
    expiry_fiber = nil
end

return M

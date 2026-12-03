-- The HA layer of the broker, stage 3: the broker and the queues on a
-- Tarantool 3 replicaset with leader election and synchronous replication.
--
-- It is the Tarantool 3 role roles.zmq-broker-ha (validate, apply, stop)
-- and the fencing of the fibers that serve the broker's ROUTER sockets
-- (broker.fence): they ask it whether this instance is the writable leader
-- before they hand a request to broker.handle() (which routes the queue ops
-- to queue.lua), and again right before they send the reply, so that an
-- instance that stopped being the leader meanwhile delivers and
-- acknowledges nothing. README-ha.md states every guarantee; this file is
-- the implementation of the fencing, of the error codes of a synchronous
-- commit and of the schema setup on a new leader.
--
-- With the role roles.zmq-broker-ha in the config, broker.lua, queue.lua
-- and authz.lua make their spaces synchronous (`is_sync`): a commit returns
-- only once a quorum of the replicaset has the transaction (README-ha.md,
-- Guarantees).
local fiber = require('fiber')
local log = require('log')

local M = {}

---Test hooks, nil in production.
---@class ha.TestHooks
---@field before_reply? fun(request: table, reply: table) runs after the operation is done, before the last check of the leader; may yield
---@field before_make_sync? fun() runs in the schema setup after the roles roles.zmq-broker and roles.zmq-broker-queue are applied, before the spaces are made synchronous; may raise

---@type ha.TestHooks
M.test_hooks = {}

---@class ha.Watcher
---@field unregister fun(self: ha.Watcher)

---What is used of fiber.cond(): Tarantool ships no EmmyLua types of it.
---@class ha.Cond
---@field wait fun(self: ha.Cond, timeout?: number): boolean
---@field signal fun(self: ha.Cond)

---What is used of a fiber: Tarantool ships no EmmyLua types of it.
---@class ha.Fiber
---@field name fun(self: ha.Fiber, name: string)
---@field cancel fun(self: ha.Fiber)

-- The spaces of broker.lua, queue.lua and authz.lua, all synchronous
-- under the role.
local SPACES = { 'broker_messages', 'broker_partitions', 'broker_cursors',
    'broker_acks', 'broker_queue', 'broker_principals' }

-- The indexes of each space, as broker.lua, queue.lua and authz.lua make
-- them.
local INDEXES = {
    broker_principals = { 'primary', 'public_key' },
    broker_messages = { 'primary', 'dedup' },
    broker_partitions = { 'primary' },
    broker_cursors = { 'primary' },
    broker_acks = { 'primary' },
    broker_queue = { 'primary', 'take', 'due', 'token', 'dedup' },
}

-- The pauses between two runs of a schema setup that failed: from the
-- first, doubled up to the last (seconds).
local SETUP_BACKOFF_FIRST, SETUP_BACKOFF_MAX = 0.05, 1

-- How long a setup waits for the requests in flight in the broker's
-- serving fibers to end before it makes the spaces synchronous (seconds);
-- past it, the setup fails and runs again.
local DRAIN_TIMEOUT = 10

-- The operations that change nothing: a NOT_LEADER in place of their
-- reply leaves no unknown outcome.
local READS = { FETCH = true, CURSOR = true }

-- Replies that the last check lets through, leader or not: they hold
-- whatever the instance is (BAD_REQUEST, UNAUTHENTICATED, FORBIDDEN: the
-- request was refused before anything was done), or say that nothing was
-- done (NOT_COMMITTED: the transaction was rolled back, for good).
local KEEP = { BAD_REQUEST = true, UNAUTHENTICATED = true, FORBIDDEN = true,
    NOT_COMMITTED = true, NOT_LEADER = true }

-- Errors of a transaction that rolled it back, for good: nothing of it is
-- or will be committed anywhere.
local ROLLED_BACK = {
    [box.error.SYNC_ROLLBACK] = true,   -- a ROLLBACK, or the PROMOTE of a new leader
    [box.error.SYNC_QUEUE_FULL] = true, -- refused before the WAL write
    [box.error.WAL_IO] = true,          -- the WAL write failed
    [box.error.TXN_ROLLBACK] = true,
}

-- Errors that say that this instance cannot write: the transaction was
-- refused before its WAL write.
local NOT_WRITABLE = {
    [box.error.READONLY] = true,
    [box.error.SYNC_QUEUE_FOREIGN] = true,
    [box.error.SYNC_QUEUE_UNCLAIMED] = true,
    [box.error.NOT_LEADER] = true,
}

-- Errors of a commit that stopped waiting while the transaction stays in
-- the synchronous queue: it may yet be confirmed or rolled back. So does
-- one of a fiber cancelled (FiberIsCancelled, which has no code). The role
-- requires a long txn_synchro_timeout (apply()), and nothing cancels a
-- handler, but a long timeout is still a finite wait, not a confirmation:
-- a reply to one says that the outcome is unknown, and a retry that meets
-- the pending write gets PENDING (M.pending_reply).
local DETACHED = { [box.error.SYNC_TIMEOUT] = true }

-- Errors of a transaction that reads at read-confirmed and meets a write
-- of the same keys still waiting for its commit (for the quorum, under the
-- role): a unique key it inserts is taken by that write, or MVCC aborts it
-- for a conflict with it. That write may yet be confirmed or rolled back.
local MET_PENDING = {
    [box.error.TUPLE_FOUND] = true,
    [box.error.TRANSACTION_CONFLICT] = true,
}

-- A commit must wait for the quorum until the transaction is confirmed or
-- rolled back: database.txn_synchro_timeout at least this (seconds).
local MIN_SYNCHRO_TIMEOUT = 86400

-- The local "serving" flag: set when this instance is the writable
-- leader and its schema is ready (on_change, on_status, apply, the setup
-- fiber), cleared when it stops being the leader and when a check fails.
-- Requests are refused while it is false. It is not the fencing: every
-- request checks the instance itself as well.
---@type boolean
local serving = false

-- Whether the schema setup of this instance as the leader is done and
-- verified (M.schema_missing): apart from the leadership, which can come
-- back with no new setup. Cleared on `ro`, and when a setup fails.
---@type boolean
local schema_ready = false

-- The generation of the config of the role: apply() bumps it first, and
-- `accepted` is the last one whose config passed its checks. Only a setup
-- of the current accepted generation, or the watcher under it, may grant
-- serving: one of an older generation grants nothing when it ends.
---@type integer
local generation = 0
---@type integer?
local accepted = nil

---@type ha.Watcher?
local watcher

-- The scheduler of the setups that run again (setup_loop): one fiber at
-- a time, started on demand, which works on the newest accepted
-- generation whenever it wakes up. `setup_owner` is the token of the
-- registered one: a fiber clears the registration only if it is its own.
-- retry_setup() signals `setup_wakeup` and resets `setup_delay`.
---@type ha.Fiber?
local setup_fiber
---@type table?
local setup_owner
local setup_wakeup = fiber.cond() --[[@as ha.Cond]]
---@type number
local setup_delay = SETUP_BACKOFF_FIRST

---@param code string
---@param message string
---@param extra? table
---@return table
local function failure(code, message, extra)
    local reply = { ok = false, code = code, message = message }
    for k, v in pairs(extra or {}) do
        reply[k] = v
    end
    return reply
end

---@param id any
---@param unknown boolean the operation may have changed something
---@param message? string
---@return table
local function not_leader(id, unknown, message)
    local reply = failure('NOT_LEADER', message or 'this instance is not the writable leader')
    reply.id = id
    if unknown then
        reply.unknown = true
    end
    return reply
end

---Whether this instance is the writable leader, by what it knows now:
---writable (`box.info.ro` false) and the owner of the synchronous queue
---(`box.info.synchro.queue.owner`, set by its PROMOTE). Neither is a lease:
---a leader cut off from the others learns of a new leader only when it
---hears from it, or resigns by election fencing.
---@return boolean
function M.is_leader()
    local info = box.info
    return not info.ro and info.synchro.queue.owner == info.id
end

---Whether the replicaset has registered as many instances as its quorum
---(`box.info.synchro.quorum`). The first instance of a new replicaset is
---its leader before the others join; a synchronous commit of it would wait
---for a quorum that does not exist yet, and hold up the joins of the
---others, which queue behind it in the synchronous queue: a deadlock. So
---the leader takes no request until then.
---@return boolean
local function quorum_registered()
    return box.space._cluster:count() >= box.info.synchro.quorum
end

---Whether the spaces are synchronous: the role roles.zmq-broker-ha is in
---the config of this instance. broker.lua and queue.lua read it when they
---create them. An instance started with box.cfg() alone (the benches of
---stages 1 and 2) has no config: no role roles.zmq-broker-ha.
---@return boolean
function M.enabled()
    local ok, config = pcall(require, 'config')
    if not ok or config:info().status == 'uninitialized' then
        return false
    end
    for _, name in ipairs(config:get('roles') or {}) do
        if name == 'roles.zmq-broker-ha' then
            return true
        end
    end
    return false
end

---The reply of the broker to the error `err` of a transaction (raised by a
---statement or by box.commit()), which is rolled back: NOT_COMMITTED when it
---is rolled back for good, NOT_LEADER when this instance could not write,
---INTERNAL otherwise (with `unknown = true` when the transaction may still
---commit). Used by broker.lua and queue.lua with or without the role.
---@param err any
---@return table
function M.error_reply(err)
    local code = type(err) == 'cdata' and box.error.is(err) and err.code or nil
    if code ~= nil and ROLLED_BACK[code] then
        return failure('NOT_COMMITTED', tostring(err))
    end
    if code ~= nil and NOT_WRITABLE[code] then
        return failure('NOT_LEADER', tostring(err))
    end
    log.error('broker: %s', tostring(err))
    if (code ~= nil and DETACHED[code]) or
        (type(err) == 'cdata' and box.error.is(err) and err.type == 'FiberIsCancelled') then
        return failure('INTERNAL', tostring(err), { unknown = true })
    end
    return failure('INTERNAL', tostring(err))
end

---Whether `err`, of a transaction that read at read-confirmed, says that
---it met a write of the same keys whose commit is still going on.
---@param err any
---@return boolean
function M.is_pending(err)
    return type(err) == 'cdata' and box.error.is(err) and MET_PENDING[err.code] == true
end

---The reply of the broker to a request that met a write of the same keys
---whose commit is still going on (M.is_pending): PENDING, with
---`unknown = true`. That write may be an earlier attempt of the request:
---until it is confirmed or rolled back, the outcome is unknown, neither
---done (a duplicate) nor not done. Nothing of this attempt is done.
---@param err any
---@return table
function M.pending_reply(err)
    return failure('PENDING', 'a write of the same keys waits for its commit, ' ..
        'whose outcome is unknown until it is confirmed or rolled back: ' .. tostring(err),
        { unknown = true })
end

---The message of a TAKE reply, read again at read-confirmed: delivered
---only if the claim is confirmed, still the one of `reply.token`, and its
---deadline not passed (a commit that waited longer than the visibility
---timeout delivers nothing: the message comes back by expiry).
---@param reply table
---@return table
local function confirmed_take(reply)
    box.begin({ txn_isolation = 'read-confirmed' })
    local t = box.space.broker_queue:get({ reply.msg_id })
    local now = fiber.time()
    box.commit()
    if t == nil or t.state ~= 'taken' or t.token ~= reply.token or t.at <= now then
        log.warn('ha: TAKE of %s: the claim is over before its reply; not delivered',
            tostring(reply.msg_id))
        return { ok = true, id = reply.id }
    end
    return reply
end

---What of the runtime the guarantees need is missing (README-ha.md, What
---the config requires), or nil: checked by apply() and again before
---serving is granted, and on every request: a change at runtime closes
---the fence again.
---@return string?
local function prerequisites_missing()
    if not box.cfg.memtx_use_mvcc_engine then
        return 'ha: needs database.use_mvcc_engine = true'
    end
    if box.cfg.election_mode == 'off' then
        return 'ha: needs replication.failover = election (election_mode is off)'
    end
    -- The old behaviour rolls a transaction back when it waits longer than
    -- replication.synchro_timeout, which the new leader may yet confirm:
    -- a NOT_COMMITTED would then be a lie.
    if not require('compat').replication_synchro_timeout:is_new() then
        return 'ha: needs compat.replication_synchro_timeout = new'
    end
    if box.cfg.txn_synchro_timeout < MIN_SYNCHRO_TIMEOUT then
        return ('ha: needs database.txn_synchro_timeout >= %d: a commit must wait ' ..
            'until its transaction is confirmed or rolled back'):format(MIN_SYNCHRO_TIMEOUT)
    end
    return nil
end

---Whether serving may be granted now under the generation `gen`: it is
---the current one and accepted, the runtime has what the guarantees need,
---and this instance is the leader.
---@param gen integer
---@return boolean
local function may_serve(gen)
    return gen == generation and accepted == gen and prerequisites_missing() == nil and
        M.is_leader()
end

---Close the fence if the runtime no longer has what the guarantees need.
---@return boolean closed
local function recheck_prerequisites()
    local missing = prerequisites_missing()
    if missing ~= nil then
        if serving then
            log.error('ha: stops serving: %s', missing)
        end
        serving = false
        return true
    end
    return false
end

---Why this instance may not serve now, or nil if it may: the one check
---of a request on arrival (admit), of a reply right before its send
---(release) and of a push or a claim of flow.lua (serves), so that the
---three never differ. Nothing yields.
---
---The reasons are of two kinds. Persistent: a runtime prerequisite lost
---(checked again here: the fence closes, `serving` cleared), and the
---setup of this generation not done (`serving` false already, 'setup' or
---'leader'); only a status event, a setup or an apply opens the fence
---again. Transient: the leadership lost while serving ('leader'), and,
---with `write`, for what may write, the quorum of instances not
---registered ('quorum'): only this operation is refused, the flags stay,
---and the next one is checked again.
---@param write boolean
---@return 'setup'|'leader'|'quorum'|nil
local function ineligible(write)
    if serving then
        recheck_prerequisites()
    end
    if not serving and M.is_leader() then
        return 'setup'
    elseif not (serving and M.is_leader()) then
        return 'leader'
    end
    if write and not quorum_registered() then
        return 'quorum'
    end
    return nil
end

---The first check, before the request is handled: a request that comes
---while this instance is not the serving leader gets NOT_LEADER and is not
---handled; nil lets it through.
---@param request any
---@return table?
local function admit(request)
    local id = type(request) == 'table' and request[1] or nil
    local why = ineligible(true)
    if why == 'setup' then
        return not_leader(id, false, 'this instance is the leader but does not serve ' ..
            'yet: its HA setup is not done')
    elseif why == 'leader' then
        return not_leader(id, false)
    elseif why == 'quorum' then
        return not_leader(id, false, 'the replicaset has fewer instances than its quorum yet')
    end
    return nil
end

---The last check, after the operation, right before the serving fiber
---sends the reply: if it fails, the reply is NOT_LEADER instead, with
---`unknown = true` for an operation that may have changed something (a
---write answered `ok`) or whose reply already said that its outcome is
---unknown (a commit that stopped waiting). The check is ineligible():
---a lost prerequisite closes the fence, a lost leadership refuses this
---reply only. Nothing yields from the check to the return, and the fiber sends the
---reply at once.
---@param request any
---@param reply table
---@return table
local function release(request, reply)
    local id, op
    if type(request) == 'table' then
        id, op = request[1], request[2]
    end
    local hook = M.test_hooks.before_reply
    if hook ~= nil then
        hook(request, reply)
    end
    if KEEP[reply.code] then
        return reply
    end
    if op == 'TAKE' and reply.ok and reply.token ~= nil then
        reply = confirmed_take(reply)
    end
    -- The check: nothing yields from here to the return.
    if ineligible(false) ~= nil then
        return not_leader(id, reply.unknown == true or (reply.ok == true and not READS[op]))
    end
    return reply
end

---The check of a push (flow.lua), right before its hand-over, and of a
---section of a subscription that reads or writes the spaces, before it
---starts (`write`: a TAKE claim, a claim given back): whether this
---instance may serve, as admit() and release() check it. Nothing yields.
---@param write? boolean
---@return boolean
local function serves(write)
    return ineligible(write == true) == nil
end

---The fencing of the broker's serving fibers under the role.
---@type broker.Fence
local fence = { admit = admit, release = release, serves = serves }

---A request handled as the serving fibers do under the role, between the
---two checks (for tests): its reply, nil if it gets none.
---@param request any
---@param meta? table<string, string> the metadata of the request's message (authz.metadata())
---@return table?
function M.handle(request, meta)
    local refused = admit(request)
    if refused ~= nil then
        return refused
    end
    local reply = require('zmq_broker.broker').handle(request, meta)
    if reply == nil then
        return nil
    end
    return release(request, reply)
end

---Make synchronous the spaces of the broker and the queues that were made
---before the role was in the config (on a writable instance).
local function make_sync()
    for _, name in ipairs(SPACES) do
        local s = box.space[name]
        if s ~= nil and not s.is_sync then
            log.info('ha: making the space %s synchronous', name)
            s:alter({ is_sync = true })
        end
    end
end

---Make the spaces of the broker and the queues (on a writable instance),
---by the apply of their roles, which made none while the instance was
---read-only, and make them synchronous.
local function ensure_schema()
    local config = require('config')
    local roles_cfg = config:get('roles_cfg') or {}
    for _, name in ipairs(config:get('roles') or {}) do
        if name == 'roles.zmq-broker' or name == 'roles.zmq-broker-queue' then
            require(name).apply(roles_cfg[name])
        end
    end
    local hook = M.test_hooks.before_make_sync
    if hook ~= nil then
        hook()
    end
    make_sync()
end

---What the schema lacks to serve, or nil: the five spaces, their indexes,
---and, as the role is on, their `is_sync`.
---@return string?
function M.schema_missing()
    for _, name in ipairs(SPACES) do
        local s = box.space[name]
        if s == nil then
            return 'the space ' .. name
        end
        for _, index in ipairs(INDEXES[name]) do
            if s.index[index] == nil then
                return ('the index %s of %s'):format(index, name)
            end
        end
        if not s.is_sync then
            return ('is_sync of %s'):format(name)
        end
    end
    return nil
end

-- The error of a setup that a newer apply() made stale.
local STALE = 'ha: the setup is stale: the config of the role changed'

---Set the schema up (on a writable instance) and verify it, under the
---current generation; serve if that generation is still current and
---accepted and may_serve(). True if the schema is ready. A setup that
---another apply() made stale (checked after every yield) changes nothing
---of the state and returns false.
---@return boolean
local function try_setup()
    local gen = generation
    -- The fence is closed while the setup runs: new requests get
    -- NOT_LEADER, and those in flight end before any space changes.
    serving, schema_ready = false, false
    if accepted ~= gen then
        return false
    end
    local function current()
        if gen ~= generation then
            error(STALE, 0)
        end
    end
    local ok, err = pcall(function()
        if not require('zmq_broker.broker').drain(DRAIN_TIMEOUT) then
            error(('requests in flight did not end within %d s'):format(DRAIN_TIMEOUT), 0)
        end
        current()
        ensure_schema()
        current()
        local missing = M.schema_missing()
        if missing ~= nil then
            error('the schema lacks ' .. missing, 0)
        end
    end)
    if gen ~= generation then
        return false
    end
    schema_ready = ok
    if not ok then
        log.error('ha: the schema of a new leader: %s', tostring(err))
        serving = false
        return false
    end
    serving = may_serve(gen)
    return true
end

---The scheduler: on each wake-up (the backoff passed, or retry_setup()
---signalled), the setup of the newest generation, if it is accepted and
---its schema not ready, while the instance is writable; ends when there is
---nothing to do. A setup that a newer apply made stale fails, and the next
---wake-up takes the newer generation.
---@param token table the registration of this fiber
local function setup_loop(token)
    while true do
        setup_wakeup:wait(setup_delay)
        fiber.testcancel()
        if accepted ~= generation or schema_ready or box.info.ro or try_setup() then
            break
        end
        setup_delay = math.min(setup_delay * 2, SETUP_BACKOFF_MAX)
    end
    -- Nothing yields from the check above to here: a retry_setup() that
    -- came meanwhile found this fiber registered and signalled it, and it
    -- did the setup of that generation.
    if setup_owner == token then
        setup_fiber, setup_owner = nil, nil
    end
end

---Have the scheduler run the setup again, from the first backoff: signal
---it, or start it if none runs.
local function retry_setup()
    setup_delay = SETUP_BACKOFF_FIRST
    if setup_fiber ~= nil then
        setup_wakeup:signal()
        return
    end
    local token = {}
    local f = fiber.new(setup_loop, token) --[[@as ha.Fiber]]
    f:name('ha.setup')
    setup_fiber, setup_owner = f, token
end

---The hook of zmq.role on a change of the mode (`on_change:
---zmq_broker.ha.on_change`): on `rw` the schema is set up and verified, and
---the instance serves (a setup that fails runs again, with a backoff, and
---the instance serves once it is done); on `ro` it stops. The role calls it
---before it opens the `when: rw` sockets and after it closes them. It is
---not the fencing: the role learns of the change after it happened;
---handle() checks the instance itself.
---@param _old string
---@param new string
function M.on_change(_old, new)
    if new ~= 'rw' then
        serving = false
        schema_ready = false
        return
    end
    if not try_setup() then
        retry_setup()
    end
end

---The callback of the `box.status` watcher: the flag comes back when the
---instance is the leader again with no change of the mode that zmq.role
---saw (rw, ro and rw again between two of its events), only if the config
---of the role is accepted, the runtime has what the guarantees need and
---its schema is ready and still complete; else the setup runs again
---(setup_loop). A runtime that no longer has what they need closes the
---fence (and so does the next request).
function M.on_status()
    local gen = generation
    if recheck_prerequisites() or serving or accepted ~= gen or
        not M.is_leader() or require('zmq.role').mode() ~= 'rw' then
        return
    end
    if schema_ready and M.schema_missing() == nil then
        serving = may_serve(gen --[[@as integer]])
    else
        schema_ready = false
        retry_setup()
    end
end

---Whether the instance serves: the local flag, for tests and monitoring.
---@return boolean
function M.serving()
    return serving
end

---Role: check the config of the role: nothing yet.
---@param cfg? table
function M.validate(cfg)
    if cfg ~= nil and (type(cfg) ~= 'table' or next(cfg) ~= nil) then
        error('ha: the role has no options', 0)
    end
end

---Role: check that the instance gives what the guarantees need, set the
---schema up when it is writable, and serve if it is the leader.
---@param cfg? table
function M.apply(cfg)
    -- Fail closed first, before anything that yields or changes the
    -- schema: a new generation, not accepted yet, so that no setup, retry
    -- or watcher grants serving under the config before; on a live
    -- activation, the broker already serves: from now on every request
    -- gets NOT_LEADER until the setup below is done and verified, and stays
    -- so if the config is refused or the setup fails (README-ha.md,
    -- Activation).
    generation = generation + 1
    serving, schema_ready = false, false
    require('zmq_broker.broker').fence = fence
    M.validate(cfg)
    local missing = prerequisites_missing()
    if missing ~= nil then
        error(missing, 0)
    end
    accepted = generation
    -- roles.zmq-broker and roles.zmq-broker-queue are applied before: their
    -- spaces exist when the instance is writable.
    if box.info.ro then
        serving, schema_ready = false, false
    elseif not try_setup() then
        retry_setup()
    end
    if watcher == nil then
        watcher = box.watch('box.status', function()
            M.on_status()
        end) --[[@as ha.Watcher]]
    end
end

---Role: stop serving.
function M.stop()
    generation = generation + 1
    serving, schema_ready = false, false
    local broker = package.loaded['zmq_broker.broker']
    if broker ~= nil and broker.fence == fence then
        broker.fence = nil
    end
    if setup_fiber ~= nil then
        setup_fiber:cancel()
        setup_fiber, setup_owner = nil, nil
    end
    if watcher ~= nil then
        watcher:unregister()
        watcher = nil
    end
end

return M

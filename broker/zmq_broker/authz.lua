-- Principals and their rights, for the broker (stage 4): the space of the
-- principals, the ZAP handler that admits their CURVE keys, and the
-- checks of a request's principal and rights. broker.lua calls it on every
-- request; README.md, Authentication and authorisation, states the model.
--
--   local authz = require('zmq_broker.authz')
--   authz.put('alice', '<Z85 public key>', {
--       produce = { 'orders' }, consume = true, groups = { 'billing' },
--       queues = { produce = { 'jobs' }, consume = { 'jobs' } },
--   })
--   -- In a handler: the principal of a message, from its metadata
--   -- (recv_multipart({meta = authz.PROPERTIES})), then its right; err is
--   -- the reply of a refusal.
--   local p, err = authz.principal(meta)
--   if p ~= nil then
--       err = authz.check(p, 'produce', topic)
--   end
--
-- ZAP admits a connection: its key is in the space. Every request is then
-- checked here against the row of its principal as it is at that moment,
-- so a right taken away, or a principal deleted, refuses the next request
-- of a connection admitted before.
local digest = require('digest')
local uuid = require('uuid')
local zmq = require('zmq')

local M = {}

local MAX_NAME = 255 -- bytes of a principal, a topic, a group

-- The proof that this process's ZAP handler admitted a connection: a
-- secret of the process, which the handler gives every connection it
-- admits as the property AUTH. A User-Id alone proves nothing: a peer may
-- send one in its own handshake (a socket with no ZAP, a handshake while
-- no handler runs), and libzmq hands it over as if ZAP had set it. It
-- cannot send this value, which it never sees; ZAP's wins where both are.
local NONCE = (digest.urandom(16):gsub('.', function(c)
    return ('%02x'):format(c:byte())
end))
local AUTH = 'X-Broker-Auth'
-- The incarnation of the principal that ZAP admitted the connection as:
-- a request is refused unless the principal of the name is still that
-- one. A principal deleted and created again under its name is a new one.
local INC = 'X-Principal-Inc'

---The properties to receive a request with (recv_multipart({meta =
---authz.PROPERTIES})): those ZAP gives besides User-Id.
M.PROPERTIES = { AUTH, INC }

---A principal as principal() gives it: its name, its incarnation and its
---rights. A right is true (every topic, group or queue) or a set of names.
---@class broker.Principal
---@field name string
---@field id string the incarnation: the producers and their dedup are its own
---@field produce true|table<string, true> topics
---@field consume true|table<string, true> topics
---@field groups true|table<string, true>
---@field queue_produce true|table<string, true> queues
---@field queue_consume true|table<string, true> queues

---@alias broker.RightKind 'produce'|'consume'|'groups'|'queue_produce'|'queue_consume'

---The rights of queues as put() takes them. Queues are a namespace of
---their own: a right to a topic is none to a queue of the same name.
---@class broker.QueueRights
---@field produce? true|string[] queues the principal may PUT to
---@field consume? true|string[] queues the principal may TAKE from, and ACK and NACK the deliveries of

---Rights as put() takes them: true, or an array of names, for each kind;
---a kind not given is no right of it.
---@class broker.Rights
---@field produce? true|string[] topics the principal may publish to
---@field consume? true|string[] topics the principal may fetch from
---@field groups? true|string[] groups whose cursors the principal may read and move
---@field queues? broker.QueueRights

-- The kinds of rights, in the order of the fields of a row.
---@type broker.RightKind[]
local KINDS = { 'produce', 'consume', 'groups', 'queue_produce', 'queue_consume' }

---@param code string
---@param message string
---@return broker.Reply
local function failure(code, message)
    return { ok = false, code = code, message = message }
end

---The row of `key` in `index`, or nil, as written to the WAL: a read-only
---transaction with read-confirmed isolation, which never sees a change
---whose commit is still going on and could yet roll back.
---@param index table
---@param key table
---@return table?
local function get_confirmed(index, key)
    box.begin({ txn_isolation = 'read-confirmed' })
    local ok, row = pcall(index.get, index, key)
    box.commit()
    if not ok then
        error(row, 0)
    end
    return row
end

---Create the space of the principals, on a writable instance:
---synchronous under the role roles.zmq-broker-ha (README-ha.md), as the
---broker's.
function M.create_schema()
    local s = box.schema.space.create('broker_principals', {
        if_not_exists = true,
        is_sync = require('zmq_broker.ha').enabled(),
        format = {
            { name = 'name', type = 'string' },
            { name = 'public_key', type = 'string' },
            { name = 'produce', type = 'any' },
            { name = 'consume', type = 'any' },
            { name = 'groups', type = 'any' },
            { name = 'queue_produce', type = 'any' },
            { name = 'queue_consume', type = 'any' },
            -- A uuid set when the name is created; a put keeps it.
            { name = 'incarnation', type = 'string' },
        },
    })
    s:create_index('primary', { parts = { 'name' }, if_not_exists = true })
    s:create_index('public_key', { parts = { 'public_key' }, if_not_exists = true })
end

---A right as stored: true, or a map of names to true; raises on anything
---else.
---@param v any
---@param kind string
---@return true|table<string, true>
local function normalize(v, kind)
    if v == nil then
        return {}
    elseif v == true then
        return true
    end
    local wrong = ('authz: %s must be true or an array of names of 1 to %d bytes with no NUL')
        :format(kind, MAX_NAME)
    if type(v) ~= 'table' then
        error(wrong, 0)
    end
    local n, set = 0, {}
    for _ in pairs(v) do
        n = n + 1
    end
    if n ~= #v then
        error(wrong, 0)
    end
    for _, name in ipairs(v) do
        if type(name) ~= 'string' or #name == 0 or #name > MAX_NAME or
            name:find('\0', 1, true) then
            error(wrong, 0)
        end
        set[name] = true
    end
    return set
end

---Add a principal, or replace the key and the rights of one: `name` is the
---User-Id of its connections, `public_key` its CURVE public key in Z85
---(40 characters). Raises on a wrong argument, and on a key that another
---principal has. On a writable instance. A new principal gets a new
---incarnation; a replaced one keeps its own, and so its connections.
---@param name string at most 255 bytes of printable ASCII (RFC 27: a ZAP user id)
---@param public_key string
---@param rights? broker.Rights
function M.put(name, public_key, rights)
    if type(name) ~= 'string' or #name == 0 or #name > MAX_NAME or
        name:find('[^\32-\126]') then
        error(('authz: name must be 1 to %d bytes of printable ASCII'):format(MAX_NAME), 0)
    end
    if type(public_key) ~= 'string' or #public_key ~= 40 or
        zmq.z85_decode(public_key) == nil then
        error('authz: public_key must be a CURVE public key in Z85, 40 characters', 0)
    end
    if rights ~= nil and type(rights) ~= 'table' then
        error('authz: rights must be a table', 0)
    end
    rights = rights or {}
    for k in pairs(rights) do
        if k ~= 'produce' and k ~= 'consume' and k ~= 'groups' and k ~= 'queues' then
            error(('authz: unknown right %s'):format(tostring(k)), 0)
        end
    end
    local queues = rights.queues or {}
    if type(queues) ~= 'table' then
        error('authz: queues must be {produce =, consume =}', 0)
    end
    for k in pairs(queues) do
        if k ~= 'produce' and k ~= 'consume' then
            error(('authz: unknown right queues.%s'):format(tostring(k)), 0)
        end
    end
    local given = {
        produce = rights.produce, consume = rights.consume, groups = rights.groups,
        queue_produce = queues.produce, queue_consume = queues.consume,
    }
    local row = { name, public_key }
    for i, kind in ipairs(KINDS) do
        row[i + 2] = normalize(given[kind], kind)
    end
    local s = box.space.broker_principals
    -- No yield between the get and the replace: one incarnation a name.
    local old = s:get({ name })
    row[#KINDS + 3] = old ~= nil and old.incarnation or uuid.str()
    s:replace(row)
end

---Delete a principal: its requests are refused from the next one on, also
---if a principal of its name is created again, its key at the next
---handshake.
---@param name string
function M.delete(name)
    box.space.broker_principals:delete({ name })
end

---The properties that ZAP gives a connection of the principal of `row`
---besides its User-Id.
---@param row table
---@return table<string, string>
local function properties_of(row)
    return { [AUTH] = NONCE, [INC] = row.incarnation }
end

---The properties that ZAP gives a connection of the principal `name`
---besides its User-Id. For a ZAP handler of an application's own (the
---benches' NULL one) that admits connections as that principal. Raises
---if there is no such principal.
---@param name string
---@return table<string, string>
function M.properties(name)
    local row = get_confirmed(box.space.broker_principals.index.primary, { name })
    if row == nil then
        error(('authz: no principal %s'):format(name), 2)
    end
    return properties_of(row)
end

---The metadata of a request of the principal `name` as the broker's
---fibers receive it: for a call of handle() in the process.
---@param name string
---@return table<string, string>
function M.metadata(name)
    local meta = M.properties(name)
    meta['User-Id'] = name
    return meta
end

---The ZAP handler (zmq.auth.zap): admit a CURVE key of the space, with
---its principal's name as the User-Id of the connection and properties()
---as its metadata; refuse (400) every other key, and every other
---mechanism.
---@param req zmq.ZapRequest
---@return boolean
---@return string?
---@return table<string, string>?
function M.zap_handler(req)
    if req.mechanism ~= 'CURVE' then
        return false, 'CURVE only'
    end
    local s = box.space.broker_principals
    local row = s ~= nil and get_confirmed(s.index.public_key, { req.public_key }) or nil
    if row == nil then
        return false, 'unknown key'
    end
    return true, row.name --[[@as string]], properties_of(row)
end

---The principal of a request whose message has the metadata `meta`, or
---nil and an UNAUTHENTICATED reply: a connection that the broker's ZAP
---handler did not admit (no User-Id, or not the AUTH property of this
---process: a socket without CURVE, a handshake while no handler ran, a
---peer that sent a User-Id of its own), or a principal that is no longer
---in the space. Reads what is written to the WAL only: a right whose write
---may yet roll back is not used. The handler reads the keys the same way.
---A principal of the name that is not the one ZAP admitted the connection
---as (deleted and created again since), or one without an incarnation, is
---not known either.
---@param meta? table<string, string>
---@return broker.Principal?
---@return broker.Reply? err
function M.principal(meta)
    local user_id = meta and meta['User-Id']
    if meta == nil or user_id == nil or user_id == '' or meta[AUTH] ~= NONCE then
        return nil, failure('UNAUTHENTICATED', 'the connection has no principal')
    end
    local s = box.space.broker_principals
    if s == nil then
        error('authz: there is no space broker_principals', 0)
    end
    local row = get_confirmed(s.index.primary, { user_id })
    -- Only the space of stage 4 is supported: a row without an
    -- incarnation (made before there were any), or a connection that ZAP
    -- gave none, is refused, never matched as none to none.
    local inc = row ~= nil and row.incarnation or nil
    if row == nil or type(inc) ~= 'string' or inc == '' or inc ~= meta[INC] then
        return nil, failure('UNAUTHENTICATED', 'the principal is not known')
    end
    return {
        name = row.name,
        id = inc,
        produce = row.produce,
        consume = row.consume,
        groups = row.groups,
        queue_produce = row.queue_produce,
        queue_consume = row.queue_consume,
    }
end

-- What a refusal says of a right, by kind.
---@type table<broker.RightKind, string>
local WHAT = {
    produce = 'produce on the topic',
    consume = 'consume on the topic',
    groups = 'the group',
    queue_produce = 'produce on the queue',
    queue_consume = 'consume on the queue',
}

---Whether `p` has the right `kind` to `name`: 'produce' or 'consume' on a
---topic, 'groups' on a group, 'queue_produce' or 'queue_consume' on a
---queue. Nil, or a FORBIDDEN reply.
---@param p broker.Principal
---@param kind broker.RightKind
---@param name string
---@return broker.Reply?
function M.check(p, kind, name)
    local right = rawget(p --[[@as table]], kind)
    if right == true or (type(right) == 'table' and right[name] == true) then
        return nil
    end
    return failure('FORBIDDEN', ('%s has no right to %s %s'):format(p.name, WHAT[kind], name))
end

return M

-- A client of the broker: a DEALER socket and a reader fiber; any number
-- of fibers call through one client.
--
-- A request is encoded once, when it is called. One that gets no reply
-- within `timeout` is sent again, the same frame with the same id,
-- `retries` times at most; a reply to any attempt, also one that comes
-- while a resend fails, is the reply. A publish is retried with the same
-- (producer_id, seq), so the broker gives the original offset back if an
-- earlier attempt was committed: retries never publish a message twice
-- (README.md, Guarantees). A RETRY_LATER of the broker (stage 5: too many
-- unconfirmed publishes; nothing was written) is waited out: the same
-- frame is sent again after its `retry_after` hint, doubled at each
-- refusal and with jitter, for `retry_later_timeout` seconds at most
-- (README-flow.md). A call stays registered until it returns, so the
-- reply to an earlier attempt that comes during a backoff, or before a
-- final refusal, is its reply.
--
-- Errors: a reply of the broker with `ok = false` is its answer, final
-- (for a publish: nothing was published), UNAUTHENTICATED and FORBIDDEN
-- included. TIMEOUT and CLOSED are the client's, with `unknown = true` when
-- the request was sent: the broker may have done it; a publish is then
-- retried with the same seq. A key that the broker refuses gets no reply
-- at all: the CURVE handshake fails, libzmq 4.3.5 does not reconnect after
-- the refusal, and the calls time out; a new client is needed once the
-- key is a principal's.
--
-- Against the replicaset of examples/broker/config-ha.yaml (README-ha.md),
-- `connect` is the list of the endpoints of every instance, with `options =
-- {immediate = true}` (which also drops the replies not read yet when a
-- connection ends: retries cover it). A NOT_LEADER reply is sent again,
-- after `backoff` seconds, as an attempt of its own; a late reply to an
-- earlier attempt that comes meanwhile is the reply, and nothing more is
-- sent. A failure that answers one attempt while another attempt got no
-- answer (a RETRY_LATER that outlasts the backoff, or another code after an
-- attempt that got no reply) has `unknown = true`, as that one may have
-- been done.
--
--   local client = require('zmq_broker.client')
--   local c = assert(client.new({ connect = 'tcp://127.0.0.1:5590',
--       server_key = broker_public, public_key = my_public, secret_key = my_secret }))
--   local offset, err = c:publish('orders', 0, 'producer-1', 1, 'payload')
local fiber = require('fiber')
local msgpack = require('msgpack')
local zmq = require('zmq')

-- A serializer of the client's own: msgpack.cfg of the application does
-- not change what it sends.
local mp = msgpack.new()

---@class broker.ClientOpts
---@field connect string|string[] the endpoint of the broker, or those of every instance of its replicaset
---@field timeout? number seconds to wait for a reply to each attempt, 1 by default
---@field retries? integer attempts after the first one, 3 by default
---@field backoff? number seconds to wait after a NOT_LEADER before the next attempt, 0.1 by default
---@field options? zmq.SocketOpts more options of the socket (`immediate = true` for a replicaset)
---@field context? zmq.Context the context of the socket, the default one if nil
---@field server_key? string CURVE: the broker's public key, Z85; the three keys go together, or none is given
---@field public_key? string CURVE: the client's public key, Z85: that of its principal
---@field secret_key? string CURVE: the client's secret key, Z85
---@field retry_later_timeout? number seconds a call backs off on RETRY_LATER in all, 5 by default; 0: RETRY_LATER is returned at once

---@class broker.Error
---@field code string the code of the broker (`FORBIDDEN`, ...), or the client's: `TIMEOUT` (no reply), `CLOSED`
---@field unknown? boolean TIMEOUT, CLOSED: the request was sent, so it may have been done; PENDING and others of the broker (README-ha.md): the outcome is not known yet; a refusal of the client's retries (RETRY_LATER, NOT_LEADER, another code after them): an attempt it does not account for got no reply, and may have been done
---@field message? string
---@field [string] any

---What the client uses of a socket: zmq.Socket of zmq/types.lua does not
---declare the methods that zmq/sugar.lua adds (send_value, recv_value).
---@class broker.Socket
---@field send fun(self: broker.Socket, data: string, timeout?: number): true|nil, zmq.Error?
---@field send_value fun(self: broker.Socket, value: any, timeout?: number): true|nil, zmq.Error?
---@field recv_value fun(self: broker.Socket, timeout?: number): any, zmq.Error?
---@field close fun(self: broker.Socket, linger?: number): true|nil, zmq.Error?
---@field is_closed fun(self: broker.Socket): boolean

---What is used of fiber.channel(): Tarantool ships no EmmyLua types of it.
---@class broker.Channel
---@field put fun(self: broker.Channel, value: any, timeout?: number): boolean
---@field get fun(self: broker.Channel, timeout?: number): any
---@field close fun(self: broker.Channel)
---@field is_closed fun(self: broker.Channel): boolean

---@class broker.Client
---@field socket broker.Socket the DEALER
---@field timeout number
---@field retries integer
---@field backoff number
---@field retry_later_timeout number
---@field pending table<integer, broker.Channel> internal: the channels of the calls waiting, by id
---@field package last_id integer
local Client = {}
Client.__index = Client

local M = {}

---Read the replies and hand each to the call of its id, which stays
---registered until the call ends, across its backoffs and retries: a late
---reply to an earlier attempt reaches it too. A reply to no call (it
---ended) is dropped.
---@param self broker.Client
local function read_loop(self)
    while true do
        local reply, err = self.socket:recv_value()
        if err ~= nil then
            ---@cast err zmq.Error
            if err.type ~= 'ZMQCodecError' then
                break -- closed, terminated or cancelled
            end
        elseif type(reply) == 'table' then
            local ch = self.pending[reply.id]
            if ch ~= nil then
                ch:put(reply, 0)
            end
        end
    end
    for _, ch in pairs(self.pending) do
        ch:close()
    end
end

---A client, or nil and the error of the connect. Raises on some of the
---CURVE keys but not all: such a client would connect without CURVE.
---@param opts broker.ClientOpts
---@return broker.Client?
---@return zmq.Error?
function M.new(opts)
    local ctx = opts.context or zmq.default_context()
    local sopts = { connect = opts.connect, linger = 0 }
    local server_key, public_key, secret_key = opts.server_key, opts.public_key, opts.secret_key
    if server_key ~= nil and public_key ~= nil and secret_key ~= nil then
        sopts.curve_serverkey = server_key
        sopts.curve_publickey = public_key
        sopts.curve_secretkey = secret_key
    elseif server_key ~= nil or public_key ~= nil or secret_key ~= nil then
        error('client: server_key, public_key and secret_key: all three, or none', 2)
    end
    local retry_later_timeout = opts.retry_later_timeout or 5
    if type(retry_later_timeout) ~= 'number' or
        not (retry_later_timeout >= 0 and retry_later_timeout < math.huge) then
        error('client: retry_later_timeout must be a finite number >= 0', 2)
    end
    for k, v in pairs(opts.options or {}) do
        sopts[k] = v
    end
    local sock, err = ctx:socket('dealer', sopts)
    if sock == nil then
        return nil, err
    end
    local self = setmetatable({
        socket = sock --[[@as broker.Socket]],
        timeout = opts.timeout or 1,
        retries = opts.retries or 3,
        backoff = opts.backoff or 0.1,
        retry_later_timeout = retry_later_timeout,
        pending = {},
        last_id = 0,
    }, Client)
    fiber.new(read_loop, self)
    return self
end

---The codes that say the attempt did nothing and that the client retries
---itself: NOT_LEADER (stage 3) after `backoff`, RETRY_LATER (stage 5)
---after its own backoff.
---@type table<string, true>
local RETRIED = { NOT_LEADER = true, RETRY_LATER = true }

---The attempts of a request: the reply (the last NOT_LEADER or
---RETRY_LATER when the retries or the backoff ran out), or nil; the
---attempts sent; and the replies that said their attempt did nothing (a
---NOT_LEADER or RETRY_LATER without `unknown`). `ch` gets the replies to
---every attempt, in the order they come: a reply of another code, to any
---attempt, is the reply of the request, also one that comes during a
---backoff or before a resend, and one buffered or still to come within the
---timeout of the last attempt when the call ends: it wins over a
---NOT_LEADER, a RETRY_LATER and a TIMEOUT.
---
---An attempt that times out and one refused with NOT_LEADER count against
---`retries`; the next goes after `backoff` seconds for a NOT_LEADER. A
---RETRY_LATER is waited out for its `retry_after`, doubled at each one, up
---to 1 s, times a random factor from 0.5 to 1.5 (so that producers refused
---together do not come back together), while `retry_later_timeout` lasts.
---@param self broker.Client
---@param frame string
---@param ch broker.Channel
---@return table? reply
---@return integer sent
---@return integer refused
local function attempts(self, frame, ch)
    local sent, refused, got, tries = 0, 0, 0, 0
    local last
    ---@type number?
    local deadline
    local budget = fiber.clock() + self.retry_later_timeout
    ---@type number
    local backoff = 0
    ---The next reply within `timeout`: true and the reply of the request,
    ---or false after a NOT_LEADER or RETRY_LATER (counted), or nil (none
    ---came).
    ---@param timeout number
    ---@return boolean?
    ---@return table?
    local function next_reply(timeout)
        local reply = ch:get(timeout)
        if reply == nil then
            return nil
        end
        got = got + 1
        if not RETRIED[reply.code] then
            return true, reply
        end
        last = reply
        if not reply.unknown then
            refused = refused + 1
        end
        return false
    end
    while true do
        -- The replies that came to earlier attempts meanwhile.
        repeat
            local early, early_reply = next_reply(0)
            if early then
                return early_reply, sent, refused
            end
        until early == nil
        if self.socket:is_closed() or ch:is_closed() then
            break
        end
        deadline = fiber.clock() + self.timeout
        if self.socket:send(frame, self.timeout) then
            sent = sent + 1
        end
        -- Whether the send went or not: a reply to an earlier attempt may
        -- have come meanwhile, or come in the rest of this attempt.
        local done, reply = next_reply(math.max(0, deadline - fiber.clock()))
        if done then
            return reply, sent, refused
        end
        ---@type number?
        local until_
        if done == nil or last.code == 'NOT_LEADER' then
            -- A timeout, or not the leader: the next attempt goes to
            -- another instance, or to this one when it is the leader again.
            tries = tries + 1
            if tries > self.retries then
                break
            end
            if done == false then
                until_ = fiber.clock() + self.backoff
            end
        else
            -- RETRY_LATER: nothing of that attempt was written.
            backoff = math.min(1, math.max(tonumber(last.retry_after) or 0.01, backoff * 2))
            until_ = fiber.clock() + backoff * (0.5 + math.random())
            if until_ > budget then
                break
            end
        end
        if until_ ~= nil then
            -- A reply to an earlier attempt that comes during the backoff
            -- ends the request.
            repeat
                done, reply = next_reply(math.max(0, until_ - fiber.clock()))
                if done then
                    return reply, sent, refused
                end
            until done == nil
        end
    end
    -- Before a final refusal or failure: the replies buffered for earlier
    -- attempts, and, while an attempt sent has no reply, those that come
    -- within the timeout of the last attempt.
    while true do
        local wait = 0.0
        if got < sent and not ch:is_closed() then
            wait = math.max(0, (deadline or 0) - fiber.clock())
        end
        local final, final_reply = next_reply(wait)
        if final then
            return final_reply, sent, refused
        elseif final == nil then
            break
        end
    end
    return last, sent, refused
end

---Send `[id, op, args...]` and wait for its reply, with retries. Raises
---when the arguments cannot be encoded and when the fiber is cancelled;
---the call is forgotten in every case.
---@param op string
---@param ... any
---@return table? reply the reply when `ok`
---@return broker.Error? err
function Client:request(op, ...)
    local id = self.last_id + 1
    self.last_id = id
    -- Encoded now, once: the caller may change its tables while it waits,
    -- a retry is still this request.
    local frame = mp.encode({ id, op, ... })
    -- Room for a reply to every attempt that is not taken at once: none is
    -- dropped.
    local ch = fiber.channel(self.retries + 1) --[[@as broker.Channel]]
    self.pending[id] = ch
    local ok, reply, sent, refused = pcall(attempts, self, frame, ch)
    self.pending[id] = nil
    if not ok then
        error(reply, 0)
    end
    if reply == nil then
        local closed = self.socket:is_closed() or ch:is_closed()
        return nil, { code = closed and 'CLOSED' or 'TIMEOUT', unknown = sent > refused }
    end
    if not reply.ok then
        -- The attempts that this reply and the refusals account for: any
        -- other one got no reply, or a NOT_LEADER or RETRY_LATER with
        -- `unknown`, and may have been done.
        local answered = refused
        if not RETRIED[reply.code] then
            answered = answered + 1
        end
        if sent > answered then
            reply.unknown = true
        end
        return nil, reply
    end
    return reply
end

---Publish one message. `seq` identifies it among the messages of
---`producer_id`: publishing it again, after a TIMEOUT too, gives the
---original offset and `duplicate = true`.
---@param topic string
---@param partition number
---@param producer_id string
---@param seq number
---@param payload string
---@return number? offset
---@return broker.Error|boolean|nil duplicate_or_err
function Client:publish(topic, partition, producer_id, seq, payload)
    local reply, err = self:request('PUBLISH', topic, partition, producer_id, seq, payload)
    if reply == nil then
        return nil, err
    end
    return reply.offset, reply.duplicate
end

---Publish messages of seqs first_seq, first_seq + 1, ... in one
---transaction: all of them or none.
---@param topic string
---@param partition number
---@param producer_id string
---@param first_seq number
---@param payloads string[]
---@return number[]? offsets
---@return broker.Error|boolean|nil duplicate_or_err
function Client:publish_batch(topic, partition, producer_id, first_seq, payloads)
    local reply, err = self:request('PUBLISH_BATCH', topic, partition, producer_id,
        first_seq, payloads)
    if reply == nil then
        return nil, err
    end
    return reply.offsets, reply.duplicate
end

---Up to `limit` messages from `offset` on, each `{offset, payload}`.
---@param topic string
---@param partition number
---@param offset number
---@param limit number
---@return {[1]: number, [2]: string}[]? messages
---@return broker.Error? err
function Client:fetch(topic, partition, offset, limit)
    local reply, err = self:request('FETCH', topic, partition, offset, limit)
    return reply and reply.messages, err
end

---Acknowledge the message at `offset` for `group`: the new cursor.
---@param group string
---@param topic string
---@param partition number
---@param offset number
---@return number? cursor
---@return broker.Error? err
function Client:commit(group, topic, partition, offset)
    local reply, err = self:request('COMMIT', group, topic, partition, offset)
    return reply and reply.cursor, err
end

---The cursor of `group`: the first offset it has not acknowledged.
---@param group string
---@param topic string
---@param partition number
---@return number? cursor
---@return broker.Error? err
function Client:cursor(group, topic, partition)
    local reply, err = self:request('CURSOR', group, topic, partition)
    return reply and reply.cursor, err
end

---Set the cursor of `group` to `offset`.
---@param group string
---@param topic string
---@param partition number
---@param offset number
---@return number? cursor
---@return broker.Error? err
function Client:seek(group, topic, partition, offset)
    local reply, err = self:request('SEEK', group, topic, partition, offset)
    return reply and reply.cursor, err
end

---Close the socket: calls waiting return a CLOSED error.
function Client:close()
    if not self.socket:is_closed() then
        self.socket:close(0)
    end
end

return M

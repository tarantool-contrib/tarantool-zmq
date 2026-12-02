-- A client of the broker of examples/broker: a DEALER socket and a reader
-- fiber; any number of fibers call through one client.
--
-- A request is encoded once, when it is called. One that gets no reply
-- within `timeout` is sent again, the same frame with the same id,
-- `retries` times at most; a reply to any attempt, also one that comes
-- while a resend fails, is the reply. A publish is retried with the same
-- (producer_id, seq), so the broker gives the original offset back if an
-- earlier attempt was committed: retries never publish a message twice
-- (README.md, Guarantees).
--
-- Errors: a reply of the broker with `ok = false` is its answer, final
-- (for a publish: nothing was published). TIMEOUT and CLOSED are the
-- client's, with `unknown = true` when the request was sent: the broker
-- may have done it; a publish is then retried with the same seq.
--
--   local client = require('client')
--   local c = assert(client.new({ connect = 'tcp://127.0.0.1:5590' }))
--   local offset, err = c:publish('orders', 0, 'producer-1', 1, 'payload')
local fiber = require('fiber')
local msgpack = require('msgpack')
local zmq = require('zmq')

-- A serializer of the client's own: msgpack.cfg of the application does
-- not change what it sends.
local mp = msgpack.new()

---@class broker.ClientOpts
---@field connect string the endpoint of the broker
---@field timeout? number seconds to wait for a reply to each attempt, 1 by default
---@field retries? integer attempts after the first one, 3 by default
---@field context? zmq.Context the context of the socket, the default one if nil

---@class broker.Error
---@field code string the code of the broker, or the client's: `TIMEOUT` (no reply), `CLOSED`
---@field unknown? boolean TIMEOUT, CLOSED: the request was sent, so it may have been done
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
---@field package pending table<integer, broker.Channel> the channels of the calls waiting, by id
---@field package last_id integer
local Client = {}
Client.__index = Client

local M = {}

---Read the replies and hand each to the call of its id. A reply to no call
---waiting (it gave up, or an earlier attempt was answered) is dropped.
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
                self.pending[reply.id] = nil
                ch:put(reply, 0)
            end
        end
    end
    for _, ch in pairs(self.pending) do
        ch:close()
    end
end

---A client, or nil and the error of the connect.
---@param opts broker.ClientOpts
---@return broker.Client?
---@return zmq.Error?
function M.new(opts)
    local ctx = opts.context or zmq.default_context()
    local sock, err = ctx:socket('dealer', { connect = opts.connect, linger = 0 })
    if sock == nil then
        return nil, err
    end
    local self = setmetatable({
        socket = sock --[[@as broker.Socket]],
        timeout = opts.timeout or 1,
        retries = opts.retries or 3,
        pending = {},
        last_id = 0,
    }, Client)
    fiber.new(read_loop, self)
    return self
end

---The attempts of a request: the reply, or nil; and whether any attempt
---was sent.
---@param self broker.Client
---@param frame string
---@param ch broker.Channel
---@return table? reply
---@return boolean sent
local function attempts(self, frame, ch)
    local sent = false
    for _ = 0, self.retries do
        if self.socket:is_closed() then
            break
        end
        local deadline = fiber.clock() + self.timeout
        if self.socket:send(frame, self.timeout) then
            sent = true
        end
        -- Whether the send went or not: a reply to an earlier attempt may
        -- have come meanwhile, or come in the rest of this attempt.
        local reply = ch:get(math.max(0, deadline - fiber.clock()))
        if reply ~= nil then
            return reply, sent
        end
        if ch:is_closed() then
            break
        end
    end
    return nil, sent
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
    local ch = fiber.channel(1) --[[@as broker.Channel]]
    self.pending[id] = ch
    local ok, reply, sent = pcall(attempts, self, frame, ch)
    self.pending[id] = nil
    if not ok then
        error(reply, 0)
    end
    if reply == nil then
        local closed = self.socket:is_closed() or ch:is_closed()
        return nil, { code = closed and 'CLOSED' or 'TIMEOUT', unknown = sent }
    end
    if not reply.ok then
        return nil, reply
    end
    return reply
end

---Publish one message. `seq` identifies it among the messages of
---`producer_id`: publishing it again, after a TIMEOUT too, gives the
---original offset and `duplicate = true`.
---@param topic string
---@param partition integer
---@param producer_id string
---@param seq integer
---@param payload string
---@return integer? offset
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
---@param partition integer
---@param producer_id string
---@param first_seq integer
---@param payloads string[]
---@return integer[]? offsets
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
---@param partition integer
---@param offset integer
---@param limit integer
---@return {[1]: integer, [2]: string}[]? messages
---@return broker.Error? err
function Client:fetch(topic, partition, offset, limit)
    local reply, err = self:request('FETCH', topic, partition, offset, limit)
    return reply and reply.messages, err
end

---Acknowledge the message at `offset` for `group`: the new cursor.
---@param group string
---@param topic string
---@param partition integer
---@param offset integer
---@return integer? cursor
---@return broker.Error? err
function Client:commit(group, topic, partition, offset)
    local reply, err = self:request('COMMIT', group, topic, partition, offset)
    return reply and reply.cursor, err
end

---The cursor of `group`: the first offset it has not acknowledged.
---@param group string
---@param topic string
---@param partition integer
---@return integer? cursor
---@return broker.Error? err
function Client:cursor(group, topic, partition)
    local reply, err = self:request('CURSOR', group, topic, partition)
    return reply and reply.cursor, err
end

---Set the cursor of `group` to `offset`.
---@param group string
---@param topic string
---@param partition integer
---@param offset integer
---@return integer? cursor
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

-- A push consumer of the broker of examples/broker (stage 5): a DEALER to
-- the broker's flow socket with a credit session of zmq.credit, and one
-- subscription, to a partition of a topic for a group (SUBSCRIBE) or to a
-- queue (CONSUME), asked for over a client of client.lua. README-flow.md
-- states the protocol.
--
-- The broker pushes at most `window` messages that the consumer has not
-- finished: ack() (COMMIT of a stream message, ACK of a queue delivery)
-- or done() finishes one, and grants a credit back. Delivery is at least
-- once, as with FETCH and TAKE: what is not acknowledged comes again, a
-- stream message to the next subscription of its group (from the cursor),
-- a queue delivery after its visibility timeout.
--
-- The session is the connection's: a reconnect starts a new one, which
-- the broker knows nothing of. A fiber of the consumer subscribes again on
-- every new session, so a reconnect, a reopen of the broker's socket or a
-- session that expired costs a gap in the pushes, not the subscription. A
-- subscription the broker ends with a refusal (FORBIDDEN, OFFSET_EXPIRED,
-- ...) ends the consumer: recv() returns that refusal from then on.
--
--   local consumer = require('consumer')
--   local cons = assert(consumer.new({ client = c, connect = 'tcp://127.0.0.1:5591',
--       server_key = broker_public, public_key = my_public, secret_key = my_secret }))
--   assert(cons:subscribe('billing', 'orders', 0))
--   while true do
--       local m, err = cons:recv(1)
--       if m ~= nil then handle(m.payload) cons:ack(m)
--       elseif err.code ~= 'TIMEOUT' then break end
--   end
local errno = require('errno')
local fiber = require('fiber')
local log = require('log')
local msgpack = require('msgpack')
local zmq = require('zmq')

local mp = msgpack.new()

-- The failures of SUBSCRIBE and CONSUME that the next session may not
-- have: tried again.
---@type table<string, true>
local TRANSIENT = { NO_SESSION = true, TIMEOUT = true, CLOSED = true, INTERNAL = true }

---@class broker.ConsumerOpts
---@field client broker.Client the client of the broker's request endpoint: SUBSCRIBE, CONSUME, COMMIT and ACK go there
---@field connect string the endpoint of the broker's flow socket
---@field window? integer messages pushed and not finished at most, 100 by default
---@field batch? integer finished messages that grant credits again, window / 10 by default
---@field interval? number seconds between two looks at the session, 0.05 by default
---@field context? zmq.Context the context of the socket, the default one if nil
---@field server_key? string CURVE: the three keys go together, or none is given
---@field public_key? string
---@field secret_key? string

---A message the broker pushed.
---@class broker.Pushed
---@field sub integer the subscription it came by
---@field payload string
---@field topic? string a stream message: its topic, partition, offset
---@field partition? integer
---@field offset? integer
---@field queue? string a queue delivery: its queue, msg_id, token, attempt
---@field msg_id? integer
---@field token? string
---@field attempt? integer
---@field package credit zmq.credit.Message
---@field package finished boolean

---@class broker.Source
---@field op 'SUBSCRIBE'|'CONSUME'
---@field args any[]
---@field group? string

---@class broker.Consumer
---@field client broker.Client
---@field socket zmq.Socket the DEALER
---@field inbox zmq.credit.Inbox
---@field interval number
---@field package source? broker.Source
---@field package epoch? string the session subscribed
---@field package sub? integer the subscription of that session
---@field package ended? table the refusal that ended the subscription
---@field package first? broker.Channel the reply of the first subscription, for subscribe()
---@field package early? {epoch: string, ends: table<integer, table>} the ENDs of the current session that came before the reply of its subscription
---@field package fiber any
local Consumer = {}
Consumer.__index = Consumer

local M = {}

---Subscribe the current session if it is not yet: once the broker has
---acknowledged it, as its credits are usable from then on. A reply that
---comes when the session it was asked for is no longer the inbox's is of
---no use: it is dropped, and the session that is current is subscribed.
---@param self broker.Consumer
local function resubscribe(self)
    while true do
        local src = self.source
        local st = self.inbox:status()
        if src == nil or self.ended ~= nil or not st.acked or st.epoch == nil or
            st.epoch == self.epoch then
            return
        end
        local epoch = st.epoch
        local args = { unpack(src.args) }
        args[#args + 1] = epoch
        local reply, err = self.client:request(src.op, unpack(args))
        if self.source ~= src then
            return -- closed meanwhile
        end
        if self.inbox:status().epoch == epoch then
            local result
            if reply ~= nil then
                self.epoch, self.sub = epoch, reply.sub
                result = { reply }
                -- An END of this subscription that came before this reply.
                local early = self.early
                self.early = nil
                if early ~= nil and early.epoch == epoch and early.ends[reply.sub] ~= nil then
                    self.ended = early.ends[reply.sub]
                end
            elseif not TRANSIENT[err.code] then
                self.ended = err
                result = { nil, err }
            end
            if result ~= nil and self.first ~= nil then
                self.first:put(result, 0)
                self.first = nil
            end
            return
        end
        -- The session changed while the request waited.
        local early = self.early
        if early ~= nil and early.epoch ~= self.inbox:status().epoch then
            self.early = nil
        end
    end
end

---@param self broker.Consumer
local function keeper(self)
    while not self.socket:is_closed() do
        local ok, err = pcall(resubscribe, self)
        fiber.testcancel()
        if not ok then
            log.warn('consumer: %s', tostring(err))
        end
        fiber.sleep(self.interval)
    end
end

---A consumer, or nil and the error of the socket. Raises on some of the
---CURVE keys but not all, as client.new().
---@param opts broker.ConsumerOpts
---@return broker.Consumer?
---@return zmq.Error?
function M.new(opts)
    local ctx = opts.context or zmq.default_context()
    local sopts = { connect = opts.connect, linger = 0 }
    if opts.server_key ~= nil and opts.public_key ~= nil and opts.secret_key ~= nil then
        sopts.curve_serverkey = opts.server_key
        sopts.curve_publickey = opts.public_key
        sopts.curve_secretkey = opts.secret_key
    elseif opts.server_key ~= nil or opts.public_key ~= nil or opts.secret_key ~= nil then
        error('consumer: server_key, public_key and secret_key: all three, or none', 2)
    end
    local sock, err = ctx:socket('dealer', sopts)
    if sock == nil then
        return nil, err
    end
    local inbox, ierr = zmq.credit.dealer(sock, { window = opts.window, batch = opts.batch })
    if inbox == nil then
        sock:close(0)
        return nil, ierr
    end
    local self = setmetatable({
        client = opts.client,
        socket = sock,
        inbox = inbox,
        interval = opts.interval or 0.05,
    }, Consumer)
    self.fiber = fiber.new(keeper, self)
    return self
end

---@param self broker.Consumer
---@param src broker.Source
---@param timeout? number
---@return table? reply
---@return broker.Error? err
local function start(self, src, timeout)
    if self.source ~= nil then
        error('consumer: one subscription a consumer', 3)
    end
    local ch = fiber.channel(1) --[[@as broker.Channel]]
    self.source, self.first = src, ch
    local result = ch:get(timeout or 10)
    if result == nil then
        self.first = nil
        return nil, { code = 'TIMEOUT', message = 'no subscription in time: it goes on trying' }
    end
    if result[1] == nil then
        self.source, self.ended = nil, nil
    end
    return result[1], result[2]
end

---Subscribe `group` to a partition of `topic`: the broker pushes its
---messages from the cursor of the group on. The reply (`sub`, `cursor`)
---once the first session is subscribed, or nil and the refusal (TIMEOUT
---after `timeout` seconds, 10 by default: it goes on trying).
---@param group string
---@param topic string
---@param partition integer
---@param timeout? number
---@return table? reply
---@return broker.Error? err
function Consumer:subscribe(group, topic, partition, timeout)
    return start(self, { op = 'SUBSCRIBE', args = { group, topic, partition }, group = group },
        timeout)
end

---Consume `queue`: the broker takes its messages for this consumer and
---pushes the deliveries. As subscribe().
---@param queue string
---@param timeout? number
---@return table? reply
---@return broker.Error? err
function Consumer:consume(queue, timeout)
    return start(self, { op = 'CONSUME', args = { queue } }, timeout)
end

---Whether `value`, an END, ends the subscription: only if it is of the
---inbox's current session (its epoch) and of the subscription of that
---session (its id). Any END of another session is of a session before (a
---buffered frame, or a broker that restarted and numbers its
---subscriptions from 1 again), and is dropped, even while the reply of
---the current session's SUBSCRIBE has not come and `self.epoch` is still
---the old one. An END of the current session whose subscription's reply
---has not come yet is kept, and applied when that reply comes.
---@param self broker.Consumer
---@param value table
---@return boolean
local function take_end(self, value)
    local epoch, sub = value.epoch, value.sub
    if type(epoch) ~= 'string' or sub == nil or epoch ~= self.inbox:status().epoch then
        return false
    end
    if epoch == self.epoch then
        if sub == self.sub then
            self.ended = value
            return true
        end
        return false
    end
    local early = self.early
    if early == nil or early.epoch ~= epoch then
        early = { epoch = epoch, ends = {} }
        self.early = early
    end
    early.ends[sub] = value
    return false
end

---The next message, or nil and an error: `{code = 'TIMEOUT'}`, `{code =
---'CLOSED'}`, or the refusal that ended the subscription (`ended =
---true`, its `code`: FORBIDDEN, UNAUTHENTICATED, OFFSET_EXPIRED with
---`earliest`, ...). Every message must be finished: ack() or done().
---@param timeout? number
---@return broker.Pushed?
---@return broker.Error?
function Consumer:recv(timeout)
    local deadline = fiber.clock() + (timeout or math.huge)
    while true do
        if self.ended ~= nil then
            return nil, self.ended
        end
        local wait = math.max(0, deadline - fiber.clock())
        if self.early ~= nil then
            -- An END waits for the reply of its subscription: look again
            -- soon.
            wait = math.min(wait, 0.05)
        end
        local msg, err = self.inbox:recv(wait)
        if msg == nil then
            ---@cast err zmq.Error
            if err.code == errno.EPIPE then
                return nil, { code = 'CLOSED' }
            elseif fiber.clock() >= deadline then
                return nil, { code = 'TIMEOUT' }
            end
        end
        -- msg nil: a slice of the wait ended; the loop looks at `ended`
        -- again.
        local ok, value = false, nil
        if msg ~= nil then
            ok, value = pcall(mp.decode, msg.data)
            if not ok or type(value) ~= 'table' then
                msg:done()
                msg = nil
            elseif value.ended then
                msg:done()
                msg = nil
                if take_end(self, value --[[@as table]]) then
                    return nil, value
                end
            end
        end
        if msg ~= nil then
            local m = value --[[@as broker.Pushed]]
            m.credit, m.finished = msg, false
            return m
        end
    end
end

---The message is finished without an acknowledgement: its credit goes
---back. It comes again only as an unacknowledged message does. Once.
---@param m broker.Pushed
---@diagnostic disable-next-line: unused
function Consumer:done(m)
    if not m.finished then
        m.finished = true
        m.credit:done()
    end
end

---Acknowledge `m` (COMMIT for the group of the subscription, or ACK of
---the delivery) and finish it. The reply of the broker: the cursor, or
---true; or nil and the error (the message is finished all the same, and
---comes again as an unacknowledged one; an ACK or COMMIT may be retried).
---@param m broker.Pushed
---@return any
---@return broker.Error|boolean|nil err
function Consumer:ack(m)
    local reply, err
    if m.token ~= nil then
        reply, err = self.client:request('ACK', m.token)
        reply = reply and true
    else
        local src = self.source
        local group = src and src.group
        if group == nil then
            err = { code = 'CLOSED' }
        else
            reply, err = self.client:commit(group, m.topic --[[@as string]],
                m.partition --[[@as integer]], m.offset --[[@as integer]])
        end
    end
    self:done(m)
    return reply, err
end

---What the consumer knows of its session and subscription.
---@return {epoch: string?, sub: integer?, ended: table?, session: table}
function Consumer:status()
    return { epoch = self.epoch, sub = self.sub, ended = self.ended,
        session = self.inbox:status() }
end

---Stop: the session ends (a BYE, best effort; else by the broker's lease),
---and the subscription with it. The client stays open.
function Consumer:close()
    self.source = nil
    if not self.inbox:is_closed() then
        self.inbox:close()
    end
    if not self.socket:is_closed() then
        self.socket:close() -- its linger is 0
    end
end

return M

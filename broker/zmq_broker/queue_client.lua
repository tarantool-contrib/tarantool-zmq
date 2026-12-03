-- A client of the queues of the broker (stage 2): the requests of
-- README-queues.md over a client of client.lua, whose request() sends,
-- retries and pairs replies. `client` is that client: the streams of
-- stage 1 are on the same endpoint.
--
-- Errors, as client.lua's: a reply of the broker with `ok = false` is
-- final, the request changed nothing. TIMEOUT or CLOSED with
-- `unknown = true` are the client's: the request was sent and no reply
-- came, so it may have been done. What to do then, by operation:
--
-- * PUT: send it again with the same (producer_id, seq), as request() does
--   by itself: the reply is the original msg_id, with duplicate = true;
-- * TAKE: a message may have been claimed for no one; it is ready again
--   after its visibility timeout;
-- * ACK: send it again with the same token: duplicate = true if the first
--   one was done; STALE_TOKEN if it was not and the deadline has passed
--   since;
-- * NACK: send it again; STALE_TOKEN then means that the delivery is over,
--   by the first NACK or by the visibility timeout.
--
--   local queue_client = require('zmq_broker.queue_client')
--   local q = assert(queue_client.new({ connect = 'tcp://127.0.0.1:5590' }))
--   local msg_id = q:put('jobs', 'producer-1', 1, 'payload')
--   local m = q:take('jobs')   -- nil, nil: the queue has nothing ready
--   q:ack(m.token)
local client = require('zmq_broker.client')

---@class queue.Message
---@field msg_id integer
---@field token string the token of this delivery
---@field payload string
---@field attempt integer 1 for the first delivery from its queue

---@class queue.Client
---@field client broker.Client
local QueueClient = {}
QueueClient.__index = QueueClient

local M = {}

---A client, or nil and the error of the connect.
---@param opts broker.ClientOpts
---@return queue.Client?
---@return zmq.Error?
function M.new(opts)
    local c, err = client.new(opts)
    if c == nil then
        return nil, err
    end
    return setmetatable({ client = c }, QueueClient)
end

---Put a message into `queue`. `seq` identifies it among the messages of
---`producer_id`: putting it again gives the original msg_id and
---`duplicate = true`.
---@param queue string
---@param producer_id string
---@param seq integer
---@param payload string
---@return integer? msg_id
---@return broker.Error|boolean|nil duplicate_or_err
function QueueClient:put(queue, producer_id, seq, payload)
    local reply, err = self.client:request('PUT', queue, producer_id, seq, payload)
    if reply == nil then
        return nil, err
    end
    return reply.msg_id, reply.duplicate
end

---Claim the first ready message of `queue`: nil and no error if there is
---none.
---@param queue string
---@return queue.Message?
---@return broker.Error?
function QueueClient:take(queue)
    local reply, err = self.client:request('TAKE', queue)
    if reply == nil then
        return nil, err
    end
    if reply.msg_id == nil then
        return nil
    end
    return { msg_id = reply.msg_id, token = reply.token, payload = reply.payload,
        attempt = reply.attempt }
end

---Acknowledge the delivery `token`: the message is done.
---@param token string
---@return boolean? ok
---@return broker.Error|boolean|nil duplicate_or_err
function QueueClient:ack(token)
    local reply, err = self.client:request('ACK', token)
    if reply == nil then
        return nil, err
    end
    return true, reply.duplicate
end

---Give the delivery `token` up: the message is ready again `delay`
---seconds from now (0 by default), or in the DLQ after its last attempt.
---@param token string
---@param delay? number
---@return boolean? ok
---@return broker.Error|boolean|nil dlq_or_err true if the message moved to the DLQ
function QueueClient:nack(token, delay)
    local reply, err = self.client:request('NACK', token, delay)
    if reply == nil then
        return nil, err
    end
    return true, reply.dlq
end

---Close the socket: calls waiting return a CLOSED error.
function QueueClient:close()
    self.client:close()
end

return M

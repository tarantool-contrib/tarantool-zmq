-- The role roles.zmq-broker-queue: the queues of zmq_broker.queue
-- (README-queues.md), served by the role roles.zmq-broker. Its config is
-- that of zmq_broker.queue.apply().
local queue = require('zmq_broker.queue')

return {
    validate = queue.validate,
    apply = queue.apply,
    stop = queue.stop,
}

-- The role roles.zmq-broker: the broker of zmq_broker.broker (README.md),
-- its schema, retention, the ZAP handler and the fibers that serve the
-- sockets of zmq.role. Its config is that of zmq_broker.broker.apply().
local broker = require('zmq_broker.broker')

return {
    validate = broker.validate,
    apply = broker.apply,
    stop = broker.stop,
}

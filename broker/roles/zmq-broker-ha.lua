-- The role roles.zmq-broker-ha: the broker and its queues on a replicaset
-- with leader election and synchronous replication, by zmq_broker.ha
-- (README-ha.md). It has no options.
local ha = require('zmq_broker.ha')

return {
    validate = ha.validate,
    apply = ha.apply,
    stop = ha.stop,
}

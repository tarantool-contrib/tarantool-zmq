# Queues: delivery tokens, a visibility timeout and a DLQ

Stage 2 of the broker (#8, #11): work queues next to the streams of
[stage 1](README.md), on the same **single node**. A producer puts a
message; one consumer at a time takes it, under a delivery token, and
acknowledges it, or gives it up; a message that is never acknowledged comes
back after a visibility timeout, and after `max_attempts` deliveries it
moves to a dead-letter queue. Everything in [stage 1's
Guarantees](README.md#guarantees) about one instance holds here too: there is
no replica and no failover. Clients connect over CURVE as principals, and
every request is authorised as the streams' are (stage 4: below, and
[Authentication and authorisation](README.md#authentication-and-authorisation)).

| File | |
|---|---|
| `zmq_broker/queue.lua` | `zmq_broker.queue`, the queues: the Tarantool 3 role `roles.zmq-broker-queue` (`roles/zmq-broker-queue.lua`: schema, policies, expiry fiber) and the handler of the queue requests |
| `zmq_broker/queue_client.lua` | `zmq_broker.queue_client`, a client: the queue requests over a client of `client.lua` |
| `test/broker_queue_test.lua` | the tests |
| `../examples/broker/queue_bench.lua` | the bench |

`config.yaml` of examples/broker runs the role `roles.zmq-broker-queue`
with `roles.zmq-broker`. The broker serves the socket; while the role
`roles.zmq-broker-queue` runs, the broker routes the requests below to
`queue.handle(request, meta)` (`broker.route()`) and answers any other one
itself, so streams and queues share the endpoint, its fibers and its
principals.

```lua
-- tt run, in broker/, with the broker of config.yaml running and a
-- principal of these keys with the rights {queues = {produce = {'jobs'},
-- consume = {'jobs'}}} (examples/broker/README.md, Running it)
local queue_client = require('zmq_broker.queue_client')
local q = assert(queue_client.new({ connect = 'tcp://127.0.0.1:5590',
    server_key = '<broker public key>',
    public_key = '<public key>', secret_key = '<secret key>' }))
print(q:put('jobs', 'producer-1', 1, 'hello'))  -- 1 false: the msg_id
print(q:put('jobs', 'producer-1', 1, 'hello'))  -- 1 true: a retry
local m = q:take('jobs')     -- {msg_id = 1, token = '9f…', payload = 'hello', attempt = 1}
print(q:ack(m.token))        -- true false
print(q:take('jobs'))        -- nil: nothing ready
```

## Wire protocol

As stage 1's: a request is a msgpack array `[id, op, args...]`, the reply a
map with the same `id` and `ok`.

| Request | Reply when `ok = true` | Rights |
|---|---|---|
| `[id, 'PUT', queue, producer_id, seq, payload]` | `msg_id`, `duplicate` | `queues.produce` on `queue` |
| `[id, 'TAKE', queue]` | `msg_id`, `token`, `payload`, `attempt`; none of them when no message is ready | `queues.consume` on `queue` |
| `[id, 'ACK', token]` | `msg_id`, `duplicate` | `queues.consume` on the queue of the token's message |
| `[id, 'NACK', token, delay?]` | `msg_id`, `dlq`: the message is ready again `delay` seconds (0 by default) from now, or, after its last attempt, moved to the DLQ | `queues.consume` on the queue of the token's message |

`queue` is a string with no NUL of 1 to 251 bytes, or up to 255 if it ends
with `.dlq` (so that the DLQ of any queue can be named, in requests and in
the config alike); `producer_id` one of 1 to 255 bytes; `seq` an integer from 0 to
2^53 - 1 (a msgpack uint64 in that range too); `token` the 32 hex digits
TAKE gave; `delay` a finite number of seconds, 0 or more. Queues need no
declaration. `UNAUTHENTICATED` and `FORBIDDEN` are those of stage 1's
table, from the same checks. The codes added to stage 1's:

| `code` | |
|---|---|
| `STALE_TOKEN` | ACK or NACK of a token that is not the current delivery of a taken message: its deadline has passed, a NACK ended it, or the message was delivered again since |
| `SEQ_CONFLICT` | `seq` of this producer is kept with another queue or payload |
| `CONFLICT` | the transaction was aborted by conflicts 32 times in a row (in about 1.3 s: the first run again at once, the next ones after a pause that doubles, up to 50 ms); nothing changed, it can be sent again |

## States

```
PUT ──> ready ──TAKE──> taken ──ACK──> acked ──acked_retention──> deleted
          ^               │
          └─NACK, timeout─┤  (delivery number max_attempts)
                          └──────────────> ready in <queue>.dlq
```

A message has one row in the space `broker_queue`; the state, the token of
its last delivery, the attempt and the deadline are fields of that row, so
the claim, the ACK, the NACK, the expiry and the move to the DLQ each
change that one row in one transaction.

## Config

```yaml
roles_cfg:
  roles.zmq-broker-queue:
    expiry_interval: 1   # seconds between two passes of the expiry fiber
    default:             # the policy of every queue not under `queues`
      visibility_timeout: 30   # seconds a delivery lasts
      max_attempts: 5          # deliveries before the DLQ
      acked_retention: 3600    # seconds an acknowledged message is kept
    queues:
      jobs: { visibility_timeout: 10, max_attempts: 3 }  # the rest from default
      jobs.dlq: { visibility_timeout: 300 }
```

Every value must be a finite positive number (`max_attempts` an integer);
the role checks the whole config before it changes any policy, so a config
with one wrong value leaves the policies in force as they were. TAKE copies
the policy of the queue into the row: the deadline (from
`visibility_timeout`), `max_attempts` and `acked_retention` of a delivery
are those of the moment it was taken, so a policy change applies to the
deliveries that start after it, and a delivery out at the time ends, is
moved to the DLQ or is kept after its ACK by the policy it was taken under.
The role refuses `wal.mode: none` and, as `roles.zmq-broker`, needs
`database.use_mvcc_engine`.

## Guarantees

**Each step is one transaction, as durable as the payload.** PUT, TAKE (the
claim), ACK, NACK, the expiry of a delivery and the move to the DLQ each
change one row of `broker_queue` (PUT inserts it) in one transaction, in
the same WAL as the payload; the reply is sent after `box.commit()` has
returned, so the claim or the ACK of a reply `ok` survives a restart as the
message does: with `wal.mode: write`, a crash of the process, not one of the
machine. A reply of the broker with `ok = false` is final: that request
changed nothing. The client's own errors are apart: `TIMEOUT` or `CLOSED`
with `unknown = true` means that the request was sent and no reply came,
so the broker may have done it (`queue_client.lua` says what to do then,
per request); without `unknown`, it was never sent.

**A token names one delivery.** TAKE makes a random 128-bit token and keeps
it on the row. ACK and NACK find the row by the token and succeed only if
it is in the `taken` state under that token and its deadline has not
passed by the broker's clock, read in the same transaction; otherwise they
get `STALE_TOKEN`. So an ACK that comes after the visibility timeout is
refused, whether the expiry fiber has released the message yet or not, and
whether it has been delivered again since (it has another token) or not: a
late consumer never acknowledges a delivery that is not its own, nor one
whose time is up. One exception: an ACK of a token that already
acknowledged its message is answered `ok` with `duplicate = true`, as long
as the message is kept (`acked_retention`); without it, a retry of an ACK
whose reply was lost would read as refused. A repeated NACK gets
`STALE_TOKEN`: the delivery is over either way.

**Delivery is at least once.** A message comes back when its consumer NACKs
it or does not ACK it within the visibility timeout: one that crashes, or
that works longer than the timeout. In the second case two consumers work
on the message, and only the second can acknowledge it: processing must be
idempotent, or the timeout longer than the work. A TAKE retried after a
lost reply may claim another message; the one it claimed first comes back
after its timeout.

**Two consumers never hold the same delivery.** A TAKE is one MVCC
transaction at `read-committed` that reads the first ready message of the
queue and updates it to `taken`; there is no latch. A TAKE that starts while
another one's claim is waiting for the WAL sees that claim and takes the
next message, so concurrent takes of one queue can share a WAL write. Two
takes that read the same message before either has prepared its claim
conflict: MVCC aborts all but one at commit, and the aborted ones run again
(32 times at most, then `CONFLICT`). The test makes every TAKE yield
before its commit to force such overlaps, and checks that no message is
delivered twice. The same holds between an ACK or a NACK and the expiry of
one delivery, which the expiry fiber does in a transaction of its own: one
of them commits, the other runs again and finds the row changed (a test
holds both at a barrier before their commits). The row ends in one state,
and an ACK or NACK that lost is refused. PUT, ACK, NACK and the expiry
read at `read-confirmed` (since stage 3): one of them that finds a change
of its row still committing conflicts and runs again, rather than answer
from a change that may yet be rolled back ([README-ha.md](README-ha.md)).

**The visibility timeout is a deadline on the broker's wall clock**, set by
TAKE from the policy of the queue and stored in the row, as an absolute
time. ACK and NACK are refused from the deadline on. The expiry fiber
releases deliveries past their deadline once per `expiry_interval`, so a
message can be taken again between the deadline and the deadline plus an
interval (more behind a backlog); a deadline that passed while the broker
was down is released by the first pass after the restart. The stored
deadlines do not move with the clock: a jump of the wall clock forward ends
deliveries early, a jump back postpones their end.

**The DLQ.** The NACK or the expiry of a message's delivery number
`max_attempts` (by the policy of its queue when that delivery was taken)
moves it to the queue
`<queue>.dlq`, ready at once, with its `msg_id` and payload; `attempt` counts
the deliveries from the DLQ, from 1 again; a NACK's delay does not apply then. A DLQ is a queue
like the others, taken from and acknowledged the same way, but nothing
moves out of a queue whose name ends with `.dlq`: its messages are
delivered again without a limit.

**PUT is idempotent by `(principal, producer_id, seq)`**, as PUBLISH, the
principal being that of the connection (its incarnation: README.md,
Authentication and authorisation): a PUT whose key is
kept, with the same queue (the queue it was put to, if it has moved to the
DLQ since) and payload, writes nothing and returns the original `msg_id`
with `duplicate = true`; the key with another queue or payload is
`SEQ_CONFLICT`. PUTs of one producer of a principal are serialised by a
latch held until their commit returns, so a retry that arrives while the
first attempt is committing waits and then finds it. Deduplication holds as
long as the message is kept: `acked_retention` after its ACK it is
deleted, and a PUT of the same key puts it again. Queue and stream producer
ids are apart, and so are those of two principals: the same producer id
and seq of two principals are two messages. Stage 2 had a placeholder
principal, the same for every client; messages put then carry
`anonymous`.

**Authorisation.** Queues are a namespace of their own: a right to a topic
is none to a queue of the same name. A principal's `queues` rights
(`authz.put(name, key, {queues = {produce = ..., consume = ...}})`, each
`true` or an array of queue names) say which queues it may PUT to and
which it may TAKE from; a DLQ is a queue of its own name (`jobs.dlq`), with
rights of its own. The checks are made on every request, as for streams:
a right taken away refuses the next request.

**A token is a bearer capability within the right.** ACK and NACK are
allowed to any principal that holds the token and may consume from the
queue of its message, not only to the one that took it: a consumer may
hand a delivery over to another. A principal without that right gets
`FORBIDDEN`, and the delivery goes on unchanged. A token of no message is
`STALE_TOKEN` whatever the rights, so the check tells nothing of tokens
one does not hold. Keep tokens as secret as the messages: whoever has one
and the right to the queue can end the delivery.

**Order is not guaranteed.** TAKE hands out the ready message that has been
ready longest (by the time it was put or came back, then `msg_id`): roughly
FIFO, but a message that comes back goes behind those that were ready
before, and concurrent consumers finish in any order.

What stage 2 does not give: a TAKE that waits for a message (consumers
poll); several messages per TAKE; priorities, or a TTL of unacknowledged
messages; and all that stage 1 lacks (HA is stage 3, flow control
stage 5).

## Bench

[examples/broker](../examples/broker/README.md#queues-queue_benchlua): PUT,
TAKE + ACK and end-to-end rates and latencies.

# Flow control: push delivery with credits, and "retry later"

Stage 5 of the broker example (#8, #14), on the same **single node** as
[stage 1](README.md) and [stage 2](README-queues.md): everything in their
Guarantees about one instance holds here too.

* **Consumers.** Besides FETCH and TAKE, which stay as they are, a consumer
  can have the broker push the messages of a partition (SUBSCRIBE, for a
  group) or of a queue (CONSUME), through `zmq.credit` ([the README of the
  module](../../README.md#flow-control-zmqcredit)): the broker never has
  more than `window` messages pushed to a consumer that it has not
  finished, and a slow consumer holds its own window, not anyone else's.
* **Producers.** A bound on the publishes that are not confirmed yet, per
  producer and in all: past it, the broker answers `RETRY_LATER` at once,
  having written nothing, and the client backs off and sends the same
  request again.

| File | |
|---|---|
| `flow.lua` | the flow socket, the subscriptions and their fibers, the bounds of producers; `broker.lua` applies it with its config (`flow`) and wraps its publishes in it, `queue.lua` its PUTs |
| `consumer.lua` | a push consumer: a DEALER to the flow socket with a credit session, and one subscription asked for over a client of `client.lua` |
| `client.lua` | backs off on `RETRY_LATER` (below) |
| `flow_bench.lua` | the bench: pull against push |
| `../../test/broker_flow_test.lua` | the tests |

```lua
-- tt run, in examples/broker, with the broker of config.yaml running and a
-- principal of these keys with consume on 'orders' and the group 'billing'
local client, consumer = require('client'), require('consumer')
local server, public, secret = '<broker public key>', '<public key>', '<secret key>'
local c = assert(client.new({ connect = 'tcp://127.0.0.1:5590',
    server_key = server, public_key = public, secret_key = secret }))
local cons = assert(consumer.new({ client = c, connect = 'tcp://127.0.0.1:5591',
    window = 100, server_key = server, public_key = public, secret_key = secret }))
print(assert(cons:subscribe('billing', 'orders', 0)).cursor)  -- where the group is
while true do
    local m, err = cons:recv(1)                   -- {offset =, payload =, ...}
    if m ~= nil then
        print(m.offset, m.payload)
        cons:ack(m)                               -- COMMIT, and a credit back
    elseif err.code ~= 'TIMEOUT' then
        break                                     -- the subscription ended: err says why
    end
end
```

## Push delivery

**Two sockets.** `zmq.credit` must be the only reader of its ROUTER and
gives the server no metadata of a message, so it cannot carry requests,
which the broker authorises by the `User-Id` and `X-Broker-Auth` of each
([README.md, Authentication and authorisation](README.md#authentication-and-authorisation)).
So pushes go through a ROUTER of their own, the flow socket (`flow.socket`,
a socket of `zmq.role`, over CURVE with the same ZAP handler), and every
request, SUBSCRIBE included, goes through the request socket as before:

1. the consumer connects a DEALER to the flow socket and starts a credit
   session there (`zmq.credit.dealer`), with its `window`;
2. once the broker has acknowledged the session, it sends SUBSCRIBE or
   CONSUME on the request socket, naming the session by its epoch, the 8
   random bytes of `zmq.credit` that only the consumer and the broker know;
3. the broker checks the principal and its rights, and pushes to that
   session from then on.

`consumer.lua` does all three, and does 2 again for every new session:
the inbox starts one after every handshake (a reconnect, a reopen of the
socket by `zmq.role`) and after a BYE of the broker (an expired lease), and
the broker knows nothing of the new one until it is named. A subscription
ends with its session, so a reconnect costs a gap in the pushes, not the
subscription.

| Request | Reply when `ok = true` | Rights |
|---|---|---|
| `[id, 'SUBSCRIBE', group, topic, partition, epoch]` | `sub`, `cursor` (where the pushes start: the group's cursor), `duplicate` | consume on `topic`, `group` |
| `[id, 'CONSUME', queue, epoch]` | `sub`, `duplicate` | `queues.consume` on `queue` |
| `[id, 'UNSUBSCRIBE', epoch]` | `sub` when the session had a subscription of the principal | none but a principal |

`epoch` is a string of 8 bytes; the other arguments are those of FETCH and
TAKE, with their checks. A SUBSCRIBE or CONSUME sent again for the same
session, principal and source (a retry after a lost reply) gets the same
`sub` back with `duplicate = true`. The codes added:

| `code` | |
|---|---|
| `NO_SESSION` | the flow socket has no session of that epoch (not acknowledged yet, ended, or no flow socket is served): start one, then ask again |
| `BUSY` | the session has a subscription of another source: one subscription a session |
| `RETRY_LATER` | a publish: below |

The others are those of the other tables: `BAD_REQUEST` also when the
session's window is above `max_window`, `OFFSET_EXPIRED` (with `earliest`)
when the group's cursor is below what retention kept.

**What is pushed.** Each push is one DATA frame of `zmq.credit`, a msgpack
map: `{sub, topic, partition, offset, payload}` of a stream message,
`{sub, queue, msg_id, token, payload, attempt}` of a queue delivery (as
TAKE gives it), or `{sub, epoch, ended = true, code, message[, earliest]}`,
the END of the subscription: the refusal that ended it. An END names its
subscription by the epoch of its session and its id, and `consumer.lua`
takes one only when both are its current ones: `zmq.credit` delivers the
frames of a session before (buffered, or read after a reconnect), and a
broker that restarted numbers its subscriptions from 1 again. An END of
the current session that comes before the reply of its SUBSCRIBE is kept,
and ends the subscription when that reply comes.

**Guarantees.**

* **Per consumer, at most `window` messages pushed and not finished.** A
  subscription is the only sender to its session, and waits for a credit
  before it reads, takes or pushes anything: a queue message is claimed for
  a consumer only when that consumer has room for it. `consumer:ack()`
  (COMMIT or ACK) and `consumer:done()` finish a message; the inbox grants
  the credits back every `batch` of them.
* **One claim at a time, valid when pushed.** A queue subscription holds at
  most one delivery it claimed and has not handed over: when the hand-over
  has to be tried again (the HWM full), it keeps that claim and claims
  nothing more until the claim is pushed, over, or given back. Right before
  each hand-over it reads the row again (as written to the WAL): still
  taken under that token, its deadline not passed. A claim that is over (a
  TAKE that outlasted the visibility timeout) is not pushed, and expiry
  makes the message ready again. A claim of a subscription that ends is
  given back at once.
* **A slow consumer does not slow the others.** Every subscription has a
  fiber of its own and the credits of its own session: one at its window
  waits alone, while the others of the same queue or partition go on (the
  tests: a slow consumer holds 5 messages and gets no more, the fast one
  takes the 95 others of the queue; on a stream, the fast group gets all
  200 messages while the slow one is stuck at 5).
* **Every push is authorised when it is sent.** The broker keeps the
  metadata of the SUBSCRIBE and, before each push, reads the principal and
  its rights again (as written to the WAL), with no yield between that
  check and the hand-over of the frame to libzmq. The hand-over waits for
  nothing (`flow:send()` with a timeout of 0): when it cannot be made (no
  credit, the HWM of the peer full), the subscription waits outside it,
  from 1 ms doubling to 50 ms, and checks the rights again before the next
  try. A right taken away, or the principal deleted (or created again
  under its name), ends the subscription at its next push with an END of
  `FORBIDDEN` or `UNAUTHENTICATED`, itself pushed the same way. A queue delivery is checked twice: TAKE checks as the
  request does, and the check is made again after its commit, which
  yields; a delivery refused at the second check is given back at once
  (below).
* **A push goes only to the session it was asked for.** Right before each
  hand-over, after anything that yields, the subscription checks that it
  has not ended (an UNSUBSCRIBE), that it is still the subscription of its
  routing id, and that the session of that routing id is still the one of
  its epoch (`flow:session(peer)`): `flow:send()` picks a session by the
  routing id alone, and a new HELLO of that id replaces the session. If
  not, it pushes nothing, so the new session is neither sent the message
  nor debited a credit, and a queue delivery it claimed is given back at
  once: ready again, in a transaction of its own, with the attempt it
  never delivered taken back, as long as its token is still the delivery
  and its deadline has not passed (past it, expiry releases it).
* **Only the serving leader pushes (stage 3).** Under the role `ha`
  ([README-ha.md](README-ha.md)), SUBSCRIBE and CONSUME are fenced as any
  request, and every push asks the fence again, last of the checks above
  and with no yield before the hand-over; so does every section of a
  subscription that touches the spaces (a TAKE claim, the claim read
  again, a claim given back) before it starts. It is the check that a
  request gets: the serving leader, with the runtime prerequisites of
  the role checked again (a claim also needs the quorum of instances
  registered). An instance that is not the serving leader (demoted, its
  HA setup not done, a prerequisite lost) pushes nothing and claims
  nothing; its subscriptions wait, as at a full HWM, and push again if it
  serves again. Those sections count as requests in flight: the
  activation of the role waits for them before it changes the spaces. What they read is read-confirmed, and a queue claim
  is pushed only once it is confirmed. A consumer of a demoted leader
  gets nothing until it subscribes on the new one.
* **At least once, as before.** A stream subscription starts at the
  group's cursor and pushes in offset order, skipping the offsets the group
  has acknowledged above it; the consumer COMMITs as with FETCH, and what it
  did not commit comes again to the next subscription of the group (from
  the cursor). A queue delivery is a TAKE with its token and visibility
  timeout; what is not ACKed comes back after the timeout, to any
  consumer.
* **A consumer gone ends its subscription.** A push that gets EHOSTUNREACH
  or ECONNRESET from `zmq.credit` (the connection is gone, the session
  ended) ends it; so does the end of the session for any reason, the lease
  among them: a consumer at its window gets no push that could fail, so a
  consumer that vanishes without a BYE is seen by `flow.lease` (10 s by
  default). Its queue deliveries come back after their visibility timeout;
  a claim it never got is given back at once.
* **The fibers survive a reopen.** A keeper fiber takes the flow socket
  from `zmq.role` anew, and makes a new credit flow on a reopened socket;
  the old one ends every session and so every subscription, and the
  consumers subscribe again on their new sessions.

**What it does not do.**

* The bound is per session, not per principal: a principal with ten
  consumers has ten windows. `max_sessions` bounds the sessions (and so the
  subscriptions) in all, `max_window` each window.
* `zmq.credit` bounds work, it does not deliver: the pushes in a pipe are
  lost when its connection goes. They are not acknowledged, so they come
  again as above.
* Two subscriptions of one group to one partition both push every message
  from the cursor: give a partition of a group to one consumer, as with
  FETCH. Nothing enforces it.
* One subscription a session: a consumer of several partitions or queues
  opens a session (a `consumer.lua`) for each.
* `zmq.credit` has no wait for a credit without a frame to send, so a
  subscription at its window looks again from 1 ms, doubling up to 20 ms.
  A source with nothing new is woken by a commit trigger of its partition
  or queue, and looked at every `flow.poll` seconds besides (a NACK delay,
  a visibility timeout, end by time alone).
* **Threat model** unchanged ([README.md, Threat model](README.md#authentication-and-authorisation)):
  trusted clients. A SUBSCRIBE binds a session by its epoch, which is a
  secret of the consumer only in that it is random and travels encrypted
  under CURVE; the broker cannot tell which principal's connection holds a
  session (the flow socket gives no metadata), so a principal that knew
  another's epoch could have its own messages pushed there.

## Producers: RETRY_LATER

A publish (PUBLISH, PUBLISH_BATCH, PUT) is **unconfirmed** from the moment
it asks for the latch of its producer until its commit returns (or it
fails): waiting for the latch, in its transaction, waiting for the WAL. The
broker counts them per producer, a `(principal incarnation, producer_id)`
(those of streams and of queues apart, as their dedup keys are), and in
all. A publish past `producer_inflight` of its producer, or
`total_inflight` in all, is refused before it takes a latch or reads
anything:

```
{id, ok = false, code = 'RETRY_LATER', retry_after = 0.012, unknown = false,
 message = 'too many unconfirmed publishes of the producer; nothing was written'}
```

`unknown = false`: nothing of it was written, whatever the dedup key. The
hint `retry_after` is the average time a publish has been unconfirmed
lately, in seconds, from 0.001 to 1. When storage lags (a slow WAL, a slow
disk), publishes wait for it, the counts reach the bounds, and producers are
told to come back. A publish that waits also holds one of the fibers that
serve the socket (`workers`, 64 by default): a `total_inflight` below
`workers` keeps fibers free for the consumers' requests. The default, 256,
is not below it; it leaves the 64 concurrent producers of stage 1's bench
alone.

`client.lua` backs off by itself: it sends the same frame (the same `id`,
`producer_id` and `seq`) again after `retry_after`, doubled at each refusal
up to 1 s, times a random factor from 0.5 to 1.5 so that producers refused
together do not come back together, for `retry_later_timeout` seconds at
most (5 by default; 0 returns RETRY_LATER at once); `retries` bounds the
attempts that time out or get NOT_LEADER (README-ha.md): one retry loop
handles the three. The call stays registered until it returns, and
takes the replies that came before each resend: the OK of an earlier
attempt that timed out, coming during a backoff, is the reply of the call,
and nothing is sent again. A refusal that does not account for every
attempt sent (a RETRY_LATER that outlasts the backoff, or another code
after an attempt that got no reply) is returned with `unknown = true`:
that attempt may have been committed, and a publish of the same `seq`
tells, as after a TIMEOUT. Since the retries keep `(producer_id, seq)`,
a message is published once however many times it was refused (the
tests: at the bound K, the K+1-th concurrent publish of a producer is
refused, and 2K+1 publishes with backoff all succeed, each once).

## Config

The `flow` map of the role `broker` (`config.yaml`); every limit is a
positive finite number, the integers below 2^31:

| | |
|---|---|
| `socket` | the socket of `zmq.role` to push through, a ROUTER over CURVE (`config.yaml`: `flow`); none: no push delivery (`NO_SESSION`) |
| `max_sessions` | consumer sessions at most, one subscription each: 1000 |
| `lease` | seconds a session lives without a frame of its consumer: 10 |
| `max_window` | the largest window a subscription may have: 1000 |
| `poll` | seconds between looks at a source with nothing to push: 0.1 |
| `producer_inflight` | unconfirmed publishes per producer: 16 |
| `total_inflight` | unconfirmed publishes in all: 256 |

A change of `socket`, `max_sessions` or `lease` makes a new flow: every
session and subscription ends, and the consumers subscribe again.

## Bench

```sh
tt run examples/broker/flow_bench.lua [DIR [SECONDS]]   # from the root of the checkout
```

It makes a directory of its own, a new one with a unique name in `DIR` (an
existing directory), or a temporary one of `$TMPDIR` without `DIR`, and
removes that one alone at the end; the broker refuses a directory that
holds a database. It starts a broker in a process of its own (`wal.mode:
write`, NULL: no encryption, every request and every push checked against
the principal as in the role) and runs from one client process over TCP,
for `SECONDS` each (2 by default), with 100-byte payloads:

* a stream partition: FETCH of 100 at a time against pushes with a window
  of 100, each without COMMIT (delivery alone) and with a COMMIT of each
  message, one at a time;
* queues: TAKE + ACK against pushes with a window of 100 + ACK, from 1 and
  from 16 fibers; each scenario has a queue of its own, filled before it;
* end to end, one message in flight: the producer publishes its send time
  and waits until the consumer has it, by FETCH polled back to back, or by
  a push. The latency is from before the PUBLISH to the FETCH reply or the
  push that brought the message.

A scenario ends at its time or when its source is drained (the time of a
push scenario counts to its last message). A failure of any client fails
the bench; every wait has a bound. One run, Tarantool 3.9.0, a VM of 5 vCPUs
(AMD EPYC 7R43) shared with other jobs, its disk 96% full; client and broker
on the same machine. Expect noise.

| Scenario | pull: msg/s | push: msg/s |
|---|---|---|
| stream, delivery alone (FETCH 100 / window 100) | 125979 | 30690 |
| stream, with a COMMIT of each | 3230 | 2657 |
| queue, + ACK, 1 fiber | 1437 | 2320 |
| queue, + ACK, 16 fibers | 2854 | 2910 |
| end to end, 1 in flight: cycles/s | 1413 | 2149 |
| end to end: p50 / p99 µs | 514 / 2992 | 382 / 1379 |

What they say (measured: rates, latencies; why, inferred unless said):

* Delivery alone, a FETCH of 100 moved four times the messages of pushes
  with a window of 100. A FETCH is one request, one read and one reply
  for 100 messages; a push is a read of the principal, an encoding and a
  frame for each, and the consumer's `done()` (a CREDIT every 10). In one
  ad hoc run with the per-push check of the principal stubbed out (not in
  the bench), pushes reached 39574 msg/s against 30690: that check is, by
  that one measurement, a fifth of the cost of a push; the rest is, by
  inference, the frame per message on both ends of one client process.
* With a COMMIT of each message, both are bound by the COMMITs, a round
  trip and a WAL write each, one at a time: 3230 and 2657 msg/s. That pull
  came out ahead is, by inference, its one FETCH per 100 COMMITs against a
  CREDIT per 10 and a push per message.
* Queues: with one fiber, push delivered 1.6 times the rate of TAKE + ACK.
  Pull pays two round trips per message (TAKE, then ACK); push one (the
  ACK), the TAKE being done by the broker while the consumer works. With 16
  fibers both are near 2900 msg/s: by inference, the transactions of TAKE
  and ACK, two WAL writes per message, are then what limits, not the round
  trips.
* End to end, push cut the median latency by a quarter and the p99 by
  more than half, and gave 1.5 times the cycles per second: the message
  goes out on the commit trigger, where the polling consumer finds it at
  its next FETCH. The pull consumer polls back to back, so pull's numbers
  are its best case, at the cost of a FETCH per poll.
* The client process, single-threaded, is part of every number.

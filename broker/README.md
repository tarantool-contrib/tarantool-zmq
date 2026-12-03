# A message broker: Tarantool stores, ZeroMQ carries

The broker example (#8): **one node**, memtx streams (stage 1, #10), with
CURVE and authorisation by principal (stage 4, #13). Clients publish
messages to partitions of topics and read them back by offset; consumer
groups keep a cursor. Every client connects with a CURVE key of a
principal, and every request is checked against that principal's rights.
Every guarantee below is a guarantee of a single Tarantool instance: there
is no replica and no failover. HA is stage 3 (#12).

Stage 2 (#11), queues with delivery tokens, a visibility timeout and a DLQ: [README-queues.md](README-queues.md).
Stage 3 (#12), HA on a replicaset with leader election and synchronous
replication: [README-ha.md](README-ha.md).
Stage 5 (#14), push delivery with per-consumer credits and "retry later" to producers: [README-flow.md](README-flow.md).

| File | |
|---|---|
| `broker.lua` | the broker: a Tarantool 3 role (schema, retention, the ZAP handler) and the fibers that serve its ROUTER sockets |
| `authz.lua` | principals: their space, the ZAP handler that admits their keys, the checks of their rights |
| `client.lua` | a client: a DEALER with a CURVE key, retries with the same request |
| `flow.lua`, `consumer.lua` | stage 5: push delivery and the bounds of producers, and a push consumer ([README-flow.md](README-flow.md)) |
| `config.yaml` | one instance: the roles `broker`, `queue` and `zmq.role` |
| `bench.lua` | the bench |
| `../../test/broker_test.lua` | the tests, run by `tt test` with the rest of the suite |

## Running it

From the root of the checkout:

```sh
tt package build                    # the zmq module, into .rocks/
cd examples/broker
# The broker's CURVE keys, Z85. The secret key goes to the broker by the
# environment (or a file, see config.yaml), never into config.yaml.
tt run -e "local p, s = require('zmq').curve_keypair() print(p) print(s)"
export BROKER_SECRET_KEY='<the secret key>'
tt run --name broker --config config.yaml   # an interactive console; Ctrl-D stops it
```

The data goes to `var/` of the current directory. A principal is a name, the
CURVE public key of its clients and its rights; in the broker's console:

```lua
-- A client's keys are made where it runs: only the public one comes here.
require('authz').put('alice', '<alice public key>', {
    produce = { 'orders' }, consume = { 'orders' }, groups = { 'billing' },
})
```

From another terminal, in the same directory:

```lua
-- tt run
local client = require('client')
local c = assert(client.new({ connect = 'tcp://127.0.0.1:5590',
    server_key = '<broker public key>',
    public_key = '<alice public key>', secret_key = '<alice secret key>' }))
print(c:publish('orders', 0, 'producer-1', 1, 'hello'))  -- 0 false
print(c:publish('orders', 0, 'producer-1', 1, 'hello'))  -- 0 true: a retry
local messages = c:fetch('orders', 0, 0, 10)             -- {{0, 'hello'}}
print(c:commit('billing', 'orders', 0, 0))               -- 1: the cursor
print(c:publish('audit', 0, 'producer-1', 2, 'x'))       -- nil {code = 'FORBIDDEN', ...}
```

## Wire protocol

The broker is a ROUTER, clients are DEALERs. A request is one frame (after
the routing id that the ROUTER adds), a msgpack array `[id, op, args...]`;
the reply is one frame, a msgpack map with the same `id`, as it came, and
`ok`. `id` is the client's: it pairs replies with requests and is the same
in each retry of a request. The names of the operations are not those of the
PUB/SUB socket types: nothing here is a ZeroMQ PUB/SUB.

| Request | Reply when `ok = true` | Rights |
|---|---|---|
| `[id, 'PUBLISH', topic, partition, producer_id, seq, payload]` | `offset`, `duplicate` | produce on `topic` |
| `[id, 'PUBLISH_BATCH', topic, partition, producer_id, first_seq, payloads]` | `offsets`, `duplicate`: the messages of seqs `first_seq`, `first_seq + 1`, ... in one transaction | produce on `topic` |
| `[id, 'FETCH', topic, partition, offset, limit]` | `messages`: up to `limit` (1 to 1000) arrays `[offset, payload]` from `offset` on; empty at the end | consume on `topic` |
| `[id, 'COMMIT', group, topic, partition, offset]` | `cursor`: the message at `offset` is acknowledged by `group` | consume on `topic`, `group` |
| `[id, 'CURSOR', group, topic, partition]` | `cursor`: the first offset that `group` has not acknowledged | consume on `topic`, `group` |
| `[id, 'SEEK', group, topic, partition, offset]` | `cursor`: set to `offset`, then moved over the acknowledgements recorded from there with no gap | consume on `topic`, `group` |

`topic`, `group` and `producer_id` are strings of 1 to 255 bytes with no NUL;
`partition`, `seq` and offsets integers from 0 to 2^53 - 1, as MP_UINT
(the broker takes those that msgpack decodes to uint64_t cdata too; every
seq of a batch, `first_seq + #payloads - 1` included, must be in range);
payloads strings (a batch: 1 to 1000 of them). Topics and partitions need no
declaration: a partition exists from its first message, offsets start at 0.

A failure is `{id, ok = false, code, message, ...}`. The codes are stable:

| `code` | |
|---|---|
| `BAD_REQUEST` | not a request of the table above (no `id` when the frame is not msgpack, or not one frame) |
| `UNAUTHENTICATED` | the connection has no principal (it was not admitted by ZAP: below), or its principal is no longer in the space (deleted, also if created again under its name since) |
| `FORBIDDEN` | the principal lacks a right the request needs (the last column above); nothing was done |
| `SEQ_CONFLICT` | `seq` (in the reply) of this producer is kept with another topic, partition or payload |
| `OFFSET_EXPIRED` | the offset, or the cursor of the group, is below `earliest` (in the reply), the first offset that retention kept |
| `OFFSET_OUT_OF_RANGE` | the offset is above `next` (in the reply), the offset the next message gets; COMMIT: at or above it |
| `NOT_COMMITTED` | the commit failed and its transaction is rolled back (a WAL write that failed; on a replicaset, also the rollback of the synchronous queue: [README-ha.md](README-ha.md)) |
| `NOT_LEADER` | on a replicaset only ([README-ha.md](README-ha.md)): this instance is not the writable leader |
| `PENDING` | on a replicaset only ([README-ha.md](README-ha.md)), with `unknown = true`: the request met a write of its keys whose commit is still going on |
| `INTERNAL` | the broker failed otherwise; the message says how |

`client.lua` adds codes of its own: `TIMEOUT` (no reply to any attempt)
and `CLOSED` (the client closed while the call waited), each with
`unknown = true` when the request was sent at least once and some attempt
got no reply. A failure of the broker after several attempts has
`unknown = true` too when another attempt got no reply: the reply speaks
for its own attempt only. A client whose key is refused gets no reply at
all, only `TIMEOUT`: its handshake failed, and libzmq 4.3.5 does not
reconnect a socket refused so, also once the key is added; such a client
must be made anew.

## Guarantees

All of them are of one instance, as long as its data directory lives.

**A publish is durable once it is answered `ok`.** The reply is sent after
`box.commit()` has returned, so the message is in the WAL. With
`wal.mode: write` (the config's) the write is done, which survives a crash of
the Tarantool process but not one of the machine; with `fsync` the WAL is
synced to the disk too. The role refuses `wal.mode: none`, where nothing of
this holds. A lost disk is lost data: there is no replica.

**A rejected publish published nothing.** Every reply of the broker with
`ok = false` comes from a transaction that was rolled back or never begun
(a batch is all or nothing): it is final. A failure of the client is
another matter: after `TIMEOUT` or `CLOSED` with `unknown = true` the
request was sent and may have been committed, its reply lost or not waited
for; only a publish of the same `(producer_id, seq)` tells. (With
`unknown = false` nothing was sent.) The client encodes a request once, so
its retries are the very request of the call, and takes a reply to any
attempt, also one that comes while a resend fails.

**A retry returns the original offset.** The dedup key is
`(principal, producer_id, seq)`, the principal being that of the connection
(below; a principal deleted and created again under its name is a new
one, with no key kept): a PUBLISH whose key is already kept, with
the same topic, partition and payload, writes nothing and returns the
offset of the first one, with `duplicate = true`. The same key with another
topic, partition or payload is `SEQ_CONFLICT`, with the `seq`. The dedup
index is global, so the publishes of one producer id of a principal are
serialized, to whatever partition they go: a latch of the producer, taken
before that of the partition, is held from the lookup of the keys to the
commit. Two publishes of one key to two partitions at once thus give one
offset and one `SEQ_CONFLICT`, a batch as well as a single message. So a
producer that retries with the same `(producer_id, seq)` after an unknown
outcome (`client.lua` does so by itself) publishes each message once.
Producer ids are those of a principal: two principals that use the same
producer id and seq publish two messages, and neither waits for the
other's latch. The limits:

* deduplication holds as long as the message is kept: retention deletes the
  key with the message, and a retry after that publishes it again at a new
  offset;
* the broker keeps no "last seq" per producer: any seq not used before is
  new, in any order; a producer must not reuse a seq for another message,
  and the clients of one principal must not share a producer id.

Stage 1 had a placeholder principal, the same for every client, so producer
ids were shared by all clients; stage 4 replaced it with the principal of
the connection. The dedup keys of stage 1 data carry the principal
`anonymous`, which no connection has unless a principal of that name is
added.

**Offsets of a partition are contiguous and become visible in order.** The
messages of one partition are published one transaction at a time, under a
latch of that partition held from the choice of the offset to the return of
`box.commit()`; so offsets have no gaps, and a message is committed only
after every message of a lower offset. This does not depend on nothing
yielding in between: the tests make every publish yield before its commit.
FETCH reads in a `read-confirmed` transaction (MVCC, which the role
requires: `database.use_mvcc_engine`), so it never returns a message whose
commit is still in progress, which could yet roll back and free its offset.
Between partitions there is no order. The messages of a producer that waits
for each reply before the next are in its order; a message retried after a
`TIMEOUT` whose first attempt was not committed comes after whatever was
published meanwhile.

**No transaction is open across a socket send or recv.** A fiber of the
broker receives a request, then does its whole transaction in `handle()`,
and sends the reply once `handle()` has returned.

**A group's cursor moves over the contiguous acknowledged prefix only.**
COMMIT acknowledges one offset; the cursor is the first offset not
acknowledged, so acknowledging 0, 2 and 3 moves it to 1, and acknowledging 1
then moves it to 4. Acknowledgements above the cursor are kept until the
cursor passes them, and are gone with it. Delivery is at least once within
the retention window: a consumer that dies after it processed a message and
before its COMMIT gets the message again, unless retention deleted it
meanwhile (retention does not wait for groups; the group then gets
`OFFSET_EXPIRED`, below). A new
group starts at the earliest offset kept: CURSOR answers that offset, and
the group is stored, there, by its first COMMIT at or above it (or SEEK).
SEEK sets the cursor and then moves it over the acknowledgements already
recorded from there with no gap: after COMMIT 1 and 2 with the cursor at
0, SEEK 1 answers 3; a SEEK back below the cursor does not bring back the
acknowledgements the cursor passed. COMMIT, and SEEK to the same offset,
can be retried; a SEEK repeated after other COMMITs of the group moves the
cursor back again.

**Retention by TTL and size.** A fiber of the role passes over every
partition each `retention.interval` seconds (1 by default) and deletes, in
offset order, the messages older than `ttl` seconds (by the broker's clock
at publish) and those beyond the newest `max_messages` of the partition, up
to 1000 per transaction, under the latch of the partition. Either limit is
off when not set. Retention does not wait for groups: a FETCH below the
earliest offset kept, and any COMMIT or CURSOR of a group whose cursor is
below it, fail with `OFFSET_EXPIRED` and `earliest`; the group goes on after
a SEEK to `earliest` or later. Messages are deleted some time after they
expire: up to an interval later, and later still behind a large backlog.

What the broker does not give: replication, failover, fencing of a stale
leader (stage 3, [README-ha.md](README-ha.md)). Push delivery and flow
control are stage 5's ([README-flow.md](README-flow.md)). A reply to a client that is
gone, or whose queue in the ROUTER is full, is dropped by ZeroMQ; the
client times out and retries.

## Authentication and authorisation

Two steps, each with its own job:

1. **ZAP admits a connection.** The socket is a CURVE server
   (`curve_server`, the broker's secret key from the environment or a
   file: `config.yaml`). At each handshake libzmq asks the ZAP handler of
   the socket's context, `authz.zap_handler`: a client key that is in the
   space `broker_principals` is admitted, with the name of its principal as
   the `User-Id` of the connection, and with `X-Broker-Auth`, a random
   secret of the process, as a property of it; any other key gets 400,
   and the handshake fails. The handshake proves that the client holds the secret
   key of the public key it presents. ZAP does nothing more: it does not
   know what the connection will ask for.
2. **The broker authorises each request.** Its fibers receive every request
   with its metadata (`recv_multipart({meta = authz.PROPERTIES})`) and take
   the principal from `User-Id`, on every request; a connection has it for
   its life. A `User-Id` counts only with the `X-Broker-Auth` of this
   process: a peer can send properties of its own in its handshake, a
   `User-Id` too, and libzmq hands them over as if ZAP had set them where
   ZAP set none (a socket without CURVE, a handshake while no handler
   ran); it cannot send the secret, which it never sees. In this order: a
   frame that is not a request of a known op is `BAD_REQUEST`; no
   `User-Id` with the secret, or a principal no longer in the space, is
   `UNAUTHENTICATED`, and so is a principal that is not the one ZAP
   admitted the connection as: each principal has an incarnation, a uuid
   that `authz.put` sets when it creates the name and keeps when it
   replaces it, and ZAP gives it to the connection as `X-Principal-Inc`.
   Only the `broker_principals` of stage 4 is supported: a row without an
   incarnation (a space made before stage 4 had them) is refused the same
   way; drop the space and put its principals again;
   wrong arguments are `BAD_REQUEST`; a request whose
   principal lacks a right of the table of the Wire protocol is
   `FORBIDDEN`. The principal's row is read on each request, as written to
   the WAL (`read-confirmed`).

A principal (`authz.put(name, public_key, rights)`, `authz.delete(name)`):

| | |
|---|---|
| `name` | the `User-Id` of its connections: 1 to 255 bytes of printable ASCII (RFC 27) |
| `public_key` | its clients' CURVE public key, Z85; one principal per key |
| `rights.produce` | `true` (every topic) or an array of topics: PUBLISH, PUBLISH_BATCH |
| `rights.consume` | the same: FETCH; with `groups`, COMMIT, CURSOR, SEEK |
| `rights.groups` | `true` or an array of groups whose cursors it may read and move |
| `rights.queues` | `{produce = , consume = }`, each `true` or an array of queues: PUT; TAKE, ACK, NACK ([README-queues.md](README-queues.md#guarantees)). Queues and topics are apart: a right to a topic is none to a queue of its name |

A right not given is no right; there is no pattern but `true`. Producer ids
belong to the principal (Guarantees): no right is needed for one, and no
principal can publish under, or collide with, another's.

**Order of the ZAP handler and the sockets.** While a context has no ZAP
handler, libzmq 4.3.5 admits every CURVE key. So:

* start: the role `broker` starts `zmq.auth.zap()` on the context of
  `zmq.role` (`context.name`, which the broker opens by that name), then
  `zmq.role` opens the sockets. `broker` comes before `zmq.role` in `roles`
  for that, and refuses to start if `zmq.role` applied first, or if the
  broker's `context` is not `zmq.role`'s `context.name`;
* stop: Tarantool stops roles in the reverse order: `zmq.role` closes the
  sockets, then `broker` stops its fibers and the ZAP handler.

The broker starts ZAP itself only until `zmq.role` has a `zap` setting
(#38); then the handler moves there. Until then `zmq.role` logs a warning
for the CURVE socket on each apply ("curve_server = true without a ZAP
handler"): the handler it means is the broker's, in the same context.

What this guarantees:

* a request is done only for a principal that is in the space when it
  comes, and only within the rights its row has then: a right taken away,
  or a principal deleted, refuses the next request of every connection,
  also of those admitted before; a principal created again under the name
  of a deleted one is a new one, whose rights and producers (their dedup
  and latches are by incarnation) the connections of the old one never
  get;
* a connection without a principal can do nothing: whatever admitted it
  (a socket without CURVE, a handshake while no ZAP handler ran), every
  request of it is `UNAUTHENTICATED`, also if its peer sent a `User-Id` of
  its own. The tests serve an endpoint without CURVE to check it, and
  forge a handshake with a `User-Id` on it;
* the traffic of a CURVE endpoint is encrypted and authenticated per
  message.

What it does not:

* the confidentiality of a reply against another authenticated peer
  (Threat model, below);
* a connection is not cut when its key is deleted or changed: a new key of
  a principal does not end the connections of the old one, which keep the
  principal's name and so its rights. To lock a key out at once, delete
  the principal (and create it again with the new key, if need be);
  clients of the new key then need a new connection;
* rights are checked when a request is dispatched: a right taken away, or
  a principal deleted, while a request waits for its latch or is in its
  transaction does not abort that request; the next one is refused;
* `auth:stop()` leaves CURVE open: from then on every key is admitted, with
  no `User-Id`. Such connections can do nothing (above), but they stay
  connected and must reconnect once a handler runs again. The same holds
  for a handshake during a reload that changes the `zap` settings (the old
  handler stops before the new one starts: a context has one; if the new
  one fails to start, the old one starts again, the apply fails, and a
  corrected one replaces it) and for
  handshakes on the sockets of `zmq.role` while the broker role is removed;
* names are the principal's own: two principals see the same topics and
  groups; the rights say who may use which. There are no tenants;
* the broker's secret key is in the process and its config: whoever reads
  the environment or the file of the instance has it.

**Threat model.** The example is for clients that are authenticated by
CURVE and trusted by one another not to impersonate routes: they must not
set `routing_id`. The rights to topics and queues authorise requests, but
they do not keep a reply (the messages of a FETCH, those of a TAKE and
its token) confidential against another authenticated peer: libzmq 4.3.5
routes a reply that comes later than its request by the routing id, at
the time of the send, and a peer can take over an id whose peer went
away (#40). Isolating principals that do not trust one another needs a
guarantee of the transport, or replies sealed to the key of the
requester: future work. Two hardenings narrow accidents, and guarantee
nothing: a request whose routing id does not start with `0x00`, as the
ids the ROUTER makes do (a client that set one), is dropped unanswered
(logged at verbose level), and `router_handover` stays off (an apply fails
if `zmq.role` sets it), so a new peer cannot take a route in use. A
reopen makes a new ROUTER, and the replies of the old one are dropped.

## Why the broker serves its sockets

`zmq.role` opens the ROUTER from `config.yaml`, with no `handler`: the
broker serves it with fibers of its own (`broker.serve()`, `workers` of
them per socket), since `sock:serve()` gives a handler the message, not its
metadata, and the broker needs the `User-Id` and `X-Broker-Auth` of
every request. They do what
`serve()` did in stage 1: each request is handled in a fiber of its own, so
publishes to different partitions commit at the same time (and the WAL may
write them together) while those of one partition wait for its latch; one
fiber at a time waits on the socket and hands the turn over as soon as it
has a message (a socket that every fiber waits on wakes them all for each
message: with 256 fibers, a publish took ten times as long in a first
version); the reply is sent only after `handle()` returns, so no
transaction spans a send; nil from `handle()` sends nothing, which the
tests use to lose a reply after the commit; a frame that is not msgpack
gets `BAD_REQUEST`. `workers` bounds the requests in progress: a publish
waiting for the WAL holds a fiber. The fibers take the socket anew from
`require('zmq.role').socket(name)` for each message, so they follow a
reopen of it, and wait while it is closed; the reply to a request whose
socket closed while it was handled is dropped (its client retries on the
new one), and the fiber goes on. A fiber that dies all the same is
started again, with the others of the role, by the next apply. What `zmq.role` counts of
requests and replies (`tnt_zmq_messages_total`) it counts only for the
sockets it serves itself, so not for these; its peers gauge stays. The
queue ops (PUT, TAKE, ACK, NACK) are routed to `queue.handle(request,
meta)` while the role `queue` runs (`broker.route()`, which its apply
calls and its stop undoes); every other op is the broker's own.

`zmq.rpc` is not used: its errors are Tarantool errors (MP_ERROR) raised in
the caller, while the broker's failures are part of its protocol, plain
msgpack maps with stable codes that any msgpack client can read.

The config of the role `broker`:

| | |
|---|---|
| `retention` | `ttl`, `max_messages`, `interval`: Retention, above |
| `context` | the `context.name` of `zmq.role`, `broker` by default: the ZAP handler runs on it |
| `sockets` | the sockets of `zmq.role` the broker serves, `[broker]` by default |
| `workers` | fibers per socket, 64 by default |
| `zap` | `workers` (handshakes checked at once), `timeout` (seconds): of `zmq.auth.zap()` |
| `flow` | the flow socket and the bounds of push delivery and of producers: [README-flow.md, Config](README-flow.md#config) |

## Storage

| Space | Key | |
|---|---|---|
| `broker_messages` | `(topic, partition, offset)`; unique `dedup` `(principal, producer_id, seq)` | append-only, but for retention |
| `broker_partitions` | `(topic, partition)` | `next`, `earliest` |
| `broker_cursors` | `(group, topic, partition)` | `cursor` |
| `broker_acks` | `(group, topic, partition, offset)` | acknowledgements above the cursor |
| `broker_principals` | `(name)`; unique `public_key` | `produce`, `consume`, `groups`, `queue_produce`, `queue_consume`: `true` or a map of names |

## Bench

```sh
tt run examples/broker/bench.lua [DIR [SECONDS]]    # from the root of the checkout
```

It makes a directory of its own: a new one with a unique name under `DIR`
(an existing directory), or a temporary one of `$TMPDIR` without `DIR`; it
removes that directory alone at the end, and a broker refuses to start in
a directory that already holds a database. It starts a broker process with
its data there three times: `wal.mode: write` over NULL (no encryption),
`write` over CURVE, and `fsync` over CURVE. Each runs, for `SECONDS` each
(2 by default; about 45 s in all), from one client process over TCP with
100-byte payloads:

* publishes of one message, by 1 publisher, by 64 to one partition (which
  its latch serializes), and by 64 to 64 partitions, whose commits the WAL
  may write together;
* publishes of batches of 100 messages, each batch one transaction;
* FETCH of 100 messages at a time;
* end to end: one producer publishes its send time in a 100-byte payload,
  one consumer polls FETCH back to back; the latency is from before the
  PUBLISH to the FETCH reply, the rate counts until the consumer has the
  last message.

The broker process serves its socket with `broker.serve()`, 256 fibers, and
checks every request against the principal of the connection, as the role
does: with CURVE the client's key is a principal's of every right; with
NULL its ZAP handler (asked because of a `zap_domain`) gives every
connection that principal. So the two `write` runs differ by CURVE alone.

A failure of any client stops the bench with an error, and every wait has a
bound. Rates are messages per second; latencies are per call (per batch for
the batches). The `syscw` columns, on Linux, are messages per write syscall
of the WAL thread of the broker (`/proc/<pid>/task/<tid>/io`, `syscw`). That
counts every write syscall of the thread, not WAL batches: how many commits
went into one WAL write is only inferred from it below. One run, Tarantool
3.9.0, a VM of 5 vCPUs (AMD EPYC 7R43) shared with other jobs, its disk 96%
full; client and broker on the same machine. Expect noise, most of all in
the fsync rows.

| Scenario | write, NULL: msg/s | p50 / p99 µs | write, CURVE: msg/s | p50 / p99 µs | fsync, CURVE: msg/s | p50 / p99 µs | syscw |
|---|---|---|---|---|---|---|---|
| publish, 1 publisher | 2972 | 297 / 1006 | 2816 | 313 / 1112 | 650 | 1293 / 6949 | 0.5 |
| publish, 64 publishers, 1 partition | 8529 | 6560 / 18620 | 7232 | 7904 / 22103 | 1062 | 59226 / 72554 | 0.5 to 0.6 |
| publish, 64 publishers, 64 partitions | 13652 | 3887 / 14977 | 11301 | 4684 / 15952 | 604 | 58895 / 943326 | 1.0 |
| publish, batches of 100, 1 publisher | 68788 | 1283 / 3588 | 66553 | 1347 / 3563 | 38604 | 2359 / 5194 | 50 |
| fetch, 100 per FETCH | 133446 | 655 / 1971 | 106958 | 774 / 3037 | 142591 | 595 / 2273 | |
| end to end, 1 producer, 1 consumer | 2120 | 541 / 2476 | 1854 | 606 / 3120 | 643 | 1450 / 4657 | 0.6 |

What they say (measured: rates, latencies, messages per write syscall;
everything about WAL writes, fsyncs and where time goes is inferred):

* CURVE cost 5% of the rate of one publisher and 3% of that of batches
  (where its cost per message is shared by 100), 15 to 17% with 64
  publishers, 13% end to end: that is, by inference, the encryption of
  each request and reply. FETCH lost 20% in the `write` runs, but was
  faster still over CURVE with `fsync`, which reads the same way: the
  FETCH rows of this run differ by as much as that by noise alone.
* What the checks of the principal cost is not measured apart: every run
  has them. Stage 1, with neither, ran 3585 single publishes per second in
  its own run on this machine, and 3249 in a 1-second run just before
  this one, against 2972 here: the difference is within the noise between
  runs.
* A transaction alone comes with 2 write syscalls of the WAL thread (the
  first row: 0.5 message per syscall). If every WAL write takes 2 syscalls
  whatever it holds, 64 publishers to 64 partitions got about 2
  transactions into a WAL write, and those to one partition about 1 (its
  latch lets one commit through at a time). Neither WAL writes nor fsyncs
  are counted; that `fsync` mode syncs once per WAL write is Tarantool's
  design, not measured here.
* With `write`, concurrent publishers help: 64 to 64 partitions reach 4 to
  4.6 times the rate of one, to one partition 2.6 to 2.9 times. As the
  syscalls per message hardly fell, the gain comes, by inference, from the
  network and the handlers of many requests overlapping.
* With `fsync`, 64 publishers to one partition gained little over one
  (1062 against 650 msg/s), and 64 to 64 partitions fell below one, with a
  p99 near a second: by inference, each WAL write waits for the disk, which
  stalled in this run (stage 1 measured 840 msg/s for that row). Grouping
  depends on commits reaching the WAL together, which clients over a
  network do not ensure.
* Batching does not depend on timing: the 100 messages of a batch go in one
  transaction, with 2 write syscalls for the 100 (50 messages per syscall),
  so, by inference, one WAL write for them all; with `fsync`, 59 times the
  rate of one publisher in this run.
* The client process, single-threaded, is part of every number.

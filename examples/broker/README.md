# A message broker: Tarantool stores, ZeroMQ carries

Stage 1 of the broker example (#8, #10): **one node**, memtx streams. Clients
publish messages to partitions of topics and read them back by offset;
consumer groups keep a cursor. Every guarantee below is a guarantee of a
single Tarantool instance: there is no replica, no failover and no
authentication yet. HA is stage 3 (#12), CURVE and principals are stage 4
(#13).

Stage 2 (#11), queues with delivery tokens, a visibility timeout and a DLQ: [README-queues.md](README-queues.md).

| File | |
|---|---|
| `broker.lua` | the broker: a Tarantool 3 role (schema, retention) and the handler of its ROUTER socket |
| `client.lua` | a client: a DEALER, retries with the same request |
| `config.yaml` | one instance: the roles `broker` and `zmq.role` |
| `bench.lua` | the bench |
| `../../test/broker_test.lua` | the tests, run by `tt test` with the rest of the suite |

## Running it

From the root of the checkout:

```sh
tt package build                    # the zmq module, into .rocks/
cd examples/broker
tt run --name broker --config config.yaml   # an interactive console; Ctrl-D stops it
```

The data goes to `var/` of the current directory. From another terminal, in
the same directory:

```lua
-- tt run
local client = require('client')
local c = assert(client.new({ connect = 'tcp://127.0.0.1:5590' }))
print(c:publish('orders', 0, 'producer-1', 1, 'hello'))  -- 0 false
print(c:publish('orders', 0, 'producer-1', 1, 'hello'))  -- 0 true: a retry
local messages = c:fetch('orders', 0, 0, 10)             -- {{0, 'hello'}}
print(c:commit('billing', 'orders', 0, 0))               -- 1: the cursor
```

## Wire protocol

The broker is a ROUTER, clients are DEALERs. A request is one frame (after
the routing id that the ROUTER adds), a msgpack array `[id, op, args...]`;
the reply is one frame, a msgpack map with the same `id`, as it came, and
`ok`. `id` is the client's: it pairs replies with requests and is the same
in each retry of a request. The names of the operations are not those of the
PUB/SUB socket types: nothing here is a ZeroMQ PUB/SUB.

| Request | Reply when `ok = true` |
|---|---|
| `[id, 'PUBLISH', topic, partition, producer_id, seq, payload]` | `offset`, `duplicate` |
| `[id, 'PUBLISH_BATCH', topic, partition, producer_id, first_seq, payloads]` | `offsets`, `duplicate`: the messages of seqs `first_seq`, `first_seq + 1`, ... in one transaction |
| `[id, 'FETCH', topic, partition, offset, limit]` | `messages`: up to `limit` (1 to 1000) arrays `[offset, payload]` from `offset` on; empty at the end |
| `[id, 'COMMIT', group, topic, partition, offset]` | `cursor`: the message at `offset` is acknowledged by `group` |
| `[id, 'CURSOR', group, topic, partition]` | `cursor`: the first offset that `group` has not acknowledged |
| `[id, 'SEEK', group, topic, partition, offset]` | `cursor`: set to `offset`, then moved over the acknowledgements recorded from there with no gap |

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
| `SEQ_CONFLICT` | `seq` (in the reply) of this producer is kept with another topic, partition or payload |
| `OFFSET_EXPIRED` | the offset, or the cursor of the group, is below `earliest` (in the reply), the first offset that retention kept |
| `OFFSET_OUT_OF_RANGE` | the offset is above `next` (in the reply), the offset the next message gets; COMMIT: at or above it |
| `INTERNAL` | the broker failed (a WAL error, for one); the message says how |

`client.lua` adds codes of its own: `TIMEOUT` (no reply to any attempt)
and `CLOSED` (the client closed while the call waited), each with
`unknown = true` when the request was sent at least once.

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
`(principal, producer_id, seq)`: a PUBLISH whose key is already kept, with
the same topic, partition and payload, writes nothing and returns the
offset of the first one, with `duplicate = true`. The same key with another
topic, partition or payload is `SEQ_CONFLICT`, with the `seq`. The dedup
index is global, so the publishes of one producer id are serialized, to
whatever partition they go: a latch of the producer, taken before that of
the partition, is held from the lookup of the keys to the commit. Two
publishes of one key to two partitions at once thus give one offset and
one `SEQ_CONFLICT`, a batch as well as a single message. So a producer that
retries with the same `(producer_id, seq)` after an unknown outcome
(`client.lua` does so by itself) publishes each message once. The limits:

* deduplication holds as long as the message is kept: retention deletes the
  key with the message, and a retry after that publishes it again at a new
  offset;
* the broker keeps no "last seq" per producer: any seq not used before is
  new, in any order; a producer must not reuse a seq for another message
  and two producers must not share an id;
* the principal is a placeholder, the same for every client, until ZAP and
  CURVE keys give one (#7, #13): today producer ids are shared by all
  clients (`PRINCIPAL` in `broker.lua`).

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

**No transaction is open across a socket send or recv.** The handler of the
ROUTER does the whole transaction and returns the reply, which `serve()`
then sends.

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

What stage 1 does not give: replication, failover, fencing of a stale
leader (stage 3); authentication, so any peer that reaches the port may do
anything (stage 4); push delivery (consumers poll FETCH) and flow control
beyond the ZeroMQ high-water marks (stage 5). A reply to a client that is
gone, or whose queue in the ROUTER is full, is dropped by ZeroMQ; the
client times out and retries.

## Why `serve()` and `zmq.role`

`zmq.role` opens the ROUTER from `config.yaml` and serves it with
`sock:serve(broker.handle, {workers = 64, decode = true, on_error =
broker.on_error})`. That fits what the broker needs: each request is handled
in a fiber of its own, so publishes to different partitions commit at the
same time (and the WAL may write them together) while those of one
partition wait for its latch; the reply is sent only after the handler
returns, so no transaction spans a send; a handler that returns nil sends
nothing, which the tests use to lose a reply after the commit; and
`on_error` answers a frame that is not msgpack. `workers` bounds the
requests in progress: a publish waiting for the WAL holds a worker. The
role `broker` comes first in `roles`, so the schema exists before the socket
opens.

`zmq.rpc` is not used: its errors are Tarantool errors (MP_ERROR) raised in
the caller, while the broker's failures are part of its protocol, plain
msgpack maps with stable codes that any msgpack client can read.

## Storage

| Space | Key | |
|---|---|---|
| `broker_messages` | `(topic, partition, offset)`; unique `dedup` `(principal, producer_id, seq)` | append-only, but for retention |
| `broker_partitions` | `(topic, partition)` | `next`, `earliest` |
| `broker_cursors` | `(group, topic, partition)` | `cursor` |
| `broker_acks` | `(group, topic, partition, offset)` | acknowledgements above the cursor |

## Bench

```sh
tt run examples/broker/bench.lua [DIR [SECONDS]]    # from the root of the checkout
```

It makes a directory of its own: a new one with a unique name under `DIR`
(an existing directory), or a temporary one of `$TMPDIR` without `DIR`; it
removes that directory alone at the end, and a broker refuses to start in
a directory that already holds a database. For each `wal.mode`, `write`
then `fsync`, it starts a broker process with its data there and runs, for
`SECONDS` each (2 by default; about 30 s in all), from one client process
over TCP with 100-byte payloads:

* publishes of one message, by 1 publisher, by 64 to one partition (which
  its latch serializes), and by 64 to 64 partitions, whose commits the WAL
  may write together;
* publishes of batches of 100 messages, each batch one transaction;
* FETCH of 100 messages at a time;
* end to end: one producer publishes its send time in a 100-byte payload,
  one consumer polls FETCH back to back; the latency is from before the
  PUBLISH to the FETCH reply, the rate counts until the consumer has the
  last message.

A failure of any client stops the bench with an error, and every wait has a
bound. Rates are messages per second; latencies are per call (per batch for
the batches). The last column, on Linux, is messages per write syscall of
the WAL thread of the broker (`/proc/<pid>/task/<tid>/io`, `syscw`). That
counts every write syscall of the thread, not WAL batches: how many commits
went into one WAL write is only inferred from it below. One run, Tarantool 3.9.0, a VM of
5 vCPUs (AMD EPYC 7R43) shared with other jobs, its disk 95% full; client
and broker on the same machine. Expect noise, most of all in the fsync rows.

| Scenario | write: msg/s | p50 / p99 µs | msg/syscall | fsync: msg/s | p50 / p99 µs | msg/syscall |
|---|---|---|---|---|---|---|
| publish, 1 publisher | 3585 | 243 / 668 | 0.5 | 697 | 1358 / 2649 | 0.5 |
| publish, 64 publishers, 1 partition | 10535 | 5381 / 14513 | 0.6 | 707 | 64684 / 377824 | 0.5 |
| publish, 64 publishers, 64 partitions | 19001 | 2651 / 11952 | 1.0 | 840 | 65409 / 213829 | 1.0 |
| publish, batches of 100, 1 publisher | 69913 | 1305 / 3651 | 50.0 | 38966 | 2360 / 6784 | 50.0 |
| fetch, 100 per FETCH | 160355 | 533 / 1671 | | 155707 | 570 / 1681 | |
| end to end, 1 producer, 1 consumer | 3078 | 397 / 1295 | 0.6 | 799 | 1268 / 2391 | 0.6 |

What they say (measured: rates, latencies, messages per write syscall;
everything about WAL writes and fsyncs is inferred):

* A transaction alone comes with 2 write syscalls of the WAL thread (the
  first row: 0.5 message per syscall). If every WAL write takes 2 syscalls
  whatever it holds, 64 publishers to 64 partitions got about 2
  transactions into a WAL write, with `write` and with `fsync` alike, and
  those to one partition about 1 (its latch lets one commit through at a
  time).
  Neither WAL writes nor fsyncs are counted; that `fsync` mode syncs once
  per WAL write is Tarantool's design, not measured here.
* With `write`, concurrent publishers still help: 64 to 64 partitions reach
  5.3 times the rate of one, to one partition 2.9 times. As the syscalls
  per message hardly fell, the gain comes, by inference, from the network
  and the handlers of many requests overlapping.
* With `fsync`, concurrent publishers gained little (840 against 697
  msg/s), and the syscalls per message hardly fell either: by inference,
  each WAL write waits for the disk and takes few commits. In an earlier
  run of 64 fibers that commit at the same moment in the broker's own
  process (no network), the same code reached about 18000 msg/s with fsync:
  grouping depends on commits reaching the WAL together, which clients over
  a network do not ensure.
* Batching does not depend on timing: the 100 messages of a batch go in one
  transaction, with 2 write syscalls for the 100 (50 messages per syscall),
  so, by inference, one WAL write for them all; with `fsync`, 56 times the
  rate of one publisher in this run.
* The client process, single-threaded, is part of every number.

# The broker example: configs and benches

The broker of #8 is the rock `zmq-broker` of this repository, in
[`broker/`](../../broker): its modules (`zmq_broker.*`), its roles
(`roles.zmq-broker`, `roles.zmq-broker-queue`, `roles.zmq-broker-ha`), its
tests and the reference of its protocol and guarantees:
[streams, CURVE and principals](../../broker/README.md) (stages 1 and 4),
[queues](../../broker/README-queues.md) (stage 2),
[HA](../../broker/README-ha.md) (stage 3) and
[flow control](../../broker/README-flow.md) (stage 5). This directory runs
it: its configs, and its benches.

| File | |
|---|---|
| `config.yaml` | one instance: the roles `roles.zmq-broker`, `roles.zmq-broker-queue` and `zmq.role` |
| `config-ha.yaml` | three instances, election, quorum 2, the roles `roles.zmq-broker`, `roles.zmq-broker-queue`, `roles.zmq-broker-ha` and `zmq.role` |
| `bench.lua` | the bench of the streams (stages 1 and 4) |
| `queue_bench.lua` | the bench of the queues (stage 2) |
| `ha_bench.lua` | the bench of HA: the cost of the quorum (stage 3) |
| `flow_bench.lua` | the bench of flow control: pull against push (stage 5) |

## Building it

Everything below runs in `broker/` of the checkout, a project of its own,
whose `.rocks/` holds `zmq` and `zmq_broker`: `zmq` is that of the
checkout, packed as a rock into a directory that serves as a rock server
([broker/README.md, Tests](../../broker/README.md#tests) says why so). From
the root of the checkout, with its submodules:

```sh
tt binary install tarantool 3       # a project-local Tarantool and its headers
. .env/activate.sh                  # its bin/ first on PATH, for broker/ too
tt package build                    # the zmq module, into .rocks/
tt package pack --format rock --out _build/rocks
rm _build/rocks/tt-rocks-index.json
cd broker
export TT_REGISTRIES="$PWD/../_build/rocks,https://rocks.tarantool.org/,https://luarocks.org/"
tt package build                    # zmq and zmq_broker, into broker/.rocks/
```

## Running it

In `broker/`, built as above:

```sh
# The broker's CURVE keys, Z85. The secret key goes to the broker by the
# environment (or a file, see config.yaml), never into config.yaml.
tt run -e "local p, s = require('zmq').curve_keypair() print(p) print(s)"
export BROKER_SECRET_KEY='<the secret key>'
tt run --name broker --config ../examples/broker/config.yaml   # a console; Ctrl-D stops it
```

The data goes to `var/` of the current directory. A principal is a name, the
CURVE public key of its clients and its rights; in the broker's console:

```lua
-- A client's keys are made where it runs: only the public one comes here.
require('zmq_broker.authz').put('alice', '<alice public key>', {
    produce = { 'orders' }, consume = { 'orders' }, groups = { 'billing' },
})
```

From another terminal, in `broker/` too:

```lua
-- tt run
local client = require('zmq_broker.client')
local c = assert(client.new({ connect = 'tcp://127.0.0.1:5590',
    server_key = '<broker public key>',
    public_key = '<alice public key>', secret_key = '<alice secret key>' }))
print(c:publish('orders', 0, 'producer-1', 1, 'hello'))  -- 0 false
print(c:publish('orders', 0, 'producer-1', 1, 'hello'))  -- 0 true: a retry
local messages = c:fetch('orders', 0, 0, 10)             -- {{0, 'hello'}}
print(c:commit('billing', 'orders', 0, 0))               -- 1: the cursor
print(c:publish('audit', 0, 'producer-1', 2, 'x'))       -- nil {code = 'FORBIDDEN', ...}
```

## Running it on a replicaset

In `broker/`, built as above, one per terminal, with the broker's CURVE
secret key in the environment of each ([Running it](#running-it) makes the
keys):

```sh
export BROKER_SECRET_KEY=...
tt run --name broker-a --config ../examples/broker/config-ha.yaml
tt run --name broker-b --config ../examples/broker/config-ha.yaml
tt run --name broker-c --config ../examples/broker/config-ha.yaml
```

The data of each goes to `var/lib/<name>/`. Once two of them are up, they
elect a leader, which makes the schema and opens its endpoint (one of
`tcp://127.0.0.1:5591` to `5593`). Principals are put on the leader with
`authz.put()`, as in [Running it](#running-it). A client connects to all
three:

```lua
-- tt run, in broker/
local client = require('zmq_broker.client')
local c = assert(client.new({
    connect = { 'tcp://127.0.0.1:5591', 'tcp://127.0.0.1:5592', 'tcp://127.0.0.1:5593' },
    options = { immediate = true },
    timeout = 1, retries = 30,   -- enough attempts to outlast an election
    server_key = broker_public, public_key = my_public, secret_key = my_secret,
}))
print(c:publish('orders', 0, 'producer-1', 1, 'hello'))  -- 0 false
```

Stop the leader (Ctrl-D in its terminal): the two others elect one of
them within a few seconds (`replication.election_timeout`), and the same
client goes on with it. An application in another replicaset of the same
cluster can let zmq.role find the endpoints: a `dealer` socket with
`connect: {replicaset: r, socket: broker}` and `options: {immediate: true}`
connects to the `broker` socket of every instance of `r`.

## Benches

Each bench runs in `broker/`, built as above, and finds `zmq` and
`zmq_broker` in its `.rocks/`; a broker process it starts does too.

### Streams: bench.lua

```sh
tt run ../examples/broker/bench.lua [DIR [SECONDS]]   # in broker/, built as above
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

### Queues: queue_bench.lua

```sh
tt run ../examples/broker/queue_bench.lua [DIR [SECONDS]]   # in broker/, built as above
```

It makes a directory of its own, a new one with a unique name in `DIR` (an
existing directory, relative or not), or a temporary one of `$TMPDIR`
without `DIR`, and removes that one alone at the end. For `wal.mode`
`write` then `fsync`, it starts a broker in a process of its own with its
data there and runs, for `SECONDS` each (2 by default), from one client
process over TCP with 100-byte payloads:

* PUT by 1 and by 64 producers (each its own producer id);
* TAKE + ACK by 1 and by 64 consumers, of the messages the PUTs left, until
  the time is up or the queue is empty; the rate counts messages taken and
  acknowledged, the latency is that of the pair, from before the TAKE to
  the reply of the ACK;
* end to end, one message in flight: the producer PUTs its send time in a
  100-byte payload and waits until the consumer, which polls TAKE back to
  back, has taken and acknowledged it. The latency is from before the PUT
  to the reply of the TAKE that got the message; the rate counts these
  whole PUT + TAKE + ACK cycles (with the empty TAKEs of the polling), one
  at a time.

Since stage 4 the broker process serves its socket with `broker.serve()`
over NULL (no encryption; [the streams' bench](#streams-benchlua) measures
what CURVE costs), and checks every request against a principal with the
rights to every queue, which a ZAP handler gives each connection. The
table below was measured in stage 2, before those checks and that serving
loop, and is not measured again here.

A failed request fails the bench, and every wait has a bound. The last
column, on Linux, is messages per write syscall of the broker's WAL thread
(`/proc/<pid>/task/<tid>/io`, `syscw`), counted as stage 1's bench does: it
counts syscalls, not WAL writes nor fsyncs, which are only inferred from it
below. One run, Tarantool 3.9.0, the machine of stage 1's numbers (a VM of
5 vCPUs shared with other jobs, its disk 95% full); client and broker on
the same machine. The fsync rows are noisy: in another run, minutes before,
`put, 64 producers` with `fsync` gave 585 msg/s.

| Scenario | write: msg/s | p50 / p99 µs | msg/syscall | fsync: msg/s | p50 / p99 µs | msg/syscall |
|---|---|---|---|---|---|---|
| put, 1 producer | 3198 | 253 / 1111 | 0.51 | 234 | 1674 / 53891 | 0.50 |
| put, 64 producers | 20000 | 2613 / 10859 | 1.00 | 188 | 317448 / 488090 | 0.97 |
| take + ack, 1 consumer | 1623 | 545 / 1641 | 0.25 | 84 | 3787 / 72973 | 0.25 |
| take + ack, 64 consumers | 3632 | 16431 / 34490 | 0.50 | 227 | 184601 / 525810 | 0.48 |
| end to end, 1 in flight | 698 | 719 / 3860 | 0.18 | 202 | 2437 / 6916 | 0.17 |

Transactions aborted by a conflict: 0 in both modes.

What they say (measured: rates, latencies, messages per write syscall,
conflicts; everything about WAL writes and fsyncs is inferred):

* A message goes through three transactions, PUT, TAKE and ACK. Alone, a
  transaction comes with 2 write syscalls of the WAL thread, as in stage 1
  (one producer: 0.5 message per syscall; one consumer: 0.25 pair per
  syscall, 4 syscalls for its 2 transactions). If every WAL write takes 2
  syscalls whatever it holds, a lone transaction is a WAL write of its own,
  and, with `fsync`, an fsync of its own by Tarantool's design.
* With 64 producers or 64 consumers, the syscalls per message halved, with
  `write` and `fsync` alike: by the same inference, about 2 transactions
  went into a WAL write. With `write`, 64 producers reached 6 times the rate
  of one and 64 consumers 2.2 times; with `fsync`, little or nothing was
  gained over the network here.
* 64 consumers gained less than 64 producers: each message takes them two
  round trips and two transactions. Inference, not measured apart: the
  client process, one thread for all the fibers, is a large part of that
  limit; in a run of 64 fibers calling `queue.handle()` in the broker's own
  process (no network), TAKE + ACK reached about 10000 messages per second.
* No transaction conflicted, with 64 consumers of one queue either: a TAKE
  does not yield between its read and the prepare of its commit, so it
  prepares its claim before any other TAKE reads, and the next one, at
  `read-committed`, skips it. Conflicts need a yield inside the
  transaction; the tests inject one to check what happens then.
* The client process, single-threaded, is part of every number.

### HA: ha_bench.lua

```sh
tt run ../examples/broker/ha_bench.lua [DIR [SECONDS]]   # in broker/, built as above
```

It makes a directory of its own (a new one with a unique name under `DIR`,
an existing directory, or a temporary one of `$TMPDIR`) and removes that
one alone at the end. It runs the publishes of stage 1's bench for
`SECONDS` each (2 by default), from one client process over TCP with
100-byte payloads, against two setups, each instance a process of its own
on this machine, `wal.mode: write`:

* `single`: one instance, the spaces asynchronous, no replica (stage 1);
* `quorum`: three instances of `config-ha.yaml`'s kind, election
  `candidate`, the spaces synchronous, quorum 2; the client connects to all
  three with `immediate = true`.

The client speaks CURVE as a principal of every right, which the bench
puts on the leader over iproto. The numbers below were measured at stage
3, before CURVE and the checks of the principal (stage 4) were added; they
are not measured again here.

A failed request fails the bench, and every wait has a bound. Rates are
messages per second, latencies per call (per batch for the batches; end to
end, from before the PUBLISH to the FETCH that returned the message). One
run, Tarantool 3.9.0, the machine of stage 1's numbers: a VM of 5 vCPUs
(AMD EPYC 7R43) shared with other jobs, its disk 96% full. The three
instances and the client run on that one machine and talk over loopback:
no network latency, and the replicas compete with the leader and the
client for the CPUs. Expect noise.

| Scenario | single: msg/s | p50 / p99 µs | quorum: msg/s | p50 / p99 µs | quorum / single |
|---|---|---|---|---|---|
| publish, 1 publisher | 3565 | 251 / 669 | 1382 | 674 / 1459 | 0.39 |
| publish, 64 publishers, 1 partition | 7855 | 7072 / 24524 | 1789 | 34525 / 50163 | 0.23 |
| publish, 64 publishers, 64 partitions | 18350 | 2757 / 11994 | 8302 | 6189 / 25227 | 0.45 |
| publish, batches of 100, 1 publisher | 65409 | 1409 / 3188 | 36287 | 2575 / 5774 | 0.55 |
| end to end, 1 producer, 1 consumer | 3077 | 389 / 1430 | 903 | 1218 / 3526 | 0.29 |

What they say (measured: rates and latencies; what a commit waits for is
inferred from them and from how Tarantool commits a synchronous
transaction, not measured apart):

* The quorum adds about 420 µs to a lone publish (p50 251 to 674 µs). By
  inference, that is the round trip of a synchronous commit: the leader's
  WAL write, the relay to a replica, the replica's WAL write, its ack, and
  the CONFIRM the leader writes to its WAL in turn, on three processes
  sharing five vCPUs.
* One partition suffers most (0.23 of the rate): its latch is held from
  the choice of the offset until the commit returns, now through the whole
  round trip, so its publishes commit one at a time: 1789 msg/s is one
  commit per 560 µs, about the latency of a lone publish.
* Concurrent commits to different partitions keep more of the rate (0.45):
  by inference their transactions share WAL writes and acks, as the stage 1
  bench saw for WAL writes alone.
* Batching does not depend on timing: one round trip for 100 messages keeps
  0.55 of the rate, 36 times the rate of single publishes to one partition.
* End to end adds the visibility point: FETCH returns a message only once
  it is confirmed, so the consumer sees it after the whole round trip, not
  after the leader's WAL write alone.
* On machines apart, every round trip also pays the network latency
  between the leader and the fastest replica, which loopback hides here.

### Flow control: flow_bench.lua

```sh
tt run ../examples/broker/flow_bench.lua [DIR [SECONDS]]   # in broker/, built as above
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

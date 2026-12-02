# HA: a replicaset with leader election and synchronous replication

Stage 3 of the broker example (#8, #12): the streams of [stage 1](README.md)
and the queues of [stage 2](README-queues.md) on a Tarantool 3 replicaset of
three instances. One of them, the leader elected by Raft, takes every
request; each transaction is committed only once a quorum of the replicaset
has it; a leader that stops being the leader stops delivering and
acknowledging. CURVE and the principals of [stage 4](README.md) (#13) work
as on one instance: the instances share the broker's key, and the
principals are replicated with the rest.

| File | |
|---|---|
| `ha.lua` | the role `ha`: the checks of the leader around every request that the broker serves (fencing, `broker.fence`), the codes of a failed commit, the schema on a new leader |
| `config-ha.yaml` | three instances, election, quorum 2, the roles `broker`, `queue`, `ha` and `zmq.role` |
| `ha_bench.lua` | the bench: the cost of the quorum |
| `../../test/broker_ha_test.lua` | the tests: a cluster of three luatest instances per test |

`broker.lua`, `queue.lua` and `authz.lua` change in a few places only:
their spaces are `is_sync` when the role `ha` is in the config, a failed
commit gets the codes below, the fibers that serve the broker's sockets ask
`ha` before they handle a request and before they send its reply, and the
background fibers (retention, expiry) run on the writable instance only.
`client.lua` takes several endpoints and sends a request again after
`NOT_LEADER`.

## Running it

From the root of the checkout, `tt package build`, then from
`examples/broker`, one per terminal, with the broker's CURVE secret key in
the environment of each (README.md, Running it, makes the keys):

```sh
export BROKER_SECRET_KEY=...
tt run --name broker-a --config config-ha.yaml
tt run --name broker-b --config config-ha.yaml
tt run --name broker-c --config config-ha.yaml
```

The data of each goes to `var/lib/<name>/`. Once two of them are up, they
elect a leader, which makes the schema and opens its endpoint (one of
`tcp://127.0.0.1:5591` to `5593`). Principals are put on the leader with
`authz.put()`, as in README.md. A client connects to all three:

```lua
-- tt run, in examples/broker
local client = require('client')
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

## What the config requires

The role `ha` refuses to start without these (each is in `config-ha.yaml`).
It checks them at every apply, and again before it grants serving and on
every request. An apply whose config is refused closes the fence until an
apply that is accepted: nothing started under an earlier config (a setup
that runs again, the `box.status` watcher) can open it. A change at
runtime that breaks one closes the fence at the next request or status
event; put right, the next status event opens it again. The test refuses
a reapply with a short `txn_synchro_timeout` while a failed setup waits to
run again, and checks that neither a status event nor that run opens the
fence, that a corrected apply does, and that the same change at runtime
closes it again:

* `database.use_mvcc_engine: true`: FETCH and the delivery of a TAKE read
  at `read-confirmed`.
* `replication.failover: election` (an `election_mode` other than `off`):
  the leader is chosen by Raft, whose votes go only to an instance whose
  vclock is not behind the voter's.
* `compat.replication_synchro_timeout: new`: under the old behaviour a
  leader rolls a transaction back by itself when the quorum does not come
  within `replication.synchro_timeout`, while a new leader may still
  confirm it (Tarantool says so in `txn_limbo.c`: it "breaks Raft
  guarantees"); a `NOT_COMMITTED` would then be false.
* `database.txn_synchro_timeout` of a day or more: under the new behaviour
  a commit that waits longer returns an error while its transaction stays
  in the synchronous queue, to be confirmed or rolled back later, and the
  broker answers `INTERNAL` with `unknown = true`. A long timeout makes
  that rare, but it is a finite wait, not a confirmation: what is pending
  stays unknown until it is confirmed or rolled back. Its latches are
  released by then, so a retry would meet the pending write: every request
  whose reply rests on a dedup key or a state (PUBLISH, PUBLISH_BATCH, PUT,
  ACK, COMMIT, SEEK, CURSOR) reads at `read-confirmed`, whatever the global
  `txn_isolation`, and one that meets a pending write of its keys gets
  `PENDING` with `unknown = true` (below), never `ok` or `duplicate`.

`replication.synchro_quorum: 2` of three instances: one may be down and the
broker writes on. `replication.election_fencing_mode: strict`: a leader
that loses the quorum resigns within `2 * replication.timeout`, before
another one can be elected (Tarantool's design; not measured here).

## Wire protocol

That of stages 1, 2 and 4, with three more codes:

| `code` | |
|---|---|
| `NOT_LEADER` | this instance is not the writable leader, or not yet serving (a new replicaset whose quorum has not joined). Without `unknown`, the request was refused before it was handled: nothing was done. With `unknown = true`, the instance stopped being the leader while it handled the request, which may have been done (it was, if it was a write that committed: the instance replies `NOT_LEADER` instead of `ok`; it may be, if its reply already said the outcome was unknown, as the `INTERNAL` of a commit that stopped waiting: the `NOT_LEADER` keeps the `unknown`). FETCH and CURSOR never have `unknown` |
| `NOT_COMMITTED` | the transaction was rolled back, for good: by the PROMOTE of a new leader that did not have it, or a WAL write that failed. Nothing of the request is done, on any instance; it can be sent again |
| `PENDING` | always with `unknown = true`: the request met a write of the same keys whose commit is still going on (a commit that stopped waiting for the quorum, above), maybe an earlier attempt of this very request. Nothing of this attempt is done; that write may yet be confirmed or rolled back, so the outcome of the request is unknown until then. Sent again later, the request gets the original outcome (`duplicate = true`) or is done anew |

`client.lua` sends a request again, the same frame, after a `NOT_LEADER`,
`backoff` seconds later (0.1 by default), as an attempt of its own (it
counts in `retries`). The call takes the replies to all its attempts until
it ends: a late reply to an earlier attempt, one that comes during the
backoff or before a resend, is the reply, and nothing more is sent (the
test: attempt 1 answered late by one instance, attempt 2 refused by the
other, the late `ok` during the backoff). When it gives up, the error has
`unknown = true` if any attempt got no reply or a `NOT_LEADER` with
`unknown`.

## Guarantees

They hold while a quorum (2) of the three instances is up and connected;
without one, nothing is committed: requests wait (below).

**`ok` only after a successful synchronous commit.** Every space of the
broker and the queues is synchronous: `broker_messages` (the payloads and
the dedup keys), `broker_partitions`, `broker_cursors`, `broker_acks`,
`broker_queue` (the queue, the claims, ACKs and the DLQ) and
`broker_principals` (the keys and rights of stage 4). A reply `ok` to a
request that writes (PUBLISH, PUBLISH_BATCH, COMMIT, SEEK, PUT, TAKE, ACK,
NACK) is sent after `box.commit()` returned success, that is once the
transaction is in the WAL of the quorum and confirmed. A confirmed
transaction is kept by every later leader: Raft elects only an instance
whose vclock is not behind that of a quorum of voters, and the quorum of the
commit and that of the votes overlap. A reply `ok` that writes nothing
rests on confirmed data alone: a duplicate PUBLISH or PUT finds its key at
`read-confirmed`, under the latch of the producer; a COMMIT below the
cursor, or CURSOR, reads the cursor at `read-confirmed`, under the latch of
the group; the duplicate of an ACK is read at `read-confirmed`. Whatever
the global `txn_isolation`: the broker sets it on these transactions. The
test detaches a PUBLISH, a PUBLISH_BATCH, a PUT, an ACK and a COMMIT from
the quorum (a short `txn_synchro_timeout`, a global `read-committed`),
retries them while the quorum is gone (each gets `PENDING`), brings the
quorum back, and retries them again (each gets its original outcome).

**A failed commit is never `ok`.** A commit that fails gets an error with a
stable code, never `ok`: `NOT_COMMITTED` when its transaction was rolled
back (above), `NOT_LEADER` when the instance could not write. A leader that
loses its quorum keeps its commits waiting (they hold their handlers and
latches) until the quorum comes back, which confirms them, or a new leader
takes over, whose PROMOTE confirms those it has and rolls back the rest.
The outcome is unknown to a client that gets an error with
`unknown = true`, and to it alone: `TIMEOUT` (it gave up waiting) or
`CLOSED` (its socket closed or its context ended) after a send that
succeeded, `NOT_LEADER` with `unknown` (above), the `INTERNAL` of a commit
that stopped waiting for the quorum, and `PENDING`. A request sent again
with the same ids then tells it (below), once the write is confirmed or
rolled back.

**Delivered data is confirmed data.** FETCH reads at `read-confirmed`: a
message whose commit waits for the quorum is not returned, on the leader or
anywhere. TAKE claims at `read-committed`, which sees the claims of other
TAKEs still committing and skips them (at `read-confirmed` every
concurrent TAKE would claim the same first message and all but one would
conflict, for as long as a quorum round trip). Its claim is committed after
any transaction it read from (the synchronous queue confirms in order and
rolls back a transaction with all those after it), and then the fencing
reads the claimed row again at `read-confirmed`: the message is delivered
only if the claim is confirmed under its token and its deadline has not
passed; otherwise the reply has no message, and the message comes back
after its visibility timeout. The test holds a PUBLISH, a PUT and a TAKE
of that PUT waiting for a quorum that is gone, makes another instance the
leader, and checks that none of them is answered `ok` or delivered, on the
old leader or the new one.

**Fencing: the old leader stops delivering and acknowledging.** The check
is `box.info.ro == false and box.info.synchro.queue.owner == box.info.id`:
writable, and the owner of the synchronous queue, which a new leader takes
with its PROMOTE. The fibers of the broker that serve its sockets have
`ha` make it when a request comes (`broker.fence.admit`: a request to an
instance that is not the serving leader gets `NOT_LEADER` and is not
handled) and again after the operation (`broker.fence.release`), right
before they send the reply, which they do at once with a send that does
not wait: nothing yields between that check and the send. That bounds what the instance decides, not what the peer gets: the
send, the network and the client come after the check, so a reply that
passed it can reach the client after the leadership changed (below), or
never. A failed check replies `NOT_LEADER` in place of the reply,
delivery (FETCH, TAKE) and acknowledgement (PUBLISH, PUT, COMMIT, ACK...)
alike. The check is one for the request, the reply and a push
(`ineligible()` of `ha.lua`). A lost leadership, or (for what may write)
fewer instances registered than the quorum, refuses only that operation,
and the next one is checked again; the instance stops serving only when
a runtime prerequisite is lost (below), or by the hook `ha.on_change` of
zmq.role on `rw -> ro`: a local flag, set again only when the instance
is the leader again (the hook on `ro -> rw`, or a `box.status`
event in which it is) and its schema is ready (below). The test holds a
FETCH, a COMMIT and a PUBLISH on the leader after their work, makes another
instance the leader, checks that the old one is read-only with its listener
still open (the tests listen on every instance, `when: any`, below), and
releases them: each gets `NOT_LEADER`, over CURVE.

What the check cannot know: it is the instance's own view, not a lease. A
leader cut off from the others learns of a new leader when its PROMOTE
reaches it, or resigns by election fencing; until then it still passes the
check. Such a leader commits nothing (no quorum), so it acknowledges no
write and delivers no TAKE; but it can still answer a FETCH with confirmed
messages, missing the newer ones of the new leader (a stale read, never an
unconfirmed message), and a reply that passed the check just before the
PROMOTE arrived goes out. A message that the old leader delivered by TAKE
before the change is confirmed: its token is valid on the new leader.

**`when: rw` is not fencing.** zmq.role opens the broker's listener on the
leader only, so clients find it; but it learns of `rw -> ro` after the
instance changed. As the broker serves its sockets itself (stage 4), the
role then closes the listener at once: the requests in progress on it are
still fenced (their replies would be `NOT_LEADER`), but those replies are
dropped with the socket, and their clients time out with `unknown = true`.
The tests listen on every instance (`when: any`) to read those replies;
an instance that is not the leader then refuses every request with
`NOT_LEADER`, and a client sends it again to another. On `ro -> rw` the
hook makes the schema first (the apply of the roles `broker` and `queue`:
on an empty replicaset no instance is writable at the first apply), then
the listener opens.

**A leader serves once its schema is ready.** "Schema ready" is kept apart
from "leader": the setup of the hook is verified (the six spaces, their
indexes, `is_sync` on each) before the instance serves. A setup that fails
or is incomplete runs again, with a backoff from 50 ms doubled up to 1 s,
while the instance is writable, by one scheduler that takes the newest
accepted config at each run (a setup that fails under a newer one resets
its backoff; a test fails two in a row and checks that the leader serves
within the bound once the fault goes); until it is done, requests get
`NOT_LEADER`. A `box.status` event serves again only an instance whose
schema is ready and still complete; otherwise it starts the setup again.
The test fails the setup of a new leader partway (one space left not
synchronous), calls the callback of the watcher with no new `ro -> rw`,
checks that the leader does not serve, then lets the setup succeed and
checks that it does.

**Activation: the role `ha` added to a broker that serves.** A live
activation (a config reload that adds the role `ha` to the instances of a
broker that already serves, its spaces asynchronous) is supported, with a
cutover. The first thing the role does, before anything that yields or
changes the schema, is close its fence: from then on every request gets
`NOT_LEADER` without `unknown` (nothing written; the leader's message says
its HA setup is not done), and it stays so if the setup fails. The
requests already in flight end first: the setup waits for them, 10 s at
most (or fails and runs again), before it makes the spaces synchronous.
The fence is read when a reply is sent, not when its request came, so a
request in flight is fenced too: it may have committed on an asynchronous
space, and gets `NOT_LEADER` with `unknown = true`; a retry after the
cutover gets its original outcome. Once the setup is done and verified,
the leader serves again, every write synchronous. Any reload of the role
passes through the same cutover. The tests hold the setup of an
activation and check that a write to the endpoint that is open already
gets `NOT_LEADER`, then that it succeeds, synchronous, once the setup is
done; and hold a PUBLISH before its commit while the activation starts:
the activation waits for it, the PUBLISH gets `NOT_LEADER` with
`unknown`, and its retry gets its offset with `duplicate = true`.

**A new replicaset serves once its quorum has joined.** The first
instance of a new replicaset becomes its leader before the others join. A
synchronous commit of it would wait for a quorum that does not exist yet,
and the joins of the others would wait behind that commit in the
synchronous queue, for good (the bench met it). So the fencing refuses
requests, with `NOT_LEADER` and a message that says why, while the
replicaset has registered fewer instances than `box.info.synchro.quorum`.

**Clients.** They connect to the endpoints of every instance, with the
socket option `immediate = true`: ZeroMQ queues a message only to a
connection that is complete, so nothing waits in a queue for an instance
that does not listen (a replica), and the DEALER sends to the leader. What
`immediate` does not do: it does not choose the leader (a DEALER sends to
any instance it is connected to, so for a while to the old leader and the
new one in turn, and the old one answers `NOT_LEADER`); it does not drop a
live connection to an old leader that still listens; and it says nothing of
a request already sent, whose reply may never come. Worse, it loses
replies: libzmq ends the pipe of an `immediate` connection without delay
when the connection goes (`session_base.cpp`, `terminate (false)`), and the
replies it received that the application has not read yet go with it. An
old leader closes its listener on its demotion (above), so replies can be
lost: the client times out, with `unknown = true` (the tests met it, and
use a client without `immediate` where they read the replies of the old
leader). So a request sent again after a failover, with the same ids,
is the normal path:

* PUBLISH, PUBLISH_BATCH and PUT with the same `(producer_id, seq)`: the
  original offset or msg_id with `duplicate = true` if the first attempt
  committed, a new one if it did not; `PENDING` while the first attempt
  waits for its commit. Never two, within the limits of stages 1 and 2:
  as long as the message is kept (stream retention for a PUBLISH,
  `acked_retention` after its ACK for a PUT; a retry after that publishes
  or puts it again), and as long as the producer does not reuse a seq for
  another message (`SEQ_CONFLICT`). The test holds a PUBLISH on the leader
  after its commit, changes the leader, and the client's retry gets the
  original offset; another runs four publishers through two changes of
  the leader and checks that every message has one offset.
* COMMIT and SEEK to the same offset: idempotent, as in stage 1, with its
  limit: a SEEK sent again after other COMMITs of the group (a late retry)
  moves the cursor back again.
* ACK with the same token: `duplicate = true` if the first one committed,
  as long as the message is kept (`acked_retention`); after that, a retry
  reads as `STALE_TOKEN`.
  TAKE: a message may have been claimed for no one (`NOT_LEADER` with
  `unknown`, or no reply); it comes back after its visibility timeout. The
  test holds a TAKE on the leader after its claim, changes the leader: the
  TAKE gets `NOT_LEADER`, a TAKE to the old leader after the change is
  refused, and the message is taken on the new leader after its timeout.

**What does not change across a failover.** Offsets of a partition stay
contiguous, in commit order: the new leader starts from the confirmed
`next` of the partition, and a transaction of the old leader that it did not
have is rolled back, never confirmed later. The latches are local to an
instance, but the old leader can no longer commit, so the dedup and the
cursor rules hold across the change.

What stage 3 does not give: reads from replicas; a lease, so stale FETCH
replies from a cut-off old leader for up to its fencing time; deadlines of
the visibility timeout that are independent of the clocks (they are wall
clock times of the leader that took the message, compared with the clock
of the leader of the moment); progress without a quorum (two instances
down: every write waits, and the fiber that serves it with it, until one is
back). Not tested: real network partitions (the tests
cut the replication with `box.cfg` and turn election fencing off on the
old leader to keep it the leader without a quorum), `wal.mode: fsync`, and
crashes during an election.

## Bench

```sh
tt run examples/broker/ha_bench.lua [DIR [SECONDS]]    # from the root of the checkout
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

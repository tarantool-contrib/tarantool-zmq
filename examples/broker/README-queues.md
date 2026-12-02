# Queues: delivery tokens, a visibility timeout and a DLQ

Stage 2 of the broker example (#8, #11): work queues next to the streams of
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
| `queue.lua` | the queues: a Tarantool 3 role (schema, policies, expiry fiber) and the handler of the queue requests |
| `queue_client.lua` | a client: the queue requests over a client of `client.lua` |
| `queue_bench.lua` | the bench |
| `../../test/broker_queue_test.lua` | the tests |

`config.yaml` runs the role `queue` with `broker`. The broker serves the
socket; while the role `queue` runs, the broker routes the requests below
to `queue.handle(request, meta)` (`broker.route()`) and answers any
other one itself, so streams and queues share the endpoint, its fibers and
its principals.

```lua
-- tt run, in examples/broker, with the broker of config.yaml running and
-- a principal of these keys with the rights {queues = {produce = {'jobs'},
-- consume = {'jobs'}}} (README.md, Running it)
local queue_client = require('queue_client')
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
  queue:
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
with one wrong value leaves the policies in force as they were. TAKE
copies the policy of the queue into the row: the deadline (from
`visibility_timeout`), `max_attempts` and `acked_retention` of a delivery
are those of the moment it was taken, so a policy change applies to the
deliveries that start after it, and a delivery out at the time ends, is
moved to the DLQ or is kept after its ACK by the policy it was taken
under. The role refuses
`wal.mode: none` and, as `broker`, needs `database.use_mvcc_engine`.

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

```sh
tt run examples/broker/queue_bench.lua [DIR [SECONDS]]   # from the root of the checkout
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
over NULL (no encryption; [README.md, Bench](README.md#bench) measures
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

# durableq

**A job queue in one SQLite file that is built never to lose a job, even when
workers are killed mid-job, with a test harness that kills real worker
processes to check it.**

durableq gives you the delivery model of Amazon SQS (at-least-once delivery,
visibility timeouts, dead-letter queues, FIFO groups) without running a
server: the whole queue is one SQLite database file. On top of that it adds
fencing tokens, so a worker that froze and woke up late cannot acknowledge a
job that now belongs to someone else. About 3,900 lines of Python, **no
runtime dependencies** (standard library only).

[![CI](https://github.com/IamSaketKukatkar/durableq/actions/workflows/ci.yml/badge.svg)](https://github.com/IamSaketKukatkar/durableq/actions/workflows/ci.yml)

## Why this exists

Almost every backend has work it does later: send the email, resize the
image, charge the card, call the slow API. The usual first version is a
database table with a `status` column and a loop that picks up rows. It works
until a worker crashes half-way through a job, and then the row says
"processing" forever. Or two workers pick the same row. Or a worker hangs for
a minute, another worker takes over its job, and then the first one wakes up
and marks it finished while the second is still running it.

These bugs are all about timing, so "it worked when I tried it" means
nothing. This project has two halves:

1. **Build it**: a queue where every state change is one database
   transaction, a crashed worker's job comes back by itself, and a stale
   worker is refused.
2. **Break it and check it**: start real worker processes, hard-kill them and
   freeze them at random while they work, then check from what the workers
   wrote down that no job was lost, no stale worker was believed, and no two
   workers validly held the same job at once. To prove the checks are not
   just saying "fine" to everything, the project ships three deliberate bugs
   and shows the harness catching each one.

## Quick start

```bash
pip install -e .                  # Python 3.11+, nothing else needed
```

Write a handler. It is a plain function that takes the job:

```python
# handlers.py
def send_email(job):
    to = job.payload["to"]
    if "@" not in to:
        raise ValueError(f"not an email address: {to!r}")
    print(f"sent {job.payload.get('subject')!r} to {to}")
```

```bash
# add jobs (the payload is JSON)
durableq enqueue -q emails '{"to": "ada@example.com", "subject": "Welcome"}' --key welcome-ada
durableq enqueue -q emails '{"to": "bob@example.com"}' --delay 3600 --priority 5

# run them with 4 worker processes; Ctrl-C stops cleanly
durableq worker handlers:send_email -q emails --concurrency 4

# look at the queue
durableq stats
durableq peek -q emails
durableq dead list -q emails          # jobs that failed every attempt, with the error
durableq dead retry -q emails --all

# torture test and benchmark (these use their own temporary database)
durableq chaos                        # real processes, killed and frozen
durableq chaos --sim --seeds 1000     # fast deterministic simulation
durableq bench
```

Or use it as a library:

```python
from durableq import Queue, StaleLeaseError

q = Queue("jobs.db")
q.enqueue("emails", {"to": "ada@example.com"}, idempotency_key="welcome-ada")

job = q.claim("emails", worker="worker-1", lease=30)  # None if nothing is due
try:
    send(job.payload)
    q.ack(job)  # refused with StaleLeaseError if the job is no longer ours
except StaleLeaseError:
    pass  # another worker owns it now; nothing to do
except Exception as exc:
    q.nack(job, str(exc))  # retried later with backoff, or dead-lettered
```

The database file defaults to `./durableq.db`; change it with `--db PATH` or
the `DURABLEQ_DB` environment variable. Every command accepts `--json`.

## A real run

Run on 24 Dec 2026 with the `handlers.py` above (output trimmed to the
interesting lines; log lines shortened):

```
$ durableq enqueue -q emails '{"to": "ada@example.com", "subject": "Welcome"}' --key welcome-ada
enqueued job 1 on queue emails
$ durableq enqueue -q emails '{"to": "ada@example.com", "subject": "Welcome"}' --key welcome-ada
job 1 already exists for key 'welcome-ada'; nothing added
$ durableq enqueue -q emails '{"to": "not-an-address", "subject": "Hi"}' --max-attempts 2
enqueued job 2 on queue emails
$ durableq enqueue -q emails '{"to": "bob@example.com", "subject": "Report"}' --priority 5
enqueued job 3 on queue emails
$ durableq stats
queue   depth  delayed  in-flight  oldest  dead  done
emails  3      0        0          1.4s    0     0

$ durableq worker handlers:send_email -q emails --concurrency 2 --exit-when-empty --retry-base 0.5
{"ts": "...41.512+00:00", "event": "job_claimed", "worker": "93921-w1", "queue": "emails", "job": 3, "fence": 1, "attempt": 1, ...}
{"ts": "...41.512+00:00", "event": "job_succeeded", "worker": "93921-w1", "queue": "emails", "job": 3, "fence": 1, "attempt": 1, "duration_ms": 0.1}
{"ts": "...41.513+00:00", "event": "job_succeeded", "worker": "93921-w1", "queue": "emails", "job": 1, "fence": 2, "attempt": 1, "duration_ms": 0.1}
{"ts": "...41.515+00:00", "event": "job_failed", "worker": "93921-w1", "queue": "emails", "job": 2, "fence": 3, "attempt": 1, "error": "ValueError: not an email address: 'not-an-address' (handlers.py:4 in send_email)", "duration_ms": 0.0, "next_state": "ready", "retry_in": 0.317}
{"ts": "...41.892+00:00", "event": "job_failed", "worker": "93921-w2", "queue": "emails", "job": 2, "fence": 4, "attempt": 2, "error": "ValueError: not an email address: 'not-an-address' (handlers.py:4 in send_email)", "duration_ms": 0.1, "next_state": "dead", "retry_in": null}
sent 'Report' to bob@example.com
sent 'Welcome' to ada@example.com

$ durableq stats
queue   depth  delayed  in-flight  oldest  dead  done
emails  0      0        0          -       1     2
$ durableq dead list -q emails
id  pri  attempts  died      group  payload                                    last error
2   0    2/2       0.8s ago  -      {"to": "not-an-address", "subject": "Hi"}  ValueError: not an email address: 'not-an-address' (handlers.py:4 in …
```

Things to notice: the second enqueue with the same key was a no-op; the
priority-5 job ran first; the bad job was retried after a backoff, by a
different worker, with a higher fencing token (3, then 4), and then moved to
the dead-letter queue with the error that killed it.

## Real results

All numbers below come from runs on **24 Dec 2026**, on a **MacBook with an
Apple M5 (10 cores), macOS 26.6, Python 3.12.16, SQLite 3.55.0**. The raw
output of every run is in [`docs/results/`](docs/results/), and
[`scripts/reproduce.sh`](scripts/reproduce.sh) re-runs all of it.

### 1. Correctness: kill the workers, then check the books

**Headline: 40 runs with real worker processes, 60,000 jobs, 1,999 workers
hard-killed and 952 frozen past their lease while working. Zero jobs lost,
zero stale acks accepted, zero overlapping leases, zero FIFO-order
violations. 585 jobs (0.99%) ran twice, every one traced to a worker that
was killed, frozen, or had reported its own heartbeats being held up.**

How a run works: a fresh database gets 1,500 jobs (about 40% in FIFO groups,
2% "poison" jobs that always fail, 8% that fail once or twice first, 3% long
jobs that last about one lease). Six real worker processes run the normal
worker loop with a 1-second lease. Their handler sleeps a few milliseconds,
appends one line to a ledger file (that line stands in for "sent the email"),
sleeps again, returns. Meanwhile, on average every 0.3 s, the harness picks a
random worker and either kills it with `Process.kill()` (SIGKILL) and starts a
replacement, or freezes it with SIGSTOP for 1.3 to 2.5 lease times. When all
jobs are finished, the checker reads the ledgers, the fault log and the final
table and tests seven invariants:

| invariant | meaning |
|---|---|
| completed | every job ended `done` with its side effect in the ledger, or dead-lettered; none missing, none stuck |
| dead-letter | jobs in the dead-letter queue really used all their attempts and carry an error; every poison job is there |
| stale-ack | no ack was accepted from a worker holding an out-of-date fencing token |
| lease-overlap | no two workers held a valid lease on the same job at the same time |
| fifo-group | within a group, jobs ran one at a time and in enqueue order |
| duplicates | a job's side effect happened twice only if its first worker was killed, frozen, or reported that its own heartbeats were held up |
| idempotent-enqueue | enqueueing every job twice with the same key created exactly one row each |

The same workload and checker also run in a **deterministic simulation**: one
process, a fake clock, simulated workers, but the real queue code and real
SQL. It is over a hundred times faster and any failing seed replays exactly.

| harness | build | runs | jobs | hard kills | freezes | runs that broke an invariant | which |
|---|---|---|---|---|---|---|---|
| real processes (SIGKILL + SIGSTOP) | **correct** | 40 | 60,000 | 1,999 | 952 | **0** | |
| real processes (portable freeze, as on Windows) | **correct** | 5 | 7,500 | 298 | 118 | **0** | |
| real processes | bug: claim-no-txn | 10 | 15,000 | 516 | 247 | 10 of 10 | lease-overlap 10, fifo-group 10, stale-ack 8, duplicates 8 |
| real processes | bug: ack-no-fence | 10 | 15,000 | 488 | 232 | 10 of 10 | stale-ack 10, fifo-group 7 |
| real processes | bug: lease-never-expires | 10 | 15,000 | 532 | 252 | 10 of 10 | completed 10 |
| simulation | **correct** | 10,000 | 1,200,000 | 110,217 | 82,154 | **0** | |
| simulation | bug: claim-no-txn | 2,000 | 240,000 | 24,205 | 18,101 | 2,000 of 2,000 | lease-overlap 2,000, fifo-group 1,942, duplicates 1,611, stale-ack 23 |
| simulation | bug: ack-no-fence | 2,000 | 240,000 | 21,770 | 16,092 | 651 of 2,000 | stale-ack 651, fifo-group 249 |
| simulation | bug: lease-never-expires | 2,000 | 240,000 | 52,939 | 36,719 | 1,999 of 2,000 | completed 1,999 |

In total the real-process harness killed 3,833 worker processes and froze
1,801 across 75 runs. The 40 correct-build runs took 17 minutes; the 10,000
simulated seeds took 3 minutes on 9 processes.

The three planted bugs (switched on by a hidden `--bug` flag):

* **claim-no-txn**: `claim` chooses a job in one step and leases it in
  another, with no transaction around the two. Two workers pick the same job.
* **ack-no-fence**: `ack` checks that the job is leased, but not that the
  caller's fencing token is the current one.
* **lease-never-expires**: an expired lease is never taken over, so a job
  whose worker died stays "in progress" forever.

What the numbers say, honestly:

* **The correct build never broke an invariant**: 0 of 45 real runs, 0 of
  10,000 simulated seeds.
* **Duplicates are real and expected.** In the 40 main runs, 585 jobs had
  their side effect happen twice: 528 because the worker was killed after
  doing the work but before its ack was saved, 55 because a frozen worker
  woke up and finished a job that had already been given to someone else,
  and 2 because a worker that nobody had touched lost its lease anyway (its
  heartbeat was held up, most likely waiting for a database lock that a
  frozen process was holding; the worker logged the stall itself). That is
  0.99% of jobs under a fault every 0.3 s; with no faults it is zero (there
  is a test for that). This is what "at-least-once" means, and why
  handlers must be safe to run twice (see "Writing handlers").
* **Fencing did real work.** The queue refused 379 acks and 27 nacks from
  workers whose job had been handed to someone else. 51 side effects arrived
  from frozen workers after a newer token had already written; a downstream
  system that checks the token would have dropped exactly those.
* **Not every bug is caught every time.** `ack-no-fence` only shows when a
  frozen worker wakes up while its replacement is still running the same job.
  The simulation, with 120 short jobs per seed, caught it in 651 of 2,000
  seeds (33%); the longer real runs caught it in 10 of 10 this time (9 of 10
  in an earlier campaign). A bug needing an even rarer coincidence could get
  through. Zero violations is evidence, not
  proof.
* **A healthy job can be dead-lettered by bad luck.** It happened to one job
  in the 1.2 million simulated ones (and to none of the 60,000 real ones):
  all 12 of its deliveries were hit by a kill or a freeze. That is the
  documented rule (a delivery counts as an attempt even if the worker dies),
  the job is in the dead-letter queue with its error, and `durableq dead
  retry` brings it back. It is not a lost job, but it is the price of
  counting attempts at claim time.
* The workers' own heartbeat threads reported 505 stalls of more than 0.3
  leases in the 40 main runs (a worker frozen by the harness reports one
  when it wakes up).
* An earlier campaign with the same settings, run while the laptop was
  heavily loaded by other work (load average 25 to 45 on 10 cores), also
  ended with 0 violations in 45 runs; its output was replaced by this one
  after I tightened the heartbeat timing, so only this campaign is in
  `docs/results/`.

A caught bug looks like this (real output):

```
$ durableq chaos --sim --seed 1 --seeds 1 --bug ack-no-fence
mode: simulation   PLANTED BUG: ack-no-fence
runs: 1   jobs: 120   deliveries: 146   workers per run: 4   lease: 1 s
faults: 4 hard kills, 7 pauses longer than the lease
finished: 118 done, 2 dead-lettered (0 of them only because faults used up every attempt)
duplicate runs: 3 (2.54% of done jobs): 2 after a kill, 1 after a pause, 0 after the worker's heartbeat thread was starved
stale acks refused by the fencing check: 1   stale side effects a fenced resource would drop: 0
RESULT: 1 of 1 runs broke an invariant: stale-ack (1 run)
first: seed 1, stale-ack, job 46: ack from w6 with token 79 was accepted although token 117 had been issued
$ echo $?
1
```

#### What the harness found in my own code

The first time the real-process harness ran, every job finished and then the
run hung forever. The stop signal shared between the processes was a
`multiprocessing.Event`. An `Event` guards its flag with a lock, and one
worker had been SIGKILLed at the exact moment it held that lock inside
`is_set()`. The lock was never released, so every other process blocked on
it. I had recreated, in my own test tooling, the very failure the project is
about: a lock whose holder died.

The fix is `durableq.worker.Flag`: one byte of shared memory with no lock,
which cannot block. The production worker pool used the same `Event` and had
the same latent bug (an operator's `kill -9` on one worker could have frozen
a whole pool on shutdown), so it now uses `Flag` too.

### 2. Performance: one writer is the ceiling

`durableq bench`, 20,000 small jobs (124-byte JSON payload), fresh database
each time, worker processes started with `spawn`. SQLite settings:
`journal_mode=WAL`, `busy_timeout=5000 ms`, `wal_autocheckpoint=1000` pages,
4 KiB pages, and `synchronous` as shown.

**Enqueue, one producer:**

| synchronous | jobs per transaction | jobs/s |
|---|---|---|
| NORMAL | 1 | 24,734 |
| FULL (the default) | 1 | 14,463 |
| NORMAL | 100 (`enqueue_many`) | 128,718 |
| FULL + `fullfsync` (really flush the drive on macOS) | 1 | 254 |

**End to end** (jobs pre-loaded, then W processes claim and ack as fast as
they can; latency is the time one `claim()` or `ack()` call took, including
waiting for the write lock):

| synchronous | handler time | workers | jobs/s | claim p50 | claim p99 | ack p50 | ack p99 |
|---|---|---|---|---|---|---|---|
| NORMAL | 0 ms | 1 | 10,076 | 0.055 ms | 0.090 ms | 0.030 ms | 0.055 ms |
| NORMAL | 0 ms | 4 | 9,846 | 0.055 ms | 0.105 ms | 0.030 ms | 0.063 ms |
| NORMAL | 0 ms | 8 | 9,541 | 0.055 ms | 0.137 ms | 0.030 ms | 0.073 ms |
| FULL | 0 ms | 1 | 6,458 | 0.087 ms | 0.122 ms | 0.060 ms | 0.086 ms |
| FULL | 0 ms | 4 | 6,209 | 0.088 ms | 0.129 ms | 0.060 ms | 0.087 ms |
| FULL | 0 ms | 8 | 6,199 | 0.088 ms | 0.129 ms | 0.060 ms | 0.088 ms |
| NORMAL | 5 ms | 1 | 140 | 0.215 ms | 0.355 ms | 0.128 ms | 0.245 ms |
| NORMAL | 5 ms | 4 | 530 | 0.243 ms | 1.830 ms | 0.159 ms | 4.725 ms |
| NORMAL | 5 ms | 8 | 817 | 0.253 ms | 4.773 ms | 0.274 ms | 27.194 ms |

These were taken on an otherwise idle laptop (1-minute load average 1.1 to
1.3, recorded in each output file). The numbers depend heavily on that:
earlier the same day, with other CPU-heavy jobs running (load above 40), the
single-worker NORMAL figure was about 2,300 jobs/s instead of 10,076. Only
the idle run's raw output is kept in `docs/results/`. One run, no repeats,
so treat small differences between rows as noise.

What the tables say:

* **Adding workers does not make the queue itself faster.** With a handler
  that does nothing, 1, 4 and 8 workers all manage about 10,000 jobs/s with
  NORMAL and about 6,300 with FULL (slightly fewer with more workers): every
  claim and every ack is a write, and SQLite runs one write at a time. The
  median claim stays at 0.055 ms; the p99 creeps from 0.09 to 0.14 ms as
  workers wait their turn for the lock.
* **Adding workers helps when the handler is the slow part**, which is the
  normal case. With a 5 ms handler: 140, 530, 817 jobs/s for 1, 4, 8 workers.
  The tail grows, though: ack p99 reaches 27 ms with 8 workers. As far as I
  understand SQLite's busy handler, a writer that finds the lock taken
  retries after short sleeps rather than being woken the moment it frees, so
  an unlucky writer can wait several rounds.
* **Durability costs what it costs.** `FULL` syncs on every commit and was
  about 40% slower than `NORMAL` here. On macOS a normal fsync does not force
  the drive to flush its cache; with `fullfsync` on, which does, enqueue
  drops to 254 jobs/s. That last number is what "every acknowledged job
  survives a power cut" really costs on this laptop's SSD. Batching
  (`enqueue_many`, 100 jobs per commit) gets most of it back.

**Where a single SQLite file stops scaling, compared with SQS or Kafka:**

* *One writer.* Around ten thousand claim+ack cycles per second in total, however
  many workers or cores you add. SQS and Kafka spread writes over many
  servers and partitions.
* *One machine.* SQLite's WAL mode needs every process on the same host (its
  documentation says it does not work over a network filesystem). Workers on
  other machines cannot share the queue. SQS is reached over the network from
  anywhere.
* *No replication.* If the disk dies, the queue is gone. The hosted systems
  keep several copies.
* *Different shape from Kafka.* Kafka is an append-only log that consumers
  read by position, which is why it can be so fast and can replay history;
  per-message ack, delay, retry with backoff and dead-lettering are things you
  build on top. durableq (like SQS) tracks every job individually, which is
  slower but is exactly what a job queue needs.

So: durableq fits "one server, a few thousand jobs a second, must
survive crashes, and I do not want to run another service". Past that, use
the real thing. (The SQS and Kafka points are from their documentation and
general knowledge of how they are built; I did not benchmark either.)

## How it works

A job is one row in a `jobs` table, always in exactly one of four states:

```
ready ──claim──▶ leased ──ack──▶ done
  ▲                │
  │                ├─nack, attempts left──▶ ready (after a backoff delay)
  │                └─nack, none left─────▶ dead  (the dead-letter queue)
  └─lease ran out──┘
```

1. **Enqueue** inserts a `ready` row. With `--key`, a unique index on
   `(queue, idempotency_key)` makes a second enqueue of the same key a no-op
   that returns the first job's id.
2. **Claim** runs in one `BEGIN IMMEDIATE` transaction: pick the best job
   that is due (highest priority, then oldest), add 1 to a global counter,
   and mark the row `leased` with that counter value (the **fencing token**),
   the worker's name and an expiry time (the **lease**, SQS calls it the
   visibility timeout). SQLite allows one writer at a time, so two workers
   can never pick the same row.
3. **While the handler runs**, a background thread extends the lease every
   third of the lease time (a **heartbeat**).
4. **Ack** marks the job `done`, but only `WHERE id = ? AND fence = ? AND
   state = 'leased'`. If the token does not match, the job has been handed to
   someone else since, and the ack is refused.
5. **Nack** (the handler raised) puts the job back to `ready` after
   `base * 2^(attempt-1)` seconds, capped, times a random factor between 0.5
   and 1.0. The random part (jitter) stops a crowd of failed jobs from all
   retrying at the same instant. After `--max-attempts` deliveries the job
   moves to `dead` with its last error.
6. **A worker dies.** Nothing needs to notice. Its heartbeats stop, the lease
   runs out, and the next claim by any worker finds the expired lease and
   takes the job over with a new, higher token. If that was the job's last
   allowed attempt, it is dead-lettered instead.
7. **FIFO groups.** A job with `--group G` can only be claimed if no earlier
   job of group G is still unfinished. That gives "in order" and "one at a
   time" with a single extra condition in the claim query.

`durableq worker --concurrency N` starts N separate processes. On Ctrl-C they
finish the job in hand (up to `--grace` seconds, then the job is released back
to the queue without using up an attempt). With `--timeout`, a handler that
runs too long has its job nacked and its process ended and replaced; ending
the process is the only reliable way to stop runaway code in Python.

## Why fencing tokens matter

A lease on its own has a hole. A worker cannot know that it still holds the
lease at the moment it acts. Martin Kleppmann's post
["How to do distributed locking"](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)
walks through it: a client takes a lease, then stops for a while (he uses a
stop-the-world garbage collection pause as the example), the lease expires
without the client noticing, a second client takes it, and then the first
client wakes up and writes as if nothing had happened.

His fix, in the section "Making the lock safe with fencing": every time the
lock is granted, hand out a number that only goes up, and have the storage
side reject any write that carries a number lower than one it has already
seen. In his example client 1 gets token 33 and pauses; client 2 gets 34 and
writes; when client 1 wakes up and writes with 33, the storage rejects it.

In durableq:

* the "lock service" is `claim`: each claim increments a counter in the same
  transaction and stores it on the job;
* the "storage" is the jobs table: `ack`, `nack`, `heartbeat` and `release`
  only succeed if the token still matches.

Note that the check does not look at the clock at all. A worker whose lease
ran out but whose job nobody else took may still ack it (that saves a
pointless second run). The token, not the time, decides who owns the job.

**What this does not protect:** side effects *outside* the queue. A frozen
worker that wakes up can still send its email or write to another database
before its ack is refused. To close that hole the way Kleppmann describes,
pass `job.fence` to the system you write to and have it reject old tokens.
The chaos checker counts these late writes so you can see they are real (the
"stale side effects" figure in the results above).

## Writing handlers: at-least-once means "make it safe to run twice"

durableq never loses a job, but it can deliver a job more than once. If a
worker sends the email and is killed before its ack is saved, the queue
cannot tell that from "killed before sending", so it delivers again. The SQS
documentation says the same about its own queues: because of the
at-least-once delivery model there is "no absolute guarantee" against a second
delivery. In the chaos runs above you can see the real rate.

So a handler must be **idempotent**: running it twice has the same effect as
running it once. Usual ways:

* use `job.id` (or a business key like the order number) as a deduplication
  key in the system you write to: `INSERT ... ON CONFLICT DO NOTHING`;
* write absolute values, not changes: `SET status = 'paid'` rather than
  `balance = balance - 10`;
* pass the job id as the idempotency key of the API you call, if it has one.

## Design decisions and trade-offs

* **SQLite, not a server.** No daemon to run, one file to back up, real
  transactions. The price is one writer at a time and one machine (see
  "Limitations").
* **WAL mode.** Readers do not block the writer and the writer does not block
  readers, so `stats` and idle polling never wait behind a worker. WAL needs
  all processes on the same host.
* **`BEGIN IMMEDIATE` everywhere.** A default transaction starts as a reader
  and can fail with `SQLITE_BUSY` when it tries to become a writer. Taking
  the write lock at the start means "busy" can only happen at the first
  statement, where waiting (5 s busy timeout) and retrying (5 times, with
  jitter) is always safe.
* **`synchronous=FULL` by default.** An enqueue that returned is on disk.
  `--synchronous normal` is faster and still safe against process crashes;
  only a power cut or OS crash can lose the last few transactions. On macOS a
  normal fsync does not force the drive's cache out; the `fullfsync` option
  does and is much slower (the benchmark shows the difference).
* **Lazy expiry.** No reaper process. An expired lease is just a row that the
  next claim is allowed to take. One less moving part to crash.
* **Attempts are counted at claim time**, like the SQS receive count. A job
  that kills its worker every time still runs out of attempts and reaches the
  dead-letter queue instead of crash-looping forever.
* **JSON payloads with a size cap (256 KiB), never pickle.** A payload is
  data. Nothing in the queue can make a worker import or run anything; the
  only code a worker runs is the `module:function` the operator typed.
* **Finished jobs are kept** until `durableq prune --older-than SECONDS`.
  That is what makes idempotency keys work for longer than one run, and it
  gives you a history. Partial indexes keep finished rows out of the hot
  path.
* **Worker processes, not threads.** Real parallelism for CPU-bound handlers,
  a crash in one handler cannot corrupt another, and a runaway handler can be
  ended for real.
* **A lock-free stop flag.** The pool's stop signal is one byte of shared
  memory (`Flag`), not a `multiprocessing.Event`. The chaos harness found out
  why the hard way: see "What the harness found in my own code".

## Commands

| command | what it does |
|---|---|
| `enqueue [PAYLOAD\|-] [--payload-file F] [--delay S] [--priority N] [--key K] [--group G] [--max-attempts N] [--every S]` | add a job; `-` reads JSON from stdin; `--every` makes it recurring |
| `worker MODULE:FUNCTION [--concurrency N] [--lease S] [--timeout S] [--grace S] [--exit-when-empty] [--max-jobs N]` | run jobs until Ctrl-C |
| `stats [--queue Q]` | depth, delayed, in-flight, age of the oldest waiting job, dead and done counts |
| `peek [--limit N]` | the next jobs in claim order, without taking them |
| `dead list \| retry [IDS\|--all] \| purge [IDS\|--all]` | inspect and repair the dead-letter queue |
| `prune --older-than S` | delete finished jobs older than S seconds |
| `chaos [--runs N] [--jobs N] [--workers N] [--sim --seeds N]` | the torture test |
| `bench [--jobs N] [--workers 1,4,8] [--work-ms 0,5]` | throughput and latency |

All take `--db PATH` (except `chaos` and `bench`, which use a temporary
database), `--queue NAME` where it applies, and `--json`.

### Exit codes

| code | meaning |
|---|---|
| 0 | success |
| 1 | the operation failed: chaos found a violation, the database is missing, unreadable or stayed locked, a job id was not found |
| 2 | usage error: bad flag value, payload that is not JSON or too large, bad handler path |
| 130 | interrupted with Ctrl-C (for `worker`: after a clean shutdown) |

Errors are one plain line on stderr, never a traceback.

## Limitations (honest)

* **One duplicate I cannot yet explain.** The real-process check says every
  duplicate run must follow a kill, a freeze, or a late heartbeat that the
  worker itself reported. With a 1 second lease on a heavily loaded machine,
  one run broke that rule: once on a shared CI runner, and once in 30 runs
  on my laptop with 12 processes hogging the CPU. The job ran a second time
  with a newer fencing token, so a fenced resource would still refuse the
  stale write. My guess is a claim that committed slowly and used up most of
  its lease before the worker saw the job, but I have not caught it with a
  full log, so that is a guess. The CI smoke run now uses a 3 second lease.
* **At-least-once, not exactly-once.** A job can run twice (about 1% did
  under constant faults). Handlers must be idempotent.
* **One writer, one machine, no replication.** See the end of "Performance".
  Throughput does not grow with workers, the database cannot live on a
  network filesystem, and a lost disk is a lost queue.
* **Fencing protects the queue's own state only.** A frozen worker that wakes
  up can still perform its side effect on another system before its ack is
  refused, unless that system checks `job.fence` too.
* **Polling, not push.** An idle worker checks for work with a wait that
  doubles from 20 ms up to `--poll` (1 s by default), so a job enqueued on an
  idle queue can wait up to that long. SQS offers long polling instead.
* **Leases use one machine's wall clock.** If the clock jumps forward, leases
  expire early and more jobs run twice (never lost, and fencing still stops
  stale acks). If it jumps back, a dead worker's jobs take longer to return.
* **Attempts count deliveries, not failures.** A healthy job whose workers
  keep getting killed can reach the dead-letter queue (it happened to 1 of
  1.2 million jobs in the simulation). `dead retry` brings it back.
* **A dead-lettered job lets its FIFO group move on**, which breaks strict
  order for that one job. The SQS documentation warns about the same thing.
  A failing job also blocks its whole group while it backs off.
* **Claim cost grows with what it has to step over.** A FIFO group with a
  very long backlog, or very many delayed high-priority jobs, makes each
  claim scan more index entries. `stats` scans the whole table. Fine for
  backlogs in the hundreds of thousands; not tuned beyond that.
* **Smaller feature set than SQS.** No batch receive, no long polling, no
  per-queue settings stored in the database (the worker chooses the lease),
  no message expiry (a job waits forever), no access control, and recurring
  jobs are "N seconds after the last run finished", not cron expressions.
* **A handler timeout ends the whole worker process.** That is deliberate
  (it is the only reliable way to stop Python code), but anything else the
  process held in memory is lost. Used as a library inside your own process,
  `Worker` can only nack a timed-out job; it cannot stop the handler.
* **Finished jobs stay until pruned**, and SQLite does not give disk space
  back without a `VACUUM`.
* **The chaos results are evidence, not proof.** They cover the schedules
  that happened to be tried. One planted bug was caught in only a third of
  simulated seeds. A model checker that tries every interleaving of a small
  model would be the next step; I have not done that.
* **Tested where I could run it.** The full chaos campaign ran on macOS only.
  CI runs the test suite and a small chaos run on Linux and Windows (macOS
  runs were local), but Windows has no SIGSTOP, so there the freeze is a cooperative one inside
  the handler (it cannot land in the middle of a database transaction).
* **Benchmarks are one run on one laptop**, not repeated, and they move a
  lot with whatever else the machine is doing.

## Sources

Read on 24 Dec 2026; all of these URLs loaded.

* Amazon SQS Developer Guide, "Amazon SQS visibility timeout":
  <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html>
  (30-second default, messages reappearing when not deleted in time,
  at-least-once delivery, heartbeats to extend the timeout, FIFO groups being
  held back while one message is in flight, the ~120,000 in-flight limit).
* Amazon SQS Developer Guide, "Using dead-letter queues in Amazon SQS":
  <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html>
  (`maxReceiveCount`, redrive, and the warning that a dead-letter queue breaks
  strict order in a FIFO queue).
* Amazon SQS Developer Guide, "FIFO queue delivery logic in Amazon SQS":
  <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-understanding-logic.html>
  (message group ids: strict order within a group, parallelism across groups).
* SQLite, "Write-Ahead Logging": <https://www.sqlite.org/wal.html>
  (one writer at a time, readers and writers not blocking each other, same
  host only, checkpoints, what `synchronous=NORMAL` gives up, when
  `SQLITE_BUSY` can still happen).
* SQLite, "Transaction" (`BEGIN DEFERRED | IMMEDIATE | EXCLUSIVE`):
  <https://www.sqlite.org/lang_transaction.html>
* Martin Kleppmann, "How to do distributed locking" (8 Feb 2016):
  <https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html>
  (the paused-client scenario and fencing tokens).

## Project layout

```
durableq/
  queue.py      the queue: every state change, one transaction each
  schema.py     tables, indexes, numbered migrations, schema_version table
  worker.py     worker loop, heartbeat/timeout thread, process pool, Flag
  errors.py     exceptions (one plain-English line each)
  cli.py        argparse commands, exit codes
  workload.py   the test jobs shared by the simulation and the chaos harness
  checker.py    the seven invariants, checked from ledgers after a run
  sim.py        deterministic single-process simulation with a fake clock
  chaos.py      real worker processes, killed and frozen
  bench.py      enqueue and end-to-end benchmarks
  examples.py   tiny handlers (echo, fail, sleep) for trying things out
tests/          291 tests
docs/WALKTHROUGH.md   every file explained, plus interview questions
docs/results/         raw output of every run quoted above
scripts/reproduce.sh  re-runs all of it
```

## Running the tests

```bash
python -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/pytest -q                  # everything (about a minute)
.venv/bin/pytest -q -m "not procs"   # skip tests that start real processes (a few seconds)
.venv/bin/ruff check . && .venv/bin/ruff format --check .
.venv/bin/bandit -r durableq -ll && .venv/bin/pip-audit
```

The tests cover empty, huge, unicode and emoji payloads, Windows paths and
CRLF files, a byte-order mark, malformed and foreign database files, a
read-only database, missing folders, invalid values for every numeric flag,
eight threads and four processes fighting over one queue, a process killed
while holding the write lock, a version-1 database being upgraded, and each
planted bug being caught. Nothing touches the network.

## License

MIT. See [LICENSE](LICENSE).

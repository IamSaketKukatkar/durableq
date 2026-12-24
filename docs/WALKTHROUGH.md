# Walkthrough

How durableq works, file by file, in the order a job travels through it,
followed by likely interview questions with honest answers.

## The big picture

```
producer ──enqueue──┐
                    ▼
              ┌───────────┐   claim (lease + fencing token)   ┌──────────┐
              │ queue.py  │ ────────────────────────────────▶ │ worker.py│──▶ your handler
              │ one SQLite│ ◀──────────────────────────────── │          │
              │ file, WAL │   heartbeat / ack / nack (token)  └──────────┘
              └───────────┘
                    ▲
   schema.py (tables, migrations)        cli.py (commands)      bench.py (speed)

tests of the promises:
   workload.py ─▶ sim.py   (fake clock, one process, seeded)  ─┐
              └─▶ chaos.py (real processes, real kills)       ─┴─▶ checker.py
```

A job is always in exactly one of four states:

```
ready ──claim──▶ leased ──ack──▶ done
  ▲                │
  │                ├─nack, attempts left──▶ ready (after a backoff delay)
  │                └─nack, none left─────▶ dead  (the dead-letter queue)
  └─lease ran out──┘  (nothing moves the row; the next claim just sees an
                       expired lease and takes the job over)
```

The most important design choice: **a crashed worker needs no cleanup.** Nobody
has to notice that it died. It simply stops extending its lease, and when the
lease runs out the job is claimable again. Everything else in the project
exists to make that one idea safe.

## 1. `errors.py`: one exception per kind of failure

* `QueueError` is the base class. Its message is always one plain line, so
  the CLI can print it as is.
* `UsageError` (and `PayloadError`): the caller passed something that can
  never work. Exit code 2.
* `SchemaError`: the file is not a durableq database, or comes from a newer
  version.
* `QueueBusyError`: another process held the write lock for too long.
* `StaleLeaseError`: the fencing token is out of date. This is not a bug to
  be fixed; it is the queue correctly telling a worker "this job is not yours
  any more".

## 2. `schema.py`: tables and migrations

* `MIGRATIONS` is a list of numbered steps. Step 1 creates the `jobs` table,
  a one-row `meta` table that holds the fencing counter, and the indexes.
  Step 2 adds a `repeat_every` column for recurring jobs. A released step is
  never edited; a change is a new step.
* The `schema_version` table records which steps this file has seen.
* `migrate()` runs inside one write transaction and **re-reads the version
  inside it**. If eight processes open a brand-new file at once, one gets the
  write lock and migrates; the others wait, then see there is nothing left to
  do. (`test_many_threads_opening_a_brand_new_file_migrate_it_exactly_once`.)
* It refuses a file with a newer version than it knows, and refuses to create
  its tables inside some other application's SQLite database.
* The indexes are *partial* (`WHERE state = 'ready'`, `WHERE state =
  'leased'`). Finished jobs drop out of them, so the index the claim query
  walks stays as small as the backlog, however many jobs are done.
* A unique partial index on `(queue, idempotency_key)` means the database
  itself refuses a duplicate key, even if the Python code had a bug.

## 3. `queue.py`: every state change, one transaction each

This is the core. `Queue` is a handle on one database file.

**Connections.** Each thread gets its own SQLite connection
(`threading.local`). Each connection is set to WAL mode, the chosen
`synchronous` level, and a 5-second busy timeout. If the process id changes
(a fork), a fresh connection is opened, because a SQLite connection must never
be shared across a fork.

**`_tx(fn)`** runs `fn` inside `BEGIN IMMEDIATE ... COMMIT`.

* `BEGIN IMMEDIATE` takes the write lock at the start. A plain `BEGIN` starts
  as a reader and tries to upgrade at its first write; if someone else wrote
  in between, that upgrade fails with `SQLITE_BUSY` and waiting does not
  help. Taking the lock up front means the only place we can be told "busy"
  is the very first statement, where waiting and retrying is safe.
* If the lock is still held after the busy timeout, `_tx` sleeps a little
  (with jitter), and retries, up to 5 times, then raises `QueueBusyError`.
* If `fn` raises, the transaction is rolled back. A state change either
  fully happens or does not happen at all.

**`enqueue`** validates everything first (queue name, numbers, key lengths),
turns the payload into compact JSON text, checks its size in bytes, then
inserts one row. With an idempotency key it first looks for an existing row
with that key and, if found, returns that job's id with `created=False`.

**`claim`** is the heart:

1. A cheap read without the write lock: is there anything that could be
   claimed? If not, return `None`. This stops idle workers polling an empty
   queue from queueing up behind real writers.
2. Inside a write transaction, read the clock (reading it *under the lock*
   means timestamps follow commit order).
3. `_pick`: find the best `ready` job that is due, and the oldest `leased`
   job whose lease has expired. Both queries skip a job if an earlier job in
   its FIFO group is still unfinished. An expired job that has already used
   all its attempts is moved to the dead-letter queue instead.
4. `_grant`: add 1 to the fencing counter, and write the job as `leased` with
   that token, the worker's name, `attempts + 1`, and the expiry time.

Because all of this is one transaction and SQLite allows one writer at a time,
two workers can never pick the same job.

**`heartbeat`, `ack`, `nack`, `release`** all carry the job's fencing token
and all use the same condition: `WHERE id = ? AND fence = ? AND state =
'leased'`. If no row matches, the job has been claimed again (or finished)
since this worker got it, and the call raises `StaleLeaseError` without
changing anything.

Note what is *not* in that condition: the clock. A worker whose lease has
expired but whose job nobody else has taken yet may still ack it. That saves
a pointless second run. The token, not the time, decides who owns the job.

**`nack`** sends the job back to `ready` with a delay of
`base * 2^(attempts-1)`, capped, times a random factor between 0.5 and 1.0
(`backoff`). When the attempts are used up it goes to `dead` with the error
text.

**Recurring jobs** (`_after_terminal`): when a job with `repeat_every`
finishes (done or dead), the next copy is inserted *in the same transaction*.
The idempotency key moves to the new row, so the series always has exactly
one live job.

**Planted bugs.** `_test_bug` can switch on one of three deliberate mistakes:
`claim-no-txn` (choose the job and lease it without a transaction around the
two), `ack-no-fence` (ack checks that the job is leased, but not by whom) and
`lease-never-expires` (expired leases are never taken over). They exist only
so the test harness can prove it catches them.

## 4. `worker.py`: running handlers

**`load_handler("package.module:function")`** is the only place user code is
imported, and only from a path the operator typed. The path must match a
strict pattern. Nothing stored in the queue can choose what code runs.

**`Worker.run`** is the loop: claim, run the handler, ack or nack. Any
exception from the handler becomes a nack with a one-line description
(`ValueError: bad input (handlers.py:12 in send)`). `PermanentFailure` goes
straight to the dead-letter queue; `RetryLater(delay)` picks its own delay.
When the queue is empty the wait doubles from 20 ms up to `--poll`.

**The keeper thread** runs beside the handler:

* it wakes up six times per lease and sends a heartbeat whenever a third of
  the lease has passed since the last one, so heartbeats are never more than
  half a lease apart;
* if the heartbeat is refused, it logs `lease_lost` (the handler cannot be
  interrupted, but its ack will be refused later);
* if the handler runs longer than `--timeout`, it nacks the job and, inside a
  pool process, ends the whole process with `os._exit`. A thread cannot be
  stopped from outside in Python, so ending the process is the only way to
  really stop a runaway handler. The pool starts a replacement;
* on shutdown, if the handler has not finished after `--grace` seconds, it
  releases the job (which does not use up an attempt);
* if it notices that it was held up for more than 0.3 of a lease (it did not
  get to run, or a database call took that long), it logs `keeper_stalled`.
  The process was frozen, starved of CPU, or stuck waiting for the write
  lock. Because heartbeats are at most half a lease apart, any delay long
  enough to lose the lease is longer than that and leaves this log line.

A lock makes "the keeper is touching this job" and "the main thread is
finishing this job" mutually exclusive, so a heartbeat can never race an ack.

**`run_pool`** starts N worker processes with the `spawn` method (the same on
Linux, macOS and Windows). The first Ctrl-C sets a stop flag: workers finish
the job in hand and exit. A second Ctrl-C makes them release their jobs
immediately. A worker that dies is restarted; if workers keep dying within
two seconds of starting, the pool gives up instead of spinning.

**`Flag`** is one byte of shared memory with no lock. It replaced
`multiprocessing.Event` after the chaos harness deadlocked: an `Event` guards
its state with a lock, and a process killed while holding that lock leaves
every other process blocked forever. See question 7.

## 5. `workload.py`: the test jobs

`make_workload(rng, n, lease)` produces job descriptions: about 40% in FIFO
groups, 2% poison (always fail, 3 attempts), 8% that fail once or twice
first, 3% long jobs that run for about one lease (so they only survive if
heartbeats work). `enqueue_workload` enqueues every job **twice** with the
same idempotency key and reports a problem if the second one created a row.

## 6. `checker.py`: did the queue keep its promises?

The checker reads, after the run: the workers' ledgers (what each worker saw:
claimed job 7 with token 31 until 12.5, extended it, wrote the side effect,
ack accepted or refused), the fault log (who was killed or frozen, when), and
the final rows of the table. It checks seven things:

| invariant | what it means |
|---|---|
| `completed` | every job ended `done` with at least one side effect in the ledger, or `dead`; nothing is missing or stuck |
| `dead-letter` | dead jobs used all their attempts and carry an error; poison jobs are dead; nothing exceeds its attempt limit |
| `stale-ack` | an accepted ack always carried the newest token ever issued for that job |
| `lease-overlap` | for one job, the time windows in which different workers held a valid lease never overlap |
| `fifo-group` | in a group, leases of different jobs never overlap and job ids never go backwards; side effects (after dropping fenced ones) are in order |
| `duplicates` | a job's side effect happened twice only if the first worker was killed, frozen, or reported that its heartbeat thread was starved |
| `idempotent-enqueue` | enqueueing a key twice never created two rows |

A killed worker loses its last ledger lines. Each check is written so that a
missing line can *hide* a violation but never *invent* one. Example: a
worker's lease window ends at the `finishing` line it writes just *before*
calling ack or nack, not at the result line after, because the result line is
the one a kill can lose.

`stale_writes_fenced` is a count, not a violation: side effects that arrived
with a token older than one already seen in that group. That is a frozen
worker waking up and writing late. A resource that checks fencing tokens
would drop exactly those writes.

## 7. `sim.py`: thousands of runs in seconds

Workers are Python generators. Each `yield` says "wake me after this many
seconds"; a heap orders the wake-ups; `FakeClock` is the time. Killing a
worker means never resuming its generator. Freezing it means resuming it
late. All randomness comes from one seed, so the same seed gives the same
run, byte for byte (`ledger_digest` proves it in a test).

The queue is **not** simulated: every claim and ack goes through the real
`Queue` code and the real SQL, on an in-memory SQLite database with the fake
clock injected. For the `claim-no-txn` bug the simulated worker does the read
and the write as two separate steps so another worker can run in between.

## 8. `chaos.py`: the same thing with real processes

`run_chaos` creates a fresh database in a temp folder, enqueues the workload,
and starts real worker processes running the real `Worker` loop. The handler
sleeps, appends an `effect` line to that worker's ledger file, sleeps again.
Meanwhile the harness picks random workers and either:

* **kills** them with `Process.kill()` (SIGKILL on POSIX, TerminateProcess on
  Windows) and starts a replacement, or
* **freezes** them for 1.3 to 2.5 lease times. On POSIX that is SIGSTOP and
  SIGCONT, a true freeze that can land anywhere, even inside a database
  transaction. Windows has no SIGSTOP, so there the worker freezes itself at a
  checkpoint in the handler and silences its heartbeats ("stall" mode).

When every job is finished (or nothing has moved for 10 leases), it wakes
everything, lets workers finish the job in hand, and runs the checker.

`Ledger` writes each record with one unbuffered `write` call, so a killed
process leaves whole lines or nothing.

## 9. `bench.py`: speed

`bench_enqueue` times one producer. `bench_end_to_end` pre-loads jobs, starts
W processes that claim and ack as fast as they can, and reports jobs per
second plus p50/p99 of the `claim()` and `ack()` calls (nearest-rank
percentiles). With `--work-ms 5` each job also sleeps 5 ms, to show the
common case where the handler, not the queue, is the slow part.

## 10. `cli.py`: the commands

argparse with subcommands. Every numeric flag has a type function that
rejects zero, negatives, NaN and text with a one-line error (exit 2).
`main()` turns `UsageError` into exit 2, other `QueueError`s and SQLite
errors into exit 1, Ctrl-C into 130, never a traceback. Only `enqueue` and
`worker` may create a database file; `stats`, `peek` and the rest refuse a
path that does not exist rather than silently creating an empty queue.

## Interview questions

**1. Is this exactly-once delivery?**

No, and nothing like it can be. It is at-least-once: a job is never lost, but
it can run more than once. Take a worker that charges a card and is killed
before its ack is written. The queue cannot tell "did the work, died before
acking" from "died before doing the work", so it must deliver again. In my
40 real-process runs 585 of 60,000 jobs (0.99%) ran twice, with a kill or
freeze every 0.3 s; every one was traced to a killed, frozen or stalled
worker. The
handler has to be idempotent: use the job id (or a business key) as a
deduplication key downstream, or make the effect naturally repeatable (`SET
status = 'paid'`, not `balance = balance - 10`). SQS standard queues make the
same promise and say so in their documentation.

**2. What is a fencing token, and why is the lease not enough?**

A lease says "this job is yours for 30 seconds". The trouble is that the
worker cannot know for sure that it still holds it. It can be frozen (GC
pause, VM migration, SIGSTOP, laptop lid), sleep past the expiry, wake up,
and carry on believing it owns the job, while another worker has already
taken it. Checking the clock before acting does not help, because the freeze
can happen between the check and the action. This is the argument in Martin
Kleppmann's "How to do distributed locking".

His fix: the lock service hands out a number that only goes up with every
grant, and the thing being protected rejects any request carrying a number
lower than one it has already seen. Here the queue is both: every claim
increments a counter and stores it on the job, and ack / nack / heartbeat
only succeed `WHERE fence = ?`. In the 40 real-process runs the queue
refused 379 stale acks, and with the check removed (`ack-no-fence`) the
harness catches accepted stale acks.

The honest limit: this protects the *queue's* state. If the handler writes
to some other system, a frozen worker can still wake up and write there. To
close that, the handler must pass `job.fence` along and that system must
reject old tokens. The checker counts those late writes
(`stale_writes_fenced`) to show they really happen.

**3. Why `BEGIN IMMEDIATE`? What happens when SQLite says "busy"?**

SQLite allows one writer at a time. A default (deferred) transaction starts
as a reader and upgrades on its first write. If another connection wrote in
between, the upgrade fails with `SQLITE_BUSY` immediately, because the
reader's snapshot is stale and no amount of waiting fixes that. `BEGIN
IMMEDIATE` takes the write lock first, so "busy" can only happen at the
BEGIN, where it just means "someone else is writing, wait". SQLite's busy
timeout waits up to 5 s; if that is not enough I retry the whole transaction
with a jittered sleep, up to 5 times, then raise `QueueBusyError`. Worker
loops treat that as "try again later", never as "the job is gone".

**4. A worker is killed half-way through a job. What happens, step by step?**

Nothing, at first. The row stays `leased` with the dead worker's name. No
more heartbeats arrive. When the lease runs out, the next `claim` from any
worker finds it through the `leased AND lease_expires_at <= now` query,
increments the fencing counter, and takes it over as attempt 2. If the dead
worker had been killed in the middle of a SQLite transaction, SQLite rolls
the half-written transaction back and the lock dies with the process (there
is a test that kills a process holding the write lock). If the job keeps
killing its workers, it reaches `max_attempts` and is dead-lettered with
"lease expired on attempt N of N".

**5. Your chaos run found zero violations. What does that prove?**

It proves nothing about all possible executions. It is evidence about the
schedules that were tried. The best argument that the evidence means
something is that the same harness catches deliberately planted bugs, and
the best argument for humility is how unevenly it catches them:
`claim-no-txn` and `lease-never-expires` fail every run, but
`ack-no-fence` needs a frozen worker to wake up at just the wrong moment: it
was caught in 651 of 2,000 simulated seeds and 10 of 10 real-process runs. A bug that
needs an even rarer coincidence could slip through. The next step up would
be a model checker exploring every interleaving of a small model (TLA+, or
exhaustive scheduling in the simulator), which I have not done.

**6. Where does a single SQLite file stop scaling?**

At one writer. Every claim and every ack is a write transaction, and SQLite
runs them one at a time, so queue throughput is flat no matter how many
workers you add (the benchmark shows it: 10,076, 9,846 and 9,541 jobs per
second with 1, 4 and 8 workers when the handler does nothing). More workers only
help when the handler is the slow part. Everything must live on one machine,
because WAL mode needs shared memory and does not work on network
filesystems. There is no replication, so losing the disk loses the queue.
SQS is a fleet of servers behind an API: no single-writer limit, replicated
across availability zones, visible from any machine. Kafka is a different
shape again: a partitioned, replicated log where consumers track an offset,
which gives far higher throughput and replay, but no per-message ack, delay
or dead-lettering built in. durableq fits the "one box, tens to a few
thousand jobs per second, I want it to survive crashes and I do not want to
run another service" niche.

**7. Did the harness find any bugs you had not planted?**

Yes, in my own harness and worker pool. An early chaos run finished all its
jobs and then hung forever. The stop signal was a `multiprocessing.Event`,
which guards its flag with a lock shared between processes. One worker had
been SIGKILLed at the exact moment it held that lock inside `is_set()`, so
the lock was never released and every other process blocked on it. Killing
processes that share a lock is exactly the scenario the project is about; I
had recreated it by accident in the test tooling. The fix is `Flag`: one byte
of shared memory with no lock, which cannot block. The same class is used by
the production worker pool, which had the same latent bug.

The harness also forced a design decision. A worker can lose its lease
without being killed or frozen by the harness: the machine can be so busy
that its heartbeat thread does not get to run, or a SIGSTOP can land on
another process while that one holds SQLite's write lock, which blocks
everyone's heartbeats. So the keeper thread now notices when it was held up
for more than 0.3 of a lease and logs `keeper_stalled`, and the checker
accepts a duplicate only if the worker that lost the job was killed, frozen,
or reported such a stall itself. In the 45 correct-build runs, 695 of the 697
duplicates were explained by a kill or an injected freeze and 2 by a
self-reported stall.

**8. How do FIFO groups work, and what do they cost?**

A job with a group key can only be claimed if no earlier job (smaller id) in
the same group is still `ready` or `leased`. That one `NOT EXISTS` clause in
the claim query gives both properties: one at a time, and in order. A failed
head job blocks its group during its backoff (strict order means
head-of-line blocking), and if the head is dead-lettered the group moves on,
which breaks strict ordering for that one job; the SQS documentation warns
about the same trade-off. The cost: the claim query has to step over every
blocked job it meets, so one group with a very long backlog makes claims
slower. A separate "group heads" table would fix that; I chose the simpler
query.

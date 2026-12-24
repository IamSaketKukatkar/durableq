"""Many threads and processes on one database file."""

from __future__ import annotations

import multiprocessing
import sqlite3
import threading
import time

import pytest

from durableq import Queue, QueueBusyError
from tests import helpers


def test_eight_threads_never_claim_the_same_job(db_path):
    q = Queue(db_path, synchronous="NORMAL")
    q.enqueue_many("work", list(range(400)))
    seen: list[list[int]] = [[] for _ in range(8)]
    errors: list[BaseException] = []

    def run(slot: int) -> None:
        try:
            while (job := q.claim("work", worker=f"t{slot}")) is not None:
                seen[slot].append(job.id)
                q.ack(job)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    q_stats = q.stats("work")[0]
    q.close()
    assert errors == []
    everything = sorted(i for part in seen for i in part)
    assert everything == list(range(1, 401))  # each job exactly once
    assert q_stats["done"] == 400


def test_concurrent_enqueue_with_the_same_key_creates_one_job(db_path):
    q = Queue(db_path, synchronous="NORMAL")
    results = []
    barrier = threading.Barrier(8)

    def run() -> None:
        barrier.wait(timeout=10)
        for i in range(25):
            results.append(q.enqueue("work", {"n": i}, idempotency_key=f"key-{i}"))

    threads = [threading.Thread(target=run) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(q.list_jobs("work")) == 25
    assert sum(1 for r in results if r.created) == 25
    assert len(results) == 200
    q.close()


def test_writer_waits_for_a_lock_that_is_released_in_time(db_path):
    q = Queue(db_path, busy_timeout=5.0)
    blocker = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
    blocker.execute("BEGIN IMMEDIATE")
    threading.Timer(0.3, lambda: blocker.execute("COMMIT")).start()
    started = time.monotonic()
    assert q.enqueue("work", 1).created  # blocks until the other writer commits
    assert time.monotonic() - started >= 0.2
    blocker.close()
    q.close()


def test_writer_gives_up_with_a_clear_error_when_the_lock_never_frees(db_path):
    q = Queue(db_path, busy_timeout=0.05, busy_retries=2)
    blocker = sqlite3.connect(db_path, isolation_level=None)
    blocker.execute("BEGIN IMMEDIATE")
    try:
        with pytest.raises(QueueBusyError, match="stayed locked"):
            q.enqueue("work", 1)
        # Readers are not blocked by a writer in WAL mode.
        assert q.stats("work")[0]["depth"] == 0
        assert q.pending("work") == 0
    finally:
        blocker.execute("ROLLBACK")
        blocker.close()
    assert q.enqueue("work", 1).created  # and the queue is fine afterwards
    q.close()


def test_failed_transaction_leaves_nothing_behind(q):
    def boom(conn):
        conn.execute(
            "INSERT INTO jobs (queue, payload, available_at, max_attempts, created_at)"
            " VALUES ('work', '1', 0, 5, 0)"
        )
        raise RuntimeError("crash in the middle")

    with pytest.raises(RuntimeError):
        q._tx(boom)
    assert q.list_jobs("work") == []
    assert q.enqueue("work", 2).created  # the connection is usable again


@pytest.mark.procs
def test_four_processes_drain_a_queue_with_each_job_handled_once(db_path):
    q = Queue(db_path, synchronous="NORMAL")
    q.enqueue_many("work", list(range(300)))
    ctx = multiprocessing.get_context("spawn")
    out = ctx.Queue()
    procs = [ctx.Process(target=helpers.drain, args=(db_path, f"p{i}", out)) for i in range(4)]
    for p in procs:
        p.start()
    parts = [out.get(timeout=120) for _ in procs]
    for p in procs:
        p.join(timeout=30)
    assert sorted(i for part in parts for i in part) == list(range(1, 301))
    assert q.stats("work")[0]["done"] == 300
    q.close()


@pytest.mark.procs
def test_process_killed_in_the_middle_of_a_transaction_commits_nothing(db_path):
    q = Queue(db_path)
    q.enqueue("work", "before")
    ctx = multiprocessing.get_context("spawn")
    started = ctx.Queue()
    proc = ctx.Process(target=helpers.hold_open_transaction, args=(db_path, started))
    proc.start()
    assert started.get(timeout=60)
    proc.kill()  # dies holding the write lock, with an uncommitted insert
    proc.join(timeout=30)
    assert q.enqueue("work", "after").created  # the lock died with the process
    assert [j.payload for j in q.list_jobs("work")] == ["before", "after"]
    q.close()

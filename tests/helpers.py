"""Functions that must be importable by name from spawned child processes."""

from __future__ import annotations

import sqlite3
import time

from durableq import Queue


def drain(db: str, name: str, out) -> None:
    """Claim and ack until the queue is empty; report the job ids this process handled."""
    queue = Queue(db, synchronous="NORMAL")
    seen = []
    while True:
        job = queue.claim("work", worker=name, lease=30.0)
        if job is None:
            if queue.pending("work") == 0:
                break
            time.sleep(0.001)
            continue
        seen.append(job.id)
        queue.ack(job)
    queue.close()
    out.put(seen)


def hold_open_transaction(db: str, started) -> None:
    """Begin a write transaction, insert a row, then hang until killed."""
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("BEGIN IMMEDIATE")
    conn.execute(
        "INSERT INTO jobs (queue, payload, available_at, max_attempts, created_at)"
        " VALUES ('work', '\"half-written\"', 0, 5, 0)"
    )
    started.put(True)
    time.sleep(60)


def slow_handler(job) -> None:
    time.sleep(float(job.payload["seconds"]))


def marker_handler(job) -> None:
    """Append the job id to the file named in the payload."""
    with open(job.payload["path"], "a", encoding="utf-8") as handle:
        handle.write(f"{job.id}\n")

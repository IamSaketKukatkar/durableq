"""Benchmarks: how fast is enqueue, and how fast do jobs flow end to end?

Two measurements, both on a fresh database in a temporary folder:

* enqueue: one producer adds N small jobs, one transaction per job, then
  again in batches of 100 jobs per transaction.
* end to end: N jobs are pre-loaded, then W worker processes claim and ack them
  as fast as they can. We report jobs per second and the p50 / p99 time of a
  successful `claim()` call and of the `ack()` that follows; both include
  waiting for SQLite's single write lock. With `work_ms` > 0 each job also
  sleeps that long between claim and ack, which shows how extra workers help
  when the handler is the slow part.
"""

from __future__ import annotations

import json
import multiprocessing
import os
import platform
import shutil
import sqlite3
import sys
import tempfile
import time
from typing import Any

from durableq.queue import Queue
from durableq.worker import Flag

QUEUE = "bench"
PAYLOAD = {"kind": "bench", "to": "user@example.com", "n": 12345, "note": "x" * 64}


def percentile(sorted_values: list[float], pct: float) -> float:
    """Nearest-rank percentile of an already sorted list."""
    if not sorted_values:
        return 0.0
    rank = max(1, -(-len(sorted_values) * pct // 100))  # ceil without floats
    return sorted_values[min(len(sorted_values), int(rank)) - 1]


def load_average() -> float | None:
    """1-minute load average, where the platform has one (not Windows).

    Recorded with every benchmark because a number measured on a busy machine
    means something different from one measured on an idle machine.
    """
    try:
        return round(os.getloadavg()[0], 2)
    except (AttributeError, OSError):
        return None


def machine() -> dict[str, Any]:
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "python": sys.version.split()[0],
        "sqlite": sqlite3.sqlite_version,
    }


def bench_enqueue(
    jobs: int, synchronous: str = "NORMAL", batch: int = 1, fullfsync: bool = False
) -> dict[str, Any]:
    workdir = tempfile.mkdtemp(prefix="durableq-bench-")
    try:
        queue = Queue(os.path.join(workdir, "q.db"), synchronous=synchronous, fullfsync=fullfsync)
        start = time.perf_counter()
        if batch <= 1:
            for _ in range(jobs):
                queue.enqueue(QUEUE, PAYLOAD)
        else:
            for offset in range(0, jobs, batch):
                queue.enqueue_many(QUEUE, [PAYLOAD] * min(batch, jobs - offset))
        seconds = time.perf_counter() - start
        queue.close()
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    return {
        "jobs": jobs,
        "batch": batch,
        "synchronous": synchronous.upper(),
        "fullfsync": fullfsync,
        "seconds": round(seconds, 4),
        "jobs_per_second": round(jobs / seconds, 1),
    }


def _bench_child(
    db: str, synchronous: str, work_ms: float, ready: Any, go: Flag, results: Any
) -> None:
    queue = Queue(db, synchronous=synchronous)
    name = f"bench-{os.getpid()}"
    latencies: list[float] = []
    ack_latencies: list[float] = []
    ready.put(name)
    go.wait(60.0)
    while True:
        t0 = time.perf_counter()
        job = queue.claim(QUEUE, worker=name, lease=60.0)
        t1 = time.perf_counter()
        if job is None:
            if queue.pending(QUEUE) == 0:
                break
            time.sleep(0.0005)
            continue
        latencies.append(t1 - t0)
        if work_ms > 0:
            time.sleep(work_ms / 1000.0)
        t2 = time.perf_counter()
        queue.ack(job)
        ack_latencies.append(time.perf_counter() - t2)
    finished = time.time()
    queue.close()
    results.put((finished, latencies, ack_latencies))


def bench_end_to_end(
    jobs: int, workers: int, synchronous: str = "NORMAL", work_ms: float = 0.0
) -> dict[str, Any]:
    workdir = tempfile.mkdtemp(prefix="durableq-bench-")
    ctx = multiprocessing.get_context("spawn")
    try:
        db = os.path.join(workdir, "q.db")
        queue = Queue(db, synchronous=synchronous)
        for offset in range(0, jobs, 1000):
            queue.enqueue_many(QUEUE, [PAYLOAD] * min(1000, jobs - offset))
        ready, results, go = ctx.Queue(), ctx.Queue(), Flag(ctx)
        procs = [
            ctx.Process(target=_bench_child, args=(db, synchronous, work_ms, ready, go, results))
            for _ in range(workers)
        ]
        for proc in procs:
            proc.start()
        for _ in procs:
            ready.get(timeout=60.0)  # every worker has opened the database
        start = time.time()
        go.set()
        collected = [results.get(timeout=600.0) for _ in procs]
        for proc in procs:
            proc.join(timeout=30.0)
        left = queue.pending(QUEUE)
        queue.close()
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    seconds = max(item[0] for item in collected) - start
    latencies = sorted(value for item in collected for value in item[1])
    acks = sorted(value for item in collected for value in item[2])
    return {
        "jobs": jobs,
        "workers": workers,
        "work_ms": work_ms,
        "synchronous": synchronous.upper(),
        "seconds": round(seconds, 4),
        "jobs_per_second": round(jobs / seconds, 1),
        "claims": len(latencies),
        "claim_p50_ms": round(percentile(latencies, 50) * 1000, 3),
        "claim_p99_ms": round(percentile(latencies, 99) * 1000, 3),
        "claim_max_ms": round(latencies[-1] * 1000, 3) if latencies else 0.0,
        "ack_p50_ms": round(percentile(acks, 50) * 1000, 3),
        "ack_p99_ms": round(percentile(acks, 99) * 1000, 3),
        "unfinished": left,
    }


def run_bench(
    jobs: int, worker_counts: list[int], synchronous: str, work_ms: list[float]
) -> dict[str, Any]:
    load_before = load_average()
    probe_dir = tempfile.mkdtemp(prefix="durableq-bench-")
    try:
        probe = Queue(os.path.join(probe_dir, "q.db"), synchronous=synchronous)
        pragmas = probe.pragmas()
        probe.close()
    finally:
        shutil.rmtree(probe_dir, ignore_errors=True)
    enqueue = [
        bench_enqueue(jobs, "NORMAL", 1),
        bench_enqueue(jobs, "FULL", 1),
        bench_enqueue(jobs, "NORMAL", 100),
    ]
    if sys.platform == "darwin":
        # On macOS a normal fsync does not force the drive to flush; F_FULLFSYNC does.
        enqueue.append(bench_enqueue(min(jobs, 500), "FULL", 1, fullfsync=True))
    end_to_end = [
        bench_end_to_end(jobs if ms == 0 else min(jobs, 4000), count, synchronous, ms)
        for ms in work_ms
        for count in worker_counts
    ]
    return {
        "date": time.strftime("%Y-%m-%d"),
        "machine": machine(),
        "load_average_1m_at_start": load_before,
        "load_average_1m_at_end": load_average(),
        "sqlite_settings": pragmas,
        "payload_bytes": len(json.dumps(PAYLOAD, separators=(",", ":")).encode("utf-8")),
        "enqueue": enqueue,
        "end_to_end": end_to_end,
    }

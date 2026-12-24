"""Chaos harness with real processes: start workers, then kill and freeze them.

Each run:

1. creates a fresh queue database in a temporary folder and enqueues the test
   workload (every job twice, to exercise idempotency keys);
2. starts real worker processes (multiprocessing "spawn", so it behaves the
   same on Linux, macOS and Windows) that run the normal `Worker` loop;
3. while they work, hard-kills random workers with `Process.kill()` and starts
   replacements, and freezes random workers for longer than their lease;
4. waits until every job is finished (or nothing has moved for a long time);
5. hands the workers' ledgers, the fault log and the final table to the checker.

The test handler's "side effect" is one line appended to the worker's ledger
file. It stands in for sending the email or charging the card.

Freezing a process: on POSIX the harness sends SIGSTOP / SIGCONT, a true
freeze that can land anywhere, even inside a database transaction. Windows has
no SIGSTOP, so there the worker freezes itself at a checkpoint in the handler
and silences its heartbeat thread for the same length of time ("stall" mode).
"""

from __future__ import annotations

import json
import multiprocessing
import os
import random
import shutil
import signal
import tempfile
import threading
import time
from dataclasses import dataclass
from typing import Any

from durableq.checker import Fault, check
from durableq.queue import Job, Queue
from durableq.worker import Flag, Worker
from durableq.workload import QUEUE, enqueue_workload, make_workload

HAS_SIGSTOP = hasattr(signal, "SIGSTOP") and hasattr(signal, "SIGCONT")
_EVENT_KINDS = {
    "job_claimed": ("claim", None),
    "heartbeat": ("hb", None),
    "job_finishing": ("finishing", None),
    "job_succeeded": ("ack", True),
    "ack_rejected": ("ack", False),
    "job_failed": ("nack", True),
    "nack_rejected": ("nack", False),
    "lease_lost": ("lost", None),
}


@dataclass
class ChaosConfig:
    jobs: int = 1500
    workers: int = 6
    lease: float = 1.0
    fault_every: float = 0.3  # mean seconds between faults
    kill_share: float = 0.6  # the rest are pauses
    pause_mode: str = "auto"  # auto | sigstop | stall
    stuck_after: float | None = None  # default: 10 leases, at least 10 s
    max_seconds: float | None = None  # hard cap on one run; default 60 s + 0.2 s per job
    bug: str | None = None

    def resolved_pause_mode(self) -> str:
        if self.pause_mode == "auto":
            return "sigstop" if HAS_SIGSTOP else "stall"
        return self.pause_mode


class Ledger:
    """Append-only JSON-lines file. One `write` call per record, never buffered,
    so a record is either fully in the file or not there at all when the
    process is killed."""

    def __init__(self, path: str) -> None:
        self._file = open(path, "ab", buffering=0)  # noqa: SIM115 - lives as long as the worker
        self._lock = threading.Lock()

    def write(self, record: dict[str, Any]) -> None:
        data = (json.dumps(record, separators=(",", ":")) + "\n").encode("utf-8")
        with self._lock:
            self._file.write(data)

    def close(self) -> None:
        self._file.close()


def read_ledgers(folder: str) -> list[dict[str, Any]]:
    """Read every worker's ledger. A torn or garbled line is skipped, not fatal."""
    records: list[dict[str, Any]] = []
    for name in sorted(os.listdir(folder)):
        if not name.endswith(".jsonl"):
            continue
        with open(os.path.join(folder, name), "rb") as handle:
            for raw in handle:
                try:
                    record = json.loads(raw.decode("utf-8"))
                except (ValueError, UnicodeDecodeError):
                    continue
                if isinstance(record, dict) and "k" in record and "w" in record and "t" in record:
                    records.append(record)
    return records


def _chaos_child(
    db: str, worker_id: str, ledger_path: str, lease: float, bug: str | None, stop: Any, stall: Any
) -> None:
    """One worker process: the ordinary Worker loop with a ledger-writing handler."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    ledger = Ledger(ledger_path)
    queue = Queue(db, synchronous="NORMAL", retry_base=0.05, retry_cap=0.4, _test_bug=bug)
    box: dict[str, Worker] = {}

    def freeze_if_asked() -> None:
        if not stall.is_set():
            return
        stall.clear()
        length = lease * 2.0
        now = time.time()
        ledger.write({"k": "stall", "w": worker_id, "t": now, "t0": now, "t1": now + length})
        box["worker"]._hb_gate.clear()  # no heartbeats while "frozen"
        time.sleep(length)
        box["worker"]._hb_gate.set()

    def handler(job: Job) -> None:
        spec = job.payload
        freeze_if_asked()
        time.sleep(spec["work_ms"] / 1000.0)
        if spec["poison"] or job.attempts <= spec["fail_first"]:
            raise RuntimeError("injected failure")
        ledger.write(
            {"k": "effect", "w": worker_id, "t": time.time(), "job": job.id, "fence": job.fence}
        )
        freeze_if_asked()
        time.sleep(spec["post_ms"] / 1000.0)

    def on_event(event: dict[str, Any]) -> None:
        if event["event"] == "keeper_stalled":
            # Self-reported: the heartbeat thread was held up for a large part of a lease.
            t1 = event["t"]
            ledger.write(
                {"k": "starved", "w": worker_id, "t": t1, "t0": t1 - event["gap"], "t1": t1}
            )
            return
        mapped = _EVENT_KINDS.get(event["event"])
        if mapped is None:
            return
        kind, ok = mapped
        record = {
            "k": kind,
            "w": worker_id,
            "t": event["t"],
            "job": event["job"],
            "fence": event["fence"],
        }
        if ok is not None:
            record["ok"] = ok
        if kind == "claim":
            record.update(at=event["at"], until=event["lease_until"])
        elif kind == "hb":
            record["until"] = event["lease_until"]
        ledger.write(record)

    worker = Worker(
        queue, QUEUE, handler, worker_id=worker_id, lease=lease, poll=0.02, on_event=on_event
    )
    box["worker"] = worker
    try:
        worker.run(stop)
    finally:
        queue.close()
        ledger.close()


def run_chaos(seed: int, config: ChaosConfig | None = None) -> dict[str, Any]:
    """One full chaos run. Returns a JSON-friendly summary including the checker's verdict."""
    cfg = config or ChaosConfig()
    mode = cfg.resolved_pause_mode()
    if mode == "sigstop" and not HAS_SIGSTOP:
        raise ValueError("this platform has no SIGSTOP; use pause mode 'stall'")
    rng = random.Random(seed)
    workdir = tempfile.mkdtemp(prefix="durableq-chaos-")
    try:
        return _run(seed, cfg, mode, rng, workdir)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def _run(
    seed: int, cfg: ChaosConfig, mode: str, rng: random.Random, workdir: str
) -> dict[str, Any]:
    db = os.path.join(workdir, "queue.db")
    ledger_dir = os.path.join(workdir, "ledger")
    os.mkdir(ledger_dir)
    queue = Queue(db, synchronous="NORMAL")
    specs, problems = enqueue_workload(queue, make_workload(rng, cfg.jobs, cfg.lease))

    ctx = multiprocessing.get_context("spawn")
    stop = Flag(ctx)  # lock-free: safe to share with processes we are about to kill
    procs: dict[str, Any] = {}
    stalls: dict[str, Any] = {}
    faults: list[Fault] = []
    paused: dict[str, tuple[float, float]] = {}  # worker -> (frozen at, wake at)
    started = 0
    crashes = 0

    def spawn() -> None:
        nonlocal started
        started += 1
        name = f"w{started}"
        stalls[name] = Flag(ctx)
        proc = ctx.Process(
            target=_chaos_child,
            args=(
                db,
                name,
                os.path.join(ledger_dir, f"{name}.jsonl"),
                cfg.lease,
                cfg.bug,
                stop,
                stalls[name],
            ),
            name=f"durableq-chaos-{name}",
        )
        proc.start()
        procs[name] = proc

    def wake(name: str) -> None:
        frozen_at, _due = paused.pop(name)
        os.kill(procs[name].pid, signal.SIGCONT)
        faults.append(Fault("pause", name, frozen_at, time.time()))

    def kill(name: str) -> None:
        proc = procs.pop(name)
        before = time.time()
        proc.kill()  # SIGKILL on POSIX, TerminateProcess on Windows: no cleanup runs
        proc.join(timeout=10.0)
        if name in paused:
            frozen_at, _due = paused.pop(name)
            faults.append(Fault("pause", name, frozen_at, time.time()))
        faults.append(Fault("kill", name, before, time.time()))
        stalls.pop(name, None)
        spawn()

    def freeze(name: str) -> None:
        if mode == "stall":
            stalls[name].set()  # the worker records the actual freeze in its ledger
            return
        if name in paused or len(paused) >= max(1, cfg.workers // 2):
            return
        os.kill(procs[name].pid, signal.SIGSTOP)
        now = time.time()
        paused[name] = (now, now + cfg.lease * rng.uniform(1.3, 2.5))

    stuck_after = cfg.stuck_after if cfg.stuck_after is not None else max(10.0 * cfg.lease, 10.0)
    max_seconds = cfg.max_seconds if cfg.max_seconds is not None else 60.0 + 0.2 * cfg.jobs
    t_start = time.time()
    stuck = False
    try:
        for _ in range(cfg.workers):
            spawn()
        left = cfg.jobs
        progress_at = time.time()
        next_fault = time.time() + rng.expovariate(1.0 / cfg.fault_every)
        while True:
            now = time.time()
            for name in [n for n, (_t0, due) in paused.items() if now >= due]:
                wake(name)
            for name in [n for n, p in procs.items() if not p.is_alive()]:
                crashes += 1  # died without being killed by us: a real bug
                procs.pop(name)
                spawn()
            if crashes > cfg.workers * 3:
                stuck = True  # workers cannot even start; do not respawn forever
                break
            pending = queue.pending(QUEUE)
            if pending != left:
                left, progress_at = pending, now
            if pending == 0:
                break
            if now - progress_at > stuck_after or now - t_start > max_seconds:
                stuck = True
                break
            if now >= next_fault:
                victim = rng.choice(sorted(procs))
                if rng.random() < cfg.kill_share:
                    kill(victim)
                else:
                    freeze(victim)
                next_fault = now + rng.expovariate(1.0 / cfg.fault_every)
            time.sleep(0.02)
        elapsed = time.time() - t_start
    finally:
        # Wake everything and let workers finish the job in hand, so that a
        # worker that was frozen gets to attempt its (stale) write and ack.
        for name in list(paused):
            wake(name)
        stop.set()
        deadline = time.monotonic() + cfg.lease * 5.0 + 10.0
        for proc in procs.values():
            proc.join(timeout=max(0.1, deadline - time.monotonic()))
        for proc in procs.values():
            if proc.is_alive():
                proc.kill()
                proc.join(timeout=10.0)

    final = queue.list_jobs(QUEUE)
    pragmas = queue.pragmas()
    queue.close()
    report = check(specs, read_ledgers(ledger_dir), faults, final, problems)
    stats = report.stats
    return {
        "seed": seed,
        "ok": report.ok and crashes == 0,
        "failed": report.failed_invariants() + (["worker-crash"] if crashes else []),
        "first_violation": report.violations[0].to_dict() if report.violations else None,
        "violations": [v.to_dict() for v in report.violations[:20]],
        "kills": stats["kills"],
        "pauses": stats["pauses"],
        "stats": stats,
        "seconds": round(elapsed, 2),
        "stuck": stuck,
        "workers": cfg.workers,
        "worker_processes_started": started,
        "unexpected_worker_exits": crashes,
        "pause_mode": mode,
        "lease": cfg.lease,
        "bug": cfg.bug,
        "sqlite": pragmas,
    }

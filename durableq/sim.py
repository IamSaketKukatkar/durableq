"""A deterministic, single-process simulation of workers crashing and freezing.

Real time and real processes are slow and never repeat exactly. Here the
workers are small state machines, time is a number we advance by hand, and
every random choice comes from one seed. The same seed always produces the
same run, so a failing seed can be replayed and debugged.

What is real: the queue. Every claim, heartbeat, ack and nack goes through the
same `Queue` code and the same SQL as production, against an in-memory SQLite
database with an injected clock. What is simulated: the worker loop, the
passing of time, and the faults.
"""

from __future__ import annotations

import hashlib
import heapq
import json
import random
from collections.abc import Generator
from dataclasses import dataclass, field
from typing import Any

from durableq.checker import Fault, Report, check
from durableq.errors import StaleLeaseError
from durableq.queue import Job, Queue
from durableq.workload import QUEUE, enqueue_workload, make_workload

Actor = Generator[float, None, None]


class FakeClock:
    """A clock that only moves when the simulator says so."""

    def __init__(self, start: float = 1_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now


@dataclass
class SimConfig:
    jobs: int = 120
    workers: int = 4
    lease: float = 1.0
    poll: float = 0.02
    kill_chance: float = 0.05  # chance that a delivery's worker is killed mid-job
    pause_chance: float = 0.04  # chance that it is frozen for longer than its lease
    fault_every: float = 1.0  # plus: mean seconds between faults at random moments
    kill_share: float = 0.6  # share of those that are kills (the rest are pauses)
    stuck_after: float = 30.0  # give up when nothing finished for this long
    restart_after: float = 0.2
    max_sim_seconds: float = 900.0
    bug: str | None = None


@dataclass
class SimResult:
    seed: int
    report: Report
    kills: int
    pauses: int
    sim_seconds: float
    ledger_digest: str
    ledger: list[dict[str, Any]] = field(default_factory=list, repr=False)

    @property
    def ok(self) -> bool:
        return self.report.ok


@dataclass
class _Worker:
    name: str
    actor: Actor
    alive: bool = True
    freeze_debt: float = 0.0  # seconds of pause still to be served


class Simulation:
    def __init__(self, seed: int, config: SimConfig | None = None) -> None:
        self.seed = seed
        self.cfg = config or SimConfig()
        self.rng = random.Random(seed)
        self.clock = FakeClock()
        self.q = Queue(
            ":memory:",
            clock=self.clock,
            rng=random.Random(seed + 1),
            synchronous="OFF",
            retry_base=0.05,
            retry_cap=0.4,
            _test_bug=self.cfg.bug,
        )
        self.ledger: list[dict[str, Any]] = []
        self.faults: list[Fault] = []
        self._heap: list[tuple[float, int, str, str]] = []
        self._seq = 0
        self._workers: dict[str, _Worker] = {}
        self._spawned = 0

    # ---------------------------------------------------------------- recording

    def _rec(self, kind: str, worker: str, job: Job | None = None, **extra: Any) -> None:
        record: dict[str, Any] = {"k": kind, "w": worker, "t": self.clock.now}
        if job is not None:
            record.update(job=job.id, fence=job.fence)
        record.update(extra)
        self.ledger.append(record)

    # --------------------------------------------------------------- scheduling

    def _push(self, when: float, kind: str, name: str = "") -> None:
        self._seq += 1
        heapq.heappush(self._heap, (when, self._seq, kind, name))

    def _spawn(self) -> None:
        self._spawned += 1
        name = f"w{self._spawned}"
        self._workers[name] = _Worker(name, self._worker(name))
        self._push(self.clock.now, "step", name)

    def _step(self, name: str) -> None:
        worker = self._workers.get(name)
        if worker is None or not worker.alive:
            return
        if worker.freeze_debt > 0:
            # The process was frozen: whatever it was about to do happens late.
            debt, worker.freeze_debt = worker.freeze_debt, 0.0
            self._push(self.clock.now + debt, "step", name)
            return
        try:
            delay = next(worker.actor)
        except StopIteration:
            worker.alive = False
            return
        self._push(self.clock.now + max(delay, 0.0), "step", name)

    def _inject_fault(self) -> None:
        alive = sorted(n for n, w in self._workers.items() if w.alive)
        if not alive:
            return
        name = self.rng.choice(alive)
        now = self.clock.now
        if self.rng.random() < self.cfg.kill_share:
            # A hard kill: the worker simply never takes another step.
            self._die(name)
        else:
            length = self.cfg.lease * self.rng.uniform(1.2, 2.5)
            self._workers[name].freeze_debt += length
            self.faults.append(Fault("pause", name, now, now + length))

    # ------------------------------------------------------------- worker logic

    def _die(self, name: str) -> None:
        self._workers[name].alive = False
        self.faults.append(Fault("kill", name, self.clock.now, self.clock.now))
        self._push(self.clock.now + self.cfg.restart_after, "spawn")

    def _busy(self, name: str, job: Job, seconds: float, state: dict[str, Any]) -> Actor:
        """Spend `seconds` on a job, sending a heartbeat every third of the lease.

        `state["fault"]` may hold a fault planned for this stretch of work:
        ("kill" | "pause", how far into the stretch it strikes).
        """
        beat = self.cfg.lease / 3.0
        fault = state.pop("fault", None)
        strike_at = seconds * fault[1] if fault else None
        spent = 0.0
        while spent < seconds:
            step = min(seconds - spent, beat)
            if strike_at is not None and spent + step >= strike_at:
                yield strike_at - spent
                spent = strike_at
                strike_at = None
                if fault[0] == "kill":
                    self._die(name)
                    state["dead"] = True
                    return
                length = self.cfg.lease * self.rng.uniform(1.2, 2.5)
                self.faults.append(Fault("pause", name, self.clock.now, self.clock.now + length))
                yield length  # frozen: no heartbeats, no progress
                continue
            yield step
            spent += step
            if spent < seconds and not state["lost"]:
                try:
                    until = self.q.heartbeat(job)
                except StaleLeaseError:
                    state["lost"] = True
                    self._rec("lost", name, job)
                else:
                    self._rec("hb", name, job, until=until)

    def _plan_fault(self) -> tuple[int, tuple[str, float]] | None:
        """Decide whether this delivery is hit, and in which half of the handler."""
        roll = self.rng.random()
        if roll < self.cfg.kill_chance:
            kind = "kill"
        elif roll < self.cfg.kill_chance + self.cfg.pause_chance:
            kind = "pause"
        else:
            return None
        return self.rng.randrange(2), (kind, self.rng.random())

    def _worker(self, name: str) -> Actor:
        q, cfg = self.q, self.cfg
        while True:
            if cfg.bug == "claim-no-txn":
                # The planted bug reads and writes in two separate steps, so
                # another worker can run in between.
                candidate = q._bug_claim_read(QUEUE)
                job = None
                if candidate is not None:
                    yield self.rng.uniform(0.0001, 0.003)
                    job = q._bug_claim_write(candidate, worker=name, lease=cfg.lease)
            else:
                job = q.claim(QUEUE, worker=name, lease=cfg.lease)
            if job is None:
                yield cfg.poll * self.rng.uniform(0.5, 1.5)
                continue
            self._rec("claim", name, job, at=job.claimed_at, until=job.lease_expires_at)
            spec = job.payload
            state: dict[str, Any] = {"lost": False}
            plan = self._plan_fault()
            if plan is not None and plan[0] == 0:
                state["fault"] = plan[1]
            yield from self._busy(name, job, spec["work_ms"] / 1000.0, state)
            if state.get("dead"):
                return
            if spec["poison"] or job.attempts <= spec["fail_first"]:
                self._rec("finishing", name, job)
                try:
                    q.nack(job, "injected failure")
                except StaleLeaseError:
                    self._rec("nack", name, job, ok=False)
                else:
                    self._rec("nack", name, job, ok=True)
                yield 0.0005
                continue
            self._rec("effect", name, job)
            if plan is not None and plan[0] == 1:
                state["fault"] = plan[1]
            yield from self._busy(name, job, spec["post_ms"] / 1000.0, state)
            if state.get("dead"):
                return
            self._rec("finishing", name, job)
            try:
                q.ack(job)
            except StaleLeaseError:
                self._rec("ack", name, job, ok=False)
            else:
                self._rec("ack", name, job, ok=True)
            yield 0.0005

    # --------------------------------------------------------------------- run

    def run(self) -> SimResult:
        cfg = self.cfg
        specs, problems = enqueue_workload(self.q, make_workload(self.rng, cfg.jobs, cfg.lease))
        start = self.clock.now
        for _ in range(cfg.workers):
            self._spawn()
        self._push(start + self.rng.expovariate(1.0 / cfg.fault_every), "fault")
        self._push(start + 0.25, "check")
        drained_at: float | None = None
        pending, progress_at = cfg.jobs, start
        # After the queue drains, keep going long enough for any frozen worker
        # to wake up and try its (stale) write and ack.
        flush = cfg.lease * 3.0 + 1.0
        while self._heap:
            when, _seq, kind, name = heapq.heappop(self._heap)
            self.clock.now = max(self.clock.now, when)
            if drained_at is not None and self.clock.now >= drained_at + flush:
                break
            if self.clock.now - start > cfg.max_sim_seconds:
                break
            if self.clock.now - progress_at > cfg.stuck_after:
                break  # stuck: the checker will report the jobs that never finished
            if kind == "step":
                self._step(name)
            elif kind == "spawn":
                self._spawn()
            elif kind == "fault":
                if drained_at is None:
                    self._inject_fault()
                    gap = self.rng.expovariate(1.0 / cfg.fault_every)
                    self._push(self.clock.now + gap, "fault")
            elif kind == "check":
                left = self.q.pending(QUEUE)
                if left != pending:
                    pending, progress_at = left, self.clock.now
                if drained_at is None and left == 0:
                    drained_at = self.clock.now
                self._push(self.clock.now + 0.25, "check")
        final = self.q.list_jobs(QUEUE)
        self.q.close()
        report = check(specs, self.ledger, self.faults, final, problems)
        digest = hashlib.sha256(
            json.dumps(self.ledger, sort_keys=True).encode("utf-8")
        ).hexdigest()[:16]
        return SimResult(
            seed=self.seed,
            report=report,
            kills=sum(1 for f in self.faults if f.kind == "kill"),
            pauses=sum(1 for f in self.faults if f.kind == "pause"),
            sim_seconds=round(self.clock.now - start, 3),
            ledger_digest=digest,
            ledger=self.ledger,
        )


def run_seed(seed: int, config: SimConfig | None = None) -> SimResult:
    return Simulation(seed, config).run()


def _run_seed_summary(args: tuple[int, SimConfig]) -> dict[str, Any]:
    """Process-pool entry point: return a small, picklable summary of one seed."""
    seed, config = args
    result = run_seed(seed, config)
    return {
        "seed": seed,
        "ok": result.ok,
        "failed": result.report.failed_invariants(),
        "first_violation": result.report.violations[0].to_dict()
        if result.report.violations
        else None,
        "kills": result.kills,
        "pauses": result.pauses,
        "stats": result.report.stats,
    }


def run_many(
    seeds: range, config: SimConfig | None = None, processes: int = 1
) -> list[dict[str, Any]]:
    """Run many seeds, optionally across processes. Results come back in seed order."""
    config = config or SimConfig()
    work = [(seed, config) for seed in seeds]
    if processes <= 1 or len(work) < 4:
        return [_run_seed_summary(item) for item in work]
    import multiprocessing

    with multiprocessing.get_context("spawn").Pool(processes) as pool:
        return pool.map(_run_seed_summary, work, chunksize=max(1, len(work) // (processes * 8)))


def summarize(results: list[dict[str, Any]]) -> dict[str, Any]:
    """Add up many runs (simulated seeds or real chaos runs) into one line of totals."""
    totals: dict[str, Any] = {
        "runs": len(results),
        "runs_with_violations": sum(1 for r in results if not r["ok"]),
        "failed_invariants": {},
        "jobs": 0,
        "done": 0,
        "dead": 0,
        "deliveries": 0,
        "kills": 0,
        "pauses": 0,
        "duplicate_runs": 0,
        "duplicate_causes": {"killed": 0, "paused": 0, "stalled": 0},
        "stale_acks_refused": 0,
        "stale_writes_fenced": 0,
        "dead_after_faults_only": 0,
    }
    for result in results:
        stats = result["stats"]
        for name in result["failed"]:
            totals["failed_invariants"][name] = totals["failed_invariants"].get(name, 0) + 1
        for key in (
            "jobs",
            "done",
            "dead",
            "deliveries",
            "kills",
            "pauses",
            "duplicate_runs",
            "stale_acks_refused",
            "stale_writes_fenced",
            "dead_after_faults_only",
        ):
            totals[key] += stats[key]
        for cause, count in stats["duplicate_causes"].items():
            totals["duplicate_causes"][cause] += count
    totals["duplicate_rate"] = (
        round(totals["duplicate_runs"] / totals["done"], 6) if totals["done"] else 0.0
    )
    totals["first_failing"] = next(
        ({"seed": r.get("seed"), **(r["first_violation"] or {})} for r in results if not r["ok"]),
        None,
    )
    return totals

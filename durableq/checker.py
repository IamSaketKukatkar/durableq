"""Checks a finished run against the queue's promises.

The checker never looks inside the queue while it runs. It reads three things
afterwards:

* the ledger: what each worker saw and did, written by the workers
  themselves (claimed job 7 with token 31 until 12.5, extended it, wrote the
  side effect, ack accepted or refused...);
* the fault log: which worker was killed or frozen, and when;
* the final rows of the jobs table.

Workers that are killed lose their last few ledger lines. That is fine: every
check below is written so that a missing line can hide a violation but can
never invent one.

Ledger records are dicts with at least `k` (kind), `w` (worker), `t` (time):

    claim      job, fence, at, until      the lease as the queue returned it
    hb         job, fence, until          lease extended
    effect     job, fence                 the handler's side effect happened
    finishing  job, fence                 worker is about to ack / nack / release
    ack        job, fence, ok             ok=False: refused as stale
    nack       job, fence, ok
    lost       job, fence                 heartbeat was refused: lease is gone
    stall      t0, t1                     worker froze itself (portable pause)
    starved    t0, t1                     worker noticed its heartbeat thread was held up
                                          for over 0.3 of a lease (frozen from outside,
                                          no CPU, or blocked on the database lock)
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from durableq.queue import Job
from durableq.workload import JobSpec

INVARIANTS = (
    "completed",  # every job finished: done with a side effect, or dead-lettered
    "dead-letter",  # exactly the jobs that ran out of attempts are dead, with an error
    "stale-ack",  # no ack was accepted from a worker that no longer held the job
    "lease-overlap",  # no two workers held a valid lease on one job at one time
    "fifo-group",  # grouped jobs ran one at a time, in enqueue order
    "duplicates",  # a job ran twice only when its worker was killed or frozen
    "idempotent-enqueue",  # enqueueing the same key twice never made two jobs
)


@dataclass(frozen=True)
class Fault:
    kind: str  # 'kill', 'pause' (injected freeze) or 'starved' (self-reported)
    worker: str
    t0: float
    t1: float


@dataclass(frozen=True)
class Violation:
    invariant: str
    job: int | None
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {"invariant": self.invariant, "job": self.job, "detail": self.detail}


@dataclass
class Report:
    violations: list[Violation] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.violations

    def failed_invariants(self) -> list[str]:
        seen = {v.invariant for v in self.violations}
        return [name for name in INVARIANTS if name in seen]

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "failed_invariants": self.failed_invariants(),
            "violations": [v.to_dict() for v in self.violations[:50]],
            "violations_total": len(self.violations),
            "stats": self.stats,
        }


@dataclass
class _Lease:
    job: int
    worker: str
    fence: int
    start: float
    until: float
    closed_at: float | None = None

    @property
    def end(self) -> float:
        """The last moment this worker could believe it held the job."""
        return self.until if self.closed_at is None else min(self.until, self.closed_at)


def _overlaps(a0: float, a1: float, b0: float, b1: float) -> bool:
    return a0 <= b1 and b0 <= a1


def check(
    specs: list[JobSpec],
    ledger: list[dict[str, Any]],
    faults: list[Fault],
    final: list[Job],
    enqueue_problems: list[str] | None = None,
) -> Report:
    report = Report()
    bad = report.violations
    final_by_id = {j.id: j for j in final}
    faults = list(faults)

    leases: dict[tuple[int, str, int], _Lease] = {}
    effects: dict[int, list[tuple[float, int, str]]] = defaultdict(list)
    acks_ok: dict[int, list[tuple[int, str]]] = defaultdict(list)
    counts: dict[str, int] = defaultdict(int)

    for rec in sorted(ledger, key=lambda r: r.get("t", 0.0)):
        kind = rec.get("k")
        counts[str(kind)] += 1
        if kind in ("stall", "starved"):
            what = "pause" if kind == "stall" else "starved"
            faults.append(Fault(what, rec["w"], rec["t0"], rec["t1"]))
            continue
        if "job" not in rec:
            continue
        key = (rec["job"], rec["w"], rec["fence"])
        if kind == "claim":
            # A broken queue can hand out a job whose lease was already cleared.
            until = rec["until"] if rec["until"] is not None else rec["at"]
            leases[key] = _Lease(rec["job"], rec["w"], rec["fence"], rec["at"], until)
        elif kind == "hb":
            if key in leases and rec["until"] is not None:
                leases[key].until = max(leases[key].until, rec["until"])
        elif kind == "finishing":
            if key in leases and leases[key].closed_at is None:
                leases[key].closed_at = rec["t"]
        elif kind == "effect":
            effects[rec["job"]].append((rec["t"], rec["fence"], rec["w"]))
        elif kind == "ack":
            if rec.get("ok"):
                acks_ok[rec["job"]].append((rec["fence"], rec["w"]))
            else:
                counts["stale_acks_refused"] += 1
        elif kind == "nack" and not rec.get("ok"):
            counts["stale_nacks_refused"] += 1

    leases_by_job: dict[int, list[_Lease]] = defaultdict(list)
    for lease in leases.values():
        leases_by_job[lease.job].append(lease)
    killed = {f.worker for f in faults if f.kind == "kill"}
    pauses = [f for f in faults if f.kind == "pause"]
    starved = [f for f in faults if f.kind == "starved"]

    # --- idempotent enqueue --------------------------------------------------
    for problem in enqueue_problems or []:
        bad.append(Violation("idempotent-enqueue", None, problem))

    # --- completed + dead-letter ---------------------------------------------
    done = dead = exhausted = 0
    for spec in specs:
        row = final_by_id.get(spec.job_id)
        if row is None:
            bad.append(Violation("completed", spec.job_id, "job vanished from the queue"))
            continue
        if row.state == "done":
            done += 1
            if not effects.get(row.id):
                bad.append(
                    Violation(
                        "completed", row.id, "marked done but its handler never ran to the end"
                    )
                )
            if spec.poison:
                bad.append(
                    Violation("dead-letter", row.id, "a job that always fails was marked done")
                )
        elif row.state == "dead":
            dead += 1
            if row.attempts < row.max_attempts:
                bad.append(
                    Violation(
                        "dead-letter",
                        row.id,
                        f"dead after {row.attempts} of {row.max_attempts} attempts",
                    )
                )
            if not row.last_error:
                bad.append(Violation("dead-letter", row.id, "dead without a recorded error"))
            if not spec.poison:
                exhausted += 1  # legal: every attempt was lost to a fault
        else:
            bad.append(
                Violation(
                    "completed",
                    row.id,
                    f"never finished: still {row.state!r} after {row.attempts} attempt(s)",
                )
            )
        if row.state != "dead" and row.attempts > row.max_attempts:
            bad.append(
                Violation(
                    "dead-letter",
                    row.id,
                    f"{row.attempts} attempts exceeds the limit {row.max_attempts} but not dead",
                )
            )

    # --- stale ack -----------------------------------------------------------
    for job_id, accepted in acks_ok.items():
        newest = max((ls.fence for ls in leases_by_job.get(job_id, [])), default=0)
        row = final_by_id.get(job_id)
        if row is not None:
            newest = max(newest, row.fence)
        for fence, worker in accepted:
            if fence < newest:
                bad.append(
                    Violation(
                        "stale-ack",
                        job_id,
                        f"ack from {worker} with token {fence} was accepted although "
                        f"token {newest} had been issued",
                    )
                )
        if len(accepted) > 1:
            bad.append(Violation("stale-ack", job_id, f"acknowledged {len(accepted)} times"))

    # --- lease overlap -------------------------------------------------------
    def find_overlaps(items: list[_Lease], invariant: str, what: str) -> None:
        items = sorted(items, key=lambda ls: (ls.start, ls.fence))
        holder: _Lease | None = None
        for lease in items:
            if holder is not None and lease.start < holder.end:
                bad.append(
                    Violation(
                        invariant,
                        lease.job,
                        f"{lease.worker} (token {lease.fence}) got {what} at {lease.start:.4f} "
                        f"while {holder.worker} (token {holder.fence}, job {holder.job}) "
                        f"still held a valid lease until {holder.end:.4f}",
                    )
                )
            if holder is None or lease.end > holder.end:
                holder = lease

    for job_leases in leases_by_job.values():
        find_overlaps(job_leases, "lease-overlap", "the job")

    # --- FIFO groups ---------------------------------------------------------
    by_group: dict[str, list[int]] = defaultdict(list)
    for spec in specs:
        if spec.group is not None:
            by_group[spec.group].append(spec.job_id)
    fenced_writes = 0
    for group, members in by_group.items():
        group_leases = [ls for job_id in members for ls in leases_by_job.get(job_id, [])]
        # One at a time: leases of different jobs in a group never overlap.
        find_overlaps(group_leases, "fifo-group", f"a job of group {group}")
        # In order: seen by start time, job ids never go backwards.
        highest = 0
        for lease in sorted(group_leases, key=lambda ls: (ls.start, ls.fence)):
            if lease.job < highest:
                bad.append(
                    Violation(
                        "fifo-group",
                        lease.job,
                        f"group {group}: job {lease.job} was claimed after later job {highest}",
                    )
                )
            highest = max(highest, lease.job)
        # Side effects: a resource that checks fencing tokens drops writes whose
        # token is older than one it has already seen. What is left must be in
        # enqueue order.
        top_fence = 0
        last_job = 0
        writes = sorted(
            (t, fence, job_id) for job_id in members for (t, fence, _w) in effects.get(job_id, [])
        )
        for _t, fence, job_id in writes:
            if fence < top_fence:
                fenced_writes += 1
                continue
            top_fence = fence
            if job_id < last_job:
                bad.append(
                    Violation(
                        "fifo-group",
                        job_id,
                        f"group {group}: side effect of job {job_id} landed after job {last_job}",
                    )
                )
            last_job = max(last_job, job_id)

    # --- duplicates ----------------------------------------------------------
    causes = {"killed": 0, "paused": 0, "stalled": 0}
    extra_runs = 0
    for job_id, runs in effects.items():
        runs = sorted(runs, key=lambda e: (e[1], e[0]))
        for (_t0, fence0, worker0), (_t1, fence1, worker1) in zip(runs, runs[1:], strict=False):
            extra_runs += 1
            if (fence0, worker0) == (fence1, worker1):
                bad.append(Violation("duplicates", job_id, f"{worker0} ran one delivery twice"))
                continue
            # The first run must have gone wrong between its claim and the
            # moment the job was handed out again.
            first = leases.get((job_id, worker0, fence0))
            second = leases.get((job_id, worker1, fence1))
            lo = first.start if first else float("-inf")
            hi = second.start if second else float("inf")

            def hit(items: list[Fault], who: str = worker0, a: float = lo, b: float = hi) -> bool:
                return any(f.worker == who and _overlaps(f.t0, f.t1, a, b) for f in items)

            if worker0 in killed:
                causes["killed"] += 1
            elif hit(pauses):
                causes["paused"] += 1
            elif hit(starved):
                causes["stalled"] += 1
            else:
                bad.append(
                    Violation(
                        "duplicates",
                        job_id,
                        f"ran again (token {fence1}, {worker1}) although {worker0} "
                        f"(token {fence0}) was neither killed nor frozen",
                    )
                )

    jobs_with_effect = sum(1 for runs in effects.values() if runs)
    report.stats = {
        "jobs": len(specs),
        "done": done,
        "dead": dead,
        "poison_jobs": sum(1 for s in specs if s.poison),
        "dead_after_faults_only": exhausted,
        "deliveries": sum(j.attempts for j in final),
        "handler_runs_completed": sum(len(r) for r in effects.values()),
        "duplicate_runs": extra_runs,
        "duplicate_rate": round(extra_runs / jobs_with_effect, 6) if jobs_with_effect else 0.0,
        "duplicate_causes": causes,
        "stale_acks_refused": counts["stale_acks_refused"],
        "stale_nacks_refused": counts["stale_nacks_refused"],
        "stale_writes_fenced": fenced_writes,
        "leases_lost": counts["lost"],
        "kills": sum(1 for f in faults if f.kind == "kill"),
        "pauses": len(pauses),
        "self_reported_stalls": len(starved),
        "ledger_records": len(ledger),
    }
    return report

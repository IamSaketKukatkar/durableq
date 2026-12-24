"""The test workload shared by the simulator and the real-process chaos harness.

Every job's payload says how the test handler should behave: how long to
"work", whether to fail the first attempts, or to fail every time (a poison
job that must end up in the dead-letter queue).
"""

from __future__ import annotations

import random
from dataclasses import dataclass, replace

from durableq.queue import Queue

QUEUE = "chaos"
NORMAL_MAX_ATTEMPTS = 12
POISON_MAX_ATTEMPTS = 3


@dataclass(frozen=True)
class JobSpec:
    index: int
    group: str | None
    poison: bool
    fail_first: int  # fail this many attempts, then succeed
    work_ms: float  # time spent before the side effect
    post_ms: float  # time between the side effect and the ack
    priority: int
    max_attempts: int
    job_id: int = 0

    def payload(self) -> dict[str, object]:
        return {
            "i": self.index,
            "poison": self.poison,
            "fail_first": self.fail_first,
            "work_ms": round(self.work_ms, 3),
            "post_ms": round(self.post_ms, 3),
        }


def make_workload(rng: random.Random, jobs: int, lease: float = 1.0) -> list[JobSpec]:
    """About 40% of jobs in FIFO groups, 2% poison, 8% that fail once or twice first.

    About 3% are long jobs that run for roughly one lease time, so they only
    survive if heartbeats work, and so that a frozen worker can wake up while
    another worker is in the middle of the same job.
    """
    n_groups = max(1, jobs // 25)
    specs = []
    for index in range(jobs):
        poison = rng.random() < 0.02
        flaky = (not poison) and rng.random() < 0.08
        long_job = (not poison) and rng.random() < 0.03
        specs.append(
            JobSpec(
                index=index,
                group=f"g{rng.randrange(n_groups)}" if rng.random() < 0.4 else None,
                poison=poison,
                fail_first=rng.choice((1, 1, 2)) if flaky else 0,
                work_ms=rng.uniform(0.4, 1.6) * lease * 1000.0
                if long_job
                else rng.uniform(4.0, 16.0),
                post_ms=rng.uniform(2.0, 10.0),
                priority=rng.choice((0, 0, 0, 1, 2)),
                max_attempts=POISON_MAX_ATTEMPTS if poison else NORMAL_MAX_ATTEMPTS,
            )
        )
    return specs


def enqueue_workload(queue: Queue, specs: list[JobSpec]) -> tuple[list[JobSpec], list[str]]:
    """Enqueue every job twice with the same idempotency key.

    Returns the specs with their job ids filled in, and a list of problems
    (empty when the second enqueue of every job was a no-op, as it must be).
    """
    problems: list[str] = []
    placed = []
    for spec in specs:
        first = _enqueue(queue, spec)
        if not first.created:
            problems.append(f"job {spec.index}: first enqueue was reported as a duplicate")
        placed.append(replace(spec, job_id=first.job_id))
    for spec in placed:
        again = _enqueue(queue, spec)
        if again.created or again.job_id != spec.job_id:
            problems.append(f"job {spec.index}: enqueueing the same key twice created a new job")
    rows = len(queue.list_jobs(QUEUE))
    if rows != len(specs):
        problems.append(f"{len(specs)} jobs enqueued but the queue holds {rows} rows")
    return placed, problems


def _enqueue(queue: Queue, spec: JobSpec):  # noqa: ANN202
    return queue.enqueue(
        QUEUE,
        spec.payload(),
        idempotency_key=f"job-{spec.index}",
        group=spec.group,
        priority=spec.priority,
        max_attempts=spec.max_attempts,
    )

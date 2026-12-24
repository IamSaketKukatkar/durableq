"""Retries with backoff, the dead-letter queue, pruning and recurring jobs."""

from __future__ import annotations

import random

import pytest

from durableq import Queue, StaleLeaseError, UsageError


def test_nack_retries_after_exponential_backoff_with_jitter(db_path, clock):
    with Queue(db_path, clock=clock, rng=random.Random(3), retry_base=2.0, retry_cap=20.0) as q:
        q.enqueue("r", 1, max_attempts=10)
        ceilings = [2.0, 4.0, 8.0, 16.0, 20.0, 20.0]  # doubles, then hits the cap
        for attempt, ceiling in enumerate(ceilings, start=1):
            job = q.claim("r", worker="w")
            assert job.attempts == attempt
            result = q.nack(job, f"failure {attempt}")
            wait = result.retry_at - clock.now
            assert result.state == "ready"
            assert ceiling * 0.5 <= wait <= ceiling
            assert q.claim("r", worker="w") is None  # not before the backoff is over
            clock.advance(wait + 0.001)
        assert q.get(1).last_error == "failure 6"


def test_jitter_spreads_retries_out(db_path, clock):
    with Queue(db_path, clock=clock, rng=random.Random(1), retry_base=10.0) as q:
        waits = set()
        for i in range(20):
            q.enqueue("r", i)
            waits.add(round(q.nack(q.claim("r", worker="w"), "x").retry_at - clock.now, 6))
        assert len(waits) == 20
        assert all(5.0 <= w <= 10.0 for w in waits)


def test_backoff_never_overflows_on_huge_attempt_counts(q):
    assert q.backoff(10_000) <= 300.0


def test_nack_with_explicit_delay(q, clock):
    q.enqueue("r", 1)
    result = q.nack(q.claim("r", worker="w"), "rate limited", delay=42)
    assert result.retry_at == clock.now + 42
    with pytest.raises(UsageError):
        q.enqueue("r", 2)
        q.nack(q.claim("r", worker="w"), "x", delay=-1)


def test_job_goes_to_dead_letter_queue_after_max_attempts(q, clock):
    q.enqueue("r", {"poison": True}, max_attempts=3)
    for attempt in (1, 2, 3):
        job = q.claim("r", worker="w")
        result = q.nack(job, f"ValueError: bad input (try {attempt})")
        clock.advance(1000)
    assert result.state == "dead" and result.retry_at is None
    assert q.claim("r", worker="w") is None
    dead = q.dead_list("r")
    assert len(dead) == 1
    assert dead[0].attempts == 3
    assert dead[0].last_error == "ValueError: bad input (try 3)"
    assert dead[0].payload == {"poison": True}
    assert q.stats("r")[0]["dead"] == 1


def test_permanent_failure_skips_remaining_attempts(q):
    q.enqueue("r", 1, max_attempts=10)
    assert q.nack(q.claim("r", worker="w"), "cannot ever work", permanent=True).state == "dead"
    assert q.get(1).attempts == 1


def test_long_error_text_is_truncated(q):
    q.enqueue("r", 1, max_attempts=1)
    q.nack(q.claim("r", worker="w"), "E" * 50_000)
    assert len(q.get(1).last_error) == 2000


def test_error_text_with_unicode_and_newlines_is_kept(q):
    q.enqueue("r", 1, max_attempts=1)
    q.nack(q.claim("r", worker="w"), "Traceback…\r\n  File 'C:\\app\\x.py'\n  💥 échec")
    assert "💥 échec" in q.get(1).last_error


def test_worker_that_crashes_on_every_attempt_ends_in_dead_letter_queue(q, clock):
    """No nack ever arrives: the lease just expires each time."""
    q.enqueue("r", "crasher", max_attempts=2)
    q.enqueue("r", "healthy")
    assert q.claim("r", worker="w1", lease=5).payload == "crasher"
    clock.advance(6)
    assert q.claim("r", worker="w2", lease=5).payload == "crasher"  # attempt 2 of 2
    clock.advance(6)
    assert q.claim("r", worker="w3", lease=5).payload == "healthy"  # crasher was buried
    row = q.get(1)
    assert row.state == "dead"
    assert "lease expired on attempt 2 of 2" in row.last_error


def test_dead_retry_gives_a_fresh_set_of_attempts(q):
    for i in range(3):
        q.enqueue("r", i, max_attempts=1)
        q.nack(q.claim("r", worker="w"), "boom")
    assert q.dead_retry("r", [2]) == 1
    assert q.dead_retry("r", [2, 999]) == 0  # already retried / never existed
    job = q.claim("r", worker="w")
    assert (job.id, job.attempts, job.last_error) == (2, 1, "boom")
    assert q.dead_retry("r") == 2
    assert q.dead_list("r") == []


def test_dead_purge_by_id_and_all(q):
    for i in range(4):
        q.enqueue("r", i, max_attempts=1)
        q.nack(q.claim("r", worker="w"), "boom")
    q.enqueue("r", "alive")
    assert q.dead_purge("r", [1, 5]) == 1  # job 5 is alive, not dead: left alone
    assert q.dead_purge("r") == 3
    assert [j.payload for j in q.list_jobs("r")] == ["alive"]
    with pytest.raises(UsageError):
        q.dead_purge("r", [0])
    with pytest.raises(UsageError):
        q.dead_retry("r", ["1"])


def test_dead_operations_only_touch_their_own_queue(q):
    q.enqueue("a", 1, max_attempts=1)
    q.nack(q.claim("a", worker="w"), "boom")
    assert q.dead_retry("b") == 0 and q.dead_purge("b", [1]) == 0
    assert len(q.dead_list("a")) == 1


def test_prune_deletes_only_old_finished_jobs_and_frees_their_keys(q, clock):
    q.enqueue("p", "old", idempotency_key="k-old")
    q.ack(q.claim("p", worker="w"))
    clock.advance(100)
    q.enqueue("p", "recent", idempotency_key="k-recent")
    q.ack(q.claim("p", worker="w"))
    q.enqueue("p", "waiting")
    assert q.prune("p", older_than=50) == 1
    assert [j.payload for j in q.list_jobs("p")] == ["recent", "waiting"]
    assert q.enqueue("p", "old again", idempotency_key="k-old").created  # key forgotten
    assert not q.enqueue("p", "dup", idempotency_key="k-recent").created
    with pytest.raises(UsageError):
        q.prune("p", older_than=-1)


def test_recurring_job_schedules_its_next_run_when_it_finishes(q, clock):
    first = q.enqueue("cron", {"task": "report"}, every=60, idempotency_key="nightly")
    job = q.claim("cron", worker="w")
    clock.advance(5)
    q.ack(job)
    assert q.claim("cron", worker="w") is None  # next run is not due yet
    clock.advance(59)
    assert q.claim("cron", worker="w") is None
    clock.advance(2)
    nxt = q.claim("cron", worker="w")
    assert nxt.id != first.job_id and nxt.payload == {"task": "report"}
    assert nxt.repeat_every == 60 and nxt.attempts == 1
    # The key moved to the live job, so enqueueing the series again is still a no-op.
    again = q.enqueue("cron", {"task": "report"}, every=60, idempotency_key="nightly")
    assert not again.created and again.job_id == nxt.id
    assert q.get(first.job_id).idempotency_key is None


def test_recurring_job_keeps_going_after_a_run_is_dead_lettered(q, clock):
    q.enqueue("cron", "flaky", every=10, max_attempts=1)
    q.nack(q.claim("cron", worker="w"), "boom")
    assert q.get(1).state == "dead"
    clock.advance(11)
    assert q.claim("cron", worker="w").id == 2


def test_stale_ack_does_not_schedule_a_recurring_copy(q, clock):
    q.enqueue("cron", 1, every=10)
    stale = q.claim("cron", worker="w1", lease=1)
    clock.advance(2)
    q.claim("cron", worker="w2", lease=100)
    with pytest.raises(StaleLeaseError):
        q.ack(stale)
    assert len(q.list_jobs("cron")) == 1

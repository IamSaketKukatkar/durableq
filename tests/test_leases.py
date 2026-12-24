"""Leases, expiry and fencing tokens."""

from __future__ import annotations

import pytest

from durableq import StaleLeaseError


def test_expired_lease_is_redelivered_with_a_new_token(q, clock):
    q.enqueue("l", "work")
    first = q.claim("l", worker="w1", lease=30)
    clock.advance(29.9)
    assert q.claim("l", worker="w2") is None  # still held
    clock.advance(0.2)
    second = q.claim("l", worker="w2", lease=30)
    assert second.id == first.id
    assert second.attempts == 2
    assert second.fence > first.fence
    assert second.lease_owner == "w2"


def test_stale_holder_cannot_ack_a_job_someone_else_owns(q, clock):
    """The Kleppmann scenario: client 1 pauses, its lease expires, client 2 takes over."""
    q.enqueue("l", "work")
    paused = q.claim("l", worker="client-1", lease=10)
    clock.advance(11)  # client 1 is frozen; it does not know its lease ran out
    current = q.claim("l", worker="client-2", lease=10)
    with pytest.raises(StaleLeaseError) as info:
        q.ack(paused)  # client 1 wakes up and reports success
    assert info.value.job_id == paused.id and info.value.fence == paused.fence
    assert q.get(paused.id).state == "leased"  # untouched: still client 2's job
    assert q.get(paused.id).lease_owner == "client-2"
    q.ack(current)
    assert q.get(paused.id).state == "done"


def test_stale_holder_cannot_nack_heartbeat_or_release(q, clock):
    q.enqueue("l", "work")
    stale = q.claim("l", worker="w1", lease=10)
    clock.advance(11)
    current = q.claim("l", worker="w2", lease=10)
    for action in (
        lambda: q.nack(stale, "late failure"),
        lambda: q.heartbeat(stale),
        lambda: q.release(stale),
    ):
        with pytest.raises(StaleLeaseError):
            action()
    row = q.get(stale.id)
    assert (row.state, row.fence, row.attempts, row.last_error) == (
        "leased",
        current.fence,
        2,
        None,
    )


def test_late_ack_is_accepted_if_nobody_took_the_job(q, clock):
    """Expiry is lazy: an expired lease only matters once someone else claims the job.
    Accepting the late ack avoids a pointless second run."""
    q.enqueue("l", "work")
    job = q.claim("l", worker="w1", lease=10)
    clock.advance(60)
    q.ack(job)
    assert q.get(job.id).state == "done"
    assert q.claim("l", worker="w2") is None


def test_ack_twice_is_refused(q):
    q.enqueue("l", 1)
    job = q.claim("l", worker="w")
    q.ack(job)
    with pytest.raises(StaleLeaseError):
        q.ack(job)
    with pytest.raises(StaleLeaseError):
        q.nack(job, "x")


def test_heartbeat_extends_the_lease(q, clock):
    q.enqueue("l", 1)
    job = q.claim("l", worker="w1", lease=10)
    clock.advance(8)
    assert q.heartbeat(job) == clock.now + 10
    clock.advance(8)  # 16 s after the claim: would have expired without the heartbeat
    assert q.claim("l", worker="w2") is None
    assert q.heartbeat(job, lease=100) == clock.now + 100
    clock.advance(99)
    assert q.claim("l", worker="w2") is None
    clock.advance(2)
    assert q.claim("l", worker="w2") is not None


def test_heartbeat_on_expired_but_unclaimed_lease_revives_it(q, clock):
    q.enqueue("l", 1)
    job = q.claim("l", worker="w1", lease=10)
    clock.advance(15)
    q.heartbeat(job)
    assert q.claim("l", worker="w2") is None


def test_bad_heartbeat_lease_is_rejected(q):
    from durableq import UsageError

    q.enqueue("l", 1)
    job = q.claim("l", worker="w")
    with pytest.raises(UsageError):
        q.heartbeat(job, lease=0)


def test_fencing_tokens_only_ever_increase(q, clock):
    for i in range(5):
        q.enqueue("l", i)
    tokens = []
    for _ in range(3):  # every job is claimed three times as leases keep expiring
        while (job := q.claim("l", worker="w", lease=1)) is not None:
            tokens.append(job.fence)
        clock.advance(2)
    assert tokens == sorted(tokens)
    assert len(set(tokens)) == len(tokens) == 15


def test_release_returns_job_without_using_an_attempt(q):
    q.enqueue("l", 1, max_attempts=1)
    job = q.claim("l", worker="w1")
    q.release(job)
    again = q.claim("l", worker="w2")
    assert again.attempts == 1  # not 2: the released delivery did not count
    assert again.fence > job.fence
    with pytest.raises(StaleLeaseError):
        q.ack(job)


def test_expired_job_is_served_before_newer_ready_jobs_of_same_priority(q, clock):
    q.enqueue("l", "old")
    q.claim("l", worker="crashed", lease=5)
    clock.advance(1)
    q.enqueue("l", "new")
    clock.advance(10)
    assert q.claim("l", worker="w").payload == "old"
    assert q.claim("l", worker="w").payload == "new"


def test_planted_bug_ack_without_fence_check_lets_the_stale_ack_through(db_path, clock):
    """Shows what the real check prevents: with the bug, the frozen worker 'finishes'
    a job that another worker is still running."""
    from durableq import Queue

    with Queue(db_path, clock=clock, _test_bug="ack-no-fence") as buggy:
        buggy.enqueue("l", 1)
        stale = buggy.claim("l", worker="w1", lease=10)
        clock.advance(11)
        current = buggy.claim("l", worker="w2", lease=10)
        buggy.ack(stale)  # wrongly accepted
        assert buggy.get(stale.id).state == "done"
        with pytest.raises(StaleLeaseError):
            buggy.ack(current)  # the real owner is the one who gets refused


def test_planted_bug_lease_never_expires(db_path, clock):
    from durableq import Queue

    with Queue(db_path, clock=clock, _test_bug="lease-never-expires") as buggy:
        buggy.enqueue("l", 1)
        buggy.claim("l", worker="crashed", lease=1)
        clock.advance(10_000)
        assert buggy.claim("l", worker="w2") is None  # the job is stuck forever

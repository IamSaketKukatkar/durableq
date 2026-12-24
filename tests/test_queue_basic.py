from __future__ import annotations

import pytest

from durableq import PayloadError, Queue, UsageError


def test_enqueue_claim_ack_roundtrip(q):
    result = q.enqueue("mail", {"to": "a@example.com"})
    assert result.created and result.job_id == 1
    job = q.claim("mail", worker="w1")
    assert job is not None
    assert (job.id, job.payload, job.state, job.attempts) == (
        1,
        {"to": "a@example.com"},
        "leased",
        1,
    )
    assert job.fence == 1 and job.lease_owner == "w1"
    q.ack(job)
    assert q.get(1).state == "done"
    assert q.claim("mail", worker="w1") is None


def test_claim_on_empty_or_unknown_queue_returns_none(q):
    assert q.claim("nothing-here", worker="w1") is None


def test_leased_job_is_invisible_to_other_workers(q):
    q.enqueue("mail", 1)
    assert q.claim("mail", worker="w1") is not None
    assert q.claim("mail", worker="w2") is None


def test_queues_are_separate(q):
    q.enqueue("a", "for-a")
    assert q.claim("b", worker="w") is None
    assert q.claim("a", worker="w").payload == "for-a"


def test_higher_priority_first_then_oldest_first(q, clock):
    for name, priority in (("low-1", 0), ("high-1", 9), ("low-2", 0), ("high-2", 9), ("neg", -5)):
        q.enqueue("p", name, priority=priority)
        clock.advance(1)
    order = []
    while (job := q.claim("p", worker="w")) is not None:
        order.append(job.payload)
        q.ack(job)
    assert order == ["high-1", "high-2", "low-1", "low-2", "neg"]


def test_delay_hides_job_until_due(q, clock):
    q.enqueue("d", "later", delay=10)
    q.enqueue("d", "now")
    assert q.claim("d", worker="w").payload == "now"
    assert q.claim("d", worker="w") is None
    clock.advance(9.9)
    assert q.claim("d", worker="w") is None
    clock.advance(0.2)
    assert q.claim("d", worker="w").payload == "later"


def test_idempotency_key_makes_second_enqueue_a_noop(q):
    first = q.enqueue("pay", {"charge": 100}, idempotency_key="order-42")
    again = q.enqueue("pay", {"charge": 999}, idempotency_key="order-42")
    assert first.created and not again.created
    assert again.job_id == first.job_id
    assert len(q.list_jobs("pay")) == 1
    assert q.get(first.job_id).payload == {"charge": 100}  # the original wins


def test_idempotency_key_still_blocks_after_job_finished(q):
    q.enqueue("pay", 1, idempotency_key="k")
    q.ack(q.claim("pay", worker="w"))
    assert not q.enqueue("pay", 2, idempotency_key="k").created


def test_same_key_in_another_queue_is_a_different_job(q):
    assert q.enqueue("a", 1, idempotency_key="k").created
    assert q.enqueue("b", 1, idempotency_key="k").created


def test_database_itself_refuses_duplicate_key(q):
    """Belt and braces: the unique index holds even if application code is bypassed."""
    import sqlite3

    q.enqueue("a", 1, idempotency_key="k")
    with pytest.raises(sqlite3.IntegrityError):
        q._conn().execute(
            "INSERT INTO jobs (queue, payload, available_at, max_attempts, created_at,"
            " idempotency_key) VALUES ('a', '1', 0, 5, 0, 'k')"
        )


@pytest.mark.parametrize(
    "payload",
    [
        None,
        0,
        "",
        [],
        {},
        "héllo wörld 🎉 日本語 مرحبا",
        {"nested": [{"deep": [1, 2.5, True, None]}], "emoji": "👩‍👩‍👧‍👦"},
        "line one\r\nline two\ttabbed",
        "C:\\Users\\someone\\file.txt",
        "'; DROP TABLE jobs; --",
        "\u0000 null char and \u2028 line separator",
    ],
)
def test_payload_roundtrips_exactly(q, payload):
    q.enqueue("p", payload)
    assert q.claim("p", worker="w").payload == payload
    assert len(q.list_jobs("p")) == 1  # the table is still there


def test_payload_at_size_cap_is_accepted_and_one_byte_more_is_not(db_path):
    with Queue(db_path, max_payload_bytes=1000) as queue:
        queue.enqueue("p", "x" * 998)  # 998 chars + 2 quotes
        with pytest.raises(PayloadError, match="1001 bytes"):
            queue.enqueue("p", "x" * 999)
        # Size is measured in bytes, not characters: one emoji is 4 bytes.
        with pytest.raises(PayloadError):
            queue.enqueue("p", "🎉" * 300)


def test_huge_payload_is_rejected_by_default_cap(q):
    with pytest.raises(PayloadError, match="limit is 262144"):
        q.enqueue("p", "x" * 300_000)


@pytest.mark.parametrize(
    "payload",
    [float("nan"), float("inf"), {1, 2}, b"bytes", object(), {"k": object()}, "\ud800"],
    ids=["nan", "inf", "set", "bytes", "object", "nested-object", "lone-surrogate"],
)
def test_non_json_payload_is_rejected(q, payload):
    with pytest.raises(PayloadError):
        q.enqueue("p", payload)
    assert q.list_jobs("p") == []


def test_deeply_nested_payload_does_not_crash(q):
    payload: list = []
    for _ in range(100_000):
        payload = [payload]
    with pytest.raises(PayloadError):
        q.enqueue("p", payload)


@pytest.mark.parametrize(
    "name", ["", " ", "a b", "x" * 81, "../etc", "q;drop", "naïve", "a/b", "a\\b", None, 7]
)
def test_bad_queue_names_are_rejected(q, name):
    with pytest.raises(UsageError):
        q.enqueue(name, 1)
    with pytest.raises(UsageError):
        q.claim(name, worker="w")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"delay": -1},
        {"delay": float("nan")},
        {"delay": "5"},
        {"delay": True},
        {"priority": 1.5},
        {"priority": 2**40},
        {"max_attempts": 0},
        {"max_attempts": -3},
        {"max_attempts": 10_000},
        {"every": 0},
        {"every": -5},
        {"idempotency_key": ""},
        {"idempotency_key": "k" * 257},
        {"group": 5},
    ],
)
def test_bad_enqueue_options_are_rejected(q, kwargs):
    with pytest.raises(UsageError):
        q.enqueue("p", 1, **kwargs)
    assert q.list_jobs("p") == []


@pytest.mark.parametrize("lease", [0, -1, float("inf"), "30", None])
def test_bad_lease_is_rejected(q, lease):
    q.enqueue("p", 1)
    with pytest.raises(UsageError):
        q.claim("p", worker="w", lease=lease)


def test_bad_constructor_options(db_path):
    for kwargs in (
        {"synchronous": "maybe"},
        {"busy_timeout": 0},
        {"retry_base": 0},
        {"retry_base": 10, "retry_cap": 1},
        {"max_payload_bytes": 0},
        {"_test_bug": "no-such-bug"},
    ):
        with pytest.raises(UsageError):
            Queue(db_path, **kwargs)


def test_enqueue_many_is_one_atomic_batch(q):
    ids = q.enqueue_many("b", [{"n": i} for i in range(50)], priority=3)
    assert ids == list(range(1, 51))
    assert q.enqueue_many("b", []) == []
    with pytest.raises(PayloadError):
        q.enqueue_many("b", [1, 2, float("nan"), 4])
    assert len(q.list_jobs("b")) == 50  # nothing from the failed batch
    with pytest.raises(UsageError, match="at most"):
        q.enqueue_many("b", [0] * 10_001)


def test_stats_counts_every_state(q, clock):
    assert q.stats() == []
    assert q.stats("empty")[0]["depth"] == 0 and q.stats("empty")[0]["oldest_age_seconds"] is None
    q.enqueue("s", "ready-1")
    q.enqueue("s", "ready-2")
    q.enqueue("s", "delayed", delay=100)
    q.enqueue("s", "will-finish", priority=10)
    q.enqueue("s", "will-die", priority=9, max_attempts=1)
    q.enqueue("other", 1)
    q.ack(q.claim("s", worker="w"))
    q.nack(q.claim("s", worker="w"), "boom")
    clock.advance(5)
    in_flight = q.claim("s", worker="w", lease=60)
    assert in_flight.payload == "ready-1"
    stats = q.stats("s")[0]
    assert stats == {
        "queue": "s",
        "depth": 1,
        "delayed": 1,
        "in_flight": 1,
        "expired_leases": 0,
        "done": 1,
        "dead": 1,
        "oldest_age_seconds": 5.0,
    }
    clock.advance(61)  # the lease runs out: the job counts as waiting again
    stats = q.stats("s")[0]
    assert (stats["depth"], stats["in_flight"], stats["expired_leases"]) == (2, 0, 1)
    assert [s["queue"] for s in q.stats()] == ["other", "s"]


def test_peek_shows_claim_order_without_claiming(q, clock):
    q.enqueue("k", "second")
    q.enqueue("k", "delayed", delay=50, priority=100)
    q.enqueue("k", "first", priority=1)
    assert [j.payload for j in q.peek("k")] == ["first", "second", "delayed"]
    assert [j.payload for j in q.peek("k", limit=1)] == ["first"]
    assert all(j.state == "ready" and j.attempts == 0 for j in q.peek("k"))
    assert q.claim("k", worker="w").payload == "first"
    with pytest.raises(UsageError):
        q.peek("k", limit=0)


def test_get_unknown_job(q):
    assert q.get(12345) is None


def test_job_to_dict_is_json_ready(q):
    import json

    q.enqueue("j", {"a": 1}, group="g", idempotency_key="k")
    data = q.claim("j", worker="w").to_dict()
    assert json.loads(json.dumps(data))["group"] == "g"

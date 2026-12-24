"""FIFO groups: jobs that share a group key run one at a time, in enqueue order."""

from __future__ import annotations


def drain_order(q, queue="g"):
    order = []
    while (job := q.claim(queue, worker="w")) is not None:
        order.append(job.payload)
        q.ack(job)
    return order


def test_group_runs_in_enqueue_order(q):
    for i in range(6):
        q.enqueue("g", f"a{i}", group="account-a")
    assert drain_order(q) == [f"a{i}" for i in range(6)]


def test_only_one_job_of_a_group_is_in_flight(q):
    q.enqueue("g", "a1", group="A")
    q.enqueue("g", "a2", group="A")
    first = q.claim("g", worker="w1")
    assert first.payload == "a1"
    assert q.claim("g", worker="w2") is None  # a2 waits for a1
    q.ack(first)
    assert q.claim("g", worker="w2").payload == "a2"


def test_different_groups_run_in_parallel(q):
    q.enqueue("g", "a1", group="A")
    q.enqueue("g", "a2", group="A")
    q.enqueue("g", "b1", group="B")
    q.enqueue("g", "loose")
    got = [q.claim("g", worker=f"w{i}").payload for i in range(3)]
    assert got == ["a1", "b1", "loose"]
    assert q.claim("g", worker="w9") is None


def test_failed_head_blocks_the_group_during_its_backoff(q, clock):
    q.enqueue("g", "a1", group="A")
    q.enqueue("g", "a2", group="A")
    result = q.nack(q.claim("g", worker="w"), "try again")
    assert q.claim("g", worker="w") is None  # a2 must not overtake a1
    clock.advance(result.retry_at - clock.now + 0.01)
    assert drain_order(q) == ["a1", "a2"]


def test_group_moves_on_after_its_head_is_dead_lettered(q):
    q.enqueue("g", "poison", group="A", max_attempts=1)
    q.enqueue("g", "a2", group="A")
    q.nack(q.claim("g", worker="w"), "boom")
    assert drain_order(q) == ["a2"]


def test_crashed_head_is_redelivered_before_the_rest_of_the_group(q, clock):
    q.enqueue("g", "a1", group="A")
    q.enqueue("g", "a2", group="A")
    q.claim("g", worker="crashed", lease=5)
    clock.advance(4)
    assert q.claim("g", worker="w") is None
    clock.advance(2)
    assert drain_order(q) == ["a1", "a2"]


def test_priority_does_not_reorder_inside_a_group(q):
    q.enqueue("g", "a1", group="A", priority=0)
    q.enqueue("g", "a2", group="A", priority=100)
    q.enqueue("g", "urgent", priority=50)
    assert drain_order(q) == ["urgent", "a1", "a2"]


def test_delayed_head_blocks_later_jobs_of_its_group(q, clock):
    q.enqueue("g", "a1", group="A", delay=10)
    q.enqueue("g", "a2", group="A")
    assert q.claim("g", worker="w") is None
    clock.advance(11)
    assert drain_order(q) == ["a1", "a2"]


def test_same_group_name_in_two_queues_does_not_interfere(q):
    q.enqueue("g", "one", group="A")
    q.enqueue("h", "two", group="A")
    assert q.claim("g", worker="w1").payload == "one"
    assert q.claim("h", worker="w2").payload == "two"


def test_group_key_may_contain_any_text(q):
    key = "tenant:42 / naïve '; -- 🎉"
    q.enqueue("g", 1, group=key)
    q.enqueue("g", 2, group=key)
    assert q.claim("g", worker="w").group == key
    assert q.claim("g", worker="w") is None

"""The checker itself: a clean history passes, and each kind of broken history is caught.

Every history here is a hand-written synthetic input, not captured data.
"""

from __future__ import annotations

from durableq.chaos import Ledger, read_ledgers
from durableq.checker import Fault, check
from durableq.queue import Job
from durableq.workload import JobSpec


def spec(job_id, group=None, poison=False, max_attempts=5):
    return JobSpec(
        index=job_id,
        group=group,
        poison=poison,
        fail_first=0,
        work_ms=1,
        post_ms=1,
        priority=0,
        max_attempts=max_attempts,
        job_id=job_id,
    )


def row(job_id, state="done", attempts=1, max_attempts=5, fence=1, last_error=None):
    return Job(
        id=job_id,
        queue="chaos",
        payload={},
        state=state,
        priority=0,
        attempts=attempts,
        max_attempts=max_attempts,
        fence=fence,
        lease_owner=None,
        lease_expires_at=None,
        claimed_at=None,
        available_at=0.0,
        created_at=0.0,
        finished_at=None,
        group=None,
        idempotency_key=None,
        last_error=last_error,
        repeat_every=None,
    )


def run(job, worker, fence, start, *, until=None, effect=True, ack=True, end=None):
    """Ledger records for one delivery: claim, side effect, ack."""
    end = start + 1.0 if end is None else end
    until = start + 10.0 if until is None else until
    base = {"job": job, "w": worker, "fence": fence}
    records = [{"k": "claim", "t": start, "at": start, "until": until, **base}]
    if effect:
        records.append({"k": "effect", "t": start + 0.5, **base})
    if ack is not None:
        records.append({"k": "finishing", "t": end, **base})
        records.append({"k": "ack", "t": end + 0.01, "ok": ack, **base})
    return records


def failed(report):
    return report.failed_invariants()


def test_clean_history_passes():
    ledger = run(1, "w1", 1, 0.0) + run(2, "w2", 2, 0.0) + run(3, "w1", 3, 2.0)
    report = check(
        [spec(1), spec(2), spec(3)], ledger, [], [row(1), row(2, fence=2), row(3, fence=3)]
    )
    assert report.ok and report.violations == []
    assert report.stats["done"] == 3 and report.stats["duplicate_runs"] == 0


def test_empty_run_passes():
    assert check([], [], [], []).ok


def test_lost_job_is_caught():
    report = check([spec(1), spec(2)], run(1, "w1", 1, 0.0), [], [row(1)])
    assert failed(report) == ["completed"]
    assert "vanished" in report.violations[0].detail


def test_job_left_unfinished_is_caught():
    for state in ("ready", "leased"):
        report = check([spec(1)], [], [], [row(1, state=state, attempts=1)])
        assert failed(report) == ["completed"]
        assert "never finished" in report.violations[0].detail


def test_done_job_whose_handler_never_ran_is_caught():
    report = check([spec(1)], run(1, "w1", 1, 0.0, effect=False), [], [row(1)])
    assert failed(report) == ["completed"]


def test_poison_job_marked_done_is_caught():
    report = check([spec(1, poison=True)], run(1, "w1", 1, 0.0), [], [row(1)])
    assert failed(report) == ["dead-letter"]


def test_poison_job_in_dead_letter_queue_is_fine():
    final = [row(1, state="dead", attempts=3, max_attempts=3, last_error="injected failure")]
    assert check([spec(1, poison=True, max_attempts=3)], [], [], final).ok


def test_job_dead_before_using_its_attempts_is_caught():
    final = [row(1, state="dead", attempts=1, max_attempts=3, last_error="x")]
    assert failed(check([spec(1, poison=True, max_attempts=3)], [], [], final)) == ["dead-letter"]


def test_dead_job_without_an_error_is_caught():
    final = [row(1, state="dead", attempts=3, max_attempts=3, last_error=None)]
    assert failed(check([spec(1, poison=True, max_attempts=3)], [], [], final)) == ["dead-letter"]


def test_job_over_its_attempt_limit_but_not_dead_is_caught():
    ledger = run(1, "w1", 9, 0.0)
    final = [row(1, attempts=9, max_attempts=5, fence=9)]
    assert failed(check([spec(1)], ledger, [], final)) == ["dead-letter"]


def test_accepted_ack_from_a_stale_holder_is_caught():
    # w1 (token 1) was frozen; w2 took over with token 2; then w1's ack was accepted.
    ledger = run(1, "w1", 1, 0.0, until=1.0, end=5.0, ack=True) + run(
        1, "w2", 2, 2.0, ack=False, end=6.0
    )
    report = check([spec(1)], ledger, [Fault("pause", "w1", 0.6, 4.9)], [row(1, fence=2)])
    assert failed(report) == ["stale-ack"]
    assert "token 1 was accepted although token 2" in report.violations[0].detail


def test_stale_ack_is_caught_from_the_final_row_even_if_the_new_holder_left_no_ledger():
    ledger = run(1, "w1", 1, 0.0)
    assert failed(check([spec(1)], ledger, [], [row(1, fence=7)])) == ["stale-ack"]


def test_refused_stale_ack_is_fine_and_counted():
    ledger = run(1, "w1", 1, 0.0, until=1.0, end=5.0, ack=False) + run(
        1, "w2", 2, 2.0, end=3.0, ack=True
    )
    report = check([spec(1)], ledger, [Fault("pause", "w1", 0.6, 4.9)], [row(1, fence=2)])
    assert report.ok
    assert report.stats["stale_acks_refused"] == 1
    assert report.stats["duplicate_causes"] == {"killed": 0, "paused": 1, "stalled": 0}


def test_two_valid_leases_at_once_is_caught():
    ledger = run(1, "w1", 1, 0.0, effect=False, ack=None) + run(1, "w2", 2, 0.5)
    report = check([spec(1)], ledger, [Fault("kill", "w1", 0.7, 0.7)], [row(1, fence=2)])
    assert failed(report) == ["lease-overlap"]


def test_takeover_exactly_when_the_lease_expires_is_not_an_overlap():
    ledger = run(1, "w1", 1, 0.0, until=1.0, effect=False, ack=None) + run(1, "w2", 2, 1.0)
    assert check([spec(1)], ledger, [Fault("kill", "w1", 0.5, 0.5)], [row(1, fence=2)]).ok


def test_heartbeat_extends_the_window_the_checker_considers_valid():
    hb = {"k": "hb", "t": 0.8, "job": 1, "w": "w1", "fence": 1, "until": 3.0}
    ledger = run(1, "w1", 1, 0.0, until=1.0, effect=False, ack=None) + [hb] + run(1, "w2", 2, 2.0)
    report = check([spec(1)], ledger, [Fault("kill", "w1", 0.9, 0.9)], [row(1, fence=2)])
    assert failed(report) == ["lease-overlap"]


def test_nack_ends_a_lease_early():
    nack = [
        {"k": "finishing", "t": 0.2, "job": 1, "w": "w1", "fence": 1},
        {"k": "nack", "t": 0.21, "job": 1, "w": "w1", "fence": 1, "ok": True},
    ]
    ledger = run(1, "w1", 1, 0.0, effect=False, ack=None) + nack + run(1, "w2", 2, 0.5)
    assert check([spec(1)], ledger, [], [row(1, attempts=2, fence=2)]).ok


def test_fifo_group_out_of_order_is_caught():
    ledger = run(2, "w1", 1, 0.0) + run(1, "w1", 2, 2.0)
    report = check(
        [spec(1, group="A"), spec(2, group="A")], ledger, [], [row(1, fence=2), row(2, fence=1)]
    )
    assert failed(report) == ["fifo-group"]


def test_fifo_group_two_jobs_at_once_is_caught():
    ledger = run(1, "w1", 1, 0.0, end=3.0) + run(2, "w2", 2, 1.0, end=4.0)
    report = check(
        [spec(1, group="A"), spec(2, group="A")], ledger, [], [row(1, fence=1), row(2, fence=2)]
    )
    assert failed(report) == ["fifo-group"]


def test_same_schedule_without_a_group_is_fine():
    ledger = run(1, "w1", 1, 0.0, end=3.0) + run(2, "w2", 2, 1.0, end=4.0)
    assert check([spec(1), spec(2)], ledger, [], [row(1, fence=1), row(2, fence=2)]).ok


def test_zombie_write_in_a_group_is_counted_as_fenced_not_as_a_violation():
    # w1 froze on job 1 before its side effect. w2 redid job 1 and w3 ran job 2.
    # Then w1 woke and wrote job 1's side effect, late, with its old token.
    late = [{"k": "effect", "t": 9.0, "job": 1, "w": "w1", "fence": 1}]
    ledger = (
        run(1, "w1", 1, 0.0, until=1.0, effect=False, ack=None)
        + run(1, "w2", 2, 2.0, end=3.0)
        + run(2, "w3", 3, 4.0, end=5.0)
        + late
    )
    report = check(
        [spec(1, group="A"), spec(2, group="A")],
        ledger,
        [Fault("pause", "w1", 0.5, 8.9)],
        [row(1, fence=2), row(2, fence=3)],
    )
    assert report.ok
    assert report.stats["stale_writes_fenced"] == 1
    assert report.stats["duplicate_runs"] == 1


def test_duplicate_after_a_kill_is_explained():
    ledger = run(1, "w1", 1, 0.0, until=1.0, ack=None) + run(1, "w2", 2, 1.5)
    report = check(
        [spec(1)], ledger, [Fault("kill", "w1", 0.7, 0.7)], [row(1, attempts=2, fence=2)]
    )
    assert report.ok
    assert report.stats["duplicate_runs"] == 1 and report.stats["duplicate_rate"] == 1.0
    assert report.stats["duplicate_causes"]["killed"] == 1


def test_duplicate_with_no_fault_is_caught():
    ledger = run(1, "w1", 1, 0.0, until=1.0, ack=None) + run(1, "w2", 2, 1.5)
    report = check([spec(1)], ledger, [], [row(1, attempts=2, fence=2)])
    assert failed(report) == ["duplicates"]


def test_duplicate_blamed_on_a_pause_of_a_different_time_is_caught():
    ledger = run(1, "w1", 1, 10.0, until=11.0, ack=None) + run(1, "w2", 2, 11.5)
    report = check(
        [spec(1)], ledger, [Fault("pause", "w1", 0.0, 5.0)], [row(1, attempts=2, fence=2)]
    )
    assert failed(report) == ["duplicates"]


def test_duplicate_after_a_self_reported_stall_is_its_own_category():
    """The worker's heartbeat thread noticed it had not run for most of a lease
    (for example because another frozen process held the database lock)."""
    starved = [{"k": "starved", "w": "w1", "t": 1.9, "t0": 0.2, "t1": 1.9}]
    ledger = (
        run(1, "w1", 1, 0.0, until=1.0, ack=False, end=3.0)
        + starved
        + run(1, "w2", 2, 2.0, end=2.5)
    )
    report = check([spec(1)], ledger, [], [row(1, attempts=2, fence=2)])
    assert report.ok
    assert report.stats["duplicate_causes"] == {"killed": 0, "paused": 0, "stalled": 1}
    assert report.stats["self_reported_stalls"] == 1 and report.stats["pauses"] == 0


def test_a_freeze_of_some_other_worker_explains_nothing():
    ledger = run(1, "w1", 1, 0.0, until=1.0, ack=False, end=3.0) + run(1, "w2", 2, 2.0, end=2.5)
    report = check(
        [spec(1)], ledger, [Fault("pause", "w9", 0.2, 1.9)], [row(1, attempts=2, fence=2)]
    )
    assert failed(report) == ["duplicates"]


def test_enqueue_problems_become_violations():
    report = check([], [], [], [], ["job 3: enqueueing the same key twice created a new job"])
    assert failed(report) == ["idempotent-enqueue"]


def test_self_reported_stall_counts_as_a_pause():
    stall = [{"k": "stall", "w": "w1", "t": 0.6, "t0": 0.6, "t1": 4.0}]
    ledger = run(1, "w1", 1, 0.0, until=1.0, ack=False, end=4.5) + stall + run(1, "w2", 2, 2.0)
    report = check([spec(1)], ledger, [], [row(1, attempts=2, fence=2)])
    assert report.ok and report.stats["pauses"] == 1


def test_report_to_dict_is_json_ready():
    import json

    report = check([spec(1)], [], [], [])
    data = json.loads(json.dumps(report.to_dict()))
    assert data["ok"] is False and data["failed_invariants"] == ["completed"]


def test_ledger_file_roundtrip_and_torn_lines(tmp_path):
    ledger = Ledger(str(tmp_path / "w1.jsonl"))
    ledger.write({"k": "effect", "w": "w1", "t": 1.0, "job": 1, "fence": 1})
    ledger.write({"k": "ack", "w": "w1", "t": 2.0, "job": 1, "fence": 1, "ok": True})
    ledger.close()
    with open(tmp_path / "w1.jsonl", "ab") as handle:
        handle.write(b'{"k":"effect","w":"w1","t":3.0,"jo')  # killed mid-write
    (tmp_path / "w2.jsonl").write_bytes(
        b'{"k":"claim","w":"w2","t":1.5,"job":2,"fence":2,"at":1.5,"until":9}\r\n'  # CRLF
        b"\xff\xfe not utf-8\n"
        b"[1, 2, 3]\n"
        b'{"no_kind": true}\n'
        b"\n"
    )
    (tmp_path / "notes.txt").write_text("ignored", encoding="utf-8")
    records = read_ledgers(str(tmp_path))
    assert [(r["k"], r["w"]) for r in records] == [("effect", "w1"), ("ack", "w1"), ("claim", "w2")]


def test_empty_ledger_folder(tmp_path):
    assert read_ledgers(str(tmp_path)) == []

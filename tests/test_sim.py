"""The deterministic simulation, and proof that it catches the planted bugs."""

from __future__ import annotations

import pytest

from durableq.sim import FakeClock, SimConfig, run_many, run_seed, summarize


def test_correct_queue_passes_every_seed():
    results = run_many(range(40))
    totals = summarize(results)
    assert totals["runs_with_violations"] == 0, totals["first_failing"]
    # The run must actually have been hostile, or passing means nothing.
    assert totals["kills"] > 200 and totals["pauses"] > 150
    assert totals["duplicate_runs"] > 0  # at-least-once: duplicates are expected...
    assert totals["stale_acks_refused"] > 0  # ...and stale holders were really refused
    assert totals["done"] + totals["dead"] == totals["jobs"] == 40 * 120


def test_same_seed_gives_the_identical_run():
    a, b = run_seed(123), run_seed(123)
    assert a.ledger_digest == b.ledger_digest
    assert a.ledger == b.ledger
    assert (a.kills, a.pauses, a.sim_seconds) == (b.kills, b.pauses, b.sim_seconds)
    assert run_seed(124).ledger_digest != a.ledger_digest


def test_bug_claim_without_transaction_is_caught():
    totals = summarize(run_many(range(10), SimConfig(bug="claim-no-txn")))
    assert totals["runs_with_violations"] == 10
    assert totals["failed_invariants"]["lease-overlap"] == 10


def test_bug_ack_without_fencing_check_is_caught():
    totals = summarize(run_many(range(40), SimConfig(bug="ack-no-fence")))
    assert totals["runs_with_violations"] >= 3
    assert "stale-ack" in totals["failed_invariants"]
    assert set(totals["failed_invariants"]) <= {"stale-ack", "fifo-group", "lease-overlap"}


def test_bug_lease_never_expires_is_caught():
    totals = summarize(run_many(range(10), SimConfig(bug="lease-never-expires")))
    assert totals["runs_with_violations"] == 10
    assert set(totals["failed_invariants"]) == {"completed"}


def test_no_faults_means_no_duplicates():
    result = run_seed(5, SimConfig(kill_chance=0, pause_chance=0, fault_every=1e9))
    assert result.ok
    assert (result.kills, result.pauses) == (0, 0)
    assert result.report.stats["duplicate_runs"] == 0
    assert result.report.stats["stale_acks_refused"] == 0


@pytest.mark.parametrize("workers,jobs", [(1, 30), (2, 1), (16, 60)])
def test_odd_shapes(workers, jobs):
    assert run_seed(9, SimConfig(workers=workers, jobs=jobs)).ok


def test_zero_jobs_finishes_immediately():
    result = run_seed(1, SimConfig(jobs=0))
    assert result.ok and result.report.stats["jobs"] == 0


def test_summarize_reports_the_first_failing_seed():
    totals = summarize(run_many(range(3), SimConfig(bug="lease-never-expires")))
    assert totals["first_failing"]["seed"] == 0
    assert totals["first_failing"]["invariant"] == "completed"


def test_fake_clock_only_moves_when_told():
    clock = FakeClock(10.0)
    assert clock() == 10.0 == clock()
    clock.now += 5
    assert clock() == 15.0


@pytest.mark.procs
def test_seeds_spread_over_processes_match_a_single_process():
    serial = run_many(range(8))
    parallel = run_many(range(8), processes=2)
    assert [r["stats"] for r in serial] == [r["stats"] for r in parallel]

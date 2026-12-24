"""Real worker processes, really killed. Kept small so the suite stays quick."""

from __future__ import annotations

import pytest

from durableq.chaos import HAS_SIGSTOP, ChaosConfig, run_chaos

pytestmark = pytest.mark.procs


def small(**kwargs):
    kwargs.setdefault("jobs", 150)
    kwargs.setdefault("workers", 3)
    kwargs.setdefault("lease", 1.0)
    kwargs.setdefault("fault_every", 1.0)
    # A shared CI runner can take seconds to start a worker process. With faults
    # arriving faster than workers start, nothing finishes and the run is cut
    # short as stuck, so give slow machines room before calling it that.
    kwargs.setdefault("stuck_after", 45.0)
    return ChaosConfig(**kwargs)


def assert_clean(result):
    assert result["ok"], result["violations"]
    stats = result["stats"]
    assert stats["done"] + stats["dead"] == stats["jobs"] == 150
    # Poison jobs must be dead. A healthy job may also die, but only if faults
    # really used up all 12 of its attempts; the checker verified that.
    assert stats["dead"] - stats["dead_after_faults_only"] == stats["poison_jobs"]
    assert result["unexpected_worker_exits"] == 0 and not result["stuck"]
    assert result["worker_processes_started"] == 3 + stats["kills"]


def test_killing_workers_loses_no_jobs_portable_pause_mode():
    result = run_chaos(11, small(pause_mode="stall"))
    assert result["pause_mode"] == "stall"
    assert_clean(result)


@pytest.mark.skipif(not HAS_SIGSTOP, reason="SIGSTOP does not exist on Windows")
def test_killing_and_freezing_workers_loses_no_jobs():
    result = run_chaos(12, small(pause_mode="sigstop"))
    assert result["pause_mode"] == "sigstop"
    assert_clean(result)


def test_real_processes_expose_the_claim_without_transaction_bug():
    failed: set[str] = set()
    for seed in range(3):  # a race, so allow a few tries; one is nearly always enough
        result = run_chaos(seed, small(jobs=300, workers=4, bug="claim-no-txn", pause_mode="stall"))
        failed |= set(result["failed"])
        if failed:
            break
    assert "lease-overlap" in failed or "duplicates" in failed


def test_auto_pause_mode_picks_what_the_platform_supports():
    assert ChaosConfig().resolved_pause_mode() == ("sigstop" if HAS_SIGSTOP else "stall")
    assert ChaosConfig(pause_mode="stall").resolved_pause_mode() == "stall"

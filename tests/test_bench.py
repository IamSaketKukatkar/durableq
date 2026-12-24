from __future__ import annotations

from durableq.bench import bench_enqueue, machine, percentile


def test_percentile_nearest_rank():
    values = [float(i) for i in range(1, 101)]
    assert percentile(values, 50) == 50.0
    assert percentile(values, 99) == 99.0
    assert percentile(values, 100) == 100.0
    assert percentile([7.0], 99) == 7.0
    assert percentile([1.0, 2.0], 50) == 1.0
    assert percentile([], 50) == 0.0


def test_bench_enqueue_single_and_batched():
    single = bench_enqueue(50, "normal", 1)
    batched = bench_enqueue(250, "NORMAL", 100)
    assert single["jobs"] == 50 and single["synchronous"] == "NORMAL"
    assert batched["batch"] == 100 and batched["jobs_per_second"] > 0


def test_machine_description_has_no_personal_details():
    info = machine()
    assert set(info) == {"platform", "machine", "cpu_count", "python", "sqlite"}

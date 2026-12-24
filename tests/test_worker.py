"""The worker loop: handlers, heartbeats, timeouts, shutdown, the process pool."""

from __future__ import annotations

import io
import json
import os
import signal
import subprocess
import sys
import threading
import time

import pytest

from durableq import PermanentFailure, Queue, RetryLater, UsageError, Worker
from durableq.worker import (
    Flag,
    WorkerOptions,
    describe_error,
    json_logger,
    load_handler,
    run_pool,
)


@pytest.fixture
def rq(db_path):
    """A queue on the real clock with fast retries."""
    queue = Queue(db_path, synchronous="NORMAL", retry_base=0.01, retry_cap=0.02)
    yield queue
    queue.close()


def make_worker(queue, handler, **kwargs):
    events: list[dict] = []
    kwargs.setdefault("poll", 0.01)
    kwargs.setdefault("exit_when_empty", True)
    worker = Worker(queue, "w", handler, worker_id="tester", on_event=events.append, **kwargs)
    return worker, events


def names(events):
    return [e["event"] for e in events]


def test_worker_runs_every_job_and_acks(rq):
    for i in range(5):
        rq.enqueue("w", i)
    seen = []
    worker, events = make_worker(rq, lambda job: seen.append(job.payload))
    assert worker.run() == 5
    assert seen == [0, 1, 2, 3, 4]
    assert rq.stats("w")[0]["done"] == 5
    assert names(events).count("job_succeeded") == 5
    assert names(events)[0] == "worker_started" and names(events)[-1] == "worker_stopped"


def test_failing_handler_is_retried_then_dead_lettered_with_the_error(rq):
    rq.enqueue("w", "x", max_attempts=3)

    def handler(job):
        raise ValueError(f"cannot parse {job.payload!r}")

    worker, events = make_worker(rq, handler)
    worker.run()
    dead = rq.dead_list("w")
    assert len(dead) == 1 and dead[0].attempts == 3
    assert dead[0].last_error.startswith("ValueError: cannot parse 'x' (test_worker.py:")
    failed = [e for e in events if e["event"] == "job_failed"]
    assert [e["next_state"] for e in failed] == ["ready", "ready", "dead"]
    assert failed[0]["retry_in"] is not None and failed[-1]["retry_in"] is None


def test_handler_that_fails_once_succeeds_on_retry(rq):
    rq.enqueue("w", "flaky")

    def handler(job):
        if job.attempts == 1:
            raise ConnectionError("temporary")

    worker, _ = make_worker(rq, handler)
    worker.run()
    row = rq.get(1)
    assert (row.state, row.attempts, row.last_error) == ("done", 2, row.last_error)
    assert "ConnectionError: temporary" in row.last_error


def test_permanent_failure_goes_straight_to_dead_letter_queue(rq):
    rq.enqueue("w", 1, max_attempts=10)

    def handler(job):
        raise PermanentFailure("invalid account")

    make_worker(rq, handler)[0].run()
    row = rq.get(1)
    assert (row.state, row.attempts) == ("dead", 1)


@pytest.mark.parametrize("delay", [0.05, -5, float("nan"), "soon"])
def test_retry_later_uses_the_handlers_delay_or_falls_back(rq, delay):
    rq.enqueue("w", 1)
    calls = []

    def handler(job):
        calls.append(time.monotonic())
        if len(calls) == 1:
            raise RetryLater(delay)

    make_worker(rq, handler)[0].run()
    assert len(calls) == 2 and rq.get(1).state == "done"


def test_max_jobs_stops_the_worker(rq):
    rq.enqueue_many("w", [1, 2, 3, 4])
    worker, _ = make_worker(rq, lambda job: None, max_jobs=3)
    assert worker.run() == 3
    assert rq.pending("w") == 1


def wait_until(condition, seconds=20.0):
    """Poll instead of sleeping a fixed time, so a slow machine cannot break the test."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.01)
    return False


def test_heartbeat_keeps_a_long_job_from_being_redelivered(rq):
    rq.enqueue("w", "long")
    runs = []
    events: list[dict] = []
    done = threading.Event()

    thief_got = []

    def thief():
        other = Queue(rq.path)
        while not done.is_set():
            job = other.claim("w", worker="thief", lease=30)
            if job is not None:
                thief_got.append(job)
            time.sleep(0.02)
        other.close()

    t = threading.Thread(target=thief)

    def handler(job):
        runs.append(job.fence)
        t.start()  # only now, so the worker is the one who claimed the job first
        # Run for about three lease times: wait until three heartbeats went out.
        assert wait_until(lambda: names(events).count("heartbeat") >= 3)

    worker = Worker(
        rq,
        "w",
        handler,
        worker_id="tester",
        on_event=events.append,
        lease=1.0,
        poll=0.01,
        max_jobs=1,
    )
    try:
        worker.run()
    finally:
        done.set()
        t.join()
    assert thief_got == []
    assert runs == [1] and rq.get(1).attempts == 1 and rq.get(1).state == "done"
    assert names(events).count("heartbeat") >= 3


def test_frozen_worker_loses_its_lease_and_its_ack_is_refused(rq):
    """Silence the heartbeats (as a frozen process would), let another worker take
    the job, then let the first one finish: its result must be discarded."""
    rq.enqueue("w", "contested")
    takeover = []
    box = {}

    def handler(job):
        box["worker"]._hb_gate.clear()  # "frozen": no heartbeats from here on
        other = Queue(rq.path)
        deadline = time.monotonic() + 5
        while not takeover and time.monotonic() < deadline:
            taken = other.claim("w", worker="second", lease=30)
            if taken is not None:
                takeover.append(taken)
            time.sleep(0.02)
        other.close()

    worker, events = make_worker(rq, handler, lease=0.2, max_jobs=1)
    box["worker"] = worker
    worker.run()
    assert len(takeover) == 1 and takeover[0].fence == 2
    assert "ack_rejected" in names(events) and "job_succeeded" not in names(events)
    row = rq.get(1)
    assert (row.state, row.lease_owner, row.fence) == ("leased", "second", 2)


def test_job_timeout_nacks_the_job_and_discards_the_late_result(rq):
    rq.enqueue("w", "slow", max_attempts=1)
    finished = []

    def handler(job):
        time.sleep(0.5)
        finished.append(job.id)

    worker, events = make_worker(rq, handler, job_timeout=0.1, max_jobs=1)
    worker.run()
    row = rq.get(1)
    assert row.state == "dead" and row.last_error == "timed out after 0.1 s"
    assert finished == [1]  # in-process the thread cannot be stopped...
    assert "job_timeout" in names(events)
    assert "job_succeeded" not in names(events)  # ...but its result is ignored


def test_stop_lets_the_running_job_finish(rq):
    rq.enqueue_many("w", ["a", "b", "c"])
    stop = threading.Event()
    seen = []

    def handler(job):
        seen.append(job.payload)
        stop.set()  # Ctrl-C arrives while the first job is running
        time.sleep(0.1)

    worker, _ = make_worker(rq, handler, exit_when_empty=False)
    assert worker.run(stop) == 1
    assert seen == ["a"]
    stats = rq.stats("w")[0]
    assert (stats["done"], stats["depth"], stats["in_flight"]) == (1, 2, 0)


def test_abort_releases_the_job_without_using_an_attempt(rq):
    rq.enqueue("w", "stubborn")
    stop, abort = threading.Event(), threading.Event()

    def handler(job):
        stop.set()
        abort.set()  # second Ctrl-C: do not wait for this handler
        wait_until(lambda: rq.get(job.id).state == "ready")  # a handler that will not stop

    worker, events = make_worker(rq, handler, exit_when_empty=False, lease=0.3)
    worker.run(stop, abort)
    row = rq.get(1)
    assert (row.state, row.attempts) == ("ready", 0)
    assert "job_released" in names(events) and "job_succeeded" not in names(events)


def test_grace_period_expiry_releases_the_job(rq):
    rq.enqueue("w", "slow")
    stop = threading.Event()

    def handler(job):
        stop.set()
        wait_until(lambda: rq.get(job.id).state == "ready")

    worker, events = make_worker(rq, handler, exit_when_empty=False, lease=0.3, grace=0.1)
    worker.run(stop)
    assert rq.get(1).state == "ready" and "job_released" in names(events)


def test_keyboard_interrupt_in_handler_releases_the_job(rq):
    rq.enqueue("w", 1)

    def handler(job):
        raise KeyboardInterrupt

    worker, events = make_worker(rq, handler)
    with pytest.raises(KeyboardInterrupt):
        worker.run()
    assert (rq.get(1).state, rq.get(1).attempts) == ("ready", 0)
    assert names(events)[-1] == "worker_stopped"


@pytest.mark.parametrize(
    "kwargs", [{"lease": 0}, {"poll": 0}, {"grace": -1}, {"job_timeout": 0}, {"max_jobs": 0}]
)
def test_bad_worker_options(rq, kwargs):
    with pytest.raises(UsageError):
        Worker(rq, "w", lambda job: None, **kwargs)


def test_load_handler_accepts_a_dotted_path():
    assert load_handler("durableq.examples:echo").__name__ == "echo"
    assert callable(load_handler("json:dumps"))


@pytest.mark.parametrize(
    "spec",
    [
        "",
        "durableq.examples",
        "durableq.examples:",
        ":echo",
        "durableq.examples:echo:extra",
        "durableq/examples.py:echo",
        "durableq.examples:echo()",
        "os;import:x",
        "__import__('os'):system",
        "durableq.examples:missing_function",
        "durableq.examples:__doc__",
        "no_such_module_anywhere:f",
        "C:\\handlers\\mod.py:f",
        None,
    ],
)
def test_load_handler_rejects_everything_else(spec):
    with pytest.raises(UsageError):
        load_handler(spec)


def test_json_logger_writes_one_json_object_per_line_and_hides_debug():
    stream = io.StringIO()
    log = json_logger(stream)
    log({"event": "job_claimed", "job": 1, "t": 123.0, "note": "héllo\nworld 🎉"})
    log({"event": "heartbeat", "job": 1})
    lines = stream.getvalue().splitlines()
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["event"] == "job_claimed" and record["note"] == "héllo\nworld 🎉"
    assert "ts" in record and "t" not in record
    verbose = io.StringIO()
    json_logger(verbose, verbose=True)({"event": "heartbeat"})
    assert json.loads(verbose.getvalue())["event"] == "heartbeat"


def test_json_logger_survives_a_closed_stream():
    stream = io.StringIO()
    stream.close()
    json_logger(stream)({"event": "job_claimed"})  # must not raise


def test_describe_error_names_the_file_and_line():
    try:
        raise KeyError("missing")
    except KeyError as exc:
        text = describe_error(exc)
    assert text.startswith("KeyError: 'missing' (test_worker.py:") and "in test_describe" in text


def test_keeper_reports_when_it_was_held_up_for_a_large_part_of_a_lease(rq, monkeypatch):
    """Simulate a frozen process: the keeper's clock jumps forward by a whole lease."""
    import durableq.worker as worker_module

    rq.enqueue("w", 1)
    real = time.monotonic
    jump = {"by": 0.0}
    monkeypatch.setattr(worker_module.time, "monotonic", lambda: real() + jump["by"])

    def handler(job):
        jump["by"] = 100.0
        time.sleep(0.3)

    worker, events = make_worker(rq, handler, lease=0.3, max_jobs=1)
    worker.run()
    stalled = [e for e in events if e["event"] == "keeper_stalled"]
    assert stalled and stalled[0]["gap"] >= 100.0


def test_flag_behaves_like_an_event():
    flag = Flag()
    assert not flag.is_set()
    started = time.monotonic()
    assert flag.wait(0.05) is False
    assert time.monotonic() - started >= 0.04
    flag.set()
    assert flag.is_set() and flag.wait(0.0) is True
    flag.clear()
    assert not flag.is_set()


@pytest.mark.procs
def test_pool_drains_a_queue_with_two_processes(db_path, tmp_path):
    marker = tmp_path / "ran.txt"
    with Queue(db_path) as q:
        q.enqueue_many("w", [{"path": str(marker)} for _ in range(20)])
    opts = WorkerOptions(poll=0.05, exit_when_empty=True, synchronous="NORMAL")
    code = run_pool(db_path, "w", "tests.helpers:marker_handler", 2, opts, install_signals=False)
    assert code == 0
    assert sorted(int(x) for x in marker.read_text(encoding="utf-8").split()) == list(range(1, 21))
    with Queue(db_path) as q:
        assert q.stats("w")[0]["done"] == 20


@pytest.mark.procs
def test_pool_kills_a_runaway_handler_and_dead_letters_its_job(db_path):
    with Queue(db_path) as q:
        q.enqueue("w", {"seconds": 30}, max_attempts=2)
        q.enqueue("w", {"seconds": 0})
    opts = WorkerOptions(
        poll=0.05,
        exit_when_empty=True,
        job_timeout=0.3,
        lease=5.0,
        synchronous="NORMAL",
        retry_base=0.01,
        retry_cap=0.02,
    )
    started = time.monotonic()
    code = run_pool(db_path, "w", "tests.helpers:slow_handler", 1, opts, install_signals=False)
    assert code == 0
    assert time.monotonic() - started < 25  # nowhere near the 30 s the handler wanted
    with Queue(db_path) as q:
        rows = q.list_jobs("w")
    assert (rows[0].state, rows[0].attempts, rows[0].last_error) == (
        "dead",
        2,
        "timed out after 0.3 s",
    )
    assert rows[1].state == "done"


@pytest.mark.procs
def test_pool_rejects_a_bad_handler_before_starting_anything(db_path):
    with pytest.raises(UsageError):
        run_pool(db_path, "w", "nope.nothing:f", 2, WorkerOptions(), install_signals=False)


@pytest.mark.procs
@pytest.mark.skipif(sys.platform == "win32", reason="sending Ctrl-C to a child needs a console")
def test_ctrl_c_lets_the_running_job_finish_and_exits_130(db_path, tmp_path):
    with Queue(db_path) as q:
        q.enqueue("w", {"seconds": 1.0})
        q.enqueue("w", {"seconds": 1.0})
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "durableq",
            "worker",
            "tests.helpers:slow_handler",
            "--db",
            db_path,
            "--queue",
            "w",
            "--poll",
            "0.05",
        ],
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    )
    deadline = time.monotonic() + 60
    with Queue(db_path) as q:
        while q.stats("w")[0]["in_flight"] == 0 and time.monotonic() < deadline:
            time.sleep(0.02)
    proc.send_signal(signal.SIGINT)
    _, stderr = proc.communicate(timeout=60)
    assert proc.returncode == 130
    events = [json.loads(line) for line in stderr.splitlines() if line.startswith("{")]
    assert [e["event"] for e in events].count("job_succeeded") == 1
    with Queue(db_path) as q:
        stats = q.stats("w")[0]
    assert (stats["done"], stats["depth"], stats["in_flight"]) == (1, 1, 0)

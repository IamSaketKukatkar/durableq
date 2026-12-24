"""The worker runtime: claim a job, run the handler, ack or nack, repeat.

One `Worker` runs one job at a time. `run_pool` starts several of them as
separate processes, which is what `durableq worker --concurrency N` does.

While a handler runs, a second thread (the "keeper") extends the lease
every third of the lease time, enforces the per-job timeout, and returns the
job to the queue if the worker is told to stop and the handler will not finish.
"""

from __future__ import annotations

import importlib
import json
import multiprocessing
import os
import re
import signal
import sys
import threading
import time
import traceback
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, TextIO

from durableq.errors import QueueBusyError, QueueError, StaleLeaseError, UsageError
from durableq.queue import Job, Queue, check_name

Handler = Callable[[Job], Any]
EventSink = Callable[[dict[str, Any]], None]

EXIT_JOB_TIMEOUT = 3  # a worker process killed itself because a handler overran
_DEBUG_EVENTS = frozenset({"heartbeat", "job_finishing"})
_HANDLER_RE = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*:[A-Za-z_][A-Za-z0-9_]*$"
)


class RetryLater(Exception):  # noqa: N818 - reads better in handler code
    """Raise from a handler to retry after `delay` seconds instead of the usual backoff."""

    def __init__(self, delay: float, message: str = "handler asked to retry later") -> None:
        super().__init__(message)
        self.delay = delay


class PermanentFailure(Exception):  # noqa: N818
    """Raise from a handler to send the job straight to the dead-letter queue."""


def load_handler(spec: str) -> Handler:
    """Import `package.module:function`.

    This is the only place user code is imported, and only from a path the
    operator typed on the command line. Nothing stored in the queue can choose
    what code runs: payloads are data and are only ever parsed as JSON.
    """
    if not isinstance(spec, str) or not _HANDLER_RE.match(spec):
        raise UsageError(f"handler must look like package.module:function (got {str(spec)[:80]!r})")
    module_name, func_name = spec.split(":")
    try:
        module = importlib.import_module(module_name)
    except Exception as exc:  # noqa: BLE001 - user module may fail in any way on import
        raise UsageError(
            f"cannot import handler module {module_name!r}: {type(exc).__name__}: {exc}"
        ) from None
    func = getattr(module, func_name, None)
    if not callable(func):
        raise UsageError(f"module {module_name!r} has no callable named {func_name!r}")
    return func


def json_logger(stream: TextIO | None = None, *, verbose: bool = False) -> EventSink:
    """Structured logs: one JSON object per line, written with a single write call."""
    lock = threading.Lock()

    def sink(event: dict[str, Any]) -> None:
        if not verbose and event.get("event") in _DEBUG_EVENTS:
            return
        record = {"ts": datetime.now(UTC).isoformat(timespec="milliseconds"), **event}
        record.pop("t", None)
        line = json.dumps(record, ensure_ascii=False, default=str) + "\n"
        out = stream if stream is not None else sys.stderr
        with lock:
            try:
                out.write(line)
                out.flush()
            except (OSError, ValueError):
                pass  # a closed log stream must not take the worker down

    return sink


def describe_error(exc: BaseException) -> str:
    """`ValueError: bad input (handlers.py:12 in send)`: enough to find the bug from the DLQ."""
    text = f"{type(exc).__name__}: {exc}"
    frames = traceback.extract_tb(exc.__traceback__)
    if frames:
        last = frames[-1]
        text += f" ({os.path.basename(last.filename)}:{last.lineno} in {last.name})"
    return text


@dataclass
class _Current:
    job: Job
    started: float
    last_beat: float
    lost: bool = False
    abandoned: bool = False


@dataclass
class WorkerOptions:
    lease: float = 30.0
    job_timeout: float | None = None
    poll: float = 1.0
    grace: float = 10.0
    max_jobs: int | None = None
    exit_when_empty: bool = False
    verbose: bool = False
    synchronous: str = "FULL"
    retry_base: float = 1.0
    retry_cap: float = 300.0


class Worker:
    """Runs jobs from one queue, one at a time, until told to stop."""

    def __init__(
        self,
        queue: Queue,
        queue_name: str,
        handler: Handler,
        *,
        worker_id: str | None = None,
        lease: float = 30.0,
        job_timeout: float | None = None,
        poll: float = 1.0,
        grace: float = 10.0,
        max_jobs: int | None = None,
        exit_when_empty: bool = False,
        on_event: EventSink | None = None,
        hard_exit: bool = False,
    ) -> None:
        self.q = queue
        self.queue_name = check_name("queue", queue_name)
        self.handler = handler
        self.worker_id = worker_id or f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
        if lease <= 0 or poll <= 0 or grace < 0:
            raise UsageError("lease and poll must be greater than 0, and grace at least 0")
        if job_timeout is not None and job_timeout <= 0:
            raise UsageError("job timeout must be greater than 0")
        if max_jobs is not None and max_jobs < 1:
            raise UsageError("max jobs must be at least 1")
        self.lease = float(lease)
        self.job_timeout = job_timeout
        self.poll = float(poll)
        self.grace = float(grace)
        self.max_jobs = max_jobs
        self.exit_when_empty = exit_when_empty
        self.hard_exit = hard_exit  # True inside a pool child: the process may kill itself
        self._on_event = on_event if on_event is not None else json_logger()
        self._lock = threading.Lock()
        self._current: _Current | None = None
        self._keeper_stop = threading.Event()
        self._stop: Any = threading.Event()
        self._abort: Any = None
        self._stop_seen: float | None = None
        # Test hook: while cleared, the keeper thread does nothing, which is
        # how the chaos harness imitates a frozen process on any platform.
        self._hb_gate = threading.Event()
        self._hb_gate.set()
        self.processed = 0

    # ------------------------------------------------------------------ events

    def _emit(self, event: str, job: Job | None = None, **fields: Any) -> None:
        record: dict[str, Any] = {
            "event": event,
            "worker": self.worker_id,
            "queue": self.queue_name,
            "t": self.q.clock(),
        }
        if job is not None:
            record.update(job=job.id, fence=job.fence, attempt=job.attempts)
        record.update(fields)
        self._on_event(record)

    # -------------------------------------------------------------------- loop

    def run(self, stop: Any = None, abort: Any = None) -> int:
        """Process jobs until `stop` is set. Returns how many jobs were handled.

        `stop` and `abort` are `threading.Event`-like objects. After `stop`, the
        current job gets `grace` seconds to finish; `abort` gives it none.
        """
        if stop is not None:
            self._stop = stop
        self._abort = abort
        keeper = threading.Thread(target=self._keeper, name="durableq-keeper", daemon=True)
        keeper.start()
        self._emit("worker_started", lease=self.lease, job_timeout=self.job_timeout)
        idle_wait = min(0.02, self.poll)
        try:
            while not self._stop.is_set():
                if self.max_jobs is not None and self.processed >= self.max_jobs:
                    break
                if not _parent_alive():
                    self._emit("parent_gone")
                    break
                try:
                    job = self.q.claim(self.queue_name, worker=self.worker_id, lease=self.lease)
                except QueueBusyError as exc:
                    self._emit("queue_busy", error=str(exc))
                    self._stop.wait(self.poll)
                    continue
                if job is None:
                    if self.exit_when_empty and self.q.pending(self.queue_name) == 0:
                        break
                    # Back off while idle so an empty queue costs almost nothing.
                    self._stop.wait(idle_wait)
                    idle_wait = min(idle_wait * 2, self.poll)
                    continue
                idle_wait = min(0.02, self.poll)
                self._run_one(job)
                self.processed += 1
        finally:
            self._keeper_stop.set()
            keeper.join(timeout=5.0)
            self._emit("worker_stopped", processed=self.processed)
        return self.processed

    def _run_one(self, job: Job) -> None:
        now = time.monotonic()
        current = _Current(job=job, started=now, last_beat=now)
        with self._lock:
            self._current = current
        self._emit("job_claimed", job, at=job.claimed_at, lease_until=job.lease_expires_at)
        error: BaseException | None = None
        try:
            self.handler(job)
        except Exception as exc:  # noqa: BLE001 - any handler failure becomes a nack
            error = exc
        except BaseException:
            # Ctrl-C or SystemExit inside the handler: hand the job back, then stop.
            with self._lock:
                self._current = None
                abandoned = current.abandoned
            if not abandoned:
                self._give_back(job, "interrupted")
            raise
        # Taking the lock here means the keeper is not half-way through a
        # heartbeat or a timeout for this job while we finish it.
        with self._lock:
            self._current = None
            abandoned = current.abandoned
        if abandoned:
            return  # the keeper already nacked or released it
        duration_ms = round((time.monotonic() - current.started) * 1000, 1)
        if error is None:
            self._emit("job_finishing", job, outcome="ack")
            try:
                self.q.ack(job)
            except StaleLeaseError:
                self._emit(
                    "ack_rejected",
                    job,
                    duration_ms=duration_ms,
                    reason="lease expired and the job was given to another worker",
                )
            except QueueBusyError as exc:
                # Not lost: the lease will run out and the job will be delivered again.
                self._emit("ack_failed", job, error=str(exc))
            else:
                self._emit("job_succeeded", job, duration_ms=duration_ms)
            return
        self._emit("job_finishing", job, outcome="nack")
        message = describe_error(error)
        delay = None
        if isinstance(error, RetryLater):
            wanted = error.delay
            if isinstance(wanted, (int, float)) and not isinstance(wanted, bool) and wanted >= 0:
                delay = min(float(wanted), 365 * 86400.0)
        try:
            result = self.q.nack(
                job, message, delay=delay, permanent=isinstance(error, PermanentFailure)
            )
        except StaleLeaseError:
            self._emit("nack_rejected", job, error=message)
        except QueueBusyError as exc:
            self._emit("nack_failed", job, error=str(exc))
        else:
            retry_in = (
                None if result.retry_at is None else round(result.retry_at - self.q.clock(), 3)
            )
            self._emit(
                "job_failed",
                job,
                error=message,
                duration_ms=duration_ms,
                next_state=result.state,
                retry_in=retry_in,
            )

    def _give_back(self, job: Job, why: str) -> None:
        self._emit("job_finishing", job, outcome="release")
        try:
            self.q.release(job)
        except (StaleLeaseError, QueueBusyError) as exc:
            self._emit("release_failed", job, error=str(exc))
        else:
            self._emit("job_released", job, reason=why)

    # ------------------------------------------------------------------ keeper

    def _keeper(self) -> None:
        beat_every = self.lease / 3.0
        # Wake twice per heartbeat interval, so heartbeats go out between a
        # third and a half of a lease apart, never later.
        tick = min(beat_every / 2.0, 0.5)
        if self.job_timeout is not None:
            tick = min(tick, self.job_timeout / 4.0)
        tick = max(tick, 0.005)
        stall_limit = max(self.lease * 0.3, tick * 1.5)
        last = time.monotonic()
        while not self._keeper_stop.wait(tick):
            now = time.monotonic()
            gap, last = now - last, now
            if gap > stall_limit:
                # This thread did not get to run (or was stuck in a database
                # call) for a large part of a lease: the process was frozen,
                # starved of CPU, or waiting for the write lock. Heartbeats are
                # at most half a lease apart, so any delay that could cost us
                # the lease is longer than this limit and gets a log line.
                self._emit("keeper_stalled", gap=round(gap, 3))
            if not self._hb_gate.is_set():
                continue
            try:
                self._keeper_tick(beat_every)
            except Exception as exc:  # noqa: BLE001 - the keeper must outlive any one error
                self._emit("keeper_error", error=f"{type(exc).__name__}: {exc}")

    def _keeper_tick(self, beat_every: float) -> None:
        with self._lock:
            cur = self._current
            if cur is None or cur.abandoned:
                return
            now = time.monotonic()
            stopping = self._stop.is_set()
            if stopping and self._stop_seen is None:
                self._stop_seen = now
            aborting = self._abort is not None and self._abort.is_set()
            out_of_grace = (
                stopping and self._stop_seen is not None and now - self._stop_seen >= self.grace
            )
            if aborting or out_of_grace:
                cur.abandoned = True
                self._give_back(cur.job, "shutdown: handler did not finish in time")
                if self.hard_exit:
                    self._emit("worker_stopped", processed=self.processed)
                    os._exit(0)
                return
            if self.job_timeout is not None and now - cur.started >= self.job_timeout:
                cur.abandoned = True
                self._emit("job_finishing", cur.job, outcome="timeout")
                message = f"timed out after {self.job_timeout:g} s"
                try:
                    result = self.q.nack(cur.job, message)
                    self._emit("job_timeout", cur.job, error=message, next_state=result.state)
                except StaleLeaseError:
                    self._emit("nack_rejected", cur.job, error=message)
                if self.hard_exit:
                    # A thread cannot be stopped from outside, so the only way to
                    # really end a runaway handler is to end the process. The
                    # pool starts a replacement.
                    os._exit(EXIT_JOB_TIMEOUT)
                return
            if not cur.lost and now - cur.last_beat >= beat_every:
                try:
                    until = self.q.heartbeat(cur.job)
                except StaleLeaseError:
                    cur.lost = True
                    self._emit("lease_lost", cur.job)
                else:
                    cur.last_beat = now
                    self._emit("heartbeat", cur.job, lease_until=until)


class Flag:
    """A stop signal shared between processes that is safe to use with hard kills.

    `multiprocessing.Event` protects its state with a lock. If a process is
    killed at the instant it holds that lock (inside `is_set()` or `wait()`),
    the lock is never released and every other process blocks on it forever.
    The chaos harness hit exactly that. This flag is one byte of shared memory
    with no lock at all: reading or writing it cannot block.
    """

    def __init__(self, ctx: Any = None) -> None:
        ctx = ctx if ctx is not None else multiprocessing.get_context("spawn")
        self._value = ctx.RawValue("b", 0)

    def set(self) -> None:
        self._value.value = 1

    def clear(self) -> None:
        self._value.value = 0

    def is_set(self) -> bool:
        return bool(self._value.value)

    def wait(self, timeout: float | None = None) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        while not self._value.value:
            left = 0.05 if deadline is None else deadline - time.monotonic()
            if left <= 0:
                return False
            time.sleep(min(left, 0.05))
        return True


def _parent_alive() -> bool:
    parent = multiprocessing.parent_process()
    return parent is None or parent.is_alive()


# --------------------------------------------------------------------------- pool


def _pool_child(
    db: str,
    queue_name: str,
    handler_spec: str,
    worker_id: str,
    opts: WorkerOptions,
    stop: Any,
    abort: Any,
) -> None:
    """Entry point of one worker process (started with the 'spawn' method)."""
    # The parent decides when to stop; a Ctrl-C must not cut a job in half.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    sink = json_logger(verbose=opts.verbose)
    try:
        handler = load_handler(handler_spec)
        queue = Queue(
            db, synchronous=opts.synchronous, retry_base=opts.retry_base, retry_cap=opts.retry_cap
        )
    except QueueError as exc:
        sink({"event": "worker_failed_to_start", "worker": worker_id, "error": str(exc)})
        sys.exit(2)
    worker = Worker(
        queue,
        queue_name,
        handler,
        worker_id=worker_id,
        lease=opts.lease,
        job_timeout=opts.job_timeout,
        poll=opts.poll,
        grace=opts.grace,
        max_jobs=opts.max_jobs,
        exit_when_empty=opts.exit_when_empty,
        on_event=sink,
        hard_exit=True,
    )
    try:
        worker.run(stop, abort)
    except Exception as exc:  # noqa: BLE001 - report one line, let the pool restart us
        sink(
            {
                "event": "worker_crashed",
                "worker": worker_id,
                "error": f"{type(exc).__name__}: {exc}",
            }
        )
        sys.exit(1)
    finally:
        queue.close()


def run_pool(
    db: str,
    queue_name: str,
    handler_spec: str,
    concurrency: int,
    opts: WorkerOptions,
    *,
    install_signals: bool = True,
    stop: Any = None,
) -> int:
    """Run `concurrency` worker processes until Ctrl-C. Returns the exit code.

    First Ctrl-C (or SIGTERM): stop taking jobs, let running handlers finish
    (up to `grace` seconds, then their jobs are released back to the queue).
    Second Ctrl-C: release in-flight jobs immediately.
    """
    load_handler(handler_spec)  # fail fast in the parent with a clear message
    ctx = multiprocessing.get_context("spawn")
    stop = stop if stop is not None else Flag(ctx)
    abort = Flag(ctx)
    sink = json_logger(verbose=opts.verbose)
    interrupted = {"count": 0}

    def on_signal(signum: int, _frame: Any) -> None:
        interrupted["count"] += 1
        if interrupted["count"] == 1:
            stop.set()
        else:
            abort.set()

    previous: dict[int, Any] = {}
    if install_signals:
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous[sig] = signal.signal(sig, on_signal)

    base = f"{os.getpid()}"
    serial = 0

    def start() -> multiprocessing.process.BaseProcess:
        nonlocal serial
        serial += 1
        proc = ctx.Process(
            target=_pool_child,
            args=(db, queue_name, handler_spec, f"{base}-w{serial}", opts, stop, abort),
            name=f"durableq-worker-{serial}",
        )
        proc.start()
        return proc

    children = [start() for _ in range(concurrency)]
    born = {proc.pid: time.monotonic() for proc in children}
    failed_to_start = False
    quick_deaths = 0
    try:
        while children and not stop.is_set():
            time.sleep(0.1)
            for proc in list(children):
                if proc.is_alive():
                    continue
                children.remove(proc)
                code = proc.exitcode
                if code == 0 or stop.is_set():
                    continue  # finished its work (--max-jobs / --exit-when-empty)
                if code == 2:
                    failed_to_start = True
                    stop.set()
                    continue
                reason = "handler timeout" if code == EXIT_JOB_TIMEOUT else "crashed"
                lived = time.monotonic() - born.pop(proc.pid, time.monotonic())
                quick_deaths = quick_deaths + 1 if (lived < 2.0 and reason == "crashed") else 0
                if quick_deaths >= 5:
                    # Something is broken for good (disk gone, file corrupt...).
                    sink({"event": "pool_giving_up", "reason": "workers keep crashing at once"})
                    failed_to_start = True
                    stop.set()
                    continue
                sink({"event": "worker_restarted", "exit_code": code, "reason": reason})
                time.sleep(min(0.2 * quick_deaths, 1.0))
                replacement = start()
                born[replacement.pid] = time.monotonic()
                children.append(replacement)
        # Shutting down: children see `stop`, finish or release, and exit.
        deadline = time.monotonic() + opts.grace + 10.0
        for proc in children:
            proc.join(timeout=max(0.1, deadline - time.monotonic()))
        for proc in children:
            if proc.is_alive():
                # Last resort. Its job is not lost: the lease simply runs out.
                sink({"event": "worker_killed", "pid": proc.pid})
                proc.kill()
                proc.join(timeout=5.0)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    if failed_to_start:
        return 1
    return 130 if interrupted["count"] else 0

"""Command line interface.

Exit codes: 0 success, 1 the operation failed (chaos found a violation, the
database could not be used), 2 usage error (bad flag, bad payload, bad handler
path), 130 interrupted with Ctrl-C.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import sys
import time
from collections.abc import Sequence
from typing import Any

from durableq import __version__
from durableq.errors import QueueError, UsageError
from durableq.queue import DEFAULT_MAX_ATTEMPTS, DEFAULT_MAX_PAYLOAD_BYTES, TEST_BUGS, Job, Queue

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2
EXIT_INTERRUPTED = 130

MAX_PAYLOAD_FILE_BYTES = 4 * DEFAULT_MAX_PAYLOAD_BYTES  # generous: JSON may have whitespace


# ------------------------------------------------------------------ flag types


def _number(text: str, *, minimum: float, exclusive: bool, what: str) -> float:
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a number") from None
    if not math.isfinite(value) or value < minimum or (exclusive and value == minimum):
        raise argparse.ArgumentTypeError(f"must be {what} (got {text})")
    return value


def positive_float(text: str) -> float:
    return _number(text, minimum=0.0, exclusive=True, what="greater than 0")


def non_negative_float(text: str) -> float:
    return _number(text, minimum=0.0, exclusive=False, what="0 or more")


def positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number") from None
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1 (got {text})")
    return value


def any_int(text: str) -> int:
    try:
        return int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number") from None


def int_list(text: str) -> list[int]:
    values = [positive_int(part) for part in text.split(",") if part.strip()]
    if not values:
        raise argparse.ArgumentTypeError("give at least one number, e.g. 1,4,8")
    if max(values) > 64:
        raise argparse.ArgumentTypeError("at most 64 workers")
    return values


def float_list(text: str) -> list[float]:
    values = [non_negative_float(part) for part in text.split(",") if part.strip()]
    if not values:
        raise argparse.ArgumentTypeError("give at least one number, e.g. 0,5")
    return values


# ---------------------------------------------------------------------- parser


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--db",
        default=os.environ.get("DURABLEQ_DB", "durableq.db"),
        help="queue database file (default: $DURABLEQ_DB or ./durableq.db)",
    )
    common.add_argument("--json", action="store_true", help="machine-readable JSON output")
    with_queue = argparse.ArgumentParser(add_help=False)
    with_queue.add_argument(
        "--queue", "-q", default="default", help="queue name (default: default)"
    )

    parser = argparse.ArgumentParser(
        prog="durableq",
        description="A durable, at-least-once job queue in one SQLite file.",
    )
    parser.add_argument("--version", action="version", version=f"durableq {__version__}")
    sub = parser.add_subparsers(dest="command", metavar="COMMAND")

    p = sub.add_parser("enqueue", parents=[common, with_queue], help="add a job")
    p.add_argument("payload", nargs="?", help="JSON payload, or - to read it from stdin")
    p.add_argument("--payload-file", metavar="PATH", help="read the JSON payload from a file")
    p.add_argument("--delay", type=non_negative_float, default=0.0, metavar="SECONDS")
    p.add_argument("--priority", type=any_int, default=0, help="higher runs first")
    p.add_argument("--key", help="idempotency key: enqueueing the same key again is a no-op")
    p.add_argument("--group", help="FIFO group: jobs in a group run in order, one at a time")
    p.add_argument("--max-attempts", type=positive_int, default=DEFAULT_MAX_ATTEMPTS)
    p.add_argument(
        "--every",
        type=positive_float,
        metavar="SECONDS",
        help="recurring: re-run this long after each run",
    )
    p.set_defaults(func=cmd_enqueue)

    p = sub.add_parser("worker", parents=[common, with_queue], help="run jobs")
    p.add_argument("handler", help="function to call for each job, as package.module:function")
    p.add_argument("--concurrency", "-c", type=positive_int, default=1, help="worker processes")
    p.add_argument(
        "--lease",
        type=positive_float,
        default=30.0,
        metavar="SECONDS",
        help="visibility timeout; extended automatically while a job runs",
    )
    p.add_argument(
        "--timeout",
        type=positive_float,
        metavar="SECONDS",
        help="fail a job (and restart its worker process) if the handler runs longer",
    )
    p.add_argument(
        "--poll",
        type=positive_float,
        default=1.0,
        metavar="SECONDS",
        help="longest wait between checks of an empty queue",
    )
    p.add_argument(
        "--grace",
        type=non_negative_float,
        default=10.0,
        metavar="SECONDS",
        help="on Ctrl-C, how long running jobs may take to finish",
    )
    p.add_argument("--max-jobs", type=positive_int, help="each worker stops after this many jobs")
    p.add_argument("--exit-when-empty", action="store_true", help="stop once the queue is drained")
    p.add_argument("--retry-base", type=positive_float, default=1.0, metavar="SECONDS")
    p.add_argument("--retry-cap", type=positive_float, default=300.0, metavar="SECONDS")
    p.add_argument("--synchronous", choices=["normal", "full"], default="full")
    p.add_argument("--verbose", action="store_true", help="also log heartbeats")
    p.set_defaults(func=cmd_worker)

    p = sub.add_parser("stats", parents=[common], help="depth, in-flight, oldest age, dead count")
    p.add_argument("--queue", "-q", help="only this queue (default: all)")
    p.set_defaults(func=cmd_stats)

    p = sub.add_parser(
        "peek", parents=[common, with_queue], help="show the next jobs without taking them"
    )
    p.add_argument("--limit", "-n", type=positive_int, default=10)
    p.set_defaults(func=cmd_peek)

    p = sub.add_parser("dead", help="inspect and repair the dead-letter queue")
    dead = p.add_subparsers(dest="dead_command", metavar="ACTION")
    d = dead.add_parser(
        "list", parents=[common, with_queue], help="show dead jobs and their last error"
    )
    d.add_argument("--limit", "-n", type=positive_int, default=50)
    d.set_defaults(func=cmd_dead_list)
    for name, func, text in (
        ("retry", cmd_dead_retry, "put dead jobs back in the queue with fresh attempts"),
        ("purge", cmd_dead_purge, "delete dead jobs for good"),
    ):
        d = dead.add_parser(name, parents=[common, with_queue], help=text)
        d.add_argument("ids", nargs="*", type=positive_int, metavar="JOB_ID")
        d.add_argument("--all", action="store_true", help="every dead job in the queue")
        d.set_defaults(func=func)
    p.set_defaults(func=lambda args: _usage(p, "dead needs an action: list, retry or purge"))

    p = sub.add_parser("prune", parents=[common, with_queue], help="delete old finished jobs")
    p.add_argument("--older-than", type=non_negative_float, required=True, metavar="SECONDS")
    p.set_defaults(func=cmd_prune)

    p = sub.add_parser(
        "chaos",
        help="kill and freeze real workers, then check that no job was lost",
        description="Runs against a fresh temporary database; --db is not used.",
    )
    p.add_argument("--json", action="store_true")
    p.add_argument("--runs", type=positive_int, default=3, help="real-process runs (default 3)")
    p.add_argument("--jobs", type=positive_int, help="jobs per run (default 1500; 120 with --sim)")
    p.add_argument(
        "--workers", type=positive_int, help="worker processes (default 6; 4 with --sim)"
    )
    p.add_argument("--seed", type=any_int, default=1, help="first seed")
    p.add_argument("--lease", type=positive_float, default=1.0, metavar="SECONDS")
    p.add_argument(
        "--fault-every",
        type=positive_float,
        default=0.3,
        metavar="SECONDS",
        help="mean time between kills/pauses in real-process runs",
    )
    p.add_argument("--pause-mode", choices=["auto", "sigstop", "stall"], default="auto")
    p.add_argument(
        "--sim",
        action="store_true",
        help="deterministic single-process simulation with a fake clock",
    )
    p.add_argument("--seeds", type=positive_int, default=1000, help="with --sim: how many seeds")
    p.add_argument(
        "--procs",
        type=positive_int,
        default=max(1, (os.cpu_count() or 2) - 1),
        help="with --sim: processes to spread seeds over",
    )
    p.add_argument(
        "--out", metavar="PATH", help="also write the full JSON result here (- for stdout)"
    )
    # Hidden on purpose: switches on a deliberate bug to prove the checks catch it.
    p.add_argument("--bug", choices=TEST_BUGS, help=argparse.SUPPRESS)
    p.set_defaults(func=cmd_chaos)

    p = sub.add_parser(
        "bench",
        help="measure enqueue and end-to-end throughput",
        description="Runs against fresh temporary databases; --db is not used.",
    )
    p.add_argument("--json", action="store_true")
    p.add_argument("--jobs", type=positive_int, default=20000)
    p.add_argument("--workers", type=int_list, default=[1, 4, 8], metavar="N,N,...")
    p.add_argument(
        "--work-ms",
        type=float_list,
        default=[0.0, 5.0],
        metavar="MS,MS,...",
        help="handler time per job to simulate (default 0,5)",
    )
    p.add_argument("--synchronous", choices=["normal", "full"], default="normal")
    p.add_argument("--out", metavar="PATH", help="also write the JSON result here (- for stdout)")
    p.set_defaults(func=cmd_bench)
    return parser


def _usage(parser: argparse.ArgumentParser, message: str) -> int:
    parser.error(message)
    return EXIT_USAGE  # pragma: no cover - parser.error exits


# --------------------------------------------------------------------- helpers


def _open(args: argparse.Namespace, *, create: bool = False) -> Queue:
    """Open the queue file. Only `enqueue` and `worker` may create a new one."""
    if not create and args.db != ":memory:" and not os.path.exists(args.db):
        raise QueueError(f"no queue database at {args.db} (enqueue a job first, or check --db)")
    return Queue(args.db)


def _print_json(value: Any) -> None:
    sys.stdout.write(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def _write_out(path: str | None, value: Any) -> None:
    """Write a JSON result atomically (temp file + rename), or to stdout for `-`."""
    if not path:
        return
    text = json.dumps(value, ensure_ascii=False, indent=2) + "\n"
    if path == "-":
        sys.stdout.write(text)
        return
    if os.path.isdir(path):
        raise UsageError(f"--out {path} is a folder; give a file name")
    tmp = f"{path}.{os.getpid()}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
        os.replace(tmp, path)
    except OSError as exc:
        try:
            os.unlink(tmp)
        except OSError:
            pass  # nothing to clean up
        raise QueueError(f"cannot write {path}: {exc.strerror or exc}") from None


def _read_payload(args: argparse.Namespace) -> Any:
    if args.payload_file and args.payload is not None:
        raise UsageError("give the payload either as an argument or with --payload-file, not both")
    if args.payload_file:
        path = args.payload_file
        if os.path.isdir(path):
            raise UsageError(f"{path} is a folder, not a payload file")
        try:
            with open(path, "rb") as handle:
                raw = handle.read(MAX_PAYLOAD_FILE_BYTES + 1)
        except OSError as exc:
            raise UsageError(f"cannot read {path}: {exc.strerror or exc}") from None
        source = path
    elif args.payload == "-":
        raw = sys.stdin.buffer.read(MAX_PAYLOAD_FILE_BYTES + 1)
        source = "stdin"
    elif args.payload is not None:
        raw = args.payload.encode("utf-8", errors="surrogatepass")
        source = "the payload argument"
    else:
        raise UsageError("no payload: pass JSON as an argument, - for stdin, or --payload-file")
    if len(raw) > MAX_PAYLOAD_FILE_BYTES:
        raise UsageError(f"{source} is larger than {MAX_PAYLOAD_FILE_BYTES} bytes")
    try:
        text = raw.decode("utf-8-sig")  # tolerate a byte-order mark from Windows editors
    except UnicodeDecodeError:
        raise UsageError(f"{source} is not valid UTF-8 text") from None
    try:
        return json.loads(text, parse_constant=_reject_constant)
    except (ValueError, RecursionError) as exc:
        raise UsageError(f"{source} is not valid JSON: {exc}") from None


def _reject_constant(name: str) -> Any:
    raise ValueError(f"{name} is not allowed in JSON")


def _age(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    if seconds < 120:
        return f"{seconds:.1f}s"
    if seconds < 7200:
        return f"{seconds / 60:.1f}m"
    return f"{seconds / 3600:.1f}h"


def _short(value: Any, width: int) -> str:
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    text = " ".join(text.split())
    return text if len(text) <= width else text[: width - 1] + "…"


def _table(headers: list[str], rows: list[list[str]]) -> str:
    widths = [
        max(len(h), *(len(r[i]) for r in rows)) if rows else len(h) for i, h in enumerate(headers)
    ]
    lines = ["  ".join(h.ljust(w) for h, w in zip(headers, widths, strict=True)).rstrip()]
    for row in rows:
        lines.append("  ".join(c.ljust(w) for c, w in zip(row, widths, strict=True)).rstrip())
    return "\n".join(lines)


# -------------------------------------------------------------------- commands


def cmd_enqueue(args: argparse.Namespace) -> int:
    payload = _read_payload(args)
    with _open(args, create=True) as queue:
        result = queue.enqueue(
            args.queue,
            payload,
            delay=args.delay,
            priority=args.priority,
            idempotency_key=args.key,
            group=args.group,
            max_attempts=args.max_attempts,
            every=args.every,
        )
    if args.json:
        _print_json({"job_id": result.job_id, "created": result.created, "queue": args.queue})
    elif result.created:
        print(f"enqueued job {result.job_id} on queue {args.queue}")
    else:
        print(f"job {result.job_id} already exists for key {args.key!r}; nothing added")
    return EXIT_OK


def cmd_worker(args: argparse.Namespace) -> int:
    from durableq.worker import WorkerOptions, run_pool

    if args.retry_cap < args.retry_base:
        raise UsageError("--retry-cap must be at least --retry-base")
    if args.concurrency > 256:
        raise UsageError("--concurrency must be at most 256")
    # Handler modules usually live in the folder the command is run from.
    if "" not in sys.path and os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())
    # Open once here so a bad path or a corrupt file is reported before any
    # process is started.
    Queue(args.db, synchronous=args.synchronous).close()
    opts = WorkerOptions(
        lease=args.lease,
        job_timeout=args.timeout,
        poll=args.poll,
        grace=args.grace,
        max_jobs=args.max_jobs,
        exit_when_empty=args.exit_when_empty,
        verbose=args.verbose,
        synchronous=args.synchronous,
        retry_base=args.retry_base,
        retry_cap=args.retry_cap,
    )
    return run_pool(args.db, args.queue, args.handler, args.concurrency, opts)


def cmd_stats(args: argparse.Namespace) -> int:
    with _open(args) as queue:
        stats = queue.stats(args.queue)
        settings = queue.pragmas()
        version = queue.schema_version()
    if args.json:
        _print_json({"queues": stats, "schema_version": version, "sqlite": settings})
        return EXIT_OK
    if not stats:
        print("no jobs yet")
        return EXIT_OK
    rows = [
        [
            s["queue"],
            str(s["depth"]),
            str(s["delayed"]),
            str(s["in_flight"]),
            _age(s["oldest_age_seconds"]),
            str(s["dead"]),
            str(s["done"]),
        ]
        for s in stats
    ]
    print(_table(["queue", "depth", "delayed", "in-flight", "oldest", "dead", "done"], rows))
    return EXIT_OK


def _job_rows(jobs: list[Job], now: float, *, error: bool) -> tuple[list[str], list[list[str]]]:
    headers = ["id", "pri", "attempts", "due" if not error else "died", "group", "payload"]
    if error:
        headers.append("last error")
    rows = []
    for job in jobs:
        if error:
            when = (
                _age(None if job.finished_at is None else max(0.0, now - job.finished_at)) + " ago"
            )
        else:
            wait = job.available_at - now
            when = "now" if wait <= 0 else "in " + _age(wait)
        row = [
            str(job.id),
            str(job.priority),
            f"{job.attempts}/{job.max_attempts}",
            when,
            job.group or "-",
            _short(job.payload, 48),
        ]
        if error:
            row.append(_short(job.last_error or "", 70))
        rows.append(row)
    return headers, rows


def cmd_peek(args: argparse.Namespace) -> int:
    with _open(args) as queue:
        jobs = queue.peek(args.queue, args.limit)
        now = queue.clock()
    if args.json:
        _print_json([job.to_dict() for job in jobs])
    elif not jobs:
        print(f"queue {args.queue} has no waiting jobs")
    else:
        print(_table(*_job_rows(jobs, now, error=False)))
    return EXIT_OK


def cmd_dead_list(args: argparse.Namespace) -> int:
    with _open(args) as queue:
        jobs = queue.dead_list(args.queue, args.limit)
        now = queue.clock()
    if args.json:
        _print_json([job.to_dict() for job in jobs])
    elif not jobs:
        print(f"queue {args.queue} has no dead jobs")
    else:
        print(_table(*_job_rows(jobs, now, error=True)))
    return EXIT_OK


def _dead_targets(args: argparse.Namespace) -> list[int] | None:
    if args.all and args.ids:
        raise UsageError("give job ids or --all, not both")
    if not args.all and not args.ids:
        raise UsageError("give one or more job ids, or --all")
    return None if args.all else list(args.ids)


def cmd_dead_retry(args: argparse.Namespace) -> int:
    targets = _dead_targets(args)
    with _open(args) as queue:
        count = queue.dead_retry(args.queue, targets)
    return _dead_done(args, "retried", count, targets)


def cmd_dead_purge(args: argparse.Namespace) -> int:
    targets = _dead_targets(args)
    with _open(args) as queue:
        count = queue.dead_purge(args.queue, targets)
    return _dead_done(args, "purged", count, targets)


def _dead_done(args: argparse.Namespace, verb: str, count: int, targets: list[int] | None) -> int:
    missing = 0 if targets is None else len(set(targets)) - count
    if args.json:
        _print_json({verb: count, "not_dead_or_not_found": missing, "queue": args.queue})
    else:
        print(f"{verb} {count} dead job(s) on queue {args.queue}")
        if missing:
            print(f"{missing} id(s) were not dead jobs of this queue", file=sys.stderr)
    return EXIT_FAILED if missing else EXIT_OK


def cmd_prune(args: argparse.Namespace) -> int:
    with _open(args) as queue:
        count = queue.prune(args.queue, args.older_than)
    if args.json:
        _print_json({"pruned": count, "queue": args.queue})
    else:
        print(f"deleted {count} finished job(s) from queue {args.queue}")
    return EXIT_OK


def cmd_chaos(args: argparse.Namespace) -> int:
    from durableq.sim import SimConfig, run_many, summarize

    started = time.time()
    if args.sim:
        jobs, workers = args.jobs or 120, args.workers or 4
        if workers > 64 or jobs > 100_000:
            raise UsageError("--sim supports at most 64 workers and 100000 jobs per seed")
        config = SimConfig(jobs=jobs, workers=workers, lease=args.lease, bug=args.bug)
        results = run_many(range(args.seed, args.seed + args.seeds), config, args.procs)
        mode = "simulation"
    else:
        from durableq.chaos import HAS_SIGSTOP, ChaosConfig, run_chaos

        jobs, workers = args.jobs or 1500, args.workers or 6
        if workers > 64 or jobs > 1_000_000:
            raise UsageError("chaos supports at most 64 workers and 1000000 jobs per run")
        if args.pause_mode == "sigstop" and not HAS_SIGSTOP:
            raise UsageError("this platform has no SIGSTOP; use --pause-mode stall")
        config = ChaosConfig(
            jobs=jobs,
            workers=workers,
            lease=args.lease,
            fault_every=args.fault_every,
            pause_mode=args.pause_mode,
            bug=args.bug,
        )
        results = []
        for index in range(args.runs):
            result = run_chaos(args.seed + index, config)
            results.append(result)
            if not args.json:
                stats = result["stats"]
                verdict = "ok" if result["ok"] else "VIOLATION " + ",".join(result["failed"])
                print(
                    f"run {index + 1}/{args.runs} seed {result['seed']}: {stats['jobs']} jobs, "
                    f"{stats['kills']} kills, {stats['pauses']} pauses, "
                    f"{stats['duplicate_runs']} duplicate runs, {result['seconds']:.1f} s: "
                    f"{verdict}",
                    flush=True,
                )
        mode = f"real processes ({results[0]['pause_mode']} pauses)"
    totals = summarize(results)
    totals.update(
        mode=mode,
        date=time.strftime("%Y-%m-%d"),
        jobs_per_run=jobs,
        workers=workers,
        lease=args.lease,
        bug=args.bug,
        wall_seconds=round(time.time() - started, 1),
    )
    if args.sim:
        # Thousands of seeds: keep the totals and which seeds failed, so any
        # of them can be replayed with --seed N --seeds 1.
        failing = [r["seed"] for r in results if not r["ok"]]
        full = {"totals": totals, "failing_seeds": failing[:200]}
    else:
        full = {"totals": totals, "runs": results}
    _write_out(args.out, full)
    if args.json:
        if args.out != "-":
            _print_json(full)
    else:
        print(_chaos_text(totals))
    return EXIT_OK if totals["runs_with_violations"] == 0 else EXIT_FAILED


def _chaos_text(t: dict[str, Any]) -> str:
    causes = t["duplicate_causes"]
    lines = [
        f"mode: {t['mode']}" + (f"   PLANTED BUG: {t['bug']}" if t["bug"] else ""),
        f"runs: {t['runs']}   jobs: {t['jobs']}   deliveries: {t['deliveries']}   "
        f"workers per run: {t['workers']}   lease: {t['lease']:g} s",
        f"faults: {t['kills']} hard kills, {t['pauses']} pauses longer than the lease",
        f"finished: {t['done']} done, {t['dead']} dead-lettered "
        f"({t['dead_after_faults_only']} of them only because faults used up every attempt)",
        f"duplicate runs: {t['duplicate_runs']} ({t['duplicate_rate'] * 100:.2f}% of done jobs): "
        f"{causes['killed']} after a kill, {causes['paused']} after a pause, "
        f"{causes['stalled']} after the worker's heartbeat thread was starved",
        f"stale acks refused by the fencing check: {t['stale_acks_refused']}   "
        f"stale side effects a fenced resource would drop: {t['stale_writes_fenced']}",
    ]
    if t["runs_with_violations"] == 0:
        lines.append(f"RESULT: all invariants held in {t['runs']} of {t['runs']} runs")
    else:
        failed = ", ".join(
            f"{name} ({count} run{'' if count == 1 else 's'})"
            for name, count in t["failed_invariants"].items()
        )
        lines.append(
            f"RESULT: {t['runs_with_violations']} of {t['runs']} runs broke an invariant: {failed}"
        )
        first = t["first_failing"] or {}
        lines.append(
            f"first: seed {first.get('seed')}, {first.get('invariant')}, job {first.get('job')}: "
            f"{first.get('detail')}"
        )
    lines.append(f"wall time: {t['wall_seconds']} s")
    return "\n".join(lines)


def cmd_bench(args: argparse.Namespace) -> int:
    from durableq.bench import run_bench

    if args.jobs > 5_000_000:
        raise UsageError("--jobs must be at most 5000000")
    result = run_bench(args.jobs, args.workers, args.synchronous, args.work_ms)
    _write_out(args.out, result)
    if args.json:
        if args.out != "-":
            _print_json(result)
        return EXIT_OK
    m, s = result["machine"], result["sqlite_settings"]
    print(f"{m['platform']}, {m['cpu_count']} CPUs, Python {m['python']}, SQLite {m['sqlite']}")
    if result["load_average_1m_at_start"] is not None:
        print(
            f"load average (1 min): {result['load_average_1m_at_start']} at start, "
            f"{result['load_average_1m_at_end']} at end"
        )
    print(
        f"journal_mode={s['journal_mode']} busy_timeout={s['busy_timeout_ms']}ms "
        f"wal_autocheckpoint={s['wal_autocheckpoint_pages']} pages page_size={s['page_size']} "
        f"payload={result['payload_bytes']} bytes"
    )
    print("\nenqueue (one producer)")
    rows = [
        [
            ("FULL+fullfsync" if e["fullfsync"] else e["synchronous"]),
            str(e["batch"]),
            str(e["jobs"]),
            f"{e['seconds']:.2f}",
            f"{e['jobs_per_second']:,.0f}",
        ]
        for e in result["enqueue"]
    ]
    print(_table(["synchronous", "jobs/txn", "jobs", "seconds", "jobs/s"], rows))
    print(f"\nend to end: claim + ack (synchronous={args.synchronous.upper()})")
    rows = [
        [
            f"{e['work_ms']:g}",
            str(e["workers"]),
            str(e["jobs"]),
            f"{e['seconds']:.2f}",
            f"{e['jobs_per_second']:,.0f}",
            f"{e['claim_p50_ms']:.3f}",
            f"{e['claim_p99_ms']:.3f}",
            f"{e['ack_p50_ms']:.3f}",
            f"{e['ack_p99_ms']:.3f}",
        ]
        for e in result["end_to_end"]
    ]
    print(
        _table(
            [
                "handler ms",
                "workers",
                "jobs",
                "seconds",
                "jobs/s",
                "claim p50 ms",
                "claim p99 ms",
                "ack p50 ms",
                "ack p99 ms",
            ],
            rows,
        )
    )
    return EXIT_OK


# ------------------------------------------------------------------------ main


def main(argv: Sequence[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            try:
                reconfigure(encoding="utf-8", errors="backslashreplace")
            except (OSError, ValueError):
                pass  # keep the stream's own encoding
    parser = build_parser()
    args = parser.parse_args(argv)
    if not getattr(args, "func", None):
        parser.print_help(sys.stderr)
        return EXIT_USAGE
    try:
        return int(args.func(args))
    except UsageError as exc:
        print(f"durableq: error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except QueueError as exc:
        print(f"durableq: error: {exc}", file=sys.stderr)
        return EXIT_FAILED
    except sqlite3.Error as exc:
        print(f"durableq: error: database problem: {exc}", file=sys.stderr)
        return EXIT_FAILED
    except BrokenPipeError:
        return EXIT_OK
    except KeyboardInterrupt:
        print("durableq: interrupted", file=sys.stderr)
        return EXIT_INTERRUPTED

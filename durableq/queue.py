"""The queue: every state change of a job, each one a single SQLite transaction.

A job is always in exactly one of four states:

    ready  --claim-->  leased  --ack-->   done
      ^                  |
      |                  +--nack (attempts left)--> ready (after a backoff delay)
      |                  +--nack (no attempts left)--> dead
      +--lease expired---+   (nobody moves the row; the next claim simply sees
                              an expired lease and takes the job over)

Three rules carry the correctness:

1. Every transition is one `BEGIN IMMEDIATE ... COMMIT`. SQLite allows one
   writer at a time, so transitions happen one after another, never half-way.
2. Every claim hands out a fencing token: a number that only ever goes up.
   ack / nack / heartbeat must present the token and are refused if the job has
   since been claimed again. A worker that froze and woke up late cannot
   touch a job that now belongs to someone else.
3. Nothing is ever deleted on the hot path. A worker that dies simply stops
   extending its lease, and the job becomes claimable again when it runs out.
"""

from __future__ import annotations

import json
import math
import os
import random
import re
import sqlite3
import threading
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, TypeVar

from durableq import schema
from durableq.errors import (
    PayloadError,
    QueueBusyError,
    QueueError,
    SchemaError,
    StaleLeaseError,
    UsageError,
)

T = TypeVar("T")

DEFAULT_LEASE_SECONDS = 30.0  # same default as an SQS visibility timeout
DEFAULT_MAX_ATTEMPTS = 5
DEFAULT_MAX_PAYLOAD_BYTES = 256 * 1024
MAX_KEY_LENGTH = 256
MAX_ERROR_LENGTH = 2000
MAX_ATTEMPTS_LIMIT = 1000
MAX_BATCH = 10_000

# Deliberate bugs, used only by the test harness to prove it can catch them.
TEST_BUGS = ("claim-no-txn", "ack-no-fence", "lease-never-expires")

_NAME_RE = re.compile(r"^[A-Za-z0-9_.\-]{1,80}$")
_SYNCHRONOUS = {
    "OFF": "PRAGMA synchronous=OFF",
    "NORMAL": "PRAGMA synchronous=NORMAL",
    "FULL": "PRAGMA synchronous=FULL",
}

# A job in a FIFO group may only be claimed when no earlier job of the same
# group is still unfinished. "Earlier" means a smaller id, i.e. enqueued first.
_PICK_READY = """
    SELECT j.id, j.priority, j.available_at
    FROM jobs AS j
    WHERE j.queue = ? AND j.state = 'ready' AND j.available_at <= ?
      AND (j.group_key IS NULL OR NOT EXISTS (
            SELECT 1 FROM jobs AS g
            WHERE g.queue = j.queue AND g.group_key = j.group_key
              AND g.id < j.id AND g.state IN ('ready', 'leased')))
    ORDER BY j.priority DESC, j.available_at, j.id
    LIMIT 1
"""
_PICK_EXPIRED = """
    SELECT j.id, j.priority, j.available_at, j.attempts, j.max_attempts
    FROM jobs AS j
    WHERE j.queue = ? AND j.state = 'leased' AND j.lease_expires_at <= ?
      AND (j.group_key IS NULL OR NOT EXISTS (
            SELECT 1 FROM jobs AS g
            WHERE g.queue = j.queue AND g.group_key = j.group_key
              AND g.id < j.id AND g.state IN ('ready', 'leased')))
    ORDER BY j.lease_expires_at, j.id
    LIMIT 1
"""
_INSERT = """
    INSERT INTO jobs (queue, payload, state, priority, available_at, max_attempts,
                      group_key, idempotency_key, created_at, repeat_every)
    VALUES (?, ?, 'ready', ?, ?, ?, ?, ?, ?, ?)
"""
_STATS = """
    SELECT queue,
           COALESCE(SUM(state = 'ready' AND available_at <= ?1), 0)         AS ready,
           COALESCE(SUM(state = 'ready' AND available_at > ?1), 0)          AS delayed,
           COALESCE(SUM(state = 'leased' AND lease_expires_at > ?1), 0)     AS in_flight,
           COALESCE(SUM(state = 'leased' AND lease_expires_at <= ?1), 0)    AS expired,
           COALESCE(SUM(state = 'done'), 0)                                 AS done,
           COALESCE(SUM(state = 'dead'), 0)                                 AS dead,
           MIN(CASE WHEN state = 'ready' AND available_at <= ?1 THEN available_at
                    WHEN state = 'leased' AND lease_expires_at <= ?1 THEN available_at
               END)                                                         AS oldest
    FROM jobs
    WHERE (?2 IS NULL OR queue = ?2)
    GROUP BY queue
    ORDER BY queue
"""


@dataclass(frozen=True)
class Job:
    """One job as the database saw it at the moment it was read."""

    id: int
    queue: str
    payload: Any
    state: str
    priority: int
    attempts: int
    max_attempts: int
    fence: int
    lease_owner: str | None
    lease_expires_at: float | None
    claimed_at: float | None
    available_at: float
    created_at: float
    finished_at: float | None
    group: str | None
    idempotency_key: str | None
    last_error: str | None
    repeat_every: float | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "queue": self.queue,
            "payload": self.payload,
            "state": self.state,
            "priority": self.priority,
            "attempts": self.attempts,
            "max_attempts": self.max_attempts,
            "fence": self.fence,
            "lease_owner": self.lease_owner,
            "lease_expires_at": self.lease_expires_at,
            "claimed_at": self.claimed_at,
            "available_at": self.available_at,
            "created_at": self.created_at,
            "finished_at": self.finished_at,
            "group": self.group,
            "idempotency_key": self.idempotency_key,
            "last_error": self.last_error,
            "repeat_every": self.repeat_every,
        }


@dataclass(frozen=True)
class EnqueueResult:
    job_id: int
    created: bool  # False: a job with this idempotency key already existed


@dataclass(frozen=True)
class NackResult:
    state: str  # 'ready' (will be retried) or 'dead' (moved to the dead-letter queue)
    retry_at: float | None


def _job_from_row(row: sqlite3.Row) -> Job:
    return Job(
        id=row["id"],
        queue=row["queue"],
        payload=json.loads(row["payload"]),
        state=row["state"],
        priority=row["priority"],
        attempts=row["attempts"],
        max_attempts=row["max_attempts"],
        fence=row["fence"],
        lease_owner=row["lease_owner"],
        lease_expires_at=row["lease_expires_at"],
        claimed_at=row["claimed_at"],
        available_at=row["available_at"],
        created_at=row["created_at"],
        finished_at=row["finished_at"],
        group=row["group_key"],
        idempotency_key=row["idempotency_key"],
        last_error=row["last_error"],
        repeat_every=row["repeat_every"],
    )


def _is_busy(exc: sqlite3.Error) -> bool:
    code = getattr(exc, "sqlite_errorcode", None)
    if code is not None:
        return (code & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
    text = str(exc).lower()
    return "locked" in text or "busy" in text


def check_name(what: str, value: object) -> str:
    """Queue names: letters, digits, dot, dash, underscore; 1 to 80 characters."""
    if not isinstance(value, str) or not _NAME_RE.match(value):
        raise UsageError(
            f"{what} must be 1-80 characters from A-Z a-z 0-9 . _ - (got {str(value)[:60]!r})"
        )
    return value


def _check_key(what: str, value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value or len(value) > MAX_KEY_LENGTH:
        raise UsageError(f"{what} must be a non-empty string of at most {MAX_KEY_LENGTH} chars")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise UsageError(f"{what} is not valid Unicode text") from None
    return value


def _check_number(
    what: str, value: object, *, minimum: float, maximum: float, exclusive_min: bool = False
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise UsageError(f"{what} must be a number (got {value!r})")
    too_small = value <= minimum if exclusive_min else value < minimum
    if too_small or value > maximum:
        bound = f"greater than {minimum:g}" if exclusive_min else f"at least {minimum:g}"
        raise UsageError(f"{what} must be {bound} and at most {maximum:g} (got {value!r})")
    return float(value)


def _check_int(what: str, value: object, *, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise UsageError(f"{what} must be a whole number (got {value!r})")
    if value < minimum or value > maximum:
        raise UsageError(f"{what} must be between {minimum} and {maximum} (got {value})")
    return value


_TEN_YEARS = 10 * 365 * 86400.0


class Queue:
    """A handle on one queue database. Cheap to create; safe to share between threads.

    Each thread gets its own SQLite connection. Processes must each create their
    own `Queue` (a connection must never be carried across a fork).

    `clock` and `rng` are injectable so that tests and the simulator can control
    time and the retry jitter.
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        clock: Callable[[], float] = time.time,
        rng: random.Random | None = None,
        busy_timeout: float = 5.0,
        busy_retries: int = 5,
        synchronous: str = "FULL",
        fullfsync: bool = False,
        max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
        retry_base: float = 1.0,
        retry_cap: float = 300.0,
        _test_bug: str | None = None,
    ) -> None:
        self.path = os.fspath(path)
        self._clock = clock
        self._rng = rng if rng is not None else random.Random()
        self._busy_timeout = _check_number(
            "busy_timeout", busy_timeout, minimum=0, maximum=3600, exclusive_min=True
        )
        self._busy_retries = _check_int("busy_retries", busy_retries, minimum=0, maximum=100)
        sync = str(synchronous).upper()
        if sync not in _SYNCHRONOUS:
            raise UsageError("synchronous must be one of: off, normal, full")
        self.synchronous = sync
        self.fullfsync = bool(fullfsync)
        self.max_payload_bytes = _check_int(
            "max_payload_bytes", max_payload_bytes, minimum=2, maximum=64 * 1024 * 1024
        )
        self.retry_base = _check_number(
            "retry_base", retry_base, minimum=0, maximum=_TEN_YEARS, exclusive_min=True
        )
        self.retry_cap = _check_number(
            "retry_cap", retry_cap, minimum=self.retry_base, maximum=_TEN_YEARS
        )
        if _test_bug is not None and _test_bug not in TEST_BUGS:
            raise UsageError(f"unknown test bug {_test_bug!r}")
        self._bug = _test_bug
        self._local = threading.local()
        self._all: list[sqlite3.Connection] = []
        self._all_lock = threading.Lock()
        self._conn()  # fail now, with a clear message, if the file is unusable

    # ------------------------------------------------------------------ plumbing

    def clock(self) -> float:
        return self._clock()

    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is not None and getattr(self._local, "pid", None) == os.getpid():
            return conn
        conn = self._open()
        self._local.conn = conn
        self._local.pid = os.getpid()
        with self._all_lock:
            self._all.append(conn)
        return conn

    def _open(self) -> sqlite3.Connection:
        path = self.path
        if path != ":memory:":
            if os.path.isdir(path):
                raise QueueError(f"{path} is a folder, not a database file")
            parent = os.path.dirname(os.path.abspath(path))
            if not os.path.isdir(parent):
                raise QueueError(f"cannot create {path}: folder {parent} does not exist")
        try:
            conn = sqlite3.connect(
                path,
                timeout=self._busy_timeout,
                isolation_level=None,  # we write BEGIN IMMEDIATE / COMMIT ourselves
                check_same_thread=False,  # only so close() can close every connection
            )
        except sqlite3.Error as exc:
            raise QueueError(f"cannot open {path}: {exc}") from None
        conn.row_factory = sqlite3.Row
        try:
            self._configure(conn)
        except QueueError:
            conn.close()
            raise
        except sqlite3.OperationalError as exc:
            conn.close()
            if _is_busy(exc):
                raise QueueBusyError(f"{path} is locked by another process: {exc}") from None
            raise QueueError(f"cannot use {path}: {exc}") from None
        except sqlite3.DatabaseError as exc:
            conn.close()
            raise SchemaError(f"{path} is not a usable SQLite database: {exc}") from None
        return conn

    def _configure(self, conn: sqlite3.Connection) -> None:
        mode = self._retry_busy(lambda: conn.execute("PRAGMA journal_mode=WAL").fetchone()[0])
        if self.path != ":memory:" and str(mode).lower() != "wal":
            raise QueueError(
                f"cannot switch {self.path} to WAL mode (got {mode!r}); "
                "is it on a network or read-only filesystem?"
            )
        conn.execute(_SYNCHRONOUS[self.synchronous])
        if self.fullfsync:
            conn.execute("PRAGMA fullfsync=ON")
        version = self._retry_busy(lambda: schema.current_version(conn))
        schema.check_supported(version, self.path)
        if version < schema.LATEST_VERSION:
            self._tx(lambda c: schema.migrate(c, self._clock(), self.path), conn=conn)

    def _retry_busy(self, fn: Callable[[], T]) -> T:
        """Run a statement that needs no transaction, retrying while the file is locked."""
        delay = 0.002
        for attempt in range(self._busy_retries + 1):
            try:
                return fn()
            except sqlite3.OperationalError as exc:
                if not _is_busy(exc) or attempt == self._busy_retries:
                    raise
            time.sleep(delay * (0.5 + self._rng.random()))
            delay = min(delay * 2, 0.25)
        raise AssertionError("unreachable")  # pragma: no cover

    def _tx(
        self, fn: Callable[[sqlite3.Connection], T], conn: sqlite3.Connection | None = None
    ) -> T:
        """Run `fn` inside one write transaction; retry the whole thing on SQLITE_BUSY.

        BEGIN IMMEDIATE takes the write lock up front. A plain BEGIN would start
        as a reader and fail with SQLITE_BUSY in the middle, when its first write
        finds that someone else has written since the read.
        """
        conn = conn if conn is not None else self._conn()
        delay = 0.002
        last: sqlite3.Error | None = None
        for _attempt in range(self._busy_retries + 1):
            try:
                conn.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                if not _is_busy(exc):
                    raise QueueError(f"cannot write to {self.path}: {exc}") from None
                last = exc
            else:
                try:
                    result = fn(conn)
                    conn.execute("COMMIT")
                    return result
                except BaseException as exc:
                    self._rollback(conn)
                    if not (isinstance(exc, sqlite3.OperationalError) and _is_busy(exc)):
                        raise
                    last = exc
            time.sleep(delay * (0.5 + self._rng.random()))
            delay = min(delay * 2, 0.25)
        raise QueueBusyError(
            f"{self.path} stayed locked by another process after "
            f"{self._busy_retries + 1} tries of {self._busy_timeout:g} s each ({last})"
        )

    @staticmethod
    def _rollback(conn: sqlite3.Connection) -> None:
        try:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass  # the original error is the one worth reporting

    def _read(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        conn = self._conn()
        return self._retry_busy(lambda: fn(conn))

    def close(self) -> None:
        """Close every connection this handle opened (all threads)."""
        with self._all_lock:
            conns, self._all = self._all, []
        for conn in conns:
            try:
                conn.close()
            except sqlite3.Error:
                pass  # closing is best effort
        self._local = threading.local()

    def __enter__(self) -> Queue:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def schema_version(self) -> int:
        return self._read(schema.current_version)

    def pragmas(self) -> dict[str, Any]:
        """The SQLite settings in effect, for `stats` and benchmark reports."""
        conn = self._conn()
        return {
            "sqlite_version": sqlite3.sqlite_version,
            "journal_mode": conn.execute("PRAGMA journal_mode").fetchone()[0],
            "synchronous": {0: "OFF", 1: "NORMAL", 2: "FULL", 3: "EXTRA"}.get(
                conn.execute("PRAGMA synchronous").fetchone()[0], "?"
            ),
            "fullfsync": bool(conn.execute("PRAGMA fullfsync").fetchone()[0]),
            "busy_timeout_ms": conn.execute("PRAGMA busy_timeout").fetchone()[0],
            "wal_autocheckpoint_pages": conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0],
            "page_size": conn.execute("PRAGMA page_size").fetchone()[0],
        }

    # ------------------------------------------------------------------- enqueue

    def encode_payload(self, payload: Any) -> str:
        """Payloads are JSON text. Nothing is ever pickled or evaluated."""
        try:
            text = json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            size = len(text.encode("utf-8"))
        except (TypeError, ValueError, RecursionError) as exc:
            raise PayloadError(f"payload is not valid JSON data: {exc}") from None
        if size > self.max_payload_bytes:
            raise PayloadError(
                f"payload is {size} bytes as JSON; the limit is {self.max_payload_bytes} bytes"
            )
        return text

    def enqueue(
        self,
        queue: str,
        payload: Any,
        *,
        delay: float = 0.0,
        priority: int = 0,
        idempotency_key: str | None = None,
        group: str | None = None,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        every: float | None = None,
    ) -> EnqueueResult:
        """Add a job.

        delay            seconds before the job may first be claimed
        priority         higher runs first; ties run oldest first
        idempotency_key  enqueueing the same key again in this queue is a no-op
                         that returns the original job id
        group            jobs sharing a group run one at a time, in enqueue order
        max_attempts     deliveries before the job goes to the dead-letter queue
        every            if set, a fresh copy is scheduled this many seconds after
                         each run finishes (a recurring job)
        """
        check_name("queue", queue)
        text = self.encode_payload(payload)
        args = self._check_enqueue_options(delay, priority, max_attempts, every)
        key = _check_key("idempotency_key", idempotency_key)
        group = _check_key("group", group)

        def tx(conn: sqlite3.Connection) -> EnqueueResult:
            now = self._clock()
            if key is not None:
                row = conn.execute(
                    "SELECT id FROM jobs WHERE queue = ? AND idempotency_key = ?", (queue, key)
                ).fetchone()
                if row is not None:
                    return EnqueueResult(int(row[0]), False)
            cur = conn.execute(
                _INSERT,
                (queue, text, args[1], now + args[0], args[2], group, key, now, args[3]),
            )
            return EnqueueResult(int(cur.lastrowid or 0), True)

        return self._tx(tx)

    def enqueue_many(
        self,
        queue: str,
        payloads: Iterable[Any],
        *,
        delay: float = 0.0,
        priority: int = 0,
        group: str | None = None,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    ) -> list[int]:
        """Add many jobs in one transaction (all or nothing). Returns their ids in order."""
        check_name("queue", queue)
        texts = [self.encode_payload(p) for p in payloads]
        if len(texts) > MAX_BATCH:
            raise UsageError(f"a batch may hold at most {MAX_BATCH} jobs (got {len(texts)})")
        args = self._check_enqueue_options(delay, priority, max_attempts, None)
        group = _check_key("group", group)

        def tx(conn: sqlite3.Connection) -> list[int]:
            now = self._clock()
            ids = []
            for text in texts:
                cur = conn.execute(
                    _INSERT, (queue, text, args[1], now + args[0], args[2], group, None, now, None)
                )
                ids.append(int(cur.lastrowid or 0))
            return ids

        return self._tx(tx) if texts else []

    @staticmethod
    def _check_enqueue_options(
        delay: object, priority: object, max_attempts: object, every: object
    ) -> tuple[float, int, int, float | None]:
        return (
            _check_number("delay", delay, minimum=0, maximum=_TEN_YEARS),
            _check_int("priority", priority, minimum=-(2**31), maximum=2**31 - 1),
            _check_int("max_attempts", max_attempts, minimum=1, maximum=MAX_ATTEMPTS_LIMIT),
            None
            if every is None
            else _check_number("every", every, minimum=0.001, maximum=_TEN_YEARS),
        )

    # --------------------------------------------------------------------- claim

    def claim(self, queue: str, *, worker: str, lease: float = DEFAULT_LEASE_SECONDS) -> Job | None:
        """Take the next job, or return None if nothing can run right now.

        The job is leased to `worker` for `lease` seconds. If it is not acked,
        nacked or heartbeated before then, another claim will take it over.
        The returned job carries a fresh fencing token in `job.fence`.
        """
        check_name("queue", queue)
        worker = _check_key("worker", worker) or ""
        lease = _check_number("lease", lease, minimum=0, maximum=_TEN_YEARS, exclusive_min=True)
        if self._bug == "claim-no-txn":
            candidate = self._bug_claim_read(queue)
            if candidate is None:
                return None
            return self._bug_claim_write(candidate, worker=worker, lease=lease)
        # Cheap look without the write lock, so idle workers polling an empty
        # queue do not queue up behind real writers.
        if not self._read(lambda c: self._maybe_claimable(c, queue, self._clock())):
            return None

        def tx(conn: sqlite3.Connection) -> Job | None:
            now = self._clock()  # read under the write lock: times follow commit order
            job_id = self._pick(conn, queue, now)
            if job_id is None:
                return None
            return self._grant(conn, job_id, worker, lease, now)

        return self._tx(tx)

    def _maybe_claimable(self, conn: sqlite3.Connection, queue: str, now: float) -> bool:
        row = conn.execute(
            "SELECT 1 FROM jobs WHERE queue = ? AND state = 'ready' AND available_at <= ? LIMIT 1",
            (queue, now),
        ).fetchone()
        if row is not None:
            return True
        if self._bug == "lease-never-expires":
            return False
        row = conn.execute(
            "SELECT 1 FROM jobs WHERE queue = ? AND state = 'leased' AND lease_expires_at <= ?"
            " LIMIT 1",
            (queue, now),
        ).fetchone()
        return row is not None

    def _pick(self, conn: sqlite3.Connection, queue: str, now: float) -> int | None:
        """Choose the job to hand out: the best ready job or an expired lease."""
        ready = conn.execute(_PICK_READY, (queue, now)).fetchone()
        expired = None
        if self._bug != "lease-never-expires":
            while True:
                expired = conn.execute(_PICK_EXPIRED, (queue, now)).fetchone()
                if expired is None or expired["attempts"] < expired["max_attempts"]:
                    break
                # The last allowed delivery ended without an ack: dead-letter it.
                self._bury(
                    conn,
                    expired["id"],
                    now,
                    f"lease expired on attempt {expired['attempts']} of "
                    f"{expired['max_attempts']}: the worker crashed, froze or was too slow",
                )
        candidates = [row for row in (ready, expired) if row is not None]
        if not candidates:
            return None
        best = min(candidates, key=lambda r: (-r["priority"], r["available_at"], r["id"]))
        return int(best["id"])

    def _grant(
        self, conn: sqlite3.Connection, job_id: int, worker: str, lease: float, now: float
    ) -> Job:
        conn.execute("UPDATE meta SET value = value + 1 WHERE key = 'fence'")
        fence = conn.execute("SELECT value FROM meta WHERE key = 'fence'").fetchone()[0]
        conn.execute(
            """
            UPDATE jobs
            SET state = 'leased', fence = ?, attempts = attempts + 1, lease_owner = ?,
                lease_seconds = ?, lease_expires_at = ?, claimed_at = ?
            WHERE id = ?
            """,
            (fence, worker, lease, now + lease, now, job_id),
        )
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return _job_from_row(row)

    # Planted bug "claim-no-txn": choose the job in one step and lease it in
    # another, with no transaction around the two. Two workers can both choose
    # the same job. Split in two so the simulator can interleave them.
    def _bug_claim_read(self, queue: str) -> int | None:
        conn = self._conn()
        return self._retry_busy(lambda: self._pick(conn, queue, self._clock()))

    def _bug_claim_write(self, job_id: int, *, worker: str, lease: float) -> Job:
        conn = self._conn()
        return self._retry_busy(lambda: self._grant(conn, job_id, worker, lease, self._clock()))

    # ------------------------------------------------------- heartbeat / ack / nack

    def heartbeat(self, job: Job, *, lease: float | None = None) -> float:
        """Extend the lease. Returns the new expiry time, or raises StaleLeaseError."""
        if lease is not None:
            lease = _check_number("lease", lease, minimum=0, maximum=_TEN_YEARS, exclusive_min=True)

        def tx(conn: sqlite3.Connection) -> float:
            now = self._clock()
            row = conn.execute(
                "SELECT lease_seconds FROM jobs WHERE id = ? AND fence = ? AND state = 'leased'",
                (job.id, job.fence),
            ).fetchone()
            if row is None:
                raise StaleLeaseError(job.id, job.fence, "extend the lease of")
            seconds = lease if lease is not None else float(row["lease_seconds"])
            conn.execute(
                "UPDATE jobs SET lease_seconds = ?, lease_expires_at = ? WHERE id = ?",
                (seconds, now + seconds, job.id),
            )
            return now + seconds

        return self._tx(tx)

    def ack(self, job: Job) -> None:
        """Mark the job done. Refused unless `job.fence` is still the job's current token."""

        def tx(conn: sqlite3.Connection) -> None:
            now = self._clock()
            if self._bug == "ack-no-fence":
                # Planted bug: checks that the job is leased, but not by whom.
                cur = conn.execute(
                    "UPDATE jobs SET state = 'done', finished_at = ?, lease_owner = NULL,"
                    " lease_expires_at = NULL WHERE id = ? AND state = 'leased'",
                    (now, job.id),
                )
            else:
                cur = conn.execute(
                    "UPDATE jobs SET state = 'done', finished_at = ?, lease_owner = NULL,"
                    " lease_expires_at = NULL WHERE id = ? AND fence = ? AND state = 'leased'",
                    (now, job.id, job.fence),
                )
            if cur.rowcount != 1:
                raise StaleLeaseError(job.id, job.fence, "acknowledge")
            self._after_terminal(conn, job.id, now)

        self._tx(tx)

    def nack(
        self,
        job: Job,
        error: str = "",
        *,
        delay: float | None = None,
        permanent: bool = False,
    ) -> NackResult:
        """Report a failed attempt.

        The job goes back to ready after an exponential backoff with jitter, or
        to the dead-letter queue if it has used all its attempts (or if
        `permanent` is true). `delay` overrides the backoff.
        """
        if delay is not None:
            delay = _check_number("delay", delay, minimum=0, maximum=_TEN_YEARS)
        message = str(error)[:MAX_ERROR_LENGTH]

        def tx(conn: sqlite3.Connection) -> NackResult:
            now = self._clock()
            row = conn.execute(
                "SELECT attempts, max_attempts FROM jobs"
                " WHERE id = ? AND fence = ? AND state = 'leased'",
                (job.id, job.fence),
            ).fetchone()
            if row is None:
                raise StaleLeaseError(job.id, job.fence, "report a failure for")
            if permanent or row["attempts"] >= row["max_attempts"]:
                self._bury(conn, job.id, now, message)
                return NackResult("dead", None)
            wait = delay if delay is not None else self.backoff(row["attempts"])
            conn.execute(
                "UPDATE jobs SET state = 'ready', available_at = ?, last_error = ?,"
                " lease_owner = NULL, lease_expires_at = NULL WHERE id = ?",
                (now + wait, message, job.id),
            )
            return NackResult("ready", now + wait)

        return self._tx(tx)

    def release(self, job: Job) -> None:
        """Give a job back untouched (used on shutdown). Does not use up an attempt."""

        def tx(conn: sqlite3.Connection) -> None:
            cur = conn.execute(
                "UPDATE jobs SET state = 'ready', available_at = ?,"
                " attempts = MAX(attempts - 1, 0), lease_owner = NULL, lease_expires_at = NULL"
                " WHERE id = ? AND fence = ? AND state = 'leased'",
                (self._clock(), job.id, job.fence),
            )
            if cur.rowcount != 1:
                raise StaleLeaseError(job.id, job.fence, "release")

        self._tx(tx)

    def backoff(self, attempts: int) -> float:
        """Delay before retry number `attempts`: base * 2^(n-1), capped, with jitter.

        The jitter (a random factor between 0.5 and 1.0) stops a crowd of jobs
        that failed together from all retrying at the same instant.
        """
        exponent = min(max(attempts - 1, 0), 40)
        ceiling = min(self.retry_cap, self.retry_base * (2.0**exponent))
        return ceiling * self._rng.uniform(0.5, 1.0)

    def _bury(self, conn: sqlite3.Connection, job_id: int, now: float, error: str) -> None:
        conn.execute(
            "UPDATE jobs SET state = 'dead', finished_at = ?, last_error = ?,"
            " lease_owner = NULL, lease_expires_at = NULL WHERE id = ?",
            (now, error[:MAX_ERROR_LENGTH], job_id),
        )
        self._after_terminal(conn, job_id, now)

    def _after_terminal(self, conn: sqlite3.Connection, job_id: int, now: float) -> None:
        """Recurring jobs: schedule the next run in the same transaction as this one's end."""
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if row is None or row["repeat_every"] is None:
            return
        # The idempotency key moves to the new row, so the series keeps exactly
        # one live job and enqueueing the same recurring job again stays a no-op.
        conn.execute("UPDATE jobs SET idempotency_key = NULL WHERE id = ?", (job_id,))
        conn.execute(
            _INSERT,
            (
                row["queue"],
                row["payload"],
                row["priority"],
                now + row["repeat_every"],
                row["max_attempts"],
                row["group_key"],
                row["idempotency_key"],
                now,
                row["repeat_every"],
            ),
        )

    # ---------------------------------------------------------------- inspection

    def get(self, job_id: int) -> Job | None:
        row = self._read(
            lambda c: c.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        )
        return None if row is None else _job_from_row(row)

    def pending(self, queue: str) -> int:
        """Jobs that are not finished yet (ready, delayed or leased)."""
        check_name("queue", queue)
        return int(
            self._read(
                lambda c: c.execute(
                    "SELECT COUNT(*) FROM jobs WHERE queue = ? AND state IN ('ready', 'leased')",
                    (queue,),
                ).fetchone()[0]
            )
        )

    def stats(self, queue: str | None = None) -> list[dict[str, Any]]:
        """Per-queue counts. With a queue name, always returns exactly one entry."""
        if queue is not None:
            check_name("queue", queue)
        now = self._clock()
        rows = self._read(lambda c: c.execute(_STATS, (now, queue)).fetchall())
        out = []
        for row in rows:
            oldest = row["oldest"]
            out.append(
                {
                    "queue": row["queue"],
                    # depth = everything a worker could take right now
                    "depth": int(row["ready"]) + int(row["expired"]),
                    "delayed": int(row["delayed"]),
                    "in_flight": int(row["in_flight"]),
                    "expired_leases": int(row["expired"]),
                    "done": int(row["done"]),
                    "dead": int(row["dead"]),
                    "oldest_age_seconds": None if oldest is None else max(0.0, now - oldest),
                }
            )
        if queue is not None and not out:
            out.append(
                {
                    "queue": queue,
                    "depth": 0,
                    "delayed": 0,
                    "in_flight": 0,
                    "expired_leases": 0,
                    "done": 0,
                    "dead": 0,
                    "oldest_age_seconds": None,
                }
            )
        return out

    def peek(self, queue: str, limit: int = 10) -> list[Job]:
        """The next jobs in the order they would be claimed, without claiming them.

        Jobs that can run now come first, then delayed jobs by due time.
        """
        check_name("queue", queue)
        limit = _check_int("limit", limit, minimum=1, maximum=10_000)
        now = self._clock()
        rows = self._read(
            lambda c: c.execute(
                "SELECT * FROM jobs WHERE queue = ? AND state = 'ready'"
                " ORDER BY (available_at > ?), priority DESC, available_at, id LIMIT ?",
                (queue, now, limit),
            ).fetchall()
        )
        return [_job_from_row(row) for row in rows]

    def list_jobs(self, queue: str) -> list[Job]:
        """Every job in a queue, oldest first. For tests and the checker, not for big queues."""
        check_name("queue", queue)
        rows = self._read(
            lambda c: c.execute(
                "SELECT * FROM jobs WHERE queue = ? ORDER BY id", (queue,)
            ).fetchall()
        )
        return [_job_from_row(row) for row in rows]

    # ----------------------------------------------------------- dead-letter queue

    def dead_list(self, queue: str, limit: int = 50) -> list[Job]:
        check_name("queue", queue)
        limit = _check_int("limit", limit, minimum=1, maximum=10_000)
        rows = self._read(
            lambda c: c.execute(
                "SELECT * FROM jobs WHERE queue = ? AND state = 'dead'"
                " ORDER BY finished_at, id LIMIT ?",
                (queue, limit),
            ).fetchall()
        )
        return [_job_from_row(row) for row in rows]

    def dead_retry(self, queue: str, ids: Sequence[int] | None = None) -> int:
        """Move dead jobs back to ready with a fresh attempt count. None means all of them."""
        check_name("queue", queue)
        wanted = self._check_ids(ids)

        def tx(conn: sqlite3.Connection) -> int:
            now = self._clock()
            if wanted is None:
                cur = conn.execute(
                    "UPDATE jobs SET state = 'ready', attempts = 0, available_at = ?,"
                    " finished_at = NULL WHERE queue = ? AND state = 'dead'",
                    (now, queue),
                )
                return cur.rowcount
            count = 0
            for job_id in wanted:
                cur = conn.execute(
                    "UPDATE jobs SET state = 'ready', attempts = 0, available_at = ?,"
                    " finished_at = NULL WHERE queue = ? AND state = 'dead' AND id = ?",
                    (now, queue, job_id),
                )
                count += cur.rowcount
            return count

        return self._tx(tx)

    def dead_purge(self, queue: str, ids: Sequence[int] | None = None) -> int:
        """Permanently delete dead jobs. None means all of them."""
        check_name("queue", queue)
        wanted = self._check_ids(ids)

        def tx(conn: sqlite3.Connection) -> int:
            if wanted is None:
                return conn.execute(
                    "DELETE FROM jobs WHERE queue = ? AND state = 'dead'", (queue,)
                ).rowcount
            count = 0
            for job_id in wanted:
                count += conn.execute(
                    "DELETE FROM jobs WHERE queue = ? AND state = 'dead' AND id = ?",
                    (queue, job_id),
                ).rowcount
            return count

        return self._tx(tx)

    def prune(self, queue: str, older_than: float) -> int:
        """Delete finished (done) jobs that ended more than `older_than` seconds ago.

        Finished rows are kept until pruned because they are what makes an
        idempotency key work: a key is remembered as long as its row exists.
        """
        check_name("queue", queue)
        older_than = _check_number("older_than", older_than, minimum=0, maximum=_TEN_YEARS)

        def tx(conn: sqlite3.Connection) -> int:
            return conn.execute(
                "DELETE FROM jobs WHERE queue = ? AND state = 'done' AND finished_at <= ?",
                (queue, self._clock() - older_than),
            ).rowcount

        return self._tx(tx)

    @staticmethod
    def _check_ids(ids: Sequence[int] | None) -> list[int] | None:
        if ids is None:
            return None
        return [_check_int("job id", i, minimum=1, maximum=2**62) for i in ids]

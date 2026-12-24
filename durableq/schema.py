"""Schema and migrations.

The database remembers which migrations it has seen in the `schema_version`
table. Opening a queue applies any missing ones inside one write transaction,
so two processes that start at the same moment cannot both apply a step.
"""

from __future__ import annotations

import sqlite3

from durableq.errors import SchemaError

# (version, description, statements). Never edit a released step; add a new one.
MIGRATIONS: tuple[tuple[int, str, tuple[str, ...]], ...] = (
    (
        1,
        "jobs table, fencing counter, indexes",
        (
            """
            CREATE TABLE meta (
                key   TEXT PRIMARY KEY,
                value INTEGER NOT NULL
            ) WITHOUT ROWID
            """,
            "INSERT INTO meta (key, value) VALUES ('fence', 0)",
            """
            CREATE TABLE jobs (
                id               INTEGER PRIMARY KEY AUTOINCREMENT,
                queue            TEXT    NOT NULL,
                payload          TEXT    NOT NULL,
                state            TEXT    NOT NULL DEFAULT 'ready'
                                 CHECK (state IN ('ready', 'leased', 'done', 'dead')),
                priority         INTEGER NOT NULL DEFAULT 0,
                available_at     REAL    NOT NULL,
                attempts         INTEGER NOT NULL DEFAULT 0,
                max_attempts     INTEGER NOT NULL,
                fence            INTEGER NOT NULL DEFAULT 0,
                lease_owner      TEXT,
                lease_seconds    REAL,
                lease_expires_at REAL,
                group_key        TEXT,
                idempotency_key  TEXT,
                last_error       TEXT,
                created_at       REAL    NOT NULL,
                claimed_at       REAL,
                finished_at      REAL
            )
            """,
            # One live row per (queue, idempotency key): the database itself
            # refuses a duplicate even if application code has a bug.
            """
            CREATE UNIQUE INDEX jobs_idempotency ON jobs (queue, idempotency_key)
            WHERE idempotency_key IS NOT NULL
            """,
            # Partial indexes: finished jobs drop out, so the indexes that the
            # claim query walks stay as small as the backlog.
            """
            CREATE INDEX jobs_ready ON jobs (queue, priority DESC, available_at, id)
            WHERE state = 'ready'
            """,
            """
            CREATE INDEX jobs_leased ON jobs (queue, lease_expires_at, id)
            WHERE state = 'leased'
            """,
            """
            CREATE INDEX jobs_group ON jobs (queue, group_key, id)
            WHERE group_key IS NOT NULL AND state IN ('ready', 'leased')
            """,
            "CREATE INDEX jobs_state ON jobs (queue, state, finished_at)",
        ),
    ),
    (
        2,
        "recurring jobs",
        ("ALTER TABLE jobs ADD COLUMN repeat_every REAL",),
    ),
)

LATEST_VERSION = MIGRATIONS[-1][0]


def current_version(conn: sqlite3.Connection) -> int:
    """Return the schema version of this database (0 for an empty file)."""
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_version'"
    ).fetchone()
    if row is None:
        return 0
    row = conn.execute("SELECT MAX(version) FROM schema_version").fetchone()
    return int(row[0] or 0)


def check_supported(version: int, path: str) -> None:
    if version > LATEST_VERSION:
        raise SchemaError(
            f"{path} has schema version {version}, but this durableq only understands "
            f"up to {LATEST_VERSION}; upgrade durableq"
        )


def migrate(conn: sqlite3.Connection, now: float, path: str, target: int = LATEST_VERSION) -> int:
    """Apply missing migrations up to `target`. Must run inside a write transaction.

    Returns the number of steps applied. The version is read again here, inside
    the transaction, because another process may have migrated while we waited
    for the write lock.
    """
    version = current_version(conn)
    check_supported(version, path)
    if version == 0:
        other = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
        ).fetchone()
        if other is not None:
            raise SchemaError(
                f"{path} is a SQLite database but not a durableq queue "
                f"(it has a table named {other[0]!r}); refusing to touch it"
            )
        conn.execute(
            """
            CREATE TABLE schema_version (
                version     INTEGER PRIMARY KEY,
                description TEXT NOT NULL,
                applied_at  REAL NOT NULL
            )
            """
        )
    applied = 0
    for step, description, statements in MIGRATIONS:
        if step <= version or step > target:
            continue
        for statement in statements:
            conn.execute(statement)
        conn.execute(
            "INSERT INTO schema_version (version, description, applied_at) VALUES (?, ?, ?)",
            (step, description, now),
        )
        applied += 1
    return applied

"""Opening databases: migrations, hostile files, concurrent first open."""

from __future__ import annotations

import os
import sqlite3
import sys
import threading

import pytest

from durableq import Queue, QueueError, SchemaError, schema


def test_fresh_database_is_at_latest_version_in_wal_mode(db_path):
    with Queue(db_path) as q:
        assert q.schema_version() == schema.LATEST_VERSION
        settings = q.pragmas()
        assert settings["journal_mode"] == "wal"
        assert settings["synchronous"] == "FULL"
        assert settings["busy_timeout_ms"] == 5000
    conn = sqlite3.connect(db_path)
    versions = conn.execute("SELECT version, description FROM schema_version ORDER BY 1").fetchall()
    conn.close()
    assert [v for v, _ in versions] == [1, 2]


def test_version_1_database_is_upgraded_in_place_and_keeps_its_jobs(db_path):
    conn = sqlite3.connect(db_path, isolation_level=None)
    conn.execute("BEGIN IMMEDIATE")
    schema.migrate(conn, 0.0, db_path, target=1)
    conn.execute(
        "INSERT INTO jobs (queue, payload, available_at, max_attempts, created_at)"
        " VALUES ('old', '{\"from\":\"v1\"}', 0, 5, 0)"
    )
    conn.execute("COMMIT")
    assert schema.current_version(conn) == 1
    columns = [row[1] for row in conn.execute("PRAGMA table_info(jobs)")]
    assert "repeat_every" not in columns
    conn.close()

    with Queue(db_path) as q:
        assert q.schema_version() == 2
        job = q.claim("old", worker="w")
        assert job.payload == {"from": "v1"} and job.repeat_every is None
        q.ack(job)
    with Queue(db_path) as q:  # opening again applies nothing twice
        assert q.schema_version() == 2


def test_database_from_a_newer_version_is_refused(db_path):
    Queue(db_path).close()
    conn = sqlite3.connect(db_path)
    conn.execute("INSERT INTO schema_version VALUES (99, 'from the future', 0)")
    conn.commit()
    conn.close()
    with pytest.raises(SchemaError, match="schema version 99"):
        Queue(db_path)


def test_someone_elses_sqlite_database_is_not_touched(db_path):
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT)")
    conn.commit()
    conn.close()
    with pytest.raises(SchemaError, match="not a durableq queue"):
        Queue(db_path)
    conn = sqlite3.connect(db_path)
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
    conn.close()
    assert tables == ["customers"]


@pytest.mark.parametrize(
    "content",
    [b"this is not a database\r\n" * 50, b"\x00" * 4096, b"SQLite format 3\x00" + b"\xff" * 200],
    ids=["text-crlf", "zeros", "bad-header"],
)
def test_garbage_file_gives_a_clean_error(tmp_path, content):
    path = tmp_path / "garbage.db"
    path.write_bytes(content)
    with pytest.raises(QueueError):
        Queue(str(path))
    assert path.read_bytes() == content  # and the file was not modified


def test_empty_file_becomes_a_queue(tmp_path):
    path = tmp_path / "empty.db"
    path.write_bytes(b"")
    with Queue(str(path)) as q:
        assert q.enqueue("a", 1).created


def test_folder_instead_of_file_gives_a_clean_error(tmp_path):
    with pytest.raises(QueueError, match="is a folder"):
        Queue(str(tmp_path))


def test_missing_parent_folder_gives_a_clean_error(tmp_path):
    with pytest.raises(QueueError, match="does not exist"):
        Queue(str(tmp_path / "no" / "such" / "dir" / "q.db"))


def test_path_with_spaces_and_unicode(tmp_path):
    folder = tmp_path / "my queue ünïcödé 🎉"
    folder.mkdir()
    with Queue(folder / "jobs file.db") as q:  # also accepts a Path object
        q.enqueue("a", 1)
        assert q.claim("a", worker="w") is not None


@pytest.mark.skipif(
    sys.platform == "win32" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="POSIX file permissions; root ignores them",
)
def test_read_only_database_gives_a_clean_error(db_path, tmp_path):
    Queue(db_path).close()
    for name in os.listdir(tmp_path):
        os.chmod(tmp_path / name, 0o400)
    os.chmod(tmp_path, 0o500)
    try:
        with pytest.raises(QueueError):
            with Queue(db_path) as q:
                q.enqueue("a", 1)
    finally:
        os.chmod(tmp_path, 0o700)


def test_many_threads_opening_a_brand_new_file_migrate_it_exactly_once(db_path):
    errors: list[BaseException] = []
    queues: list[Queue] = []
    barrier = threading.Barrier(8)

    def open_it() -> None:
        try:
            barrier.wait(timeout=10)
            queues.append(Queue(db_path))
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=open_it) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    conn = sqlite3.connect(db_path)
    assert conn.execute("SELECT COUNT(*) FROM schema_version").fetchone()[0] == 2
    assert conn.execute("SELECT value FROM meta WHERE key='fence'").fetchone()[0] == 0
    conn.close()
    for queue in queues:
        queue.close()


def test_in_memory_database_works_for_single_threaded_use():
    with Queue(":memory:") as q:
        q.enqueue("m", 1)
        q.ack(q.claim("m", worker="w"))
        assert q.stats("m")[0]["done"] == 1


def test_close_is_idempotent_and_handle_can_be_reused(db_path):
    q = Queue(db_path)
    q.enqueue("a", 1)
    q.close()
    q.close()
    assert q.claim("a", worker="w") is not None  # reconnects on demand
    q.close()

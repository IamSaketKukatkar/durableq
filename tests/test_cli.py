"""The command line: output, exit codes, hostile input."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys

import pytest

from durableq import Queue, __version__
from durableq.cli import main


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "cli queue.db")


def run(capsys, *argv):
    code = main(list(argv))
    out, err = capsys.readouterr()
    return code, out, err


def usage_error(capsys, *argv):
    with pytest.raises(SystemExit) as info:
        main(list(argv))
    assert info.value.code == 2
    return capsys.readouterr().err


def test_version(capsys):
    with pytest.raises(SystemExit) as info:
        main(["--version"])
    assert info.value.code == 0
    assert capsys.readouterr().out.strip() == f"durableq {__version__}"


def test_no_command_prints_help_and_exits_2(capsys):
    code, out, err = run(capsys)
    assert code == 2 and "COMMAND" in err and out == ""


def test_python_dash_m_entry_point():
    proc = subprocess.run(
        [sys.executable, "-m", "durableq", "--version"], capture_output=True, text=True, timeout=60
    )
    assert proc.returncode == 0 and proc.stdout.strip() == f"durableq {__version__}"


def test_enqueue_then_stats_then_peek(capsys, db):
    code, out, _ = run(capsys, "enqueue", "--db", db, "-q", "mail", '{"to": "a@example.com"}')
    assert code == 0 and out == "enqueued job 1 on queue mail\n"
    run(
        capsys, "enqueue", "--db", db, "-q", "mail", "[1,2,3]", "--delay", "3600", "--priority", "7"
    )
    code, out, _ = run(capsys, "stats", "--db", db)
    assert code == 0
    header, line = out.splitlines()
    assert header.split() == ["queue", "depth", "delayed", "in-flight", "oldest", "dead", "done"]
    assert line.split()[:4] == ["mail", "1", "1", "0"]
    code, out, _ = run(capsys, "peek", "--db", db, "-q", "mail")
    lines = out.splitlines()
    assert lines[1].split()[:4] == ["1", "0", "0/5", "now"]
    assert "in 60.0m" in lines[2] and "[1, 2, 3]" in lines[2]


def test_json_output_everywhere(capsys, db):
    code, out, _ = run(capsys, "enqueue", "--db", db, "--json", '"x"', "--key", "k1")
    assert json.loads(out) == {"job_id": 1, "created": True, "queue": "default"}
    code, out, _ = run(capsys, "enqueue", "--db", db, "--json", '"x"', "--key", "k1")
    assert code == 0 and json.loads(out)["created"] is False
    stats = json.loads(run(capsys, "stats", "--db", db, "--json")[1])
    assert stats["queues"][0]["depth"] == 1 and stats["schema_version"] == 2
    assert stats["sqlite"]["journal_mode"] == "wal"
    peek = json.loads(run(capsys, "peek", "--db", db, "--json")[1])
    assert peek[0]["payload"] == "x" and peek[0]["idempotency_key"] == "k1"
    assert json.loads(run(capsys, "dead", "list", "--db", db, "--json")[1]) == []
    assert json.loads(run(capsys, "prune", "--db", db, "--json", "--older-than", "0")[1]) == {
        "pruned": 0,
        "queue": "default",
    }


def test_duplicate_key_message(capsys, db):
    run(capsys, "enqueue", "--db", db, "1", "--key", "order-9")
    code, out, _ = run(capsys, "enqueue", "--db", db, "2", "--key", "order-9")
    assert code == 0 and "already exists for key 'order-9'" in out


def test_unicode_payload_survives_the_cli(capsys, db):
    payload = {"msg": "héllo 🎉 日本語", "path": "C:\\Users\\x\\file.txt"}
    run(capsys, "enqueue", "--db", db, json.dumps(payload, ensure_ascii=False))
    peek = json.loads(run(capsys, "peek", "--db", db, "--json")[1])
    assert peek[0]["payload"] == payload
    assert "héllo 🎉" in run(capsys, "peek", "--db", db)[1]


def test_payload_from_stdin(capsys, db, monkeypatch):
    fake = io.TextIOWrapper(io.BytesIO(b'{"from": "stdin"}\r\n'), encoding="utf-8")
    monkeypatch.setattr(sys, "stdin", fake)
    assert run(capsys, "enqueue", "--db", db, "-")[0] == 0
    with Queue(db) as q:
        assert q.get(1).payload == {"from": "stdin"}


def test_payload_file_with_windows_line_endings_and_bom(capsys, db, tmp_path):
    path = tmp_path / "payload.json"
    path.write_bytes(b'\xef\xbb\xbf{\r\n  "a": 1,\r\n  "b": "two"\r\n}\r\n')
    assert run(capsys, "enqueue", "--db", db, "--payload-file", str(path))[0] == 0
    with Queue(db) as q:
        assert q.get(1).payload == {"a": 1, "b": "two"}


@pytest.mark.parametrize(
    "content,message",
    [
        (b"", "not valid JSON"),
        (b"{not json", "not valid JSON"),
        (b"\xff\xfe\x00\x01", "not valid UTF-8"),
        (b"NaN", "not valid JSON"),
        (b"[" * 100_000, "not valid JSON"),
        (b'"' + b"x" * 2_000_000 + b'"', "larger than"),
    ],
    ids=["empty", "malformed", "binary", "nan", "deep-nesting", "huge"],
)
def test_bad_payload_files_exit_2_with_one_line(capsys, db, tmp_path, content, message):
    path = tmp_path / "payload.json"
    path.write_bytes(content)
    code, out, err = run(capsys, "enqueue", "--db", db, "--payload-file", str(path))
    assert code == 2 and out == ""
    assert message in err and len(err.strip().splitlines()) == 1
    assert "Traceback" not in err
    assert not os.path.exists(db) or Queue(db).list_jobs("default") == []


def test_payload_over_the_queue_cap_exits_2(capsys, db):
    code, _, err = run(capsys, "enqueue", "--db", db, json.dumps("x" * 300_000))
    assert code == 2 and "limit is 262144 bytes" in err


def test_payload_file_problems(capsys, db, tmp_path):
    code, _, err = run(capsys, "enqueue", "--db", db, "--payload-file", str(tmp_path / "nope.json"))
    assert code == 2 and "cannot read" in err
    code, _, err = run(capsys, "enqueue", "--db", db, "--payload-file", str(tmp_path))
    assert code == 2 and "is a folder" in err
    code, _, err = run(capsys, "enqueue", "--db", db)
    assert code == 2 and "no payload" in err
    code, _, err = run(capsys, "enqueue", "--db", db, "1", "--payload-file", "x")
    assert code == 2 and "not both" in err


@pytest.mark.parametrize(
    "argv",
    [
        ["enqueue", "1", "--delay", "-1"],
        ["enqueue", "1", "--delay", "nan"],
        ["enqueue", "1", "--delay", "soon"],
        ["enqueue", "1", "--max-attempts", "0"],
        ["enqueue", "1", "--priority", "1.5"],
        ["enqueue", "1", "--every", "0"],
        ["worker", "durableq.examples:noop", "--concurrency", "0"],
        ["worker", "durableq.examples:noop", "--lease", "0"],
        ["worker", "durableq.examples:noop", "--timeout", "-3"],
        ["worker", "durableq.examples:noop", "--grace", "-1"],
        ["worker", "durableq.examples:noop", "--synchronous", "off"],
        ["worker"],
        ["peek", "--limit", "0"],
        ["prune"],
        ["prune", "--older-than", "-5"],
        ["dead"],
        ["dead", "retry", "abc"],
        ["dead", "purge", "0"],
        ["chaos", "--runs", "0"],
        ["chaos", "--lease", "0"],
        ["chaos", "--bug", "not-a-bug"],
        ["chaos", "--pause-mode", "magic"],
        ["bench", "--jobs", "0"],
        ["bench", "--workers", "0"],
        ["bench", "--workers", "1,x"],
        ["bench", "--workers", "999"],
        ["bench", "--work-ms", "-1"],
        ["nonsense"],
    ],
    ids=lambda argv: " ".join(argv),
)
def test_invalid_flags_exit_2(capsys, argv):
    err = usage_error(capsys, *argv)
    assert "error" in err and "Traceback" not in err


@pytest.mark.parametrize(
    "argv,message",
    [
        (["enqueue", "1", "-q", "bad queue name"], "queue must be"),
        (["enqueue", "1", "--key", "k" * 300], "idempotency_key"),
        (["enqueue", "1", "--priority", "99999999999999"], "priority"),
        (["worker", "not a handler"], "package.module:function"),
        (["worker", "durableq.examples:nope"], "no callable"),
        (
            ["worker", "durableq.examples:noop", "--retry-base", "10", "--retry-cap", "1"],
            "retry-cap",
        ),
        (["dead", "retry"], "job ids, or --all"),
        (["dead", "purge", "3", "--all"], "not both"),
    ],
)
def test_bad_values_exit_2_with_one_line(capsys, db, argv, message):
    Queue(db).close()
    code, out, err = run(capsys, *argv, "--db", db)
    assert code == 2 and message in err
    assert err.startswith("durableq: error:") and len(err.strip().splitlines()) == 1


def test_read_commands_do_not_create_a_database(capsys, tmp_path):
    missing = str(tmp_path / "nothing.db")
    for argv in (["stats"], ["peek"], ["dead", "list"], ["prune", "--older-than", "1"]):
        code, _, err = run(capsys, *argv, "--db", missing)
        assert code == 1 and "no queue database" in err
    assert not os.path.exists(missing)


def test_database_problems_exit_1(capsys, tmp_path):
    garbage = tmp_path / "garbage.db"
    garbage.write_bytes(b"definitely not sqlite\r\n" * 100)
    code, _, err = run(capsys, "stats", "--db", str(garbage))
    assert code == 1 and "not a usable SQLite database" in err and "Traceback" not in err
    code, _, err = run(capsys, "enqueue", "1", "--db", str(tmp_path))
    assert code == 1 and "is a folder" in err
    code, _, err = run(capsys, "enqueue", "1", "--db", str(tmp_path / "no" / "dir" / "q.db"))
    assert code == 1 and "does not exist" in err
    code, _, err = run(capsys, "worker", "durableq.examples:noop", "--db", str(garbage))
    assert code == 1


def test_db_path_from_environment(capsys, db, monkeypatch):
    monkeypatch.setenv("DURABLEQ_DB", db)
    assert run(capsys, "enqueue", "1")[0] == 0
    assert os.path.exists(db)


def test_stats_on_empty_database_and_single_queue(capsys, db):
    Queue(db).close()
    assert run(capsys, "stats", "--db", db)[1] == "no jobs yet\n"
    out = run(capsys, "stats", "--db", db, "-q", "nothing")[1]
    assert out.splitlines()[1].split() == ["nothing", "0", "0", "0", "-", "0", "0"]
    assert run(capsys, "peek", "--db", db)[1] == "queue default has no waiting jobs\n"
    assert run(capsys, "dead", "list", "--db", db)[1] == "queue default has no dead jobs\n"


def make_dead(db, count=3):
    with Queue(db) as q:
        for i in range(count):
            q.enqueue("default", {"n": i}, max_attempts=1)
            q.nack(q.claim("default", worker="w"), f"ValueError: bad thing {i}\nsecond line")


def test_dead_list_retry_purge(capsys, db):
    make_dead(db)
    out = run(capsys, "dead", "list", "--db", db)[1]
    lines = out.splitlines()
    assert len(lines) == 4 and "last error" in lines[0]
    assert "ValueError: bad thing 0 second line" in lines[1]  # newlines flattened
    code, out, _ = run(capsys, "dead", "retry", "--db", db, "1")
    assert code == 0 and out == "retried 1 dead job(s) on queue default\n"
    code, out, err = run(capsys, "dead", "retry", "--db", db, "1", "77")
    assert code == 1 and "retried 0" in out and "2 id(s) were not dead" in err
    code, out, _ = run(capsys, "dead", "purge", "--db", db, "--all", "--json")
    assert code == 0 and json.loads(out) == {
        "purged": 2,
        "not_dead_or_not_found": 0,
        "queue": "default",
    }
    with Queue(db) as q:
        assert [(j.id, j.state) for j in q.list_jobs("default")] == [(1, "ready")]


def test_prune(capsys, db):
    with Queue(db) as q:
        q.enqueue("default", 1)
        q.ack(q.claim("default", worker="w"))
    code, out, _ = run(capsys, "prune", "--db", db, "--older-than", "0")
    assert code == 0 and out == "deleted 1 finished job(s) from queue default\n"


@pytest.mark.procs
def test_worker_command_runs_handlers_and_logs_json(capfd, db):
    with Queue(db) as q:
        q.enqueue("default", {"hello": "wörld"})
        q.enqueue("default", "second")
    code = main(
        ["worker", "durableq.examples:echo", "--db", db, "--exit-when-empty", "--poll", "0.05"]
    )
    out, err = capfd.readouterr()
    assert code == 0
    assert [json.loads(line)["payload"] for line in out.splitlines()] == [
        {"hello": "wörld"},
        "second",
    ]
    events = [json.loads(line) for line in err.splitlines()]
    assert [e["event"] for e in events] == [
        "worker_started",
        "job_claimed",
        "job_succeeded",
        "job_claimed",
        "job_succeeded",
        "worker_stopped",
    ]
    assert all({"ts", "worker", "queue"} <= set(e) for e in events)


def test_chaos_simulation_passes_and_reports_real_counts(capsys):
    code, out, _ = run(capsys, "chaos", "--sim", "--seeds", "6", "--procs", "1")
    assert code == 0
    assert "mode: simulation" in out and "runs: 6   jobs: 720" in out
    assert "RESULT: all invariants held in 6 of 6 runs" in out


def test_chaos_simulation_with_planted_bug_exits_1(capsys):
    code, out, _ = run(
        capsys, "chaos", "--sim", "--seeds", "4", "--procs", "1", "--bug", "lease-never-expires"
    )
    assert code == 1
    assert "PLANTED BUG: lease-never-expires" in out
    assert "RESULT: 4 of 4 runs broke an invariant: completed (4 runs)" in out
    assert "first: seed 1, completed" in out
    code, out, _ = run(
        capsys, "chaos", "--sim", "--seeds", "2", "--procs", "1", "--json", "--bug", "claim-no-txn"
    )
    assert code == 1 and json.loads(out)["failing_seeds"] == [1, 2]


def test_planted_bug_flag_is_hidden_from_help(capsys):
    with pytest.raises(SystemExit):
        main(["chaos", "--help"])
    assert "--bug" not in capsys.readouterr().out


def test_chaos_json_and_out_file(capsys, tmp_path):
    target = tmp_path / "result.json"
    code, out, _ = run(
        capsys, "chaos", "--sim", "--seeds", "3", "--procs", "1", "--json", "--out", str(target)
    )
    assert code == 0
    totals = json.loads(out)["totals"]
    assert totals["runs"] == 3 and totals["runs_with_violations"] == 0
    saved = json.loads(target.read_text(encoding="utf-8"))
    assert saved["totals"] == totals and saved["failing_seeds"] == []
    assert os.listdir(tmp_path) == ["result.json"]  # no temp file left behind
    code, out, _ = run(
        capsys, "chaos", "--sim", "--seeds", "2", "--procs", "1", "--json", "--out", "-"
    )
    assert code == 0 and json.loads(out)["totals"]["runs"] == 2  # '-' prints once, to stdout


def test_out_to_a_folder_or_missing_folder_fails_cleanly(capsys, tmp_path):
    code, _, err = run(
        capsys, "chaos", "--sim", "--seeds", "1", "--procs", "1", "--out", str(tmp_path)
    )
    assert code == 2 and "is a folder" in err
    bad = str(tmp_path / "missing" / "out.json")
    code, _, err = run(capsys, "chaos", "--sim", "--seeds", "1", "--procs", "1", "--out", bad)
    assert code == 1 and "cannot write" in err


@pytest.mark.procs
def test_chaos_real_processes_from_the_cli(capsys):
    code, out, _ = run(
        capsys,
        "chaos",
        "--runs",
        "1",
        "--jobs",
        "80",
        "--workers",
        "2",
        "--fault-every",
        "1.0",
        "--pause-mode",
        "stall",
    )
    assert code == 0, out
    assert "run 1/1 seed 1: 80 jobs" in out and "mode: real processes (stall pauses)" in out


@pytest.mark.procs
def test_bench_runs_and_reports_every_row(capsys):
    code, out, _ = run(
        capsys, "bench", "--jobs", "200", "--workers", "1,2", "--work-ms", "0", "--json"
    )
    assert code == 0
    result = json.loads(out)
    assert result["sqlite_settings"]["journal_mode"] == "wal"
    assert [e["workers"] for e in result["end_to_end"]] == [1, 2]
    for row in result["end_to_end"]:
        assert row["claims"] == 200 and row["unfinished"] == 0
        assert 0 < row["claim_p50_ms"] <= row["claim_p99_ms"]
    assert all(e["jobs_per_second"] > 0 for e in result["enqueue"])

"""Tiny handlers for trying the worker out and for the test suite.

durableq worker --queue demo durableq.examples:echo
"""

from __future__ import annotations

import json
import sys
import time

from durableq.queue import Job
from durableq.worker import PermanentFailure


def echo(job: Job) -> None:
    """Print the payload as one JSON line on stdout."""
    sys.stdout.write(json.dumps({"job": job.id, "payload": job.payload}, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def noop(job: Job) -> None:
    """Do nothing; the job succeeds."""


def fail(job: Job) -> None:
    """Always fail, so the job is retried and finally dead-lettered."""
    raise RuntimeError(f"example failure on attempt {job.attempts}")


def reject(job: Job) -> None:
    """Fail permanently on the first try."""
    raise PermanentFailure("example permanent failure")


def sleep(job: Job) -> None:
    """Sleep for payload["seconds"] (at most 60), to try timeouts and shutdown."""
    seconds = job.payload.get("seconds", 1) if isinstance(job.payload, dict) else 1
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
        raise PermanentFailure("payload.seconds must be a number")
    time.sleep(max(0.0, min(float(seconds), 60.0)))

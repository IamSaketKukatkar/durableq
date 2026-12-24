"""Exceptions. Every message is one plain-English line that the CLI can print as is."""

from __future__ import annotations


class QueueError(Exception):
    """Base class for every failure this package expects and reports cleanly."""


class UsageError(QueueError):
    """The caller passed a value that can never work (bad name, bad number, bad handler)."""


class PayloadError(UsageError):
    """The payload is not JSON, or is larger than the size cap."""


class SchemaError(QueueError):
    """The database file is not a durableq database, or is from a newer version."""


class QueueBusyError(QueueError):
    """Another process held the write lock for longer than we were willing to wait."""


class StaleLeaseError(QueueError):
    """The fencing token is out of date: this worker no longer owns the job.

    Raised by ack, nack, heartbeat and release when the job has been handed to
    someone else (or already finished) since this worker claimed it.
    """

    def __init__(self, job_id: int, fence: int, action: str) -> None:
        self.job_id = job_id
        self.fence = fence
        self.action = action
        super().__init__(
            f"cannot {action} job {job_id}: fencing token {fence} is stale "
            "(the lease expired and the job was given to another worker, or it already finished)"
        )

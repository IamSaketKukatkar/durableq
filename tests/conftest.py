from __future__ import annotations

import random

import pytest

from durableq import Queue


class Clock:
    """A hand-wound clock, so tests never sleep to make a lease expire."""

    def __init__(self, start: float = 1_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / "queue.db")


@pytest.fixture
def q(db_path, clock):
    queue = Queue(db_path, clock=clock, rng=random.Random(7), synchronous="NORMAL")
    yield queue
    queue.close()

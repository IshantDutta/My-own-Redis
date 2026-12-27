
import threading
import time

import pytest

from python_server.database import Database
from python_server.snapshot_scheduler import SnapshotScheduler


class FakePersistence:
    """Record snapshot calls without writing files."""

    def __init__(self, fail=False, delay=0):
        self.calls = 0
        self.fail = fail
        self.delay = delay
        self.lock = threading.Lock()

    def save(self, database, file_path):
        if self.delay:
            time.sleep(self.delay)

        with self.lock:
            self.calls += 1

        if self.fail:
            raise OSError("Simulated snapshot failure")

        return True


def wait_for_calls(persistence, expected, timeout=3):
    """Wait until the expected number of saves have occurred."""

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        with persistence.lock:
            calls = persistence.calls

        if calls >= expected:
            return

        time.sleep(0.01)

    raise TimeoutError(
        f"Expected {expected} saves, received {calls}"
    )


def test_scheduler_starts_and_stops():
    database = Database()
    persistence = FakePersistence()

    scheduler = SnapshotScheduler(
        database,
        "snapshot.json",
        interval=0.05,
        persistence=persistence,
    )

    assert scheduler.start() is True
    assert scheduler.is_running is True

    assert scheduler.stop(timeout=2) is True
    assert scheduler.is_running is False

    assert persistence.calls == 0


def test_scheduler_saves_periodically():
    database = Database()
    persistence = FakePersistence()

    scheduler = SnapshotScheduler(
        database,
        "snapshot.json",
        interval=0.05,
        persistence=persistence,
    )

    try:
        assert scheduler.start() is True

        wait_for_calls(persistence, 2)

    finally:
        scheduler.stop(timeout=2)

    assert persistence.calls >= 2
    assert scheduler.successful_snapshots >= 2


def test_scheduler_does_not_start_twice():
    database = Database()
    persistence = FakePersistence()

    scheduler = SnapshotScheduler(
        database,
        "snapshot.json",
        interval=1,
        persistence=persistence,
    )

    try:
        assert scheduler.start() is True
        assert scheduler.start() is False

    finally:
        scheduler.stop(timeout=2)


def test_scheduler_can_restart_after_stopping():
    database = Database()
    persistence = FakePersistence()

    scheduler = SnapshotScheduler(
        database,
        "snapshot.json",
        interval=0.05,
        persistence=persistence,
    )

    assert scheduler.start() is True
    assert scheduler.stop(timeout=2) is True

    assert scheduler.start() is True
    assert scheduler.stop(timeout=2) is True


def test_scheduler_records_snapshot_errors():
    database = Database()
    persistence = FakePersistence(fail=True)

    scheduler = SnapshotScheduler(
        database,
        "snapshot.json",
        interval=0.05,
        persistence=persistence,
    )

    try:
        scheduler.start()
        wait_for_calls(persistence, 1)

        deadline = time.monotonic() + 2

        while scheduler.last_error is None:
            if time.monotonic() >= deadline:
                raise TimeoutError("Snapshot error was not recorded")

            time.sleep(0.01)

    finally:
        scheduler.stop(timeout=2)

    assert isinstance(scheduler.last_error, OSError)


def test_scheduler_waits_for_active_snapshot():
    database = Database()
    persistence = FakePersistence(delay=0.15)

    scheduler = SnapshotScheduler(
        database,
        "snapshot.json",
        interval=0.05,
        persistence=persistence,
    )

    scheduler.start()

    try:
        wait_for_calls(persistence, 1)

        # The first save may still be finishing.
        assert scheduler.stop(timeout=2) is True

    finally:
        scheduler.stop(timeout=2)

    calls_after_stop = persistence.calls

    time.sleep(0.1)

    assert persistence.calls == calls_after_stop
    assert scheduler.is_running is False


def test_scheduler_rejects_invalid_interval():
    database = Database()

    with pytest.raises(ValueError):
        SnapshotScheduler(
            database,
            "snapshot.json",
            interval=0,
        )


def test_scheduler_does_not_save_immediately():
    database = Database()
    persistence = FakePersistence()

    scheduler = SnapshotScheduler(
        database,
        "snapshot.json",
        interval=0.5,
        persistence=persistence,
    )

    try:
        scheduler.start()

        time.sleep(0.05)

        assert persistence.calls == 0

    finally:
        scheduler.stop(timeout=2)

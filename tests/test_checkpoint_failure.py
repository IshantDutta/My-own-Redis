
import threading

import pytest

from python_server.aof import AOFManager
from python_server.checkpoint import CheckpointManager
from python_server.database import Database
from python_server.persistence import PersistenceManager
from python_server.snapshot_scheduler import SnapshotScheduler


class FailingCheckpointManager(CheckpointManager):
    """Inject checkpoint-write failures."""

    def __init__(self, manifest_path):
        super().__init__(manifest_path)
        self.fail_next_save = False

    def save(self, snapshot_file, aof_sequence):
        if self.fail_next_save:
            self.fail_next_save = False
            raise OSError("Simulated checkpoint write failure")

        return super().save(snapshot_file, aof_sequence)


def create_test_system(tmp_path):
    """Create a real persistence system with injectable checkpoint failure."""

    database = Database()
    operation_lock = threading.RLock()

    aof_manager = AOFManager(
        tmp_path / "appendonly.aof"
    )

    checkpoint_manager = FailingCheckpointManager(
        tmp_path / "checkpoint.json"
    )

    persistence = PersistenceManager()

    scheduler = SnapshotScheduler(
        database=database,
        file_path=tmp_path / "redis_snapshot.json",
        interval=3600,
        persistence=persistence,
        aof_manager=aof_manager,
        checkpoint_manager=checkpoint_manager,
        operation_lock=operation_lock,
    )

    return (
        database,
        operation_lock,
        aof_manager,
        checkpoint_manager,
        persistence,
        scheduler,
    )


def write_value(database, aof_manager, operation_lock, key, value):
    """Perform a write using the server's write-ahead ordering."""

    with operation_lock:
        aof_manager.append(["SET", key, value])
        database.set(key, value)


def recover_database(tmp_path, checkpoint_manager, aof_manager):
    """Recover from the last valid checkpoint and newer AOF records."""

    database = Database()
    persistence = PersistenceManager()

    checkpoint = checkpoint_manager.load()

    assert checkpoint is not None

    snapshot_path = (
        tmp_path / checkpoint["snapshot_file"]
    )

    assert persistence.load(database, snapshot_path) is True

    aof_manager.replay(
        database,
        after_sequence=checkpoint["aof_sequence"],
    )

    return database


def test_checkpoint_failure_preserves_previous_recovery_state(tmp_path):
    """A failed checkpoint must not replace the previous valid checkpoint."""

    (
        database,
        operation_lock,
        aof_manager,
        checkpoint_manager,
        persistence,
        scheduler,
    ) = create_test_system(tmp_path)

    # Establish the first durable state.
    write_value(
        database,
        aof_manager,
        operation_lock,
        "first",
        "one",
    )

    assert scheduler._save_snapshot() is True

    previous_checkpoint = checkpoint_manager.load()

    assert previous_checkpoint is not None
    assert previous_checkpoint["aof_sequence"] == 1

    previous_snapshot = (
        tmp_path / previous_checkpoint["snapshot_file"]
    )

    assert previous_snapshot.is_file()

    # Add another acknowledged write.
    write_value(
        database,
        aof_manager,
        operation_lock,
        "second",
        "two",
    )

    # Fail the next checkpoint update after the new snapshot is saved.
    checkpoint_manager.fail_next_save = True

    with pytest.raises(
        OSError,
        match="Simulated checkpoint write failure",
    ):
        scheduler._save_snapshot()

    # The old manifest must still be valid and unchanged.
    current_checkpoint = checkpoint_manager.load()

    assert current_checkpoint == previous_checkpoint
    assert previous_snapshot.is_file()

    # Recovery must load the old snapshot and replay the newer AOF write.
    recovered_database = recover_database(
        tmp_path,
        checkpoint_manager,
        AOFManager(tmp_path / "appendonly.aof"),
    )

    assert recovered_database.get("first") == "one"
    assert recovered_database.get("second") == "two"


def test_checkpoint_scheduler_recovers_after_write_failure(tmp_path):
    """A later successful checkpoint must clear the previous failure."""

    (
        database,
        operation_lock,
        aof_manager,
        checkpoint_manager,
        persistence,
        scheduler,
    ) = create_test_system(tmp_path)

    write_value(
        database,
        aof_manager,
        operation_lock,
        "first",
        "one",
    )

    assert scheduler._save_snapshot() is True

    write_value(
        database,
        aof_manager,
        operation_lock,
        "second",
        "two",
    )

    checkpoint_manager.fail_next_save = True

    # First attempt fails without replacing the old checkpoint.
    with pytest.raises(OSError):
        scheduler._save_snapshot()

    old_checkpoint = checkpoint_manager.load()

    assert old_checkpoint is not None
    assert old_checkpoint["aof_sequence"] == 1

    # The next attempt should succeed.
    assert scheduler._save_snapshot() is True

    new_checkpoint = checkpoint_manager.load()

    assert new_checkpoint is not None
    assert new_checkpoint["aof_sequence"] == 2

    assert (
        new_checkpoint["snapshot_file"]
        != old_checkpoint["snapshot_file"]
    )

    recovered_database = recover_database(
        tmp_path,
        checkpoint_manager,
        AOFManager(tmp_path / "appendonly.aof"),
    )

    assert recovered_database.get("first") == "one"
    assert recovered_database.get("second") == "two"

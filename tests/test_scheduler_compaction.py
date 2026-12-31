
import threading

from python_server.checkpoint import CheckpointManager
from python_server.database import Database
from python_server.persistence import PersistenceManager
from python_server.snapshot_scheduler import SnapshotScheduler


class FakeAOFManager:
    """Simulate AOF compaction and verify checkpoint ordering."""

    def __init__(self, checkpoint_manager, fail=False):
        self.last_sequence = 5
        self.checkpoint_manager = checkpoint_manager
        self.fail = fail
        self.compaction_calls = 0
        self.compacted_sequences = []
        self.lock = threading.Lock()

    def compact(self, checkpoint_manager):
        with self.lock:
            self.compaction_calls += 1

            checkpoint = checkpoint_manager.load()

            assert checkpoint is not None

            snapshot_path = (
                checkpoint_manager.manifest_path.parent
                / checkpoint["snapshot_file"]
            )

            assert snapshot_path.is_file()

            self.compacted_sequences.append(
                checkpoint["aof_sequence"]
            )

            if self.fail:
                raise OSError("Simulated AOF compaction failure")

        return True


def create_scheduler(tmp_path, aof_manager=None):
    """Create a scheduler with real snapshot and checkpoint managers."""

    database = Database()

    snapshot_path = tmp_path / "redis_snapshot.json"

    checkpoint_manager = CheckpointManager(
        tmp_path / "checkpoint.json"
    )

    if aof_manager is None:
        aof_manager = FakeAOFManager(checkpoint_manager)

    scheduler = SnapshotScheduler(
        database=database,
        file_path=snapshot_path,
        interval=0.05,
        persistence=PersistenceManager(),
        aof_manager=aof_manager,
        checkpoint_manager=checkpoint_manager,
    )

    return scheduler, checkpoint_manager, aof_manager


def test_scheduler_compacts_only_after_checkpoint_is_saved(tmp_path):
    """AOF compaction must happen after a durable snapshot checkpoint."""

    scheduler, checkpoint_manager, aof_manager = create_scheduler(
        tmp_path
    )

    assert checkpoint_manager.load() is None

    assert scheduler._save_snapshot() is True

    checkpoint = checkpoint_manager.load()

    assert checkpoint is not None
    assert checkpoint["aof_sequence"] == 5

    assert aof_manager.compaction_calls == 1
    assert aof_manager.compacted_sequences == [5]

    snapshot_path = (
        tmp_path / checkpoint["snapshot_file"]
    )

    assert snapshot_path.is_file()


def test_scheduler_keeps_checkpoint_when_compaction_fails(tmp_path):
    """A compaction failure must not invalidate a saved checkpoint."""

    scheduler, checkpoint_manager, aof_manager = create_scheduler(
        tmp_path
    )

    aof_manager.fail = True

    assert scheduler._save_snapshot() is True

    checkpoint = checkpoint_manager.load()

    assert checkpoint is not None
    assert aof_manager.compaction_calls == 1

    assert isinstance(
        scheduler.last_compaction_error,
        OSError,
    )

    snapshot_path = (
        tmp_path / checkpoint["snapshot_file"]
    )

    assert snapshot_path.is_file()


def test_scheduler_recovers_from_compaction_failure(tmp_path):
    """A later successful compaction should clear the previous error."""

    scheduler, checkpoint_manager, aof_manager = create_scheduler(
        tmp_path
    )

    aof_manager.fail = True

    assert scheduler._save_snapshot() is True

    assert isinstance(
        scheduler.last_compaction_error,
        OSError,
    )

    aof_manager.fail = False
    aof_manager.last_sequence = 8

    assert scheduler._save_snapshot() is True

    checkpoint = checkpoint_manager.load()

    assert checkpoint is not None
    assert checkpoint["aof_sequence"] == 8

    assert aof_manager.compaction_calls == 2
    assert aof_manager.compacted_sequences == [5, 8]

    assert scheduler.last_compaction_error is None


def test_scheduler_creates_new_snapshot_generations(tmp_path):
    """Repeated checkpoints must not overwrite the previous snapshot."""

    scheduler, checkpoint_manager, aof_manager = create_scheduler(
        tmp_path
    )

    assert scheduler._save_snapshot() is True

    first_checkpoint = checkpoint_manager.load()
    first_snapshot = (
        tmp_path / first_checkpoint["snapshot_file"]
    )

    assert first_snapshot.is_file()

    aof_manager.last_sequence = 6

    assert scheduler._save_snapshot() is True

    second_checkpoint = checkpoint_manager.load()
    second_snapshot = (
        tmp_path / second_checkpoint["snapshot_file"]
    )

    assert second_snapshot.is_file()
    assert second_snapshot != first_snapshot

    assert first_snapshot.is_file()

    assert second_checkpoint["aof_sequence"] == 6

    assert aof_manager.compaction_calls == 2

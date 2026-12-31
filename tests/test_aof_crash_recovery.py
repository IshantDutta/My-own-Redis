
import json

from python_server.aof import AOFManager
from python_server.checkpoint import CheckpointManager
from python_server.database import Database
from python_server.persistence import PersistenceManager


def test_recovery_after_aof_append_before_database_mutation(tmp_path):
    """Recover a command appended before a simulated crash."""

    aof_path = tmp_path / "appendonly.aof"

    # Simulate the first process.
    first_manager = AOFManager(aof_path)
    first_database = Database()

    # The command reaches the AOF, but the database is never mutated.
    first_manager.append(["SET", "important", "survived"])

    assert first_database.get("important") is None

    # Simulate a new process starting after the crash.
    recovered_manager = AOFManager(aof_path)
    recovered_database = Database()

    replayed = recovered_manager.replay(recovered_database)

    assert replayed == 1
    assert recovered_database.get("important") == "survived"


def test_recovery_from_checkpoint_and_newer_aof_records(tmp_path):
    """Restore a snapshot and replay only records after its checkpoint."""

    aof_path = tmp_path / "appendonly.aof"
    snapshot_path = tmp_path / "redis_snapshot.json"
    checkpoint_path = tmp_path / "checkpoint.json"

    aof_manager = AOFManager(aof_path)
    persistence = PersistenceManager()
    checkpoint_manager = CheckpointManager(checkpoint_path)

    # Create data and append its corresponding AOF records.
    database = Database()

    aof_manager.append(["SET", "first", "one"])
    database.set("first", "one")

    aof_manager.append(["SET", "second", "two"])
    database.set("second", "two")

    # Save a snapshot representing sequence 2.
    assert persistence.save(database, snapshot_path) is True

    assert checkpoint_manager.save(
        snapshot_path.name,
        2,
    ) is True

    # Append a new command after the checkpoint.
    aof_manager.append(["SET", "third", "three"])

    # Simulate restart.
    recovered_database = Database()
    checkpoint = checkpoint_manager.load()

    assert checkpoint is not None

    recovered_snapshot = (
        tmp_path / checkpoint["snapshot_file"]
    )

    assert persistence.load(
        recovered_database,
        recovered_snapshot,
    ) is True

    recovered_manager = AOFManager(aof_path)

    replayed = recovered_manager.replay(
        recovered_database,
        after_sequence=checkpoint["aof_sequence"],
    )

    assert replayed == 1

    assert recovered_database.get("first") == "one"
    assert recovered_database.get("second") == "two"
    assert recovered_database.get("third") == "three"


def test_restart_recovers_after_compaction(tmp_path):
    """A compacted AOF must remain recoverable after restart."""

    aof_path = tmp_path / "appendonly.aof"

    manager = AOFManager(aof_path)
    database = Database()

    manager.append(["SET", "alpha", "one"])
    manager.append(["SET", "beta", "two"])
    manager.append(["SET", "gamma", "three"])

    # Snapshot contains records through sequence 2.
    snapshot_path = tmp_path / "redis_snapshot.json"
    persistence = PersistenceManager()

    database.set("alpha", "one")
    database.set("beta", "two")

    assert persistence.save(database, snapshot_path) is True

    checkpoint_manager = CheckpointManager(
        tmp_path / "checkpoint.json"
    )

    checkpoint_manager.save(
        snapshot_path.name,
        2,
    )

    # Compact records already included in the snapshot.
    manager.compact(checkpoint_manager)

    # Simulate restart using a fresh AOF manager.
    recovered_manager = AOFManager(aof_path)
    recovered_database = Database()

    checkpoint = checkpoint_manager.load()
    assert checkpoint is not None

    assert persistence.load(
        recovered_database,
        tmp_path / checkpoint["snapshot_file"],
    ) is True

    replayed = recovered_manager.replay(
        recovered_database,
        after_sequence=checkpoint["aof_sequence"],
    )

    assert replayed == 1

    assert recovered_database.get("alpha") == "one"
    assert recovered_database.get("beta") == "two"
    assert recovered_database.get("gamma") == "three"

    assert recovered_manager.last_sequence == 3

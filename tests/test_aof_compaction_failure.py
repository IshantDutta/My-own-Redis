
import json

import pytest

import python_server.aof as aof_module

from python_server.aof import AOFError, AOFManager
from python_server.checkpoint import CheckpointManager
from python_server.database import Database
from python_server.persistence import PersistenceManager


def create_durable_state(tmp_path):
    """Create a snapshot, checkpoint and AOF with newer records."""

    database = Database()

    aof_path = tmp_path / "appendonly.aof"
    snapshot_path = tmp_path / "redis_snapshot.json"
    checkpoint_path = tmp_path / "checkpoint.json"

    aof_manager = AOFManager(aof_path)
    checkpoint_manager = CheckpointManager(checkpoint_path)
    persistence = PersistenceManager()

    # First write is included in the durable snapshot.
    aof_manager.append(["SET", "first", "one"])
    database.set("first", "one")

    assert persistence.save(database, snapshot_path) is True

    assert checkpoint_manager.save(
        snapshot_path.name,
        aof_manager.last_sequence,
    ) is True

    # These records must remain in the AOF after compaction.
    aof_manager.append(["SET", "second", "two"])
    database.set("second", "two")

    aof_manager.append(["SET", "third", "three"])
    database.set("third", "three")

    return (
        database,
        aof_manager,
        checkpoint_manager,
        persistence,
        snapshot_path,
        aof_path,
    )


def recover_database(
    snapshot_path,
    checkpoint_manager,
    aof_manager,
):
    """Recover the database from its snapshot and remaining AOF."""

    database = Database()
    persistence = PersistenceManager()

    checkpoint = checkpoint_manager.load()

    assert checkpoint is not None

    assert persistence.load(
        database,
        snapshot_path.parent / checkpoint["snapshot_file"],
    ) is True

    aof_manager.replay(
        database,
        after_sequence=checkpoint["aof_sequence"],
    )

    return database


def test_compaction_replace_failure_preserves_original_aof(
    tmp_path,
    monkeypatch,
):
    """Failed atomic replacement must leave the original AOF recoverable."""

    (
        database,
        aof_manager,
        checkpoint_manager,
        persistence,
        snapshot_path,
        aof_path,
    ) = create_durable_state(tmp_path)

    original_aof = aof_path.read_bytes()
    original_checkpoint = checkpoint_manager.load()

    def fail_replace(source, destination):
        raise OSError("Simulated atomic replacement failure")

    monkeypatch.setattr(
        aof_module.os,
        "replace",
        fail_replace,
    )

    with pytest.raises(
        AOFError,
        match="Could not compact AOF file",
    ):
        aof_manager.compact(checkpoint_manager)

    # Original AOF must remain byte-for-byte unchanged.
    assert aof_path.read_bytes() == original_aof

    # Checkpoint must remain valid and unchanged.
    assert checkpoint_manager.load() == original_checkpoint

    # Temporary compaction files must be cleaned up.
    temporary_files = list(
        tmp_path.glob(".appendonly.aof.*.tmp")
    )

    assert temporary_files == []

    # Recover every acknowledged write.
    recovered_database = recover_database(
        snapshot_path,
        checkpoint_manager,
        AOFManager(aof_path),
    )

    assert recovered_database.get("first") == "one"
    assert recovered_database.get("second") == "two"
    assert recovered_database.get("third") == "three"


def test_compaction_can_retry_after_replace_failure(
    tmp_path,
    monkeypatch,
):
    """Compaction should succeed after a temporary replacement failure."""

    (
        database,
        aof_manager,
        checkpoint_manager,
        persistence,
        snapshot_path,
        aof_path,
    ) = create_durable_state(tmp_path)

    original_aof = aof_path.read_bytes()

    def fail_replace(source, destination):
        raise OSError("Simulated atomic replacement failure")

    monkeypatch.setattr(
        aof_module.os,
        "replace",
        fail_replace,
    )

    with pytest.raises(AOFError):
        aof_manager.compact(checkpoint_manager)

    assert aof_path.read_bytes() == original_aof

    # Restore the real replacement operation.
    monkeypatch.undo()

    assert aof_manager.compact(checkpoint_manager) is True

    lines = aof_path.read_text(
        encoding="utf-8"
    ).splitlines()

    header = json.loads(lines[0])

    assert header["version"] == 3
    assert header["type"] == "header"
    assert header["base_sequence"] == 1

    recovered_database = recover_database(
        snapshot_path,
        checkpoint_manager,
        AOFManager(aof_path),
    )

    assert recovered_database.get("first") == "one"
    assert recovered_database.get("second") == "two"
    assert recovered_database.get("third") == "three"


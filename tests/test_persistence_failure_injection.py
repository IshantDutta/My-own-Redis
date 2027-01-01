
import json

import pytest

import python_server.persistence as persistence_module

from python_server.database import Database
from python_server.persistence import (
    PersistenceError,
    PersistenceManager,
)


def create_existing_snapshot(tmp_path):
    """Create an existing snapshot that must survive failures."""

    database = Database()
    manager = PersistenceManager()

    snapshot_path = tmp_path / "snapshot.json"

    database.set("status", "original")

    assert manager.save(database, snapshot_path) is True

    original_content = snapshot_path.read_bytes()

    return database, manager, snapshot_path, original_content


def assert_snapshot_contains(
    manager,
    snapshot_path,
    expected_value,
):
    """Verify snapshot contents through the real loader."""

    restored = Database()

    assert manager.load(restored, snapshot_path) is True
    assert restored.get("status") == expected_value


def test_snapshot_fsync_failure_preserves_existing_snapshot(
    tmp_path,
    monkeypatch,
):
    """A failed fsync must not replace the previous snapshot."""

    database, manager, snapshot_path, original_content = (
        create_existing_snapshot(tmp_path)
    )

    database.set("status", "updated")

    def fail_fsync(file_descriptor):
        raise OSError("Simulated snapshot fsync failure")

    monkeypatch.setattr(
        persistence_module.os,
        "fsync",
        fail_fsync,
    )

    with pytest.raises(
        PersistenceError,
        match="Could not save database snapshot",
    ):
        manager.save(database, snapshot_path)

    assert snapshot_path.read_bytes() == original_content

    temporary_files = list(
        tmp_path.glob(".snapshot.json.*.tmp")
    )

    assert temporary_files == []

    assert_snapshot_contains(
        manager,
        snapshot_path,
        "original",
    )


def test_snapshot_write_failure_cleans_temporary_file(
    tmp_path,
    monkeypatch,
):
    """A failed JSON write must preserve the previous snapshot."""

    database, manager, snapshot_path, original_content = (
        create_existing_snapshot(tmp_path)
    )

    database.set("status", "updated")

    original_dump = persistence_module.json.dump

    def fail_dump(snapshot, file_object, **kwargs):
        file_object.write('{"version":1,"entries":')
        file_object.flush()

        raise OSError("Simulated snapshot write failure")

    monkeypatch.setattr(
        persistence_module.json,
        "dump",
        fail_dump,
    )

    with pytest.raises(
        PersistenceError,
        match="Could not save database snapshot",
    ):
        manager.save(database, snapshot_path)

    assert snapshot_path.read_bytes() == original_content

    temporary_files = list(
        tmp_path.glob(".snapshot.json.*.tmp")
    )

    assert temporary_files == []

    assert_snapshot_contains(
        manager,
        snapshot_path,
        "original",
    )


def test_snapshot_save_recovers_after_fsync_failure(
    tmp_path,
    monkeypatch,
):
    """A later snapshot save must succeed after fsync recovers."""

    database, manager, snapshot_path, original_content = (
        create_existing_snapshot(tmp_path)
    )

    database.set("status", "updated")

    original_fsync = persistence_module.os.fsync

    def fail_fsync(file_descriptor):
        raise OSError("Simulated snapshot fsync failure")

    monkeypatch.setattr(
        persistence_module.os,
        "fsync",
        fail_fsync,
    )

    with pytest.raises(PersistenceError):
        manager.save(database, snapshot_path)

    assert snapshot_path.read_bytes() == original_content

    # Restore the real fsync implementation.
    monkeypatch.setattr(
        persistence_module.os,
        "fsync",
        original_fsync,
    )

    assert manager.save(database, snapshot_path) is True

    assert_snapshot_contains(
        manager,
        snapshot_path,
        "updated",
    )

    temporary_files = list(
        tmp_path.glob(".snapshot.json.*.tmp")
    )

    assert temporary_files == []

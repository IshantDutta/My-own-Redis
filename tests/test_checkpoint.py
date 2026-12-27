
import json

import pytest

from python_server.checkpoint import (
    CheckpointManager,
    CheckpointError,
)


def create_snapshot(directory, name="snapshot_000001.json"):
    snapshot = directory / name
    snapshot.write_text(
        '{"version":1,"entries":[]}',
        encoding="utf-8",
    )
    return snapshot


def test_save_and_load_checkpoint(tmp_path):
    create_snapshot(tmp_path)

    manager = CheckpointManager(
        tmp_path / "checkpoint.json"
    )

    assert manager.save("snapshot_000001.json", 42) is True

    checkpoint = manager.load()

    assert checkpoint == {
        "version": 1,
        "snapshot_file": "snapshot_000001.json",
        "aof_sequence": 42,
    }


def test_missing_checkpoint_returns_none(tmp_path):
    manager = CheckpointManager(
        tmp_path / "checkpoint.json"
    )

    assert manager.load() is None


def test_checkpoint_requires_existing_snapshot(tmp_path):
    manager = CheckpointManager(
        tmp_path / "checkpoint.json"
    )

    with pytest.raises(CheckpointError):
        manager.save("missing.json", 10)


@pytest.mark.parametrize(
    "sequence",
    [-1, 1.5, "10", True, None],
)
def test_invalid_aof_sequence_is_rejected(tmp_path, sequence):
    create_snapshot(tmp_path)

    manager = CheckpointManager(
        tmp_path / "checkpoint.json"
    )

    with pytest.raises(CheckpointError):
        manager.save("snapshot_000001.json", sequence)


@pytest.mark.parametrize(
    "snapshot_name",
    [
        "../outside.json",
        "folder/snapshot.json",
        "",
    ],
)
def test_invalid_snapshot_filename_is_rejected(
    tmp_path,
    snapshot_name,
):
    create_snapshot(tmp_path)

    manager = CheckpointManager(
        tmp_path / "checkpoint.json"
    )

    with pytest.raises(CheckpointError):
        manager.save(snapshot_name, 10)


def test_corrupted_checkpoint_is_rejected(tmp_path):
    create_snapshot(tmp_path)

    manifest_path = tmp_path / "checkpoint.json"
    manifest_path.write_text(
        "{invalid json",
        encoding="utf-8",
    )

    manager = CheckpointManager(manifest_path)

    with pytest.raises(CheckpointError):
        manager.load()


def test_checkpoint_rejects_missing_referenced_snapshot(tmp_path):
    manifest_path = tmp_path / "checkpoint.json"

    manifest_path.write_text(
        json.dumps({
            "version": 1,
            "snapshot_file": "missing.json",
            "aof_sequence": 10,
        }),
        encoding="utf-8",
    )

    manager = CheckpointManager(manifest_path)

    with pytest.raises(CheckpointError):
        manager.load()


def test_failed_manifest_replacement_preserves_previous_checkpoint(
    tmp_path,
    monkeypatch,
):
    create_snapshot(tmp_path, "snapshot_000001.json")
    create_snapshot(tmp_path, "snapshot_000002.json")

    manifest_path = tmp_path / "checkpoint.json"
    manager = CheckpointManager(manifest_path)

    manager.save("snapshot_000001.json", 10)

    def fail_replace(source, destination):
        raise OSError("Simulated replacement failure")

    monkeypatch.setattr(
        "python_server.checkpoint.os.replace",
        fail_replace,
    )

    with pytest.raises(CheckpointError):
        manager.save("snapshot_000002.json", 20)

    # The previous checkpoint must remain readable.
    monkeypatch.undo()

    assert manager.load() == {
        "version": 1,
        "snapshot_file": "snapshot_000001.json",
        "aof_sequence": 10,
    }

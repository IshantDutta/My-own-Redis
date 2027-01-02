
import json

import pytest

from python_server.checkpoint import (
    CheckpointError,
    CheckpointManager,
)


def create_snapshot(directory):
    snapshot = directory / "snapshot.json"
    snapshot.write_text(
        '{"version":1,"entries":[]}',
        encoding="utf-8",
    )
    return snapshot


@pytest.mark.parametrize(
    "version",
    [
        True,
        False,
        1.0,
        "1",
        None,
    ],
)
def test_checkpoint_rejects_invalid_version_types(
    tmp_path,
    version,
):
    create_snapshot(tmp_path)

    manifest_path = tmp_path / "checkpoint.json"

    manifest_path.write_text(
        json.dumps({
            "version": version,
            "snapshot_file": "snapshot.json",
            "aof_sequence": 10,
        }),
        encoding="utf-8",
    )

    manager = CheckpointManager(manifest_path)

    with pytest.raises(CheckpointError):
        manager.load()


def test_checkpoint_rejects_unexpected_manifest_fields(tmp_path):
    create_snapshot(tmp_path)

    manifest_path = tmp_path / "checkpoint.json"

    manifest_path.write_text(
        json.dumps({
            "version": 1,
            "snapshot_file": "snapshot.json",
            "aof_sequence": 10,
            "unexpected_field": "invalid",
        }),
        encoding="utf-8",
    )

    manager = CheckpointManager(manifest_path)

    with pytest.raises(CheckpointError):
        manager.load()


def test_checkpoint_rejects_missing_manifest_fields(tmp_path):
    create_snapshot(tmp_path)

    manifest_path = tmp_path / "checkpoint.json"

    manifest_path.write_text(
        json.dumps({
            "version": 1,
            "snapshot_file": "snapshot.json",
        }),
        encoding="utf-8",
    )

    manager = CheckpointManager(manifest_path)

    with pytest.raises(CheckpointError):
        manager.load()


def test_checkpoint_accepts_valid_manifest(tmp_path):
    create_snapshot(tmp_path)

    manifest_path = tmp_path / "checkpoint.json"

    manifest_path.write_text(
        json.dumps({
            "version": 1,
            "snapshot_file": "snapshot.json",
            "aof_sequence": 10,
        }),
        encoding="utf-8",
    )

    manager = CheckpointManager(manifest_path)

    assert manager.load() == {
        "version": 1,
        "snapshot_file": "snapshot.json",
        "aof_sequence": 10,
    }

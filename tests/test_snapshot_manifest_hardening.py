
import json
import time

import pytest

from python_server.persistence import (
    PersistenceError,
    PersistenceManager,
)
from python_server.database import Database


def create_snapshot(directory):
    snapshot = directory / "snapshot.json"

    snapshot.write_text(
        json.dumps({
            "version": 1,
            "saved_at": time.time(),
            "entries": [],
        }),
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
def test_snapshot_rejects_invalid_version_types(
    tmp_path,
    version,
):
    file_path = create_snapshot(tmp_path)

    snapshot = json.loads(
        file_path.read_text(encoding="utf-8")
    )
    snapshot["version"] = version

    file_path.write_text(
        json.dumps(snapshot),
        encoding="utf-8",
    )

    manager = PersistenceManager()
    database = Database()

    with pytest.raises(PersistenceError):
        manager.load(database, file_path)


def test_snapshot_rejects_unexpected_manifest_fields(tmp_path):
    file_path = create_snapshot(tmp_path)

    snapshot = json.loads(
        file_path.read_text(encoding="utf-8")
    )
    snapshot["unexpected_field"] = "invalid"

    file_path.write_text(
        json.dumps(snapshot),
        encoding="utf-8",
    )

    manager = PersistenceManager()
    database = Database()

    with pytest.raises(PersistenceError):
        manager.load(database, file_path)


def test_snapshot_rejects_missing_saved_at(tmp_path):
    file_path = create_snapshot(tmp_path)

    snapshot = json.loads(
        file_path.read_text(encoding="utf-8")
    )
    del snapshot["saved_at"]

    file_path.write_text(
        json.dumps(snapshot),
        encoding="utf-8",
    )

    manager = PersistenceManager()
    database = Database()

    with pytest.raises(PersistenceError):
        manager.load(database, file_path)


@pytest.mark.parametrize(
    "saved_at",
    [
        "invalid",
        True,
        float("nan"),
        float("inf"),
        float("-inf"),
        None,
    ],
)
def test_snapshot_rejects_invalid_saved_at(
    tmp_path,
    saved_at,
):
    file_path = create_snapshot(tmp_path)

    snapshot = json.loads(
        file_path.read_text(encoding="utf-8")
    )
    snapshot["saved_at"] = saved_at

    file_path.write_text(
        json.dumps(snapshot),
        encoding="utf-8",
    )

    manager = PersistenceManager()
    database = Database()

    with pytest.raises(PersistenceError):
        manager.load(database, file_path)


def test_snapshot_accepts_valid_manifest(tmp_path):
    file_path = create_snapshot(tmp_path)

    manager = PersistenceManager()
    database = Database()

    assert manager.load(database, file_path) is True
    assert database.dbsize() == 0

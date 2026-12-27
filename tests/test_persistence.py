
import json
import time
import math
import os

import pytest

from python_server.database import Database
from python_server.persistence import (
    PersistenceManager,
    PersistenceError,
)

from unittest.mock import patch

from python_server.persistence import PersistenceManager, PersistenceError


def test_save_database(tmp_path):
    database = Database()
    manager = PersistenceManager()

    database.set("name", "Ishant")
    database.set("language", "Python")

    file_path = tmp_path / "snapshot.json"

    assert manager.save(database, file_path) is True
    assert file_path.exists()

    snapshot = json.loads(file_path.read_text(encoding="utf-8"))

    assert snapshot["version"] == 1
    assert len(snapshot["entries"]) == 2


def test_load_database(tmp_path):
    database = Database()
    manager = PersistenceManager()

    database.set("name", "Ishant")
    database.set("language", "Python")

    file_path = tmp_path / "snapshot.json"

    manager.save(database, file_path)

    restored_database = Database()

    assert manager.load(restored_database, file_path) is True

    assert restored_database.get("name") == "Ishant"
    assert restored_database.get("language") == "Python"
    assert restored_database.dbsize() == 2


def test_load_missing_snapshot(tmp_path):
    database = Database()
    manager = PersistenceManager()

    file_path = tmp_path / "missing.json"

    assert manager.load(database, file_path) is False


def test_save_and_restore_expiration(tmp_path):
    database = Database()
    manager = PersistenceManager()

    database.set("session", "active")
    database.expire("session", 60)

    file_path = tmp_path / "snapshot.json"

    manager.save(database, file_path)

    restored_database = Database()

    manager.load(restored_database, file_path)

    assert restored_database.get("session") == "active"

    ttl = restored_database.ttl("session")

    assert 0 <= ttl <= 60


def test_expired_key_is_not_restored(tmp_path):
    database = Database()
    manager = PersistenceManager()

    database.set("session", "active")
    database.expire("session", 0)

    file_path = tmp_path / "snapshot.json"

    manager.save(database, file_path)

    restored_database = Database()

    manager.load(restored_database, file_path)

    assert restored_database.get("session") is None
    assert restored_database.dbsize() == 0


def test_snapshot_with_unsupported_version(tmp_path):
    manager = PersistenceManager()
    database = Database()

    file_path = tmp_path / "snapshot.json"

    file_path.write_text(
        json.dumps({
            "version": 999,
            "entries": [],
        }),
        encoding="utf-8",
    )

    with pytest.raises(PersistenceError):
        manager.load(database, file_path)


def test_corrupted_snapshot_does_not_modify_database(tmp_path):
    manager = PersistenceManager()
    database = Database()

    database.set("existing", "safe")

    file_path = tmp_path / "snapshot.json"

    file_path.write_text(
        '{"version": 1, "entries": [',
        encoding="utf-8",
    )

    with pytest.raises(PersistenceError):
        manager.load(database, file_path)

    assert database.get("existing") == "safe"


def test_invalid_entry_does_not_modify_database(tmp_path):
    manager = PersistenceManager()
    database = Database()

    database.set("existing", "safe")

    file_path = tmp_path / "snapshot.json"

    file_path.write_text(
        json.dumps({
            "version": 1,
            "saved_at": time.time(),
            "entries": [
                {
                    "key": "valid",
                    "value": "value",
                    "expires_at": None,
                },
                {
                    "key": 123,
                    "value": "invalid",
                    "expires_at": None,
                },
            ],
        }),
        encoding="utf-8",
    )

    with pytest.raises(PersistenceError):
        manager.load(database, file_path)

    assert database.get("existing") == "safe"
    assert database.get("valid") is None


def test_snapshot_preserves_persistent_keys(tmp_path):
    database = Database()
    manager = PersistenceManager()

    database.set("permanent", "value")

    file_path = tmp_path / "snapshot.json"

    manager.save(database, file_path)

    restored_database = Database()
    manager.load(restored_database, file_path)

    assert restored_database.get("permanent") == "value"
    assert restored_database.ttl("permanent") == -1


def test_load_replaces_existing_database(tmp_path):
    database = Database()
    manager = PersistenceManager()

    database.set("saved", "value")

    file_path = tmp_path / "snapshot.json"
    manager.save(database, file_path)

    restored_database = Database()
    restored_database.set("old", "data")

    manager.load(restored_database, file_path)

    assert restored_database.get("saved") == "value"
    assert restored_database.get("old") is None



def test_save_replaces_existing_snapshot(tmp_path):
    database = Database()
    manager = PersistenceManager()

    file_path = tmp_path / "snapshot.json"

    database.set("name", "old")
    manager.save(database, file_path)

    database.set("name", "new")
    manager.save(database, file_path)

    restored = Database()
    manager.load(restored, file_path)

    assert restored.get("name") == "new"


def test_failed_save_preserves_existing_snapshot(tmp_path):
    database = Database()
    manager = PersistenceManager()

    file_path = tmp_path / "snapshot.json"

    database.set("name", "original")
    manager.save(database, file_path)

    original_content = file_path.read_text(encoding="utf-8")

    database.set("name", "updated")

    with patch(
        "python_server.persistence.os.replace",
        side_effect=OSError("Simulated replacement failure")
    ):
        with pytest.raises(PersistenceError):
            manager.save(database, file_path)

    assert file_path.read_text(encoding="utf-8") == original_content


def test_failed_save_cleans_temporary_file(tmp_path):
    database = Database()
    manager = PersistenceManager()

    file_path = tmp_path / "snapshot.json"

    database.set("name", "Ishant")

    with patch(
        "python_server.persistence.os.replace",
        side_effect=OSError("Simulated replacement failure")
    ):
        with pytest.raises(PersistenceError):
            manager.save(database, file_path)

    temporary_files = list(
        tmp_path.glob(".snapshot.json.*.tmp")
    )

    assert temporary_files == []


def test_invalid_snapshot_root_is_rejected(tmp_path):
    manager = PersistenceManager()
    database = Database()

    file_path = tmp_path / "snapshot.json"
    file_path.write_text("[]", encoding="utf-8")

    with pytest.raises(PersistenceError):
        manager.load(database, file_path)


def test_duplicate_keys_are_rejected(tmp_path):
    manager = PersistenceManager()
    database = Database()

    file_path = tmp_path / "snapshot.json"

    snapshot = {
        "version": 1,
        "saved_at": time.time(),
        "entries": [
            {
                "key": "name",
                "value": "Ishant",
                "expires_at": None,
            },
            {
                "key": "name",
                "value": "Other",
                "expires_at": None,
            },
        ],
    }

    file_path.write_text(
        json.dumps(snapshot),
        encoding="utf-8",
    )

    with pytest.raises(PersistenceError):
        manager.load(database, file_path)


@pytest.mark.parametrize(
    "invalid_timestamp",
    [
        "invalid",
        True,
        float("nan"),
        float("inf"),
        float("-inf"),
    ],
)
def test_invalid_expiration_timestamps_are_rejected(
    tmp_path,
    invalid_timestamp
):
    manager = PersistenceManager()
    database = Database()

    file_path = tmp_path / "snapshot.json"

    snapshot = {
        "version": 1,
        "saved_at": time.time(),
        "entries": [
            {
                "key": "session",
                "value": "active",
                "expires_at": invalid_timestamp,
            }
        ],
    }

    file_path.write_text(
        json.dumps(snapshot),
        encoding="utf-8",
    )

    with pytest.raises(PersistenceError):
        manager.load(database, file_path)


def test_empty_database_can_be_saved_and_restored(tmp_path):
    database = Database()
    manager = PersistenceManager()

    file_path = tmp_path / "snapshot.json"

    manager.save(database, file_path)

    restored = Database()
    restored.set("old", "value")

    manager.load(restored, file_path)

    assert restored.dbsize() == 0


def test_unicode_keys_and_values_survive_persistence(tmp_path):
    database = Database()
    manager = PersistenceManager()

    database.set("greeting", "नमस्ते")
    database.set("language", "日本語")

    file_path = tmp_path / "snapshot.json"

    manager.save(database, file_path)

    restored = Database()
    manager.load(restored, file_path)

    assert restored.get("greeting") == "नमस्ते"
    assert restored.get("language") == "日本語"


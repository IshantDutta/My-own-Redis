
import json
import time

import pytest

from python_server.database import Database
from python_server.persistence import (
    PersistenceManager,
    PersistenceError,
)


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

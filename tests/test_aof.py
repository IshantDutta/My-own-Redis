
import json
import time

import pytest

from python_server.aof import AOFManager, AOFError
from python_server.database import Database


def test_append_write_command(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    assert manager.append(["SET", "name", "Ishant"]) is True

    lines = manager.file_path.read_text(encoding="utf-8").splitlines()

    assert len(lines) == 1

    record = json.loads(lines[0])

    assert record["command"] == ["SET", "name", "Ishant"]
    assert record["version"] == 1


def test_append_multiple_commands(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "name", "Ishant"])
    manager.append(["SET", "language", "Python"])
    manager.append(["DEL", "language"])

    assert len(manager.file_path.read_text(
        encoding="utf-8"
    ).splitlines()) == 3


def test_non_write_command_is_not_appended(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    assert manager.append(["PING"]) is False
    assert not manager.file_path.exists()


def test_replay_restores_database(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "name", "Ishant"])
    manager.append(["SET", "language", "Python"])

    database = Database()

    assert manager.replay(database) == 2

    assert database.get("name") == "Ishant"
    assert database.get("language") == "Python"
    assert database.dbsize() == 2


def test_replay_applies_delete(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "name", "Ishant"])
    manager.append(["DEL", "name"])

    database = Database()

    manager.replay(database)

    assert database.get("name") is None
    assert database.dbsize() == 0


def test_replay_applies_flushdb(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "one", "1"])
    manager.append(["SET", "two", "2"])
    manager.append(["FLUSHDB"])

    database = Database()

    manager.replay(database)

    assert database.dbsize() == 0


def test_replay_preserves_expiration(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "session", "active"])
    manager.append(["EXPIRE", "session", "120"])

    database = Database()

    manager.replay(database)

    assert database.get("session") == "active"

    ttl = database.ttl("session")

    assert 0 < ttl <= 120


def test_replay_does_not_restore_expired_key(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "session", "active"])
    manager.append(["EXPIRE", "session", "0"])

    database = Database()

    manager.replay(database)

    assert database.get("session") is None


def test_replay_applies_persist(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "session", "active"])
    manager.append(["EXPIRE", "session", "120"])
    manager.append(["PERSIST", "session"])

    database = Database()

    manager.replay(database)

    assert database.get("session") == "active"
    assert database.ttl("session") == -1


def test_replay_missing_file(tmp_path):
    manager = AOFManager(tmp_path / "missing.aof")

    database = Database()

    assert manager.replay(database) == 0
    assert database.dbsize() == 0


def test_incomplete_final_record_is_ignored(tmp_path):
    file_path = tmp_path / "appendonly.aof"
    manager = AOFManager(file_path)

    manager.append(["SET", "name", "Ishant"])

    with file_path.open("ab") as aof_file:
        aof_file.write(b'{"version":1,"command":')

    database = Database()

    assert manager.replay(database) == 1
    assert database.get("name") == "Ishant"

    # The incomplete final record should be removed.
    assert file_path.read_bytes().endswith(b"\n")


def test_corrupted_complete_record_is_rejected(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    file_path.write_bytes(b"not-valid-json\n")

    manager = AOFManager(file_path)

    with pytest.raises(AOFError):
        manager.replay(Database())


def test_unsupported_record_version_is_rejected(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    file_path.write_text(
        json.dumps({
            "version": 999,
            "command": ["SET", "name", "Ishant"],
        }) + "\n",
        encoding="utf-8",
    )

    manager = AOFManager(file_path)

    with pytest.raises(AOFError):
        manager.replay(Database())


def test_invalid_command_arguments_are_rejected(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    with pytest.raises(AOFError):
        manager.append(["SET", "name"])


def test_unicode_data_survives_replay(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "greeting", "नमस्ते"])
    manager.append(["SET", "language", "日本語"])

    database = Database()

    manager.replay(database)

    assert database.get("greeting") == "नमस्ते"
    assert database.get("language") == "日本語"

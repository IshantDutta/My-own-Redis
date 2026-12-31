
import json

import pytest

import python_server.aof as aof_module

from python_server.aof import AOFError, AOFManager
from python_server.database import Database


def test_fsync_failure_does_not_advance_manager_sequence(
    tmp_path,
    monkeypatch,
):
    """A failed fsync must not acknowledge or advance the sequence."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])

    assert manager.last_sequence == 1

    def fail_fsync(file_descriptor):
        raise OSError("Simulated fsync failure")

    monkeypatch.setattr(
        aof_module.os,
        "fsync",
        fail_fsync,
    )

    with pytest.raises(AOFError, match="Could not append AOF record"):
        manager.append(["SET", "second", "two"])

    # The in-memory sequence must not advance after the failed fsync.
    assert manager.last_sequence == 1

    # The complete record may nevertheless have reached the file.
    records = [
        json.loads(line)
        for line in aof_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert [record["sequence"] for record in records] == [1, 2]


def test_new_manager_recovers_record_after_fsync_failure(
    tmp_path,
    monkeypatch,
):
    """A complete record left by failed fsync must remain replayable."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])

    def fail_fsync(file_descriptor):
        raise OSError("Simulated fsync failure")

    monkeypatch.setattr(
        aof_module.os,
        "fsync",
        fail_fsync,
    )

    with pytest.raises(AOFError):
        manager.append(["SET", "second", "two"])

    # A new manager must inspect the file rather than trust stale memory.
    monkeypatch.undo()

    recovered_manager = AOFManager(aof_path)

    assert recovered_manager.last_sequence == 2

    database = Database()

    assert recovered_manager.replay(database) == 2

    assert database.get("first") == "one"
    assert database.get("second") == "two"


def test_append_after_fsync_failure_uses_next_sequence(
    tmp_path,
    monkeypatch,
):
    """Subsequent appends must not reuse an existing record's sequence."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])

    def fail_fsync(file_descriptor):
        raise OSError("Simulated fsync failure")

    monkeypatch.setattr(
        aof_module.os,
        "fsync",
        fail_fsync,
    )

    with pytest.raises(AOFError):
        manager.append(["SET", "second", "two"])

    monkeypatch.undo()

    # The next append must recover the sequence from disk first.
    assert manager.append(["SET", "third", "three"]) is True
    assert manager.last_sequence == 3

    records = [
        json.loads(line)
        for line in aof_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert [record["sequence"] for record in records] == [1, 2, 3]

    database = Database()

    assert manager.replay(database) == 3

    assert database.get("first") == "one"
    assert database.get("second") == "two"
    assert database.get("third") == "three"

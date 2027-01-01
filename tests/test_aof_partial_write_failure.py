
import json
from pathlib import Path

import pytest

from python_server.aof import AOFError, AOFManager
from python_server.database import Database


class PartialWriteFile:
    """Write part of a record, then simulate a disk failure."""

    def __init__(self, file_object, bytes_to_write=12):
        self.file_object = file_object
        self.bytes_to_write = bytes_to_write

    def __enter__(self):
        self.file_object.__enter__()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return self.file_object.__exit__(
            exc_type,
            exc_value,
            traceback,
        )

    def write(self, data):
        self.file_object.write(data[:self.bytes_to_write])
        self.file_object.flush()

        raise OSError("Simulated partial AOF write failure")

    def __getattr__(self, name):
        return getattr(self.file_object, name)


def inject_partial_write(monkeypatch, aof_path):
    """Make the next append leave an incomplete record."""

    original_open = Path.open

    def patched_open(path, mode="r", *args, **kwargs):
        file_object = original_open(
            path,
            mode,
            *args,
            **kwargs,
        )

        if path == aof_path and mode == "ab":
            return PartialWriteFile(file_object)

        return file_object

    monkeypatch.setattr(Path, "open", patched_open)


def test_partial_write_preserves_previous_valid_records(
    tmp_path,
    monkeypatch,
):
    """A partial append must not damage earlier complete records."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])

    original_data = aof_path.read_bytes()

    inject_partial_write(monkeypatch, aof_path)

    with pytest.raises(
        AOFError,
        match="Could not append AOF record",
    ):
        manager.append(["SET", "second", "two"])

    data_after_failure = aof_path.read_bytes()

    assert data_after_failure.startswith(original_data)
    assert len(data_after_failure) > len(original_data)

    # The first complete record must remain readable.
    monkeypatch.undo()

    recovered_manager = AOFManager(aof_path)

    assert recovered_manager.last_sequence == 1

    database = Database()

    assert recovered_manager.replay(database) == 1
    assert database.get("first") == "one"
    assert database.get("second") is None


def test_next_append_removes_partial_tail_and_uses_correct_sequence(
    tmp_path,
    monkeypatch,
):
    """A later append must repair the incomplete tail before writing."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])

    inject_partial_write(monkeypatch, aof_path)

    with pytest.raises(AOFError):
        manager.append(["SET", "second", "two"])

    monkeypatch.undo()

    # This append should truncate the incomplete record first.
    assert manager.append(["SET", "third", "three"]) is True

    assert manager.last_sequence == 2

    records = [
        json.loads(line)
        for line in aof_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert [record["sequence"] for record in records] == [1, 2]

    database = Database()

    assert manager.replay(database) == 2
    assert database.get("first") == "one"
    assert database.get("third") == "three"
    assert database.get("second") is None


def test_restart_cleans_partial_aof_record(tmp_path):
    """A new manager must remove an incomplete final record on startup."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])

    with aof_path.open("ab") as aof_file:
        aof_file.write(
            b'{"version":2,"sequence":2,"command":["SET","broken"'
        )

    manager = AOFManager(aof_path)

    assert manager.last_sequence == 1

    records = [
        json.loads(line)
        for line in aof_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert len(records) == 1
    assert records[0]["sequence"] == 1

    database = Database()

    assert manager.replay(database) == 1
    assert database.get("first") == "one"


import json
import threading

import pytest

from python_server.aof import AOFManager, AOFError
from python_server.database import Database



def test_concurrent_appends_produce_valid_records(tmp_path):
    file_path = tmp_path / "appendonly.aof"
    manager = AOFManager(file_path)

    thread_count = 5
    commands_per_thread = 20

    def append_commands(thread_number):
        for index in range(commands_per_thread):
            manager.append([
                "SET",
                f"key_{thread_number}_{index}",
                f"value_{thread_number}_{index}",
            ])

    threads = [
        threading.Thread(
            target=append_commands,
            args=(thread_number,),
        )
        for thread_number in range(thread_count)
    ]

    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    lines = file_path.read_text(
        encoding="utf-8"
    ).splitlines()

    assert len(lines) == thread_count * commands_per_thread

    records = [json.loads(line) for line in lines]

    sequences = sorted(
        record["sequence"] for record in records
    )

    assert sequences == list(
        range(1, thread_count * commands_per_thread + 1)
    )

    for record in records:
        assert record["version"] == 2
        assert record["command"][0] == "SET"



def test_corruption_in_middle_of_aof_is_rejected(tmp_path):
    file_path = tmp_path / "appendonly.aof"
    manager = AOFManager(file_path)

    manager.append(["SET", "first", "one"])

    # Introduce a corrupted complete record.
    with file_path.open("ab") as aof_file:
        aof_file.write(b"corrupted-record\n")

    # Appending must fail because the existing log is corrupted.
    with pytest.raises(AOFError):
        manager.append(["SET", "last", "three"])

    # Replay must also reject the corrupted log.
    database = Database()
    database.set("existing", "preserve")

    with pytest.raises(AOFError):
        manager.replay(database)

    # Failed operations must not modify the database.
    assert database.get("existing") == "preserve"
    assert database.get("first") is None
    assert database.get("last") is None
    assert database.dbsize() == 1



def test_failed_replay_does_not_partially_modify_database(
    tmp_path,
    monkeypatch,
):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "first", "one"])
    manager.append(["SET", "second", "two"])

    database = Database()
    database.set("existing", "preserve")

    calls = 0
    original_apply = manager._apply_record

    def failing_apply(target_database, record):
        nonlocal calls
        calls += 1

        if calls == 2:
            raise RuntimeError("Simulated replay failure")

        return original_apply(target_database, record)

    monkeypatch.setattr(
        manager,
        "_apply_record",
        failing_apply,
    )

    with pytest.raises(AOFError):
        manager.replay(database)

    assert database.get("existing") == "preserve"
    assert database.get("first") is None
    assert database.get("second") is None
    assert database.dbsize() == 1


def test_replaying_aof_twice_produces_same_state(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "name", "Ishant"])
    manager.append(["SET", "language", "Python"])
    manager.append(["DEL", "language"])

    database = Database()

    manager.replay(database)

    first_state = {
        "name": database.get("name"),
        "language": database.get("language"),
        "size": database.dbsize(),
    }

    manager.replay(database)

    second_state = {
        "name": database.get("name"),
        "language": database.get("language"),
        "size": database.dbsize(),
    }

    assert first_state == second_state


def test_append_after_incomplete_record(tmp_path):
    file_path = tmp_path / "appendonly.aof"
    manager = AOFManager(file_path)

    manager.append(["SET", "first", "one"])

    with file_path.open("ab") as aof_file:
        aof_file.write(b'{"version":2,"sequence":')

    # Reopening the manager must recover and truncate the incomplete tail.
    recovered_manager = AOFManager(file_path)

    assert recovered_manager.last_sequence == 1

    recovered_manager.append(["SET", "second", "two"])

    database = Database()

    assert recovered_manager.replay(database) == 2
    assert database.get("first") == "one"
    assert database.get("second") == "two"


def test_invalid_utf8_complete_record_is_rejected(tmp_path):
    file_path = tmp_path / "appendonly.aof"
    manager = AOFManager(file_path)

    manager.append(["SET", "first", "one"])

    with file_path.open("ab") as aof_file:
        aof_file.write(b"\xff\n")

    database = Database()
    database.set("existing", "preserve")

    with pytest.raises(AOFError):
        manager.replay(database)

    assert database.get("existing") == "preserve"
    assert database.get("first") is None


def test_failed_truncation_does_not_modify_database(
    tmp_path,
    monkeypatch,
):
    file_path = tmp_path / "appendonly.aof"
    manager = AOFManager(file_path)

    manager.append(["SET", "first", "one"])

    with file_path.open("ab") as aof_file:
        aof_file.write(b'{"version":2,"sequence":')

    database = Database()
    database.set("existing", "preserve")

    def fail_fsync(file_descriptor):
        raise OSError("Simulated fsync failure")

    monkeypatch.setattr(
        "python_server.aof.os.fsync",
        fail_fsync,
    )

    with pytest.raises(AOFError):
        manager.replay(database)

    assert database.get("existing") == "preserve"
    assert database.get("first") is None

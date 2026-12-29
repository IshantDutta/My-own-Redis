
import json

import pytest

from python_server.aof import AOFManager, AOFError
from python_server.database import Database


def test_new_records_receive_increasing_sequences(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "one", "1"])
    manager.append(["SET", "two", "2"])
    manager.append(["DEL", "one"])

    records = [
        json.loads(line)
        for line in manager.file_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert [record["sequence"] for record in records] == [1, 2, 3]
    assert all(record["version"] == 2 for record in records)


def test_sequence_continues_after_restart(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    first_manager = AOFManager(file_path)

    first_manager.append(["SET", "one", "1"])
    first_manager.append(["SET", "two", "2"])

    second_manager = AOFManager(file_path)

    assert second_manager.last_sequence == 2

    second_manager.append(["SET", "three", "3"])

    records = [
        json.loads(line)
        for line in file_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert [record["sequence"] for record in records] == [1, 2, 3]


def test_duplicate_sequence_is_rejected(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    records = [
        {
            "version": 2,
            "sequence": 1,
            "command": ["SET", "one", "1"],
        },
        {
            "version": 2,
            "sequence": 1,
            "command": ["SET", "two", "2"],
        },
    ]

    file_path.write_text(
        "".join(
            json.dumps(record) + "\n"
            for record in records
        ),
        encoding="utf-8",
    )

    with pytest.raises(AOFError):
        AOFManager(file_path)


def test_missing_sequence_is_rejected(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    record = {
        "version": 2,
        "command": ["SET", "one", "1"],
    }

    file_path.write_text(
        json.dumps(record) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(AOFError):
        AOFManager(file_path)


def test_out_of_order_sequence_is_rejected(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    records = [
        {
            "version": 2,
            "sequence": 1,
            "command": ["SET", "one", "1"],
        },
        {
            "version": 2,
            "sequence": 3,
            "command": ["SET", "two", "2"],
        },
    ]

    file_path.write_text(
        "".join(
            json.dumps(record) + "\n"
            for record in records
        ),
        encoding="utf-8",
    )

    with pytest.raises(AOFError):
        AOFManager(file_path)


def test_checkpoint_replay_skips_included_records(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "name", "old"])
    manager.append(["SET", "name", "new"])
    manager.append(["SET", "language", "Python"])

    database = Database()

    # Simulate a snapshot that already contains sequence 2.
    database.set("name", "new")

    assert manager.replay(
        database,
        after_sequence=2,
    ) == 1

    assert database.get("name") == "new"
    assert database.get("language") == "Python"


def test_checkpoint_replay_skips_all_included_records(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")

    manager.append(["SET", "name", "Ishant"])
    manager.append(["SET", "language", "Python"])

    database = Database()
    database.set("name", "Ishant")
    database.set("language", "Python")

    assert manager.replay(
        database,
        after_sequence=2,
    ) == 0

    assert database.dbsize() == 2


def test_invalid_checkpoint_sequence_is_rejected(tmp_path):
    manager = AOFManager(tmp_path / "appendonly.aof")
    manager.append(["SET", "name", "Ishant"])

    database = Database()

    for sequence in (-1, 1.5, "1", True, None):
        with pytest.raises(AOFError):
            manager.replay(
                database,
                after_sequence=sequence,
            )


def test_legacy_records_remain_readable(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    legacy_records = [
        {
            "version": 1,
            "command": ["SET", "name", "Ishant"],
        },
        {
            "version": 1,
            "command": ["SET", "language", "Python"],
        },
    ]

    file_path.write_text(
        "".join(
            json.dumps(record) + "\n"
            for record in legacy_records
        ),
        encoding="utf-8",
    )

    manager = AOFManager(file_path)

    assert manager.last_sequence == 2

    manager.append(["SET", "city", "Delhi"])

    records = [
        json.loads(line)
        for line in file_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert records[0]["version"] == 1
    assert records[1]["version"] == 1
    assert records[2]["version"] == 2
    assert records[2]["sequence"] == 3

    database = Database()

    assert manager.replay(database) == 3

    assert database.get("name") == "Ishant"
    assert database.get("language") == "Python"
    assert database.get("city") == "Delhi"

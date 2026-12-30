
import json

import pytest

from python_server.aof import AOFError, AOFManager
from python_server.database import Database


def test_compaction_preserves_global_sequence_numbers(tmp_path):
    """Compaction must not reset the global AOF sequence."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])
    manager.append(["SET", "second", "two"])
    manager.append(["SET", "third", "three"])

    assert manager.last_sequence == 3

    manager.compact(2)

    assert manager.base_sequence == 2
    assert manager.last_sequence == 3

    manager.append(["SET", "fourth", "four"])

    assert manager.last_sequence == 4

    lines = aof_path.read_text(encoding="utf-8").splitlines()

    header = json.loads(lines[0])
    retained = [json.loads(line) for line in lines[1:]]

    assert header == {
        "version": 3,
        "type": "header",
        "base_sequence": 2,
    }

    assert [record["sequence"] for record in retained] == [3, 4]


def test_compacted_aof_replays_records_after_checkpoint(tmp_path):
    """Replay should apply only records newer than the checkpoint."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])
    manager.append(["SET", "second", "two"])
    manager.append(["SET", "third", "three"])

    manager.compact(2)

    database = Database()

    database.set("first", "one")
    database.set("second", "two")

    replayed = manager.replay(database, after_sequence=2)

    assert replayed == 1
    assert database.get("first") == "one"
    assert database.get("second") == "two"
    assert database.get("third") == "three"


def test_replay_rejects_checkpoint_older_than_compacted_base(tmp_path):
    """A checkpoint older than the compacted base cannot recover safely."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])
    manager.append(["SET", "second", "two"])

    manager.compact(2)

    database = Database()

    with pytest.raises(AOFError, match="older than the compacted"):
        manager.replay(database, after_sequence=1)


def test_compaction_rejects_checkpoint_newer_than_aof(tmp_path):
    """Compaction must not claim records that were never appended."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "key", "value"])

    with pytest.raises(AOFError, match="newer than the latest"):
        manager.compact(2)

    assert manager.last_sequence == 1

    database = Database()
    assert manager.replay(database) == 1
    assert database.get("key") == "value"


@pytest.mark.parametrize(
    "checkpoint_sequence",
    [-1, True, 1.5, "1", None],
)
def test_compaction_rejects_invalid_checkpoint_sequence(
    tmp_path,
    checkpoint_sequence,
):
    """Checkpoint sequence must be a non-negative integer."""

    manager = AOFManager(tmp_path / "appendonly.aof")

    with pytest.raises(AOFError, match="non-negative integer"):
        manager.compact(checkpoint_sequence)


def test_compaction_preserves_expiration_timestamps(tmp_path):
    """Compaction must preserve absolute expiration timestamps."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "key", "value"])
    manager.append(["EXPIRE", "key", "60"])

    original_lines = aof_path.read_text(
        encoding="utf-8"
    ).splitlines()

    original_expire = json.loads(original_lines[1])
    original_timestamp = original_expire["expires_at"]

    manager.compact(1)

    compacted_lines = aof_path.read_text(
        encoding="utf-8"
    ).splitlines()

    compacted_expire = json.loads(compacted_lines[1])

    assert compacted_expire["sequence"] == 2
    assert compacted_expire["expires_at"] == original_timestamp


def test_compaction_converts_legacy_records_to_current_format(tmp_path):
    """Legacy v1 records should remain readable after compaction."""

    aof_path = tmp_path / "appendonly.aof"

    legacy_records = [
        {
            "version": 1,
            "command": ["SET", "first", "one"],
        },
        {
            "version": 1,
            "command": ["SET", "second", "two"],
        },
        {
            "version": 1,
            "command": ["SET", "third", "three"],
        },
    ]

    aof_path.write_text(
        "".join(
            json.dumps(record) + "\n"
            for record in legacy_records
        ),
        encoding="utf-8",
    )

    manager = AOFManager(aof_path)

    assert manager.last_sequence == 3

    manager.compact(1)

    lines = aof_path.read_text(
        encoding="utf-8"
    ).splitlines()

    retained = [
        json.loads(line)
        for line in lines[1:]
    ]

    assert [record["version"] for record in retained] == [2, 2]
    assert [record["sequence"] for record in retained] == [2, 3]

    database = Database()

    assert manager.replay(database, after_sequence=1) == 2
    assert database.get("second") == "two"
    assert database.get("third") == "three"


def test_compaction_discards_incomplete_final_record(tmp_path):
    """Compaction should retain valid records and discard a partial tail."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])
    manager.append(["SET", "second", "two"])

    with aof_path.open("ab") as aof_file:
        aof_file.write(b'{"version":2,"sequence":3')

    manager.compact(1)

    assert manager.last_sequence == 2
    assert manager.base_sequence == 1

    database = Database()

    assert manager.replay(database, after_sequence=1) == 1
    assert database.get("second") == "two"

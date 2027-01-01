
import json

import pytest

from python_server.aof import AOFManager
from python_server.checkpoint import CheckpointManager
from python_server.database import Database
from python_server.persistence import PersistenceError, PersistenceManager
from python_server.server import RedisServer


@pytest.mark.parametrize(
    "corrupted_content",
    [
        '{"version":1,"entries":',
        json.dumps({
            "version": 1,
            "entries": [
                {
                    "key": 123,
                    "value": "invalid",
                    "expires_at": None,
                }
            ],
        }),
    ],
    ids=["invalid-json", "invalid-snapshot-entry"],
)
def test_server_refuses_start_with_corrupted_checkpoint_snapshot(
    tmp_path,
    corrupted_content,
):
    """Startup must fail safely when the checkpoint snapshot is corrupt."""

    snapshot_path = tmp_path / "redis_snapshot.json"
    checkpoint_path = tmp_path / "checkpoint.json"
    aof_path = tmp_path / "appendonly.aof"

    persistence = PersistenceManager()
    checkpoint_manager = CheckpointManager(checkpoint_path)
    aof_manager = AOFManager(aof_path)

    # Create a valid initial snapshot.
    original_database = Database()
    original_database.set("original", "value")

    assert persistence.save(
        original_database,
        snapshot_path,
    ) is True

    # Establish a checkpoint referencing the valid snapshot.
    assert checkpoint_manager.save(
        snapshot_path.name,
        0,
    ) is True

    original_checkpoint = checkpoint_path.read_bytes()

    # Add a valid AOF record newer than the checkpoint.
    aof_manager.append([
        "SET",
        "newer_key",
        "newer_value",
    ])

    original_aof = aof_path.read_bytes()

    # Corrupt the referenced snapshot.
    snapshot_path.write_text(
        corrupted_content,
        encoding="utf-8",
    )

    # Create the server using the same persistence directory.
    server = RedisServer(
        host="127.0.0.1",
        port=0,
        persistence_path=snapshot_path,
    )

    # Startup must fail rather than silently recover incorrectly.
    with pytest.raises(PersistenceError):
        server.serve_forever()

    # No listening socket should have been created.
    assert server.server_socket is None

    # The database must not contain partially restored data.
    assert server.database.dbsize() == 0

    # The checkpoint and AOF must remain available and unchanged.
    assert checkpoint_path.read_bytes() == original_checkpoint
    assert aof_path.read_bytes() == original_aof

    # The checkpoint must still reference the original snapshot.
    assert checkpoint_manager.load() == {
        "version": 1,
        "snapshot_file": snapshot_path.name,
        "aof_sequence": 0,
    }

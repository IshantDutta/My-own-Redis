
import json
import socket

import pytest

from python_server.aof import AOFManager
from python_server.checkpoint import CheckpointManager
from python_server.database import Database
from python_server.persistence import PersistenceManager
from python_server.server import RedisServer


def test_server_rejects_checkpoint_ahead_of_aof(tmp_path):
    """Startup must reject a checkpoint newer than the available AOF."""

    snapshot_path = tmp_path / "snapshot.json"
    checkpoint_path = tmp_path / "checkpoint.json"
    aof_path = tmp_path / "appendonly.aof"

    persistence = PersistenceManager()
    checkpoint_manager = CheckpointManager(checkpoint_path)
    aof_manager = AOFManager(aof_path)

    # Create a snapshot representing sequence zero.
    database = Database()
    database.set("original", "value")

    assert persistence.save(database, snapshot_path) is True

    # The AOF contains only one record.
    aof_manager.append(["SET", "newer", "available"])

    assert aof_manager.last_sequence == 1

    # Deliberately create a checkpoint claiming sequence five.
    assert checkpoint_manager.save(
        snapshot_path.name,
        5,
    ) is True

    original_checkpoint = checkpoint_path.read_bytes()
    original_aof = aof_path.read_bytes()

    server = RedisServer(
        host="127.0.0.1",
        port=0,
        persistence_path=snapshot_path,
    )

    # Startup must fail rather than silently skip all AOF records.
    with pytest.raises(Exception):
        server.serve_forever()

    assert server.server_socket is None

    # The source files must remain unchanged.
    assert checkpoint_path.read_bytes() == original_checkpoint
    assert aof_path.read_bytes() == original_aof


def test_aof_replay_rejects_checkpoint_ahead_of_latest_sequence(
    tmp_path,
):
    """A checkpoint cannot claim records absent from the AOF."""

    aof_path = tmp_path / "appendonly.aof"
    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])

    database = Database()
    database.set("existing", "preserved")

    # Current implementation may silently return zero here.
    with pytest.raises(Exception):
        manager.replay(
            database,
            after_sequence=2,
        )

    assert database.get("existing") == "preserved"
    assert database.get("first") is None


import json
import socket

import pytest

from python_server.aof import AOFError, AOFManager
from python_server.server import RedisServer


def get_free_port():
    """Find an available local TCP port."""

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.mark.parametrize(
    "corrupted_record",
    [
        b"corrupted-record\n",
        (
            json.dumps({
                "version": 2,
                "sequence": 2,
                "command": ["SET", "broken", "value"],
            }).encode("utf-8") + b"\n"
        ),
        b"\xff\n",
    ],
    ids=[
        "malformed-json",
        "duplicate-sequence",
        "invalid-utf8",
    ],
)
def test_server_refuses_start_with_corrupted_aof(
    tmp_path,
    corrupted_record,
):
    """Redis must refuse startup when its AOF contains corruption."""

    snapshot_path = tmp_path / "redis_snapshot.json"
    aof_path = tmp_path / "appendonly.aof"

    manager = AOFManager(aof_path)

    manager.append(["SET", "first", "one"])
    manager.append(["SET", "second", "two"])

    # Append a corrupted complete record after valid history.
    with aof_path.open("ab") as aof_file:
        aof_file.write(corrupted_record)

    original_aof = aof_path.read_bytes()
    port = get_free_port()

    # Construct the server. Full AOF replay happens during startup.
    server = None

    with pytest.raises(AOFError):
        server = RedisServer(
            host="127.0.0.1",
            port=port,
            persistence_path=snapshot_path,
        )

        server.serve_forever()

    # If construction succeeded, startup must not have opened a socket.
    if server is not None:
        assert server.server_socket is None

    # Corrupted history must not be silently modified or discarded.
    assert aof_path.read_bytes() == original_aof

    # The port must remain available because startup failed.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", port))

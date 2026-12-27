
import json
import socket
import threading
import time

from python_server.server import RedisServer
from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)


def start_server(snapshot_path, interval=0.1):
    """Start a server with periodic snapshots enabled."""

    server = RedisServer(
        host="127.0.0.1",
        port=0,
        persistence_path=snapshot_path,
        snapshot_interval=interval,
    )

    server_thread = threading.Thread(
        target=server.serve_forever,
        daemon=True,
    )

    server_thread.start()

    deadline = time.monotonic() + 5

    while server.server_socket is None:
        if not server_thread.is_alive():
            raise RuntimeError("Server stopped before becoming ready")

        if time.monotonic() >= deadline:
            raise TimeoutError("Server failed to start")

        time.sleep(0.01)

    port = server.server_socket.getsockname()[1]

    return server, server_thread, port


def send_command(client, *parts):
    """Send one RESP command and decode its response."""

    client.sendall(encode_command(parts))

    buffer = b""
    deadline = time.monotonic() + 3

    while time.monotonic() < deadline:
        data = client.recv(4096)

        if not data:
            raise ConnectionError("Server closed the connection")

        buffer += data

        result = parse_response_from_buffer(buffer)

        if result is not None:
            response_type, value, consumed = result

            if consumed != len(buffer):
                raise ValueError("Unexpected extra response data")

            return response_type, value

    raise TimeoutError("Server did not respond in time")


def stop_server(server, server_thread):
    """Stop the server and wait for its thread."""

    server.shutdown()
    server_thread.join(timeout=5)

    assert not server_thread.is_alive()


def wait_for_snapshot(snapshot_path, expected_key, timeout=5):
    """Wait until a periodic snapshot contains the expected key."""

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:

        if snapshot_path.exists():
            try:
                snapshot = json.loads(
                    snapshot_path.read_text(encoding="utf-8")
                )

                entries = snapshot.get("entries", [])

                if any(
                    entry.get("key") == expected_key
                    for entry in entries
                ):
                    return snapshot

            except (OSError, json.JSONDecodeError):
                pass

        time.sleep(0.02)

    raise TimeoutError(
        f"Periodic snapshot did not contain key: {expected_key}"
    )


def test_periodic_snapshot_is_created_while_server_runs(tmp_path):
    """Periodic snapshots should be written before server shutdown."""

    snapshot_path = tmp_path / "redis_snapshot.json"

    server, server_thread, port = start_server(
        snapshot_path,
        interval=0.1,
    )

    client = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM,
    )

    client.settimeout(3)

    try:
        client.connect(("127.0.0.1", port))

        assert send_command(
            client, "SET", "periodic_key", "saved_value"
        ) == ("simple", "OK")

        snapshot = wait_for_snapshot(
            snapshot_path,
            "periodic_key",
        )

        # The server must still be running when the snapshot appears.
        assert server_thread.is_alive()
        assert server.snapshot_scheduler.is_running

        saved_entry = next(
            entry
            for entry in snapshot["entries"]
            if entry["key"] == "periodic_key"
        )

        assert saved_entry["value"] == "saved_value"

    finally:
        try:
            client.close()
        finally:
            stop_server(server, server_thread)

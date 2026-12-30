
import socket
import threading
import time
from pathlib import Path

from python_server.server import RedisServer
from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)


class FailingPersistence:
    """Simulate persistence failures and subsequent recovery."""

    def __init__(self):
        self.fail = True
        self.calls = 0
        self.lock = threading.Lock()

    def load(self, database, file_path):
        """Simulate an empty database at startup."""
        return False

    def save(self, database, file_path):
        """Simulate failures and successful snapshot creation."""

        with self.lock:
            self.calls += 1
            should_fail = self.fail

        if should_fail:
            raise OSError("Simulated snapshot failure")

        destination = Path(file_path)
        destination.parent.mkdir(parents=True, exist_ok=True)

        destination.write_text(
            "{}",
            encoding="utf-8",
        )

        return True


def start_server(snapshot_path, persistence):
    """Start a server with an injected persistence manager."""

    server = RedisServer(
        host="127.0.0.1",
        port=0,
        persistence_path=snapshot_path,
        snapshot_interval=0.1,
    )

    server.persistence = persistence
    server.snapshot_scheduler.persistence = persistence

    server_thread = threading.Thread(
        target=server.serve_forever,
        daemon=True,
    )

    server_thread.start()

    deadline = time.monotonic() + 5

    while server.server_socket is None:
        if not server_thread.is_alive():
            raise RuntimeError(
                "Server stopped before becoming ready"
            )

        if time.monotonic() >= deadline:
            raise TimeoutError(
                "Server failed to start"
            )

        time.sleep(0.01)

    port = server.server_socket.getsockname()[1]

    return server, server_thread, port


def send_command(client, *parts):
    """Send one RESP command and receive its response."""

    client.sendall(encode_command(parts))

    buffer = b""
    deadline = time.monotonic() + 3

    while time.monotonic() < deadline:
        data = client.recv(4096)

        if not data:
            raise ConnectionError(
                "Server closed the connection"
            )

        buffer += data

        result = parse_response_from_buffer(buffer)

        if result is not None:
            response_type, value, consumed = result

            if consumed != len(buffer):
                raise ValueError(
                    "Unexpected extra response data"
                )

            return response_type, value

    raise TimeoutError(
        "Server did not respond in time"
    )


def wait_for_calls(persistence, expected, timeout=3):
    """Wait until the persistence manager receives enough calls."""

    deadline = time.monotonic() + timeout
    calls = 0

    while time.monotonic() < deadline:
        with persistence.lock:
            calls = persistence.calls

        if calls >= expected:
            return

        time.sleep(0.01)

    raise TimeoutError(
        f"Expected {expected} persistence calls, received {calls}"
    )


def stop_server(server, server_thread):
    """Restore persistence and stop the server safely."""

    with server.persistence.lock:
        server.persistence.fail = False

    server.shutdown()
    server_thread.join(timeout=5)

    assert not server_thread.is_alive()


def test_server_survives_periodic_snapshot_failure(tmp_path):
    """Server should remain operational after snapshot failures."""

    persistence = FailingPersistence()

    server, server_thread, port = start_server(
        tmp_path / "snapshot.json",
        persistence,
    )

    client = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM,
    )

    client.settimeout(3)

    try:
        client.connect(("127.0.0.1", port))

        # Wait for the first periodic snapshot attempt.
        wait_for_calls(persistence, 1)

        deadline = time.monotonic() + 2

        while server.snapshot_scheduler.last_error is None:
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    "Snapshot failure was not recorded"
                )

            time.sleep(0.01)

        assert isinstance(
            server.snapshot_scheduler.last_error,
            OSError,
        )

        # The server must continue processing client commands.
        assert send_command(
            client, "PING"
        ) == ("simple", "PONG")

        assert send_command(
            client, "SET", "status", "running"
        ) == ("simple", "OK")

        assert send_command(
            client, "GET", "status"
        ) == ("bulk", "running")

        assert server_thread.is_alive()

        # Allow subsequent periodic saves to succeed.
        with persistence.lock:
            previous_calls = persistence.calls
            persistence.fail = False

        wait_for_calls(
            persistence,
            previous_calls + 1,
        )

        deadline = time.monotonic() + 2

        while server.snapshot_scheduler.last_error is not None:
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    "Snapshot scheduler did not recover"
                )

            time.sleep(0.01)

        assert server.snapshot_scheduler.successful_snapshots >= 1

        # Verify that the server is still healthy.
        assert send_command(
            client, "PING"
        ) == ("simple", "PONG")

    finally:
        client.close()
        stop_server(server, server_thread)

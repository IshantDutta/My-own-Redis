
import socket
import threading
import time

from python_server.server import RedisServer
from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)


def start_server(snapshot_path):
    """Start a RedisServer using the supplied snapshot path."""

    server = RedisServer(
        host="127.0.0.1",
        port=0,
        persistence_path=snapshot_path
    )

    server_thread = threading.Thread(
        target=server.serve_forever,
        daemon=True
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
    """Send one RESP command and receive its decoded response."""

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
    """Stop the server and verify its thread has terminated."""

    server.shutdown()
    server_thread.join(timeout=5)

    assert not server_thread.is_alive()


def test_database_survives_server_restart(tmp_path):
    """Database values and TTL should survive a complete server restart."""

    snapshot_path = tmp_path / "redis_snapshot.json"

    # Start the first server.
    first_server, first_thread, first_port = start_server(
        snapshot_path
    )

    first_client = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    first_client.settimeout(3)

    try:
        first_client.connect(("127.0.0.1", first_port))

        # Store ordinary keys.
        assert send_command(
            first_client, "SET", "username", "Ishant"
        ) == ("simple", "OK")

        assert send_command(
            first_client, "SET", "language", "Python"
        ) == ("simple", "OK")

        # Store a key with an expiration.
        assert send_command(
            first_client, "SET", "session", "active"
        ) == ("simple", "OK")

        assert send_command(
            first_client, "EXPIRE", "session", "120"
        ) == ("integer", 1)

        assert send_command(
            first_client, "DBSIZE"
        ) == ("integer", 3)

    finally:
        stop_server(first_server, first_thread)
        first_client.close()

    # The first server should have created a snapshot.
    assert snapshot_path.exists()

    # Start a completely new server using the same snapshot.
    second_server, second_thread, second_port = start_server(
        snapshot_path
    )

    second_client = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    second_client.settimeout(3)

    try:
        second_client.connect(("127.0.0.1", second_port))

        # Verify ordinary data recovery.
        assert send_command(
            second_client, "GET", "username"
        ) == ("bulk", "Ishant")

        assert send_command(
            second_client, "GET", "language"
        ) == ("bulk", "Python")

        # Verify expiration data recovery.
        assert send_command(
            second_client, "GET", "session"
        ) == ("bulk", "active")

        response_type, remaining_ttl = send_command(
            second_client, "TTL", "session"
        )

        assert response_type == "integer"
        assert 0 < remaining_ttl <= 120

        assert send_command(
            second_client, "DBSIZE"
        ) == ("integer", 3)

    finally:
        stop_server(second_server, second_thread)
        second_client.close()

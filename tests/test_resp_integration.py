
import socket
import threading

from python_server.database import Database
from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)
from python_server.server import handle_client


HOST = "127.0.0.1"
PORT = 6379
BUFFER_SIZE = 1024


def start_test_server():
    """Start the client handler using a local socket pair."""

    server_socket, client_socket = socket.socketpair()

    database = Database()

    thread = threading.Thread(
        target=handle_client,
        args=(server_socket, ("test-client", 0), database),
        daemon=True,
    )

    thread.start()
    client_socket.settimeout(3)

    return client_socket, thread


def receive_response(client, buffer=b""):
    """Read one complete RESP2 response."""

    while True:
        result = parse_response_from_buffer(buffer)

        if result is not None:
            response_type, value, consumed = result
            return response_type, value, buffer[consumed:]

        data = client.recv(BUFFER_SIZE)

        if not data:
            raise ConnectionError("Server disconnected")

        buffer += data


def test_multiple_commands_in_one_packet():
    client, thread = start_test_server()
    buffer = b""

    try:
        # Send two RESP commands together.
        client.sendall(
            encode_command(["PING"]) +
            encode_command(["PING"])
        )

        first, value, buffer = receive_response(client, buffer)
        assert first == "simple"
        assert value == "PONG"

        second, value, buffer = receive_response(client, buffer)
        assert second == "simple"
        assert value == "PONG"

    finally:
        client.close()
        thread.join(timeout=1)


def test_fragmented_command():
    client, thread = start_test_server()

    try:
        command = encode_command(["PING"])

        # Split one command into two TCP writes.
        split_position = len(command) // 2

        client.sendall(command[:split_position])
        client.sendall(command[split_position:])

        response_type, value, _ = receive_response(client)

        assert response_type == "simple"
        assert value == "PONG"

    finally:
        client.close()
        thread.join(timeout=1)


def test_multiple_commands_share_database():
    client, thread = start_test_server()
    buffer = b""

    try:
        commands = (
            encode_command(["SET", "name", "Ishant"]) +
            encode_command(["GET", "name"]) +
            encode_command(["DBSIZE"])
        )

        client.sendall(commands)

        response_type, value, buffer = receive_response(client, buffer)
        assert response_type == "simple"
        assert value == "OK"

        response_type, value, buffer = receive_response(client, buffer)
        assert response_type == "bulk"
        assert value == "Ishant"

        response_type, value, buffer = receive_response(client, buffer)
        assert response_type == "integer"
        assert value == 1

    finally:
        client.close()
        thread.join(timeout=1)


def test_unknown_command_returns_resp_error():
    client, thread = start_test_server()

    try:
        client.sendall(encode_command(["UNKNOWN"]))

        response_type, value, _ = receive_response(client)

        assert response_type == "error"
        assert value == "Unknown command"

    finally:
        client.close()
        thread.join(timeout=1)


def start_client_handler(database):
    """Start an independent client handler using a shared database."""

    server_socket, client_socket = socket.socketpair()

    thread = threading.Thread(
        target=handle_client,
        args=(server_socket, ("test-client", 0), database),
        daemon=True,
    )

    thread.start()
    client_socket.settimeout(3)

    return client_socket, thread


def test_two_clients_can_connect_simultaneously():
    database = Database()

    client_a, thread_a = start_client_handler(database)
    client_b, thread_b = start_client_handler(database)

    try:
        # Client A writes data.
        client_a.sendall(
            encode_command(["SET", "shared", "hello"])
        )

        response_type, value, _ = receive_response(client_a)

        assert response_type == "simple"
        assert value == "OK"

        # Client A stays connected while Client B reads.
        client_b.sendall(
            encode_command(["GET", "shared"])
        )

        response_type, value, _ = receive_response(client_b)

        assert response_type == "bulk"
        assert value == "hello"

    finally:
        client_a.close()
        client_b.close()

        thread_a.join(timeout=1)
        thread_b.join(timeout=1)


def test_client_disconnect_does_not_affect_other_client():
    database = Database()

    client_a, thread_a = start_client_handler(database)
    client_b, thread_b = start_client_handler(database)

    try:
        client_a.sendall(
            encode_command(["SET", "key", "value"])
        )

        response_type, value, _ = receive_response(client_a)

        assert response_type == "simple"
        assert value == "OK"

        # Disconnect Client A.
        client_a.close()
        thread_a.join(timeout=1)

        # Client B should still be able to access the database.
        client_b.sendall(
            encode_command(["GET", "key"])
        )

        response_type, value, _ = receive_response(client_b)

        assert response_type == "bulk"
        assert value == "value"

    finally:
        client_b.close()
        thread_b.join(timeout=1)

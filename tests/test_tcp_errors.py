
import socket
import threading

from python_server.database import Database
from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)
from python_server.server import handle_client


def start_test_server():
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
    while True:
        result = parse_response_from_buffer(buffer)

        if result is not None:
            response_type, value, consumed = result
            return response_type, value, buffer[consumed:]

        data = client.recv(1024)

        if not data:
            raise ConnectionError("Server disconnected")

        buffer += data


def test_invalid_utf8_returns_resp_error():
    client, thread = start_test_server()

    try:
        # RESP array with an invalid UTF-8 bulk string.
        client.sendall(b"*1\r\n$1\r\n\xff\r\n")

        response_type, value, _ = receive_response(client)

        assert response_type == "error"
        assert "UTF-8" in value

    finally:
        client.close()
        thread.join(timeout=1)


def test_malformed_request_returns_resp_error():
    client, thread = start_test_server()

    try:
        # Invalid array header.
        client.sendall(b"*abc\r\n")

        response_type, value, _ = receive_response(client)

        assert response_type == "error"

    finally:
        client.close()
        thread.join(timeout=1)


def test_valid_command_works_after_valid_request():
    client, thread = start_test_server()

    try:
        client.sendall(encode_command(["PING"]))

        response_type, value, _ = receive_response(client)

        assert response_type == "simple"
        assert value == "PONG"

    finally:
        client.close()
        thread.join(timeout=1)


import socket
import threading

from python_server.database import Database
from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)
from python_server.server import handle_client


def test_oversized_resp_request_is_rejected():
    server_socket, client_socket = socket.socketpair()

    database = Database()

    thread = threading.Thread(
        target=handle_client,
        args=(server_socket, ("test-client", 0), database),
        daemon=True,
    )

    thread.start()
    client_socket.settimeout(3)

    try:
        # Construct a valid RESP command larger than 4096 bytes.
        large_value = "A" * 5000
        command = encode_command(["SET", "large_key", large_value])

        assert len(command) > 4096

        client_socket.sendall(command)

        buffer = b""

        while True:
            result = parse_response_from_buffer(buffer)

            if result is not None:
                response_type, value, _ = result
                break

            data = client_socket.recv(1024)

            if not data:
                raise ConnectionError("Server disconnected")

            buffer += data

        assert response_type == "error"
        assert "Message too large" in value

    finally:
        client_socket.close()
        thread.join(timeout=1)

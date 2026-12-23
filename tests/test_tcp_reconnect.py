
import socket
import threading

from python_server.database import Database
from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)
from python_server.server import handle_client


def test_connection_reconnect():
    """Verify that multiple clients can connect sequentially."""

    database = Database()

    for number in range(1, 4):

        server_socket, client_socket = socket.socketpair()

        thread = threading.Thread(
            target=handle_client,
            args=(
                server_socket,
                (f"test-client-{number}", 0),
                database
            ),
            daemon=True,
        )

        thread.start()
        client_socket.settimeout(3)

        try:
            client_socket.sendall(
                encode_command(["PING"])
            )

            buffer = b""

            while True:
                result = parse_response_from_buffer(buffer)

                if result is not None:
                    response_type, value, consumed = result
                    break

                data = client_socket.recv(1024)

                if not data:
                    raise ConnectionError("Server disconnected")

                buffer += data

            assert response_type == "simple"
            assert value == "PONG"

            print(f"Client {number}: PONG")

        finally:
            client_socket.close()
            thread.join(timeout=1)


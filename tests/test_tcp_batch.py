
import socket
import threading

from python_server.database import Database
from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)
from python_server.server import handle_client


def test_multiple_resp_commands_in_one_packet():
    server_socket, client_socket = socket.socketpair()

    database = Database()

    server_thread = threading.Thread(
        target=handle_client,
        args=(server_socket, ("test-client", 0), database),
        daemon=True,
    )

    server_thread.start()
    client_socket.settimeout(3)

    try:
        # Send two RESP commands in one TCP write.
        commands = (
            encode_command(["PING"]) +
            encode_command(["PING"])
        )

        client_socket.sendall(commands)

        buffer = b""

        # Receive first response.
        while True:
            result = parse_response_from_buffer(buffer)

            if result is not None:
                response_type, value, consumed = result
                buffer = buffer[consumed:]
                break

            buffer += client_socket.recv(1024)

        assert response_type == "simple"
        assert value == "PONG"

        # Receive second response.
        while True:
            result = parse_response_from_buffer(buffer)

            if result is not None:
                response_type, value, consumed = result
                buffer = buffer[consumed:]
                break

            buffer += client_socket.recv(1024)

        assert response_type == "simple"
        assert value == "PONG"

    finally:
        client_socket.close()
        server_thread.join(timeout=1)

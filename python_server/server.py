
import socket
import threading

from python_server.database import Database

from python_server.resp import (
    parse_command_from_buffer,
    encode_simple_string,
    encode_error,
    encode_integer,
    encode_bulk_string,
)


HOST = "127.0.0.1"
PORT = 6379

BUFFER_SIZE = 1024
MAX_MESSAGE_SIZE = 4096


def process_command(command, database):
    """Execute a command and return its result."""

    command = command.strip()

    if not command:
        return "ERROR: Empty command"

    parts = command.split(maxsplit=2)
    operation = parts[0].upper()

    if operation == "PING":
        if len(parts) != 1:
            return "ERROR: PING takes no arguments"

        return "PONG"

    elif operation == "SET":
        if len(parts) != 3:
            return "ERROR: Usage: SET key value"

        return database.set(parts[1], parts[2])

    elif operation == "GET":
        if len(parts) != 2:
            return "ERROR: Usage: GET key"

        value = database.get(parts[1])
        return value if value is not None else "(nil)"

    elif operation == "DEL":
        if len(parts) != 2:
            return "ERROR: Usage: DEL key"

        return "1" if database.delete(parts[1]) else "0"

    elif operation == "EXISTS":
        if len(parts) != 2:
            return "ERROR: Usage: EXISTS key"

        return "1" if database.exists(parts[1]) else "0"

    elif operation == "DBSIZE":
        if len(parts) != 1:
            return "ERROR: DBSIZE takes no arguments"

        return str(database.dbsize())

    elif operation == "FLUSHDB":
        if len(parts) != 1:
            return "ERROR: FLUSHDB takes no arguments"

        return database.flushdb()

    elif operation == "EXIT":
        return "GOODBYE"

    else:
        return "ERROR: Unknown command"


def encode_response(command, response):
    """Encode a command result using RESP2."""

    operation = command[0].upper()

    if isinstance(response, str) and response.startswith("ERROR:"):
        return encode_error(response[6:].strip())

    if operation == "GET":
        if response == "(nil)":
            return encode_bulk_string(None)

        return encode_bulk_string(response)

    if operation in ("DEL", "EXISTS", "DBSIZE"):
        return encode_integer(int(response))

    return encode_simple_string(response)


def handle_client(client_socket, client_address, database):
    """Handle RESP communication with one client."""

    print(f"Client connected: {client_address}")

    buffer = b""

    try:
        while True:
            data = client_socket.recv(BUFFER_SIZE)

            if not data:
                print(f"Client disconnected: {client_address}")
                break

            buffer += data

            if len(buffer) > MAX_MESSAGE_SIZE:
                client_socket.sendall(
                    encode_error("Message too large")
                )
                break

            while buffer:
                try:
                    result = parse_command_from_buffer(buffer)

                except ValueError as error:
                    client_socket.sendall(
                        encode_error(str(error))
                    )
                    return

                if result is None:
                    break

                command, consumed = result
                buffer = buffer[consumed:]

                print(f"Received from {client_address}: {command}")

                command_text = " ".join(command)

                response = process_command(
                    command_text,
                    database
                )

                encoded_response = encode_response(
                    command,
                    response
                )

                client_socket.sendall(encoded_response)

    except ConnectionResetError:
        print(f"Connection reset: {client_address}")

    except OSError as error:
        print(f"Socket error for {client_address}: {error}")

    finally:
        client_socket.close()
        print(f"Connection closed: {client_address}")


def start_server():
    """Start the multithreaded RESP TCP server."""

    database = Database()

    server = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    server.setsockopt(
        socket.SOL_SOCKET,
        socket.SO_REUSEADDR,
        1
    )

    server.bind((HOST, PORT))
    server.listen(5)

    print(f"Multithreaded RESP server running on {HOST}:{PORT}")
    print("Waiting for connections...")

    try:
        while True:
            client_socket, client_address = server.accept()

            client_thread = threading.Thread(
                target=handle_client,
                args=(
                    client_socket,
                    client_address,
                    database
                ),
                daemon=True
            )

            client_thread.start()

    except KeyboardInterrupt:
        print("\nShutting down server...")

    finally:
        server.close()
        print("Server stopped.")


if __name__ == "__main__":
    start_server()

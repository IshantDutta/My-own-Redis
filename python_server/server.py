
import socket

from python_server.database import Database


HOST = "127.0.0.1"
PORT = 6379

BUFFER_SIZE = 1024
MAX_MESSAGE_SIZE = 4096


def process_command(command, database):
    """Parse and execute a database command."""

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

        key = parts[1]
        value = parts[2]

        return database.set(key, value)

    elif operation == "GET":
        if len(parts) != 2:
            return "ERROR: Usage: GET key"

        value = database.get(parts[1])

        if value is None:
            return "(nil)"

        return value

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


def handle_client(client_socket, client_address, database):
    """Handle communication with one connected client."""

    print(f"Client connected: {client_address}")

    buffer = b""

    try:
        while True:

            data = client_socket.recv(BUFFER_SIZE)

            if not data:
                print("Client disconnected.")
                break

            buffer += data

            while b"\n" in buffer:

                message, buffer = buffer.split(b"\n", 1)

                if len(message) > MAX_MESSAGE_SIZE:
                    client_socket.sendall(
                        b"ERROR: Message too large\n"
                    )
                    return

                try:
                    command = message.decode("utf-8")

                except UnicodeDecodeError:
                    client_socket.sendall(
                        b"ERROR: Invalid UTF-8\n"
                    )
                    continue

                print(f"Received: {command}")

                response = process_command(command, database)

                client_socket.sendall(
                    (response + "\n").encode("utf-8")
                )

            if len(buffer) > MAX_MESSAGE_SIZE:
                client_socket.sendall(
                    b"ERROR: Message too large\n"
                )
                break

    except ConnectionResetError:
        print("Client connection was reset.")

    except OSError as error:
        print(f"Socket error: {error}")

    finally:
        client_socket.close()
        print(f"Client connection closed: {client_address}")


def start_server():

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
    server.listen()

    print(f"Redis-like server running on {HOST}:{PORT}")
    print("Waiting for connections...")

    try:
        while True:

            client_socket, client_address = server.accept()

            handle_client(
                client_socket,
                client_address,
                database
            )

    except KeyboardInterrupt:
        print("\nShutting down server...")

    finally:
        server.close()
        print("Server stopped.")


if __name__ == "__main__":
    start_server()

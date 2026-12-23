import socket

from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)


HOST = "127.0.0.1"
PORT = 6379
BUFFER_SIZE = 1024


def parse_user_command(command):
    """
    Convert terminal input into command arguments.

    SET uses maxsplit=2 so values can contain spaces.
    """

    command = command.strip()

    if not command:
        return None

    parts = command.split(maxsplit=2)

    if parts[0].upper() == "SET":
        if len(parts) != 3:
            return parts

        return [parts[0], parts[1], parts[2]]

    return command.split()


def receive_response(client, buffer):
    """Receive and decode one complete RESP2 response."""

    while True:
        result = parse_response_from_buffer(buffer)

        if result is not None:
            response_type, value, consumed = result
            buffer = buffer[consumed:]
            return response_type, value, buffer

        data = client.recv(BUFFER_SIZE)

        if not data:
            raise ConnectionError("Server disconnected")

        buffer += data


def display_response(response_type, value):
    """Display a decoded RESP2 response."""

    if response_type == "simple":
        print(value)

    elif response_type == "error":
        print(f"(error) {value}")

    elif response_type == "integer":
        print(f"(integer) {value}")

    elif response_type == "bulk":
        if value is None:
            print("(nil)")
        else:
            print(f'"{value}"')


def start_client():
    """Start the interactive Redis client."""

    client = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    response_buffer = b""

    try:
        client.connect((HOST, PORT))

        print("Connected to our Redis server!")
        print("Type EXIT to quit.")
        print()

        while True:
            command = input("redis> ")

            parts = parse_user_command(command)

            if parts is None:
                continue

            if parts[0].upper() == "EXIT":
                print("Closing client...")
                break

            # Encode and send the command using RESP2.
            message = encode_command(parts)
            client.sendall(message)

            # Receive and decode one RESP2 response.
            response_type, value, response_buffer = receive_response(
                client,
                response_buffer
            )

            display_response(response_type, value)

    except ConnectionError as error:
        print(f"Connection error: {error}")

    except OSError as error:
        print(f"Socket error: {error}")

    except ValueError as error:
        print(f"Protocol error: {error}")

    finally:
        client.close()
        print("Disconnected from server.")


if __name__ == "__main__":
    start_client()

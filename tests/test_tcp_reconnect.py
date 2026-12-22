
import socket

HOST = "127.0.0.1"
PORT = 6379


def test_connection_reconnect():
    """Verify that multiple clients can connect sequentially."""

    for number in range(1, 4):

        client = socket.socket(
            socket.AF_INET,
            socket.SOCK_STREAM
        )

        client.settimeout(3)

        try:
            client.connect((HOST, PORT))

            print(f"Client {number}: Connected")

            client.sendall(b"PING\n")

            buffer = b""

            while b"\n" not in buffer:
                data = client.recv(1024)

                if not data:
                    raise ConnectionError(
                        "Server disconnected"
                    )

                buffer += data

            response, _ = buffer.split(b"\n", 1)

            assert response.decode("utf-8") == "PONG"

            print(f"Client {number}: PONG")

        finally:
            client.close()
            print(f"Client {number}: Disconnected")

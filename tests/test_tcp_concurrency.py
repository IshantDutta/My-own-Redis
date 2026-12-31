
import socket
import threading
import time

from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)
from python_server.server import RedisServer


def start_server(tmp_path, interval=0.1):
    """Start a Redis server on an available local port."""

    server = RedisServer(
        host="127.0.0.1",
        port=0,
        persistence_path=tmp_path / "redis_snapshot.json",
        snapshot_interval=interval,
    )

    server_thread = threading.Thread(
        target=server.serve_forever,
        daemon=True,
    )

    server_thread.start()

    deadline = time.monotonic() + 5

    while server.server_socket is None:
        if not server_thread.is_alive():
            raise RuntimeError("Redis server stopped during startup")

        if time.monotonic() >= deadline:
            raise TimeoutError("Redis server failed to start")

        time.sleep(0.01)

    port = server.server_socket.getsockname()[1]

    return server, server_thread, port


def connect_client(port):
    """Connect a TCP client to Redis."""

    client = socket.create_connection(
        ("127.0.0.1", port),
        timeout=3,
    )

    client.settimeout(3)

    return client


def send_command(client, *parts):
    """Send a RESP command and receive its response."""

    client.sendall(encode_command(parts))

    buffer = b""

    while True:
        result = parse_response_from_buffer(buffer)

        if result is not None:
            response_type, value, consumed = result

            if consumed != len(buffer):
                raise ValueError("Unexpected extra response data")

            return response_type, value

        data = client.recv(4096)

        if not data:
            raise ConnectionError("Redis disconnected the client")

        buffer += data


def stop_server(server, server_thread):
    """Stop Redis and wait for its worker threads."""

    server.shutdown()
    server_thread.join(timeout=5)

    assert not server_thread.is_alive()


def test_multiple_clients_write_concurrently(tmp_path):
    """Multiple TCP clients should write without losing acknowledged data."""

    server, server_thread, port = start_server(tmp_path)

    client_count = 5
    writes_per_client = 30

    errors = []
    errors_lock = threading.Lock()

    def client_worker(client_number):
        client = None

        try:
            client = connect_client(port)

            for index in range(writes_per_client):
                key = f"tcp_{client_number}_{index}"
                value = f"value_{client_number}_{index}"

                response = send_command(
                    client,
                    "SET",
                    key,
                    value,
                )

                assert response == ("simple", "OK")

        except Exception as error:
            with errors_lock:
                errors.append(error)

        finally:
            if client is not None:
                client.close()

    workers = [
        threading.Thread(
            target=client_worker,
            args=(number,),
        )
        for number in range(client_count)
    ]

    try:
        for worker in workers:
            worker.start()

        for worker in workers:
            worker.join(timeout=10)

        assert all(
            not worker.is_alive()
            for worker in workers
        )

        assert errors == []

        # Verify every acknowledged write through the TCP interface.
        client = connect_client(port)

        try:
            for client_number in range(client_count):
                for index in range(writes_per_client):
                    key = f"tcp_{client_number}_{index}"
                    expected = f"value_{client_number}_{index}"

                    assert send_command(
                        client,
                        "GET",
                        key,
                    ) == ("bulk", expected)

        finally:
            client.close()

    finally:
        stop_server(server, server_thread)


def test_clients_can_read_while_other_clients_write(tmp_path):
    """Concurrent readers and writers should receive valid responses."""

    server, server_thread, port = start_server(tmp_path)

    writer_count = 3
    reader_count = 3
    writes_per_writer = 25

    errors = []
    errors_lock = threading.Lock()
    start_event = threading.Event()

    def record_error(error):
        with errors_lock:
            errors.append(error)

    def writer(client_number):
        client = None

        try:
            start_event.wait(timeout=3)
            client = connect_client(port)

            for index in range(writes_per_writer):
                key = f"mixed_{client_number}_{index}"
                value = f"value_{client_number}_{index}"

                assert send_command(
                    client,
                    "SET",
                    key,
                    value,
                ) == ("simple", "OK")

        except Exception as error:
            record_error(error)

        finally:
            if client is not None:
                client.close()

    def reader():
        client = None

        try:
            start_event.wait(timeout=3)
            client = connect_client(port)

            for _ in range(60):
                response = send_command(client, "PING")

                assert response == ("simple", "PONG")

                send_command(client, "DBSIZE")

        except Exception as error:
            record_error(error)

        finally:
            if client is not None:
                client.close()

    workers = [
        threading.Thread(
            target=writer,
            args=(number,),
        )
        for number in range(writer_count)
    ]

    workers.extend(
        threading.Thread(target=reader)
        for _ in range(reader_count)
    )

    try:
        for worker in workers:
            worker.start()

        start_event.set()

        for worker in workers:
            worker.join(timeout=10)

        assert all(
            not worker.is_alive()
            for worker in workers
        )

        assert errors == []

        client = connect_client(port)

        try:
            assert send_command(
                client,
                "DBSIZE",
            ) == (
                "integer",
                writer_count * writes_per_writer,
            )

        finally:
            client.close()

    finally:
        stop_server(server, server_thread)


import socket
import threading
import time

from python_server.server import RedisServer


def start_server(tmp_path):
    """Start a RedisServer on an available local port."""

    server = RedisServer(
        host="127.0.0.1",
        port=0,
        persistence_path=tmp_path / "test_snapshot.json"
    )

    server_thread = threading.Thread(
        target=server.serve_forever,
        daemon=True
    )

    server_thread.start()

    deadline = time.monotonic() + 5

    while server.server_socket is None:
        if time.monotonic() >= deadline:
            raise TimeoutError("Server failed to start")

        time.sleep(0.01)

    port = server.server_socket.getsockname()[1]

    return server, server_thread, port


def connect_client(port):
    """Connect a test client to the server."""

    client = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    client.settimeout(3)
    client.connect(("127.0.0.1", port))

    return client


def wait_for_workers(server, expected_count):
    """Wait until the expected number of workers are registered."""

    deadline = time.monotonic() + 3

    while time.monotonic() < deadline:
        with server.lock:
            count = len(server.worker_threads)

        if count == expected_count:
            return

        time.sleep(0.01)

    raise TimeoutError(
        f"Expected {expected_count} workers, found {count}"
    )


def test_shutdown_without_clients(tmp_path):
    """Server should shut down cleanly without connected clients."""

    server, server_thread, port = start_server(tmp_path)

    try:
        server.shutdown()

        server_thread.join(timeout=3)

        assert not server_thread.is_alive()
        assert server.stop_event.is_set()

        # Verify that the listening port is no longer accepting connections.
        probe = socket.socket(
            socket.AF_INET,
            socket.SOCK_STREAM
        )

        probe.settimeout(1)

        try:
            result = probe.connect_ex(("127.0.0.1", port))
            assert result != 0

        finally:
            probe.close()

        # Verify that a snapshot was saved.
        assert server.persistence_path.exists()

    finally:
        server.shutdown()
        server_thread.join(timeout=3)


def test_shutdown_with_one_connected_client(tmp_path):
    """Server should close one active client during shutdown."""

    server, server_thread, port = start_server(tmp_path)

    client = connect_client(port)

    try:
        wait_for_workers(server, 1)

        server.shutdown()

        server_thread.join(timeout=3)

        assert not server_thread.is_alive()
        assert server.stop_event.is_set()

        with server.lock:
            assert len(server.worker_threads) == 0
            assert len(server.client_sockets) == 0

    finally:
        client.close()
        server.shutdown()
        server_thread.join(timeout=3)


def test_shutdown_with_multiple_connected_clients(tmp_path):
    """Server should close multiple active clients during shutdown."""

    server, server_thread, port = start_server(tmp_path)

    clients = []

    try:
        for _ in range(3):
            clients.append(connect_client(port))

        wait_for_workers(server, 3)

        server.shutdown()

        server_thread.join(timeout=3)

        assert not server_thread.is_alive()

        with server.lock:
            assert len(server.worker_threads) == 0
            assert len(server.client_sockets) == 0

    finally:
        for client in clients:
            client.close()

        server.shutdown()
        server_thread.join(timeout=3)


def test_repeated_shutdown_is_safe(tmp_path):
    """Calling shutdown multiple times should not cause errors."""

    server, server_thread, _ = start_server(tmp_path)

    try:
        server.shutdown()
        server.shutdown()
        server.shutdown()

        server_thread.join(timeout=3)

        assert not server_thread.is_alive()
        assert server.stop_event.is_set()

        assert server.persistence_path.exists()

    finally:
        server.shutdown()
        server_thread.join(timeout=3)


def test_worker_threads_terminate_after_shutdown(tmp_path):
    """All client worker threads should terminate during shutdown."""

    server, server_thread, port = start_server(tmp_path)

    clients = []

    try:
        clients.append(connect_client(port))
        clients.append(connect_client(port))

        wait_for_workers(server, 2)

        server.shutdown()

        server_thread.join(timeout=3)

        assert not server_thread.is_alive()

        with server.lock:
            remaining_workers = list(server.worker_threads)

        assert remaining_workers == []

        assert server.persistence_path.exists()

    finally:
        for client in clients:
            client.close()

        server.shutdown()
        server_thread.join(timeout=3)

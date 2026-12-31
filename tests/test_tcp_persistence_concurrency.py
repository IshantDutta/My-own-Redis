
import json
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

from python_server.resp import (
    encode_command,
    parse_response_from_buffer,
)


SERVER_SCRIPT = """
import sys
from python_server.server import RedisServer

server = RedisServer(
    host="127.0.0.1",
    port=int(sys.argv[1]),
    persistence_path=sys.argv[2],
    snapshot_interval=float(sys.argv[3]),
)

server.serve_forever()
"""


def get_free_port():
    """Find an available local TCP port."""

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start_server(tmp_path, interval=0.05):
    """Start Redis in an independent operating-system process."""

    port = get_free_port()
    project_root = Path(__file__).resolve().parents[1]

    snapshot_path = tmp_path / "redis_snapshot.json"

    process = subprocess.Popen(
        [
            sys.executable,
            "-u",
            "-c",
            SERVER_SCRIPT,
            str(port),
            str(snapshot_path),
            str(interval),
        ],
        cwd=project_root,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    deadline = time.monotonic() + 10

    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"Redis process exited unexpectedly: {process.returncode}"
            )

        try:
            with socket.create_connection(
                ("127.0.0.1", port),
                timeout=0.2,
            ):
                return process, port

        except OSError:
            time.sleep(0.02)

    process.kill()
    process.wait(timeout=5)

    raise TimeoutError("Redis process did not become ready")


def stop_abruptly(process):
    """Terminate Redis without graceful shutdown."""

    if process.poll() is None:
        process.kill()
        process.wait(timeout=5)


def send_command(client, *parts):
    """Send one RESP command and parse its response."""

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
            raise ConnectionError(
                "Redis closed the connection before responding"
            )

        buffer += data


def wait_for_compacted_checkpoint(
    tmp_path,
    expected_sequence,
    timeout=10,
):
    """Wait for a checkpoint covering writes and a compacted AOF."""

    checkpoint_path = tmp_path / "checkpoint.json"
    aof_path = tmp_path / "appendonly.aof"

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        try:
            checkpoint = json.loads(
                checkpoint_path.read_text(encoding="utf-8")
            )

            snapshot_path = (
                tmp_path / checkpoint["snapshot_file"]
            )

            if (
                checkpoint["aof_sequence"] < expected_sequence
                or not snapshot_path.is_file()
            ):
                time.sleep(0.02)
                continue

            lines = aof_path.read_text(
                encoding="utf-8"
            ).splitlines()

            if not lines:
                time.sleep(0.02)
                continue

            header = json.loads(lines[0])

            if (
                header.get("type") == "header"
                and header.get("version") == 3
            ):
                return checkpoint

        except (
            OSError,
            ValueError,
            KeyError,
            TypeError,
            IndexError,
        ):
            pass

        time.sleep(0.02)

    raise TimeoutError(
        "Redis did not create a compacted checkpoint "
        f"covering sequence {expected_sequence}"
    )


def test_concurrent_tcp_writes_survive_snapshot_compaction_and_crash(
    tmp_path,
):
    """
    Concurrent TCP writes must survive snapshots, compaction and a crash.
    """

    process, port = start_server(
        tmp_path,
        interval=0.05,
    )

    client_count = 5
    writes_per_client = 40

    expected_writes = client_count * writes_per_client

    errors = []
    errors_lock = threading.Lock()

    def client_worker(client_number):
        client = None

        try:
            client = socket.create_connection(
                ("127.0.0.1", port),
                timeout=3,
            )
            client.settimeout(5)

            for index in range(writes_per_client):
                key = f"durable_{client_number}_{index}"
                value = f"value_{client_number}_{index}"

                response = send_command(
                    client,
                    "SET",
                    key,
                    value,
                )

                assert response == ("simple", "OK")

                # Keep the workload active across snapshot intervals.
                time.sleep(0.003)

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
        # Start all clients concurrently.
        for worker in workers:
            worker.start()

        for worker in workers:
            worker.join(timeout=15)

        assert all(
            not worker.is_alive()
            for worker in workers
        ), "Some TCP clients did not finish"

        assert errors == [], f"TCP client errors: {errors}"

        # Wait until a snapshot and compaction cover every acknowledged write.
        checkpoint = wait_for_compacted_checkpoint(
            tmp_path,
            expected_writes,
        )

        assert checkpoint["aof_sequence"] >= expected_writes

        # Simulate an abrupt process crash.
        stop_abruptly(process)

        # Restart Redis using the same persistence directory.
        recovered_process, recovered_port = start_server(
            tmp_path,
            interval=3600,
        )

        try:
            client = socket.create_connection(
                ("127.0.0.1", recovered_port),
                timeout=3,
            )
            client.settimeout(5)

            try:
                for client_number in range(client_count):
                    for index in range(writes_per_client):
                        key = f"durable_{client_number}_{index}"
                        expected_value = (
                            f"value_{client_number}_{index}"
                        )

                        response = send_command(
                            client,
                            "GET",
                            key,
                        )

                        assert response == (
                            "bulk",
                            expected_value,
                        )

            finally:
                client.close()

        finally:
            stop_abruptly(recovered_process)

    finally:
        stop_abruptly(process)


import json
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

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


def start_server(tmp_path, interval=3600):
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

    process.terminate()
    process.wait(timeout=5)

    raise TimeoutError("Redis process did not become ready")


def stop_abruptly(process):
    """Terminate Redis without allowing its graceful shutdown routine."""

    if process.poll() is None:
        process.kill()
        process.wait(timeout=5)


def send_command(port, *parts):
    """Send one RESP command and parse its response."""

    with socket.create_connection(
        ("127.0.0.1", port),
        timeout=3,
    ) as client:
        client.settimeout(3)
        client.sendall(encode_command(parts))

        buffer = b""

        while True:
            data = client.recv(4096)

            if not data:
                raise ConnectionError(
                    "Redis closed the connection before responding"
                )

            buffer += data

            result = parse_response_from_buffer(buffer)

            if result is not None:
                response_type, value, consumed = result

                if consumed != len(buffer):
                    raise ValueError(
                        "Unexpected extra response data"
                    )

                return response_type, value



def wait_for_checkpoint(tmp_path, timeout=5, min_sequence=1):
    """Wait for a checkpoint covering the expected AOF sequence."""

    checkpoint_path = tmp_path / "checkpoint.json"
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        if checkpoint_path.exists():
            try:
                checkpoint = json.loads(
                    checkpoint_path.read_text(encoding="utf-8")
                )

                snapshot_path = (
                    tmp_path / checkpoint["snapshot_file"]
                )

                sequence = checkpoint["aof_sequence"]

                if (
                    isinstance(sequence, int)
                    and not isinstance(sequence, bool)
                    and sequence >= min_sequence
                    and snapshot_path.is_file()
                ):
                    return checkpoint

            except (
                OSError,
                ValueError,
                KeyError,
                TypeError,
            ):
                pass

        time.sleep(0.02)

    raise TimeoutError(
        f"No valid checkpoint with sequence >= {min_sequence}"
    )



def test_acknowledged_write_survives_abrupt_process_crash(tmp_path):
    """AOF must recover an acknowledged write after process termination."""

    process, port = start_server(tmp_path)

    try:
        assert send_command(
            port,
            "SET",
            "crash_key",
            "survived",
        ) == ("simple", "OK")

        aof_path = tmp_path / "appendonly.aof"

        assert aof_path.is_file()
        assert aof_path.stat().st_size > 0

        # Simulate a crash: do not call RedisServer.shutdown().
        stop_abruptly(process)

        # Start a fresh process using the same persistence directory.
        recovered_process, recovered_port = start_server(tmp_path)

        try:
            assert send_command(
                recovered_port,
                "GET",
                "crash_key",
            ) == ("bulk", "survived")

        finally:
            stop_abruptly(recovered_process)

    finally:
        stop_abruptly(process)


def test_data_survives_crash_after_checkpoint_and_compaction(tmp_path):
    """Checkpoint and compacted AOF must survive abrupt termination."""

    process, port = start_server(
        tmp_path,
        interval=0.1,
    )

    try:
        assert send_command(
            port,
            "SET",
            "checkpoint_key",
            "durable",
        ) == ("simple", "OK")

        checkpoint = wait_for_checkpoint(tmp_path)

        assert checkpoint["aof_sequence"] >= 1

        # Give the scheduler a moment to finish its compaction attempt.
        aof_path = tmp_path / "appendonly.aof"

        deadline = time.monotonic() + 5
        compacted = False

        while time.monotonic() < deadline:
            if aof_path.exists():
                try:
                    first_line = aof_path.read_text(
                        encoding="utf-8"
                    ).splitlines()[0]

                    header = json.loads(first_line)

                    if (
                        header.get("type") == "header"
                        and header.get("version") == 3
                    ):
                        compacted = True
                        break

                except (OSError, ValueError, IndexError):
                    pass

            time.sleep(0.02)

        assert compacted, "AOF was not compacted"

        stop_abruptly(process)

        recovered_process, recovered_port = start_server(tmp_path)

        try:
            assert send_command(
                recovered_port,
                "GET",
                "checkpoint_key",
            ) == ("bulk", "durable")

        finally:
            stop_abruptly(recovered_process)

    finally:
        stop_abruptly(process)

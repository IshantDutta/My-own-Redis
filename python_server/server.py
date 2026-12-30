
import socket
import threading
from pathlib import Path

from python_server.aof import AOFManager
from python_server.checkpoint import CheckpointManager
from python_server.database import Database
from python_server.persistence import PersistenceManager
from python_server.snapshot_scheduler import SnapshotScheduler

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

DEFAULT_PERSISTENCE_PATH = "redis_snapshot.json"
DEFAULT_SNAPSHOT_INTERVAL = 60


def process_command(
    command,
    database,
    aof_manager=None,
    operation_lock=None,
):
    """Execute a command, using AOF before database mutations."""

    command = command.strip()

    if not command:
        return "ERROR: Empty command"

    parts = command.split(maxsplit=2)
    operation = parts[0].upper()

    def execute_write(aof_command, callback):
        """Append a write to AOF before applying it."""

        try:
            if operation_lock is not None:
                with operation_lock:
                    if aof_manager is not None:
                        aof_manager.append(aof_command)

                    return callback()

            if aof_manager is not None:
                aof_manager.append(aof_command)

            return callback()

        except Exception as error:
            return f"ERROR: Persistence write failed: {error}"

    if operation == "PING":
        if len(parts) != 1:
            return "ERROR: PING takes no arguments"
        return "PONG"

    elif operation == "SET":
        if len(parts) != 3:
            return "ERROR: Usage: SET key value"

        return execute_write(
            ["SET", parts[1], parts[2]],
            lambda: database.set(parts[1], parts[2]),
        )

    elif operation == "GET":
        if len(parts) != 2:
            return "ERROR: Usage: GET key"

        value = database.get(parts[1])
        return value if value is not None else "(nil)"

    elif operation == "DEL":
        if len(parts) != 2:
            return "ERROR: Usage: DEL key"

        return execute_write(
            ["DEL", parts[1]],
            lambda: "1" if database.delete(parts[1]) else "0",
        )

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

        return execute_write(
            ["FLUSHDB"],
            database.flushdb,
        )

    elif operation == "EXPIRE":
        if len(parts) != 3:
            return "ERROR: Usage: EXPIRE key seconds"

        try:
            seconds = int(parts[2])
        except ValueError:
            return "ERROR: Expiration time must be an integer"

        return execute_write(
            ["EXPIRE", parts[1], str(seconds)],
            lambda: str(database.expire(parts[1], seconds)),
        )

    elif operation == "TTL":
        if len(parts) != 2:
            return "ERROR: Usage: TTL key"

        return str(database.ttl(parts[1]))

    elif operation == "PERSIST":
        if len(parts) != 2:
            return "ERROR: Usage: PERSIST key"

        return execute_write(
            ["PERSIST", parts[1]],
            lambda: str(database.persist(parts[1])),
        )

    elif operation == "EXIT":
        if len(parts) != 1:
            return "ERROR: EXIT takes no arguments"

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

    if operation in (
        "DEL",
        "EXISTS",
        "DBSIZE",
        "EXPIRE",
        "TTL",
        "PERSIST",
    ):
        return encode_integer(int(response))

    return encode_simple_string(response)


def handle_client(
    client_socket,
    client_address,
    database,
    stop_event=None,
    aof_manager=None,
    operation_lock=None,
):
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
                    database,
                    aof_manager,
                    operation_lock,
                )

                encoded_response = encode_response(
                    command,
                    response,
                )

                client_socket.sendall(encoded_response)

    except ConnectionResetError:
        print(f"Connection reset: {client_address}")

    except OSError as error:
        if stop_event is None or not stop_event.is_set():
            print(f"Connection error for {client_address}: {error}")

    finally:
        client_socket.close()
        print(f"Connection closed: {client_address}")


class RedisServer:
    """Manage networking, AOF, checkpoints and database snapshots."""

    def __init__(
        self,
        host=HOST,
        port=PORT,
        persistence_path=DEFAULT_PERSISTENCE_PATH,
        snapshot_interval=DEFAULT_SNAPSHOT_INTERVAL,
        aof_path=None,
        checkpoint_path=None,
    ):
        self.host = host
        self.port = port
        self.persistence_path = Path(persistence_path)

        directory = self.persistence_path.parent

        self.aof_path = (
            Path(aof_path)
            if aof_path is not None
            else directory / "appendonly.aof"
        )

        self.checkpoint_path = (
            Path(checkpoint_path)
            if checkpoint_path is not None
            else directory / "checkpoint.json"
        )

        self.database = Database()
        self.persistence = PersistenceManager()

        self.aof_manager = AOFManager(self.aof_path)

        self.checkpoint_manager = CheckpointManager(
            self.checkpoint_path
        )

        # Shared lock for writes and consistent snapshots.
        self.operation_lock = threading.RLock()

        self.snapshot_scheduler = SnapshotScheduler(
            database=self.database,
            file_path=self.persistence_path,
            interval=snapshot_interval,
            persistence=self.persistence,
            aof_manager=self.aof_manager,
            checkpoint_manager=self.checkpoint_manager,
            operation_lock=self.operation_lock,
        )

        self.server_socket = None

        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.shutdown_lock = threading.Lock()

        self.client_sockets = set()
        self.worker_threads = set()

        self._shutdown_complete = False
        self._persistence_loaded = False

    def _load_database(self):
        """Restore from checkpoint, legacy snapshot, or complete AOF."""

        checkpoint = self.checkpoint_manager.load()

        if checkpoint is not None:
            snapshot_path = (
                self.checkpoint_path.parent
                / checkpoint["snapshot_file"]
            )

            loaded = self.persistence.load(
                self.database,
                snapshot_path,
            )

            if not loaded:
                raise RuntimeError(
                    "Checkpoint snapshot could not be loaded"
                )

            replayed = self.aof_manager.replay(
                self.database,
                after_sequence=checkpoint["aof_sequence"],
            )

            print(
                f"Checkpoint loaded. Replayed {replayed} "
                "newer AOF records."
            )

            return

        # Migrate the old snapshot only when no AOF history exists.
        if self.persistence_path.is_file():
            if (
                self.aof_path.is_file()
                and self.aof_path.stat().st_size > 0
            ):
                raise RuntimeError(
                    "AOF records exist but no checkpoint is present. "
                    "Refusing unsafe legacy snapshot migration."
                )

            loaded = self.persistence.load(
                self.database,
                self.persistence_path,
            )

            if not loaded:
                raise RuntimeError(
                    "Existing legacy snapshot could not be loaded"
                )

            self.checkpoint_manager.save(
                self.persistence_path.name,
                0,
            )

            print(
                "Legacy snapshot loaded and initial checkpoint created."
            )

            return

        # No snapshot or checkpoint: recover entirely from AOF.
        replayed = self.aof_manager.replay(
            self.database,
            after_sequence=0,
        )

        print(
            f"No snapshot found. Replayed {replayed} AOF records."
        )

    def serve_forever(self):
        """Restore the database, then accept client requests."""

        try:
            self._load_database()
            self._persistence_loaded = True

            server = socket.socket(
                socket.AF_INET,
                socket.SOCK_STREAM,
            )

            server.setsockopt(
                socket.SOL_SOCKET,
                socket.SO_REUSEADDR,
                1,
            )

            server.bind((self.host, self.port))
            server.listen(5)
            server.settimeout(0.5)

            self.server_socket = server

            self.snapshot_scheduler.start()

            print(f"Redis server running on {self.host}:{self.port}")

            print(
                "Periodic snapshots enabled: "
                f"every {self.snapshot_scheduler.interval} seconds"
            )

            print("Waiting for connections...")

            while not self.stop_event.is_set():
                try:
                    client_socket, client_address = server.accept()

                except socket.timeout:
                    continue

                except OSError:
                    if self.stop_event.is_set():
                        break
                    raise

                with self.lock:
                    if self.stop_event.is_set():
                        client_socket.close()
                        break

                    worker = threading.Thread(
                        target=self._client_worker,
                        args=(client_socket, client_address),
                        daemon=False,
                    )

                    self.client_sockets.add(client_socket)
                    self.worker_threads.add(worker)

                    worker.start()

        finally:
            self.shutdown()

    def _client_worker(self, client_socket, client_address):
        """Run one client handler and unregister its resources."""

        current_thread = threading.current_thread()

        try:
            handle_client(
                client_socket,
                client_address,
                self.database,
                self.stop_event,
                self.aof_manager,
                self.operation_lock,
            )

        finally:
            with self.lock:
                self.client_sockets.discard(client_socket)
                self.worker_threads.discard(current_thread)

    def shutdown(self):
        """Stop workers and save a final checkpointed snapshot."""

        with self.shutdown_lock:
            if self._shutdown_complete:
                return

            print("\nShutting down Redis server...")

            self.stop_event.set()

            # Stop periodic snapshots before final persistence.
            if not self.snapshot_scheduler.stop(timeout=None):
                raise RuntimeError(
                    "Snapshot scheduler failed to stop"
                )

            if self.server_socket is not None:
                try:
                    self.server_socket.close()
                except OSError:
                    pass

            with self.lock:
                clients = list(self.client_sockets)
                workers = list(self.worker_threads)

            # Close active client connections.
            for client_socket in clients:
                try:
                    client_socket.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

                try:
                    client_socket.close()
                except OSError:
                    pass

            # Wait for client workers to finish.
            current_thread = threading.current_thread()

            for worker in workers:
                if worker is not current_thread:
                    worker.join(timeout=2)

            active_workers = [
                worker for worker in workers
                if worker.is_alive()
            ]

            if active_workers:
                raise RuntimeError(
                    "Cannot save database while client workers remain active"
                )

            # Save final snapshot at the legacy persistence path.
            # Checkpoint references the exact AOF sequence captured
            # under the same operation lock.
            if self._persistence_loaded:
                with self.operation_lock:
                    sequence = self.aof_manager.last_sequence

                    saved = self.persistence.save(
                        self.database,
                        self.persistence_path,
                    )

                    if saved is False:
                        raise RuntimeError(
                            "Final database snapshot could not be saved"
                        )

                    self.checkpoint_manager.save(
                        self.persistence_path.name,
                        sequence,
                    )

                print(
                    "Final database snapshot and checkpoint saved."
                )

            self._shutdown_complete = True

            print("Redis server shutdown complete.")


def start_server():
    """Create and run the Redis server."""

    server = RedisServer()

    try:
        server.serve_forever()

    except KeyboardInterrupt:
        print("\nShutdown requested by user.")

    finally:
        server.shutdown()


if __name__ == "__main__":
    start_server()

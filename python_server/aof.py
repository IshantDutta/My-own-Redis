
import json
import math
import os
import threading
import time

from pathlib import Path

from python_server.database import Database


AOF_VERSION = 1

SUPPORTED_COMMANDS = {
    "SET": 3,
    "DEL": 2,
    "FLUSHDB": 1,
    "EXPIRE": 3,
    "PERSIST": 2,
}


class AOFError(Exception):
    """Raised when an AOF operation fails or contains invalid data."""


class AOFManager:
    """Append and replay database write operations."""

    def __init__(self, file_path):
        self.file_path = Path(file_path)
        self.lock = threading.RLock()

    def append(self, command):
        """Append a database write command to the AOF."""

        if not isinstance(command, (list, tuple)) or not command:
            raise AOFError("Command must be a non-empty sequence")

        parts = [str(part) for part in command]
        operation = parts[0].upper()

        if operation not in SUPPORTED_COMMANDS:
            return False

        expected_count = SUPPORTED_COMMANDS[operation]

        if len(parts) != expected_count:
            raise AOFError(
                f"Invalid argument count for {operation}"
            )

        record = {
            "version": AOF_VERSION,
            "command": [operation] + parts[1:],
        }

        if operation == "EXPIRE":
            try:
                seconds = int(parts[2])
            except ValueError as error:
                raise AOFError(
                    "EXPIRE requires an integer expiration time"
                ) from error

            record["expires_at"] = time.time() + seconds

        encoded = (
            json.dumps(
                record,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
            + b"\n"
        )

        try:
            with self.lock:
                self.file_path.parent.mkdir(
                    parents=True,
                    exist_ok=True,
                )

                with self.file_path.open("ab") as aof_file:
                    aof_file.write(encoded)
                    aof_file.flush()
                    os.fsync(aof_file.fileno())

        except (OSError, TypeError, ValueError) as error:
            raise AOFError(
                f"Could not append AOF record: {error}"
            ) from error

        return True

    def replay(self, database):
        """
        Replay AOF records transactionally.

        The live database is modified only after every record
        has been successfully applied to a temporary database.
        """

        if not self.file_path.exists():
            return 0

        try:
            with self.lock:
                with self.file_path.open("r+b") as aof_file:
                    data = aof_file.read()

                    records, valid_length = self._parse_records(data)

                    if valid_length < len(data):
                        aof_file.seek(valid_length)
                        aof_file.truncate()
                        aof_file.flush()
                        os.fsync(aof_file.fileno())

        except AOFError:
            raise

        except OSError as error:
            raise AOFError(
                f"Could not read AOF file: {error}"
            ) from error

        # Create a temporary database containing the current state.
        temporary_database = self._clone_database(database)

        try:
            for record in records:
                self._apply_record(temporary_database, record)

        except Exception as error:
            raise AOFError(
                f"Could not replay AOF record: {error}"
            ) from error

        # Commit the restored state only after successful replay.
        with database.lock:
            with temporary_database.lock:
                database.store = temporary_database.store
                database.expiration = temporary_database.expiration

        return len(records)

    def _clone_database(self, database):
        """Create an independent copy of the current database."""

        temporary_database = Database()

        with database.lock:
            for key in database.store.keys():
                database._remove_if_expired(key)

            for key in database.store.keys():
                value = database.store.search(key)
                temporary_database.store.insert(key, value)

            temporary_database.expiration.expirations = (
                database.expiration.expirations.copy()
            )

        return temporary_database

    def _parse_records(self, data):
        """Validate complete JSON Lines records."""

        records = []
        valid_length = 0

        lines = data.splitlines(keepends=True)

        for index, line in enumerate(lines):
            is_complete = line.endswith(b"\n")

            if not is_complete:
                if index == len(lines) - 1:
                    break

                raise AOFError(
                    "Incomplete AOF record before end of file"
                )

            raw_record = line[:-1]

            if raw_record.endswith(b"\r"):
                raw_record = raw_record[:-1]

            try:
                record = json.loads(raw_record.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                raise AOFError(
                    f"Invalid AOF record at line {index + 1}"
                ) from error

            self._validate_record(record)

            records.append(record)
            valid_length += len(line)

        return records, valid_length

    def _validate_record(self, record):
        """Validate an individual AOF record."""

        if not isinstance(record, dict):
            raise AOFError("AOF record must be a JSON object")

        operation = record.get("command")

        if not isinstance(operation, list) or not operation:
            raise AOFError("AOF record has an invalid command")

        if record.get("version") != AOF_VERSION:
            raise AOFError("Unsupported AOF record version")

        if not all(isinstance(part, str) for part in operation):
            raise AOFError("AOF command arguments must be strings")

        command_name = operation[0].upper()

        if command_name not in SUPPORTED_COMMANDS:
            raise AOFError(
                f"Unsupported AOF command: {command_name}"
            )

        expected_count = SUPPORTED_COMMANDS[command_name]

        if len(operation) != expected_count:
            raise AOFError(
                f"Invalid argument count for {command_name}"
            )

        if command_name == "EXPIRE":
            expires_at = record.get("expires_at")

            if isinstance(expires_at, bool):
                raise AOFError("Invalid AOF expiration timestamp")

            if not isinstance(expires_at, (int, float)):
                raise AOFError("Invalid AOF expiration timestamp")

            if not math.isfinite(expires_at):
                raise AOFError("Invalid AOF expiration timestamp")

        elif "expires_at" in record:
            raise AOFError(
                "Unexpected expiration timestamp in AOF record"
            )

    def _apply_record(self, database, record):
        """Apply one validated record to a database."""

        command = record["command"]
        operation = command[0].upper()

        if operation == "SET":
            database.set(command[1], command[2])

        elif operation == "DEL":
            database.delete(command[1])

        elif operation == "FLUSHDB":
            database.flushdb()

        elif operation == "EXPIRE":
            expires_at = record["expires_at"]
            remaining = expires_at - time.time()

            database.expire(
                command[1],
                remaining,
            )

        elif operation == "PERSIST":
            database.persist(command[1])



import json
import math
import os
import tempfile
import threading
import time

from pathlib import Path

from python_server.checkpoint import CheckpointError
from python_server.database import Database
from python_server.file_lock import file_lock


AOF_VERSION = 2
LEGACY_AOF_VERSION = 1
COMPACTED_AOF_VERSION = 3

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
    """Append, replay and compact database operations with sequence numbers."""

    def __init__(self, file_path):
        self.file_path = Path(file_path)
        self.lock = threading.RLock()
        self.last_sequence = 0
        self.base_sequence = 0

        with self.lock:
            with file_lock(self._get_lock_path()):
                self.last_sequence = self._recover_sequence()

    def _get_lock_path(self):
        """Return the shared lock-file path."""

        return self.file_path.with_name(
            self.file_path.name + ".lock"
        )

    def append(self, command):
        """Append a database write command with a globally safe sequence."""

        if not isinstance(command, (list, tuple)) or not command:
            raise AOFError("Command must be a non-empty sequence")

        parts = [str(part) for part in command]
        operation = parts[0].upper()

        if operation not in SUPPORTED_COMMANDS:
            return False

        if len(parts) != SUPPORTED_COMMANDS[operation]:
            raise AOFError(
                f"Invalid argument count for {operation}"
            )

        with self.lock:
            with file_lock(self._get_lock_path()):
                self.last_sequence = self._recover_sequence()
                sequence = self.last_sequence + 1

                record = {
                    "version": AOF_VERSION,
                    "sequence": sequence,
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

                try:
                    encoded = (
                        json.dumps(
                            record,
                            ensure_ascii=False,
                            separators=(",", ":"),
                            allow_nan=False,
                        ).encode("utf-8")
                        + b"\n"
                    )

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

                self.last_sequence = sequence

        return True

    def replay(self, database, after_sequence=0):
        """Transactionally replay records newer than a checkpoint."""

        if (
            isinstance(after_sequence, bool)
            or not isinstance(after_sequence, int)
            or after_sequence < 0
        ):
            raise AOFError(
                "Checkpoint sequence must be a non-negative integer"
            )

        if not self.file_path.exists():
            if after_sequence < self.base_sequence:
                raise AOFError(
                    "Checkpoint is older than the compacted AOF base sequence"
                )

            if after_sequence > self.last_sequence:
                raise AOFError(
                    "Checkpoint sequence is newer than the latest AOF sequence"
                )

            return 0

        try:
            with self.lock:
                with file_lock(self._get_lock_path()):
                    with self.file_path.open("r+b") as aof_file:
                        data = aof_file.read()

                        records, valid_length, last_sequence = (
                            self._parse_records(data)
                        )

                        if valid_length < len(data):
                            aof_file.seek(valid_length)
                            aof_file.truncate()
                            aof_file.flush()
                            os.fsync(aof_file.fileno())

                        self.last_sequence = last_sequence

                        if after_sequence > self.last_sequence:
                            raise AOFError(
                                "Checkpoint sequence is newer than "
                                "the latest AOF sequence"
                            )

                        if after_sequence < self.base_sequence:
                            raise AOFError(
                                "Checkpoint is older than the compacted "
                                "AOF base sequence"
                            )

        except AOFError:
            raise

        except OSError as error:
            raise AOFError(
                f"Could not read AOF file: {error}"
            ) from error

        records_to_replay = [
            record
            for record in records
            if record["sequence"] > after_sequence
        ]

        temporary_database = self._clone_database(database)

        try:
            for record in records_to_replay:
                self._apply_record(temporary_database, record)

        except Exception as error:
            raise AOFError(
                f"Could not replay AOF record: {error}"
            ) from error

        with database.lock:
            with temporary_database.lock:
                database.store = temporary_database.store
                database.expiration = temporary_database.expiration

        return len(records_to_replay)

    def compact(self, checkpoint_manager):
        """
        Compact the AOF using a verified durable checkpoint.

        The checkpoint manager must load a valid manifest whose referenced
        snapshot exists. Records covered by that checkpoint are removed.
        """

        if not callable(getattr(checkpoint_manager, "load", None)):
            raise AOFError(
                "A valid CheckpointManager is required for compaction"
            )

        temporary_path = None

        with self.lock:
            with file_lock(self._get_lock_path()):
                try:
                    self.last_sequence = self._recover_sequence()

                    checkpoint = checkpoint_manager.load()

                    if checkpoint is None:
                        raise AOFError(
                            "Cannot compact without a durable checkpoint"
                        )

                    if not isinstance(checkpoint, dict):
                        raise AOFError(
                            "Checkpoint metadata must be a dictionary"
                        )

                    checkpoint_sequence = checkpoint.get("aof_sequence")

                    if (
                        isinstance(checkpoint_sequence, bool)
                        or not isinstance(checkpoint_sequence, int)
                        or checkpoint_sequence < 0
                    ):
                        raise AOFError(
                            "Checkpoint contains an invalid AOF sequence"
                        )

                    if checkpoint_sequence < self.base_sequence:
                        raise AOFError(
                            "Checkpoint is older than the current AOF base sequence"
                        )

                    if checkpoint_sequence > self.last_sequence:
                        raise AOFError(
                            "Checkpoint sequence is newer than the latest AOF sequence"
                        )

                    if not self.file_path.exists():
                        if checkpoint_sequence != 0:
                            raise AOFError(
                                "Cannot compact a missing AOF to a non-zero checkpoint"
                            )
                        return True

                    with self.file_path.open("rb") as aof_file:
                        data = aof_file.read()

                    records, valid_length, last_sequence = (
                        self._parse_records(data)
                    )

                    if valid_length < len(data):
                        with self.file_path.open("r+b") as aof_file:
                            aof_file.seek(valid_length)
                            aof_file.truncate()
                            aof_file.flush()
                            os.fsync(aof_file.fileno())

                    retained_records = [
                        record
                        for record in records
                        if record["sequence"] > checkpoint_sequence
                    ]

                    header = {
                        "version": COMPACTED_AOF_VERSION,
                        "type": "header",
                        "base_sequence": checkpoint_sequence,
                    }

                    output = [
                        json.dumps(
                            header,
                            ensure_ascii=False,
                            separators=(",", ":"),
                            allow_nan=False,
                        ).encode("utf-8") + b"\n"
                    ]

                    for record in retained_records:
                        normalized = {
                            "version": AOF_VERSION,
                            "sequence": record["sequence"],
                            "command": record["command"],
                        }

                        if "expires_at" in record:
                            normalized["expires_at"] = record["expires_at"]

                        output.append(
                            json.dumps(
                                normalized,
                                ensure_ascii=False,
                                separators=(",", ":"),
                                allow_nan=False,
                            ).encode("utf-8") + b"\n"
                        )

                    self.file_path.parent.mkdir(
                        parents=True,
                        exist_ok=True,
                    )

                    with tempfile.NamedTemporaryFile(
                        mode="wb",
                        dir=self.file_path.parent,
                        prefix=f".{self.file_path.name}.",
                        suffix=".tmp",
                        delete=False,
                    ) as temporary_file:
                        temporary_path = Path(temporary_file.name)

                        temporary_file.write(b"".join(output))
                        temporary_file.flush()
                        os.fsync(temporary_file.fileno())

                    os.replace(
                        temporary_path,
                        self.file_path,
                    )
                    temporary_path = None

                    self.base_sequence = checkpoint_sequence
                    self.last_sequence = last_sequence

                except AOFError:
                    raise

                except CheckpointError as error:
                    raise AOFError(
                        f"Cannot compact using an invalid checkpoint: {error}"
                    ) from error

                except (OSError, TypeError, ValueError) as error:
                    raise AOFError(
                        f"Could not compact AOF file: {error}"
                    ) from error

                finally:
                    if temporary_path is not None:
                        try:
                            temporary_path.unlink(missing_ok=True)
                        except OSError:
                            pass

        return True

    def _recover_sequence(self):
        """Recover the last sequence and clean an incomplete final record."""

        if not self.file_path.exists():
            self.base_sequence = 0
            return 0

        try:
            with self.file_path.open("r+b") as aof_file:
                data = aof_file.read()

                _, valid_length, last_sequence = (
                    self._parse_records(data)
                )

                if valid_length < len(data):
                    aof_file.seek(valid_length)
                    aof_file.truncate()
                    aof_file.flush()
                    os.fsync(aof_file.fileno())

                return last_sequence

        except AOFError:
            raise

        except OSError as error:
            raise AOFError(
                f"Could not recover AOF sequence: {error}"
            ) from error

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
        """Validate records, compacted headers and effective sequences."""

        records = []
        valid_length = 0
        base_sequence = 0

        lines = data.splitlines(keepends=True)

        if not lines:
            self.base_sequence = 0
            return records, 0, 0

        first_line = lines[0]

        if first_line.endswith(b"\n"):
            first_raw = first_line[:-1]

            if first_raw.endswith(b"\r"):
                first_raw = first_raw[:-1]

            try:
                first_record = json.loads(first_raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                first_record = None

            if (
                isinstance(first_record, dict)
                and first_record.get("version") == COMPACTED_AOF_VERSION
            ):
                if (
                    first_record.get("type") != "header"
                    or set(first_record) != {
                        "version",
                        "type",
                        "base_sequence",
                    }
                ):
                    raise AOFError("Invalid compacted AOF header")

                base_sequence = first_record.get("base_sequence")

                if (
                    isinstance(base_sequence, bool)
                    or not isinstance(base_sequence, int)
                    or base_sequence < 0
                ):
                    raise AOFError(
                        "Invalid compacted AOF base sequence"
                    )

                valid_length = len(first_line)
                lines = lines[1:]

        self.base_sequence = base_sequence
        expected_sequence = base_sequence + 1

        for index, line in enumerate(lines):
            if not line.endswith(b"\n"):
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

            effective_sequence = self._validate_record(
                record,
                expected_sequence,
            )

            record["sequence"] = effective_sequence
            records.append(record)

            expected_sequence += 1
            valid_length += len(line)

        return records, valid_length, expected_sequence - 1

    def _validate_record(self, record, expected_sequence):
        """Validate a record and return its effective sequence."""

        if not isinstance(record, dict):
            raise AOFError("AOF record must be a JSON object")

        version = record.get("version")

        if (
            isinstance(version, bool)
            or version not in (LEGACY_AOF_VERSION, AOF_VERSION)
        ):
            raise AOFError("Unsupported AOF record version")

        command = record.get("command")

        if not isinstance(command, list) or not command:
            raise AOFError("AOF record has an invalid command")

        if not all(isinstance(part, str) for part in command):
            raise AOFError("AOF command arguments must be strings")

        operation = command[0].upper()

        if operation not in SUPPORTED_COMMANDS:
            raise AOFError(
                f"Unsupported AOF command: {operation}"
            )

        if len(command) != SUPPORTED_COMMANDS[operation]:
            raise AOFError(
                f"Invalid argument count for {operation}"
            )

        if version == LEGACY_AOF_VERSION:
            if "sequence" in record:
                raise AOFError(
                    "Legacy AOF records must not contain a sequence"
                )

            effective_sequence = expected_sequence

        else:
            effective_sequence = record.get("sequence")

            if (
                isinstance(effective_sequence, bool)
                or not isinstance(effective_sequence, int)
                or effective_sequence != expected_sequence
            ):
                raise AOFError(
                    "Missing, duplicate, or out-of-order AOF sequence"
                )

        if operation == "EXPIRE":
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

        return effective_sequence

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
            remaining = record["expires_at"] - time.time()
            database.expire(command[1], remaining)

        elif operation == "PERSIST":
            database.persist(command[1])

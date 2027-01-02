
import json
import math
import os
import tempfile
import time

from pathlib import Path


FORMAT_VERSION = 1

SNAPSHOT_FIELDS = {
    "version",
    "saved_at",
    "entries",
}

ENTRY_FIELDS = {
    "key",
    "value",
    "expires_at",
}


class PersistenceError(Exception):
    """Raised when a database snapshot cannot be saved or loaded."""


class PersistenceManager:
    """Save and restore database snapshots using JSON."""

    def save(self, database, file_path):
        """
        Save the database atomically.

        Expiration deadlines are converted from monotonic time
        to Unix timestamps so they remain meaningful after restart.
        """

        destination = Path(file_path)
        temporary_path = None

        with database.lock:
            monotonic_now = time.monotonic()
            unix_now = time.time()

            entries = []

            # Remove expired keys before creating the snapshot.
            for key in database.store.keys():
                database._remove_if_expired(key)

            for key in database.store.keys():
                value = database.store.search(key)

                deadline = database.expiration.expirations.get(key)

                if deadline is None:
                    expires_at = None
                else:
                    remaining = deadline - monotonic_now
                    expires_at = unix_now + remaining

                entries.append({
                    "key": key,
                    "value": value,
                    "expires_at": expires_at,
                })

            snapshot = {
                "version": FORMAT_VERSION,
                "saved_at": unix_now,
                "entries": entries,
            }

        try:
            destination_parent = destination.parent

            # Write the snapshot to a temporary file in the same directory.
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=destination_parent,
                prefix=f".{destination.name}.",
                suffix=".tmp",
                delete=False,
            ) as temporary_file:

                temporary_path = Path(temporary_file.name)

                json.dump(
                    snapshot,
                    temporary_file,
                    ensure_ascii=False,
                    indent=2,
                    allow_nan=False,
                )

                temporary_file.flush()
                os.fsync(temporary_file.fileno())

            # Atomic replacement of the previous snapshot.
            os.replace(temporary_path, destination)
            temporary_path = None

        except (OSError, TypeError, ValueError) as error:
            raise PersistenceError(
                f"Could not save database snapshot: {error}"
            ) from error

        finally:
            if temporary_path is not None:
                try:
                    temporary_path.unlink(missing_ok=True)
                except OSError:
                    pass

        return True

    def load(self, database, file_path):
        """
        Restore a database snapshot.

        Returns False if the snapshot does not exist.
        Raises PersistenceError if the snapshot is invalid.

        The existing database is not modified unless the entire
        snapshot has been successfully validated.
        """

        source = Path(file_path)

        try:
            with source.open("r", encoding="utf-8") as snapshot_file:
                snapshot = json.load(snapshot_file)

        except FileNotFoundError:
            return False

        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            raise PersistenceError(
                f"Could not read database snapshot: {error}"
            ) from error

        entries = self._validate_snapshot(snapshot)

        # Calculate restored entries before modifying the database.
        unix_now = time.time()

        restored_entries = []

        for key, value, expires_at in entries:
            remaining = None

            if expires_at is not None:
                remaining = expires_at - unix_now

                # Do not restore keys that expired while the server
                # was offline.
                if remaining <= 0:
                    continue

            restored_entries.append((key, value, remaining))

        # Replace the database only after complete validation.
        with database.lock:
            database.store.clear()
            database.expiration.clear()

            for key, value, remaining in restored_entries:
                database.store.insert(key, value)

                if remaining is not None:
                    database.expiration.set_expiration(
                        key,
                        remaining,
                    )

        return True

    def _validate_snapshot(self, snapshot):
        """Validate the complete snapshot before restoring anything."""

        if not isinstance(snapshot, dict):
            raise PersistenceError("Snapshot must be a JSON object")

        if set(snapshot.keys()) != SNAPSHOT_FIELDS:
            raise PersistenceError(
                "Snapshot contains missing or unexpected fields"
            )

        version = snapshot.get("version")

        if (
            isinstance(version, bool)
            or not isinstance(version, int)
            or version != FORMAT_VERSION
        ):
            raise PersistenceError("Unsupported snapshot version")

        saved_at = snapshot.get("saved_at")

        if (
            isinstance(saved_at, bool)
            or not isinstance(saved_at, (int, float))
            or not math.isfinite(saved_at)
        ):
            raise PersistenceError("Invalid snapshot timestamp")

        entries = snapshot.get("entries")

        if not isinstance(entries, list):
            raise PersistenceError("Snapshot entries must be a list")

        validated_entries = []
        seen_keys = set()

        for entry in entries:
            if not isinstance(entry, dict):
                raise PersistenceError("Invalid snapshot entry")

            if set(entry.keys()) != ENTRY_FIELDS:
                raise PersistenceError("Invalid snapshot entry fields")

            key = entry["key"]
            value = entry["value"]
            expires_at = entry["expires_at"]

            if not isinstance(key, str):
                raise PersistenceError("Snapshot keys must be strings")

            if not isinstance(value, str):
                raise PersistenceError("Snapshot values must be strings")

            if key in seen_keys:
                raise PersistenceError("Duplicate key in snapshot")

            seen_keys.add(key)

            if expires_at is not None:
                if isinstance(expires_at, bool):
                    raise PersistenceError("Invalid expiration timestamp")

                if not isinstance(expires_at, (int, float)):
                    raise PersistenceError("Invalid expiration timestamp")

                if not math.isfinite(expires_at):
                    raise PersistenceError("Invalid expiration timestamp")

            validated_entries.append((key, value, expires_at))

        return validated_entries

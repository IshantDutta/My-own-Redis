
import json
import os
import tempfile

from pathlib import Path


CHECKPOINT_VERSION = 1

CHECKPOINT_FIELDS = {
    "version",
    "snapshot_file",
    "aof_sequence",
}


class CheckpointError(Exception):
    """Raised when checkpoint metadata is invalid or cannot be saved."""


class CheckpointManager:
    """Atomically manage snapshot and AOF checkpoint metadata."""

    def __init__(self, manifest_path):
        self.manifest_path = Path(manifest_path)

    def save(self, snapshot_file, aof_sequence):
        """
        Atomically save checkpoint metadata.

        snapshot_file must be a filename, not an arbitrary path.
        The referenced snapshot must already have been saved.
        """

        if (
            isinstance(aof_sequence, bool)
            or not isinstance(aof_sequence, int)
            or aof_sequence < 0
        ):
            raise CheckpointError(
                "AOF sequence must be a non-negative integer"
            )

        snapshot_name = Path(snapshot_file).name

        if (
            not snapshot_name
            or snapshot_name in (".", "..")
            or snapshot_name != str(snapshot_file)
        ):
            raise CheckpointError(
                "Snapshot reference must be a filename in the checkpoint directory"
            )

        snapshot_path = self.manifest_path.parent / snapshot_name

        if not snapshot_path.is_file():
            raise CheckpointError(
                "Referenced snapshot does not exist"
            )

        manifest = {
            "version": CHECKPOINT_VERSION,
            "snapshot_file": snapshot_name,
            "aof_sequence": aof_sequence,
        }

        temporary_path = None

        try:
            self.manifest_path.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.manifest_path.parent,
                prefix=f".{self.manifest_path.name}.",
                suffix=".tmp",
                delete=False,
            ) as temporary_file:

                temporary_path = Path(temporary_file.name)

                json.dump(
                    manifest,
                    temporary_file,
                    ensure_ascii=False,
                    separators=(",", ":"),
                    allow_nan=False,
                )

                temporary_file.flush()
                os.fsync(temporary_file.fileno())

            os.replace(
                temporary_path,
                self.manifest_path,
            )

            temporary_path = None

        except (OSError, TypeError, ValueError) as error:
            raise CheckpointError(
                f"Could not save checkpoint: {error}"
            ) from error

        finally:
            if temporary_path is not None:
                try:
                    temporary_path.unlink(missing_ok=True)
                except OSError:
                    pass

        return True

    def load(self):
        """
        Load and validate checkpoint metadata.

        Returns None if no checkpoint exists.
        Raises CheckpointError if the manifest is invalid.
        """

        try:
            with self.manifest_path.open(
                "r",
                encoding="utf-8",
            ) as manifest_file:
                manifest = json.load(manifest_file)

        except FileNotFoundError:
            return None

        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            raise CheckpointError(
                f"Could not read checkpoint: {error}"
            ) from error

        if not isinstance(manifest, dict):
            raise CheckpointError(
                "Checkpoint must be a JSON object"
            )

        if set(manifest.keys()) != CHECKPOINT_FIELDS:
            raise CheckpointError(
                "Checkpoint contains missing or unexpected fields"
            )

        version = manifest.get("version")

        if (
            isinstance(version, bool)
            or not isinstance(version, int)
            or version != CHECKPOINT_VERSION
        ):
            raise CheckpointError(
                "Unsupported checkpoint version"
            )

        snapshot_name = manifest.get("snapshot_file")
        aof_sequence = manifest.get("aof_sequence")

        if not isinstance(snapshot_name, str) or not snapshot_name:
            raise CheckpointError(
                "Invalid snapshot filename in checkpoint"
            )

        if (
            Path(snapshot_name).name != snapshot_name
            or snapshot_name in (".", "..")
        ):
            raise CheckpointError(
                "Invalid snapshot filename in checkpoint"
            )

        if (
            isinstance(aof_sequence, bool)
            or not isinstance(aof_sequence, int)
            or aof_sequence < 0
        ):
            raise CheckpointError(
                "Invalid AOF sequence in checkpoint"
            )

        snapshot_path = self.manifest_path.parent / snapshot_name

        if not snapshot_path.is_file():
            raise CheckpointError(
                "Checkpoint references a missing snapshot"
            )

        return {
            "version": CHECKPOINT_VERSION,
            "snapshot_file": snapshot_name,
            "aof_sequence": aof_sequence,
        }

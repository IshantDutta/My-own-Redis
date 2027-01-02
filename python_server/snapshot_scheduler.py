
import math
import threading
from contextlib import nullcontext
from pathlib import Path

from python_server.persistence import PersistenceManager


DEFAULT_SNAPSHOT_INTERVAL = 60


class SnapshotScheduler:
    """Run periodic snapshots and compact AOF after checkpoints."""

    def __init__(
        self,
        database,
        file_path,
        interval=DEFAULT_SNAPSHOT_INTERVAL,
        persistence=None,
        aof_manager=None,
        checkpoint_manager=None,
        operation_lock=None,
    ):
        if (
            isinstance(interval, bool)
            or not isinstance(interval, (int, float))
            or not math.isfinite(interval)
            or interval <= 0
        ):
            raise ValueError("Snapshot interval must be a positive finite number")

        if (aof_manager is None) != (checkpoint_manager is None):
            raise ValueError(
                "AOF manager and checkpoint manager must be "
                "provided together"
            )

        self.database = database
        self.file_path = Path(file_path)
        self.interval = interval
        self.persistence = persistence or PersistenceManager()

        self.aof_manager = aof_manager
        self.checkpoint_manager = checkpoint_manager
        self.operation_lock = operation_lock

        self.stop_event = threading.Event()
        self.worker_thread = None

        self._lock = threading.Lock()
        self._running = False
        self._last_error = None
        self._successful_snapshots = 0
        self._successful_compactions = 0
        self._last_compaction_error = None

    @property
    def is_running(self):
        with self._lock:
            return self._running

    @property
    def last_error(self):
        with self._lock:
            return self._last_error

    @property
    def successful_snapshots(self):
        with self._lock:
            return self._successful_snapshots

    @property
    def successful_compactions(self):
        with self._lock:
            return self._successful_compactions

    @property
    def last_compaction_error(self):
        with self._lock:
            return self._last_compaction_error

    def start(self):
        """Start the periodic snapshot worker."""

        with self._lock:
            if self._running:
                return False

            self.stop_event.clear()
            self._running = True

            self.worker_thread = threading.Thread(
                target=self._run,
                name="RedisSnapshotScheduler",
                daemon=False,
            )

            self.worker_thread.start()

        return True

    def _next_snapshot_path(self):
        """Generate a safe snapshot path."""

        # Preserve the original path for the first snapshot.
        if self.checkpoint_manager is None:
            return self.file_path

        checkpoint = self.checkpoint_manager.load()

        if checkpoint is None and not self.file_path.exists():
            return self.file_path

        directory = self.file_path.parent
        stem = self.file_path.stem
        suffix = self.file_path.suffix

        generation = 1

        if checkpoint is not None:
            previous_name = Path(checkpoint["snapshot_file"])

            prefix = f"{stem}_"

            if (
                previous_name.name.startswith(prefix)
                and previous_name.suffix == suffix
            ):
                number = previous_name.stem[len(prefix):]

                if number.isdigit():
                    generation = int(number) + 1

        while True:
            filename = f"{stem}_{generation:06d}{suffix}"
            destination = directory / filename

            if not destination.exists():
                return destination

            generation += 1

    def _save_snapshot(self):
        """Save snapshot, checkpoint it and attempt AOF compaction."""

        if self.checkpoint_manager is None:
            return self.persistence.save(
                self.database,
                self.file_path,
            )

        lock = (
            self.operation_lock
            if self.operation_lock is not None
            else nullcontext()
        )

        with lock:
            sequence = self.aof_manager.last_sequence
            snapshot_path = self._next_snapshot_path()

            saved = self.persistence.save(
                self.database,
                snapshot_path,
            )

            if saved is False:
                raise RuntimeError(
                    "Persistence manager did not save the snapshot"
                )

            # The checkpoint must be durable before compaction.
            self.checkpoint_manager.save(
                snapshot_path.name,
                sequence,
            )

            try:
                self.aof_manager.compact(
                    self.checkpoint_manager
                )

            except Exception as error:
                with self._lock:
                    self._last_compaction_error = error

                print(
                    f"AOF compaction failed; checkpoint remains valid: "
                    f"{error}"
                )

            else:
                with self._lock:
                    self._successful_compactions += 1
                    self._last_compaction_error = None

                print("AOF compaction completed successfully.")

        return True

    def _run(self):
        """Wait for each interval and save a database snapshot."""

        try:
            while not self.stop_event.wait(self.interval):

                if self.stop_event.is_set():
                    break

                try:
                    saved = self._save_snapshot()

                    if saved is False:
                        raise RuntimeError(
                            "Persistence manager did not save the snapshot"
                        )

                except Exception as error:
                    with self._lock:
                        self._last_error = error

                    print(
                        f"Scheduled snapshot failed: {error}"
                    )

                else:
                    with self._lock:
                        self._last_error = None
                        self._successful_snapshots += 1

                    print("Scheduled database snapshot saved.")

        finally:
            with self._lock:
                self._running = False

    def stop(self, timeout=None):
        """Stop the scheduler and wait for an active snapshot to finish."""

        self.stop_event.set()

        with self._lock:
            worker = self.worker_thread

        if worker is None:
            return True

        if worker is threading.current_thread():
            return False

        worker.join(timeout=timeout)

        if worker.is_alive():
            return False

        return True

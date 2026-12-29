
import threading
from contextlib import nullcontext
from pathlib import Path

from python_server.persistence import PersistenceManager


DEFAULT_SNAPSHOT_INTERVAL = 60


class SnapshotScheduler:
    """Run periodic database snapshots in a background thread."""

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
            or interval <= 0
        ):
            raise ValueError("Snapshot interval must be positive")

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

    @property
    def is_running(self):
        """Return whether the scheduler worker is active."""

        with self._lock:
            return self._running

    @property
    def last_error(self):
        """Return the most recent snapshot error, if any."""

        with self._lock:
            return self._last_error

    @property
    def successful_snapshots(self):
        """Return the number of successful scheduled snapshots."""

        with self._lock:
            return self._successful_snapshots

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
        """Generate a new snapshot filename without overwriting old ones."""

        directory = self.file_path.parent
        stem = self.file_path.stem
        suffix = self.file_path.suffix

        generation = 1

        if self.checkpoint_manager is not None:
            checkpoint = self.checkpoint_manager.load()

            if checkpoint is not None:
                previous_name = Path(
                    checkpoint["snapshot_file"]
                )

                prefix = f"{stem}_"

                if (
                    previous_name.name.startswith(prefix)
                    and previous_name.suffix == suffix
                ):
                    number = previous_name.stem[len(prefix):]

                    if number.isdigit():
                        generation = int(number) + 1

        while True:
            filename = (
                f"{stem}_{generation:06d}{suffix}"
            )
            destination = directory / filename

            if not destination.exists():
                return destination

            generation += 1

    def _save_snapshot(self):
        """Save a snapshot and checkpoint it at one consistent sequence."""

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

            self.checkpoint_manager.save(
                snapshot_path.name,
                sequence,
            )

        return True

    def _run(self):
        """Wait for each interval and save a database snapshot."""

        try:
            while not self.stop_event.wait(self.interval):

                if self.stop_event.is_set():
                    break

                try:
                    self._save_snapshot()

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
        """
        Stop the scheduler and wait for an active snapshot to finish.

        Returns False if the worker does not stop within the timeout.
        """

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

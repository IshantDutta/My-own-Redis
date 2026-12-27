
import threading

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
    ):
        if interval <= 0:
            raise ValueError("Snapshot interval must be positive")

        self.database = database
        self.file_path = file_path
        self.interval = interval

        self.persistence = persistence or PersistenceManager()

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

    def _run(self):
        """Wait for each interval and save a database snapshot."""

        try:
            while not self.stop_event.wait(self.interval):

                if self.stop_event.is_set():
                    break

                try:
                    self.persistence.save(
                        self.database,
                        self.file_path,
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

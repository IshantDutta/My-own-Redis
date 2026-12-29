
import os
import threading

from contextlib import contextmanager
from pathlib import Path


_thread_locks = {}
_thread_locks_guard = threading.Lock()


def _get_thread_lock(path):
    """Return a shared thread lock for a resolved file path."""

    key = str(Path(path).resolve())

    with _thread_locks_guard:
        if key not in _thread_locks:
            _thread_locks[key] = threading.RLock()

        return _thread_locks[key]


@contextmanager
def file_lock(lock_path):
    """
    Lock a file across threads and processes.

    Uses msvcrt on Windows and flock on POSIX systems.
    """

    lock_path = Path(lock_path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)

    thread_lock = _get_thread_lock(lock_path)

    with thread_lock:
        lock_file = lock_path.open("a+b")

        try:
            if os.name == "nt":
                import msvcrt

                lock_file.seek(0)

                if lock_file.tell() == 0:
                    lock_file.write(b"\0")
                    lock_file.flush()

                lock_file.seek(0)
                msvcrt.locking(
                    lock_file.fileno(),
                    msvcrt.LK_LOCK,
                    1,
                )

                try:
                    yield
                finally:
                    lock_file.seek(0)
                    msvcrt.locking(
                        lock_file.fileno(),
                        msvcrt.LK_UNLCK,
                        1,
                    )

            else:
                import fcntl

                fcntl.flock(
                    lock_file.fileno(),
                    fcntl.LOCK_EX,
                )

                try:
                    yield
                finally:
                    fcntl.flock(
                        lock_file.fileno(),
                        fcntl.LOCK_UN,
                    )

        finally:
            lock_file.close()

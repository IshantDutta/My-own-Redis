
import threading
import time

from python_server.aof import AOFManager
from python_server.checkpoint import CheckpointManager
from python_server.database import Database
from python_server.persistence import PersistenceManager
from python_server.snapshot_scheduler import SnapshotScheduler


def create_test_system(tmp_path, interval=0.02):
    """Create a database with coordinated AOF and snapshot persistence."""

    database = Database()
    operation_lock = threading.RLock()

    aof_manager = AOFManager(
        tmp_path / "appendonly.aof"
    )

    checkpoint_manager = CheckpointManager(
        tmp_path / "checkpoint.json"
    )

    persistence = PersistenceManager()

    scheduler = SnapshotScheduler(
        database=database,
        file_path=tmp_path / "redis_snapshot.json",
        interval=interval,
        persistence=persistence,
        aof_manager=aof_manager,
        checkpoint_manager=checkpoint_manager,
        operation_lock=operation_lock,
    )

    return (
        database,
        operation_lock,
        aof_manager,
        checkpoint_manager,
        persistence,
        scheduler,
    )


def write_value(database, aof_manager, operation_lock, key, value):
    """Append a write before applying its database mutation."""

    with operation_lock:
        aof_manager.append(["SET", key, value])
        database.set(key, value)


def recover_database(tmp_path, checkpoint_manager, aof_manager):
    """Recover from the latest checkpoint and remaining AOF records."""

    recovered_database = Database()
    persistence = PersistenceManager()

    checkpoint = checkpoint_manager.load()

    if checkpoint is None:
        aof_manager.replay(recovered_database)
        return recovered_database

    snapshot_path = (
        tmp_path / checkpoint["snapshot_file"]
    )

    assert persistence.load(
        recovered_database,
        snapshot_path,
    ) is True

    aof_manager.replay(
        recovered_database,
        after_sequence=checkpoint["aof_sequence"],
    )

    return recovered_database


def test_concurrent_writes_survive_periodic_snapshots_and_compaction(
    tmp_path,
):
    """Concurrent acknowledged writes must survive scheduler compaction."""

    (
        database,
        operation_lock,
        aof_manager,
        checkpoint_manager,
        persistence,
        scheduler,
    ) = create_test_system(tmp_path)

    worker_count = 4
    writes_per_worker = 40

    errors = []
    errors_lock = threading.Lock()

    def writer(worker_number):
        try:
            for index in range(writes_per_worker):
                key = f"worker_{worker_number}_key_{index}"
                value = f"value_{worker_number}_{index}"

                write_value(
                    database,
                    aof_manager,
                    operation_lock,
                    key,
                    value,
                )

                # Allow the snapshot scheduler to overlap with writers.
                time.sleep(0.001)

        except Exception as error:
            with errors_lock:
                errors.append(error)

    assert scheduler.start() is True

    workers = [
        threading.Thread(
            target=writer,
            args=(worker_number,),
        )
        for worker_number in range(worker_count)
    ]

    try:
        for worker in workers:
            worker.start()

        for worker in workers:
            worker.join(timeout=10)

        assert all(
            not worker.is_alive()
            for worker in workers
        )

        assert errors == []

        # Ensure at least one scheduled snapshot completed.
        deadline = time.monotonic() + 5

        while scheduler.successful_snapshots == 0:
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    "No periodic snapshot completed"
                )

            time.sleep(0.01)

    finally:
        assert scheduler.stop(timeout=5) is True

    expected_count = worker_count * writes_per_worker

    assert aof_manager.last_sequence == expected_count
    assert scheduler.successful_snapshots >= 1
    assert scheduler.successful_compactions >= 1
    assert scheduler.last_error is None
    assert scheduler.last_compaction_error is None

    recovered_database = recover_database(
        tmp_path,
        checkpoint_manager,
        AOFManager(tmp_path / "appendonly.aof"),
    )

    # Every acknowledged write must be recoverable.
    for worker_number in range(worker_count):
        for index in range(writes_per_worker):
            key = f"worker_{worker_number}_key_{index}"
            expected_value = f"value_{worker_number}_{index}"

            assert recovered_database.get(key) == expected_value


def test_concurrent_writes_preserve_contiguous_aof_sequences(
    tmp_path,
):
    """Snapshotting must not introduce gaps or duplicate AOF sequences."""

    (
        database,
        operation_lock,
        aof_manager,
        checkpoint_manager,
        persistence,
        scheduler,
    ) = create_test_system(tmp_path)

    worker_count = 5
    writes_per_worker = 30

    errors = []
    errors_lock = threading.Lock()

    def writer(worker_number):
        try:
            for index in range(writes_per_worker):
                key = f"concurrent_{worker_number}_{index}"
                value = f"value_{worker_number}_{index}"

                write_value(
                    database,
                    aof_manager,
                    operation_lock,
                    key,
                    value,
                )

        except Exception as error:
            with errors_lock:
                errors.append(error)

    assert scheduler.start() is True

    workers = [
        threading.Thread(
            target=writer,
            args=(worker_number,),
        )
        for worker_number in range(worker_count)
    ]

    try:
        for worker in workers:
            worker.start()

        for worker in workers:
            worker.join(timeout=10)

        assert all(
            not worker.is_alive()
            for worker in workers
        )

        assert errors == []

        deadline = time.monotonic() + 5

        while scheduler.successful_snapshots == 0:
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    "No periodic snapshot completed"
                )

            time.sleep(0.01)

    finally:
        assert scheduler.stop(timeout=5) is True

    expected_count = worker_count * writes_per_worker

    assert aof_manager.last_sequence == expected_count

    recovered_database = recover_database(
        tmp_path,
        checkpoint_manager,
        AOFManager(tmp_path / "appendonly.aof"),
    )

    for worker_number in range(worker_count):
        for index in range(writes_per_worker):
            key = f"concurrent_{worker_number}_{index}"
            expected_value = f"value_{worker_number}_{index}"

            assert recovered_database.get(key) == expected_value

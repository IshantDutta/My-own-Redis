
import json
import multiprocessing
from pathlib import Path

from python_server.aof import AOFManager


def _multiprocess_writer(file_path, process_number, command_count, barrier):
    """
    Worker executed by an independent Python process.
    Each process creates its own AOFManager instance.
    """

    manager = AOFManager(Path(file_path))

    # Start all writers together to increase lock contention.
    barrier.wait(timeout=20)

    for index in range(command_count):
        manager.append([
            "SET",
            f"process_{process_number}_key_{index}",
            f"value_{process_number}_{index}",
        ])


def test_separate_processes_assign_unique_sequences(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    process_count = 4
    commands_per_process = 15

    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(process_count)

    processes = [
        context.Process(
            target=_multiprocess_writer,
            args=(
                str(file_path),
                process_number,
                commands_per_process,
                barrier,
            ),
        )
        for process_number in range(process_count)
    ]

    for process in processes:
        process.start()

    for process in processes:
        process.join(timeout=60)

    # Ensure no process is left running.
    for process in processes:
        if process.is_alive():
            process.terminate()
            process.join()
            raise AssertionError("AOF writer process timed out")

    for process in processes:
        assert process.exitcode == 0

    records = [
        json.loads(line)
        for line in file_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    expected_count = process_count * commands_per_process

    assert len(records) == expected_count

    sequences = [
        record["sequence"]
        for record in records
    ]

    assert sequences == list(range(1, expected_count + 1))

    assert all(record["version"] == 2 for record in records)


def test_aof_recovers_after_writer_process_exits(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(1)

    first_process = context.Process(
        target=_multiprocess_writer,
        args=(
            str(file_path),
            1,
            5,
            barrier,
        ),
    )

    first_process.start()
    first_process.join(timeout=30)

    if first_process.is_alive():
        first_process.terminate()
        first_process.join()
        raise AssertionError("First writer process timed out")

    assert first_process.exitcode == 0

    # A new independent process should continue from sequence 5.
    second_process = context.Process(
        target=_multiprocess_writer,
        args=(
            str(file_path),
            2,
            5,
            context.Barrier(1),
        ),
    )

    second_process.start()
    second_process.join(timeout=30)

    if second_process.is_alive():
        second_process.terminate()
        second_process.join()
        raise AssertionError("Second writer process timed out")

    assert second_process.exitcode == 0

    records = [
        json.loads(line)
        for line in file_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert len(records) == 10

    sequences = [
        record["sequence"]
        for record in records
    ]

    assert sequences == list(range(1, 11))

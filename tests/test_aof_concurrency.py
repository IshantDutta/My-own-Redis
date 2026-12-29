
import json
import threading

from python_server.aof import AOFManager


def test_multiple_managers_assign_unique_sequences(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    manager_one = AOFManager(file_path)
    manager_two = AOFManager(file_path)

    manager_one.append(["SET", "one", "1"])
    manager_two.append(["SET", "two", "2"])
    manager_one.append(["SET", "three", "3"])

    records = [
        json.loads(line)
        for line in file_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert [record["sequence"] for record in records] == [1, 2, 3]


def test_concurrent_managers_do_not_duplicate_sequences(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    managers = [
        AOFManager(file_path)
        for _ in range(5)
    ]

    commands_per_manager = 20

    def write_commands(manager_number):
        manager = managers[manager_number]

        for index in range(commands_per_manager):
            manager.append([
                "SET",
                f"key_{manager_number}_{index}",
                f"value_{manager_number}_{index}",
            ])

    threads = [
        threading.Thread(
            target=write_commands,
            args=(number,),
        )
        for number in range(len(managers))
    ]

    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    records = [
        json.loads(line)
        for line in file_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    expected_count = len(managers) * commands_per_manager

    sequences = sorted(
        record["sequence"] for record in records
    )

    assert len(records) == expected_count
    assert sequences == list(range(1, expected_count + 1))


def test_new_manager_recovers_latest_sequence(tmp_path):
    file_path = tmp_path / "appendonly.aof"

    first = AOFManager(file_path)

    first.append(["SET", "one", "1"])
    first.append(["SET", "two", "2"])

    second = AOFManager(file_path)

    assert second.last_sequence == 2

    second.append(["SET", "three", "3"])

    assert second.last_sequence == 3

    records = [
        json.loads(line)
        for line in file_path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert [record["sequence"] for record in records] == [1, 2, 3]

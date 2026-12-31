
import threading

from python_server.database import Database
from python_server.server import process_command


class FailingAOFManager:
    """Simulate AOF storage failures and subsequent recovery."""

    def __init__(self):
        self.fail = True
        self.commands = []

    def append(self, command):
        if self.fail:
            raise OSError("Simulated AOF disk write failure")

        self.commands.append(command)
        return True


def create_test_system():
    """Create a database and an injectable AOF manager."""

    database = Database()
    aof_manager = FailingAOFManager()
    operation_lock = threading.RLock()

    return database, aof_manager, operation_lock


def test_failed_aof_append_does_not_mutate_database():
    """SET must not execute when its AOF append fails."""

    database, aof_manager, operation_lock = create_test_system()

    response = process_command(
        "SET name Ishant",
        database,
        aof_manager,
        operation_lock,
    )

    assert response.startswith("ERROR:")
    assert "Persistence write failed" in response

    assert database.get("name") is None
    assert database.dbsize() == 0
    assert aof_manager.commands == []


def test_failed_aof_append_does_not_delete_existing_key():
    """DEL must not execute when its AOF append fails."""

    database, aof_manager, operation_lock = create_test_system()

    database.set("name", "Ishant")

    response = process_command(
        "DEL name",
        database,
        aof_manager,
        operation_lock,
    )

    assert response.startswith("ERROR:")
    assert database.get("name") == "Ishant"
    assert database.dbsize() == 1
    assert aof_manager.commands == []


def test_failed_aof_append_does_not_flush_database():
    """FLUSHDB must not execute when its AOF append fails."""

    database, aof_manager, operation_lock = create_test_system()

    database.set("first", "one")
    database.set("second", "two")

    response = process_command(
        "FLUSHDB",
        database,
        aof_manager,
        operation_lock,
    )

    assert response.startswith("ERROR:")
    assert database.get("first") == "one"
    assert database.get("second") == "two"
    assert database.dbsize() == 2
    assert aof_manager.commands == []


def test_write_succeeds_after_aof_failure_is_resolved():
    """A later write should succeed after AOF storage recovers."""

    database, aof_manager, operation_lock = create_test_system()

    failed_response = process_command(
        "SET status before_recovery",
        database,
        aof_manager,
        operation_lock,
    )

    assert failed_response.startswith("ERROR:")
    assert database.get("status") is None

    # Simulate the storage becoming available again.
    aof_manager.fail = False

    successful_response = process_command(
        "SET status recovered",
        database,
        aof_manager,
        operation_lock,
    )

    assert successful_response == "OK"
    assert database.get("status") == "recovered"

    assert aof_manager.commands == [
        ["SET", "status", "recovered"]
    ]


def test_failed_aof_append_does_not_advance_to_database_mutation():
    """The database must remain unchanged after an append exception."""

    database, aof_manager, operation_lock = create_test_system()

    database.set("existing", "preserved")

    response = process_command(
        "SET new_key new_value",
        database,
        aof_manager,
        operation_lock,
    )

    assert response.startswith("ERROR:")

    assert database.get("existing") == "preserved"
    assert database.get("new_key") is None
    assert database.dbsize() == 1


from python_server.database import Database
from python_server.server import process_command


def test_ping():
    db = Database()
    assert process_command("PING", db) == "PONG"


def test_set_command():
    db = Database()
    assert process_command("SET name Ishant", db) == "OK"


def test_get_command():
    db = Database()

    process_command("SET name Ishant", db)

    assert process_command("GET name", db) == "Ishant"


def test_set_value_with_spaces():
    db = Database()

    process_command("SET project My Own Redis", db)

    assert process_command("GET project", db) == "My Own Redis"


def test_get_missing_key():
    db = Database()

    assert process_command("GET unknown", db) == "(nil)"


def test_delete_command():
    db = Database()

    process_command("SET name Ishant", db)

    assert process_command("DEL name", db) == "1"
    assert process_command("GET name", db) == "(nil)"


def test_delete_missing_key():
    db = Database()

    assert process_command("DEL unknown", db) == "0"


def test_exists_command():
    db = Database()

    process_command("SET name Ishant", db)

    assert process_command("EXISTS name", db) == "1"
    assert process_command("EXISTS age", db) == "0"


def test_dbsize_command():
    db = Database()

    process_command("SET name Ishant", db)
    process_command("SET age 19", db)

    assert process_command("DBSIZE", db) == "2"


def test_flushdb_command():
    db = Database()

    process_command("SET name Ishant", db)
    process_command("SET age 19", db)

    assert process_command("FLUSHDB", db) == "OK"
    assert process_command("DBSIZE", db) == "0"


def test_invalid_set_command():
    db = Database()

    assert process_command("SET name", db) == "ERROR: Usage: SET key value"


def test_unknown_command():
    db = Database()

    assert process_command("HELLO", db) == "ERROR: Unknown command"

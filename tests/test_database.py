
from python_server.database import Database


def test_set_and_get():
    db = Database()

    assert db.set("name", "Ishant") == "OK"
    assert db.get("name") == "Ishant"


def test_update_existing_key():
    db = Database()

    db.set("name", "Ishant")
    db.set("name", "Noor")

    assert db.get("name") == "Noor"
    assert db.dbsize() == 1


def test_get_missing_key():
    db = Database()

    assert db.get("unknown") is None


def test_delete_existing_key():
    db = Database()

    db.set("name", "Ishant")

    assert db.delete("name") is True
    assert db.exists("name") is False


def test_delete_missing_key():
    db = Database()

    assert db.delete("unknown") is False


def test_exists():
    db = Database()

    db.set("name", "Ishant")

    assert db.exists("name") is True
    assert db.exists("age") is False


def test_dbsize():
    db = Database()

    db.set("name", "Ishant")
    db.set("age", "19")

    assert db.dbsize() == 2


def test_flushdb():
    db = Database()

    db.set("name", "Ishant")
    db.set("age", "19")

    assert db.flushdb() == "OK"
    assert db.dbsize() == 0

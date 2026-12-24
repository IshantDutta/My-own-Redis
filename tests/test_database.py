import time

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


def test_expire_existing_key():
    database = Database()

    database.set("session", "active")

    result = database.expire("session", 10)

    assert result == 1
    assert database.ttl("session") >= 0


def test_expire_nonexistent_key():
    database = Database()

    assert database.expire("missing", 10) == 0


def test_expired_key_returns_none():
    database = Database()

    database.set("session", "active")
    database.expire("session", 0)

    assert database.get("session") is None


def test_expired_key_does_not_exist():
    database = Database()

    database.set("session", "active")
    database.expire("session", 0)

    assert database.exists("session") is False


def test_ttl_for_key_without_expiration():
    database = Database()

    database.set("session", "active")

    assert database.ttl("session") == -1


def test_ttl_for_missing_key():
    database = Database()

    assert database.ttl("missing") == -2


def test_persist_removes_expiration():
    database = Database()

    database.set("session", "active")
    database.expire("session", 10)

    result = database.persist("session")

    assert result == 1
    assert database.ttl("session") == -1


def test_persist_key_without_expiration():
    database = Database()

    database.set("session", "active")

    assert database.persist("session") == 0


def test_set_clears_previous_expiration():
    database = Database()

    database.set("session", "old")
    database.expire("session", 10)

    database.set("session", "new")

    assert database.get("session") == "new"
    assert database.ttl("session") == -1


def test_delete_removes_expiration():
    database = Database()

    database.set("session", "active")
    database.expire("session", 10)

    assert database.delete("session") is True
    assert database.ttl("session") == -2


def test_dbsize_excludes_expired_keys():
    database = Database()

    database.set("key1", "value1")
    database.set("key2", "value2")

    database.expire("key1", 0)

    assert database.dbsize() == 1


def test_flushdb_clears_expiration_metadata():
    database = Database()

    database.set("session", "active")
    database.expire("session", 10)

    database.flushdb()

    assert database.ttl("session") == -2
    assert database.expiration.expirations == {}


import time

from python_server.expiration import ExpirationManager


def test_set_expiration():
    manager = ExpirationManager()

    manager.set_expiration("session", 10)

    assert "session" in manager.expirations


def test_key_not_expired_initially():
    manager = ExpirationManager()

    manager.set_expiration("session", 10)

    assert manager.is_expired("session") is False


def test_key_expires_after_deadline():
    manager = ExpirationManager()

    manager.set_expiration("session", 0)

    assert manager.is_expired("session") is True


def test_get_ttl():
    manager = ExpirationManager()

    manager.set_expiration("session", 10)

    ttl = manager.get_ttl("session")

    assert ttl is not None
    assert 0 <= ttl <= 10


def test_get_ttl_without_expiration():
    manager = ExpirationManager()

    assert manager.get_ttl("session") is None


def test_persist_removes_expiration():
    manager = ExpirationManager()

    manager.set_expiration("session", 10)

    result = manager.persist("session")

    assert result is True
    assert manager.get_ttl("session") is None


def test_persist_non_expiring_key():
    manager = ExpirationManager()

    assert manager.persist("session") is False


def test_remove_expiration():
    manager = ExpirationManager()

    manager.set_expiration("session", 10)
    manager.remove("session")

    assert manager.get_ttl("session") is None


def test_clear_expirations():
    manager = ExpirationManager()

    manager.set_expiration("key1", 10)
    manager.set_expiration("key2", 20)

    manager.clear()

    assert manager.expirations == {}


def test_expiration_deadline_uses_monotonic_time():
    manager = ExpirationManager()

    before = time.monotonic()
    manager.set_expiration("session", 10)
    after = time.monotonic()

    deadline = manager.expirations["session"]

    assert before + 10 <= deadline <= after + 10

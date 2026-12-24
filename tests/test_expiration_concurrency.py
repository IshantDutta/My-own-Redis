
import threading
from concurrent.futures import ThreadPoolExecutor

from python_server.database import Database


def test_concurrent_expiration_checks():
    """Multiple threads should safely check the same expired key."""

    database = Database()

    database.set("session", "active")
    database.expire("session", 0)

    def check_key():
        return database.get("session")

    with ThreadPoolExecutor(max_workers=10) as executor:
        results = list(executor.map(
            lambda _: check_key(),
            range(100)
        ))

    assert all(value is None for value in results)
    assert database.exists("session") is False
    assert database.dbsize() == 0


def test_concurrent_expiration_of_independent_keys():
    """Independent keys should expire correctly under concurrent access."""

    database = Database()

    def create_expiring_key(number):
        key = f"key_{number}"

        database.set(key, f"value_{number}")
        result = database.expire(key, 0)

        return result

    with ThreadPoolExecutor(max_workers=10) as executor:
        results = list(executor.map(
            create_expiring_key,
            range(100)
        ))

    assert all(result == 1 for result in results)
    assert database.dbsize() == 0


def test_concurrent_database_updates():
    """Concurrent updates should not corrupt stored data."""

    database = Database()

    def update_key(number):
        key = f"key_{number}"

        database.set(key, f"value_{number}")
        return database.get(key)

    with ThreadPoolExecutor(max_workers=10) as executor:
        results = list(executor.map(
            update_key,
            range(100)
        ))

    expected = [
        f"value_{number}"
        for number in range(100)
    ]

    assert results == expected
    assert database.dbsize() == 100


def test_concurrent_expiration_metadata_cleanup():
    """Expiration metadata should be removed when keys are deleted."""

    database = Database()

    def create_and_delete(number):
        key = f"session_{number}"

        database.set(key, f"value_{number}")
        database.expire(key, 100)

        return database.delete(key)

    with ThreadPoolExecutor(max_workers=10) as executor:
        results = list(executor.map(
            create_and_delete,
            range(100)
        ))

    assert all(results)
    assert database.dbsize() == 0
    assert database.expiration.expirations == {}


def test_many_expiring_keys():
    """The database should handle a large number of expiring keys."""

    database = Database()

    for number in range(1000):
        key = f"key_{number}"

        database.set(key, f"value_{number}")
        database.expire(key, 0)

    assert database.dbsize() == 0
    assert database.expiration.expirations == {}


def test_concurrent_set_and_expire_operations():
    """Concurrent SET and EXPIRE operations should remain consistent."""

    database = Database()

    barrier = threading.Barrier(10)

    def worker(number):
        key = f"shared_{number}"

        barrier.wait()

        database.set(key, f"value_{number}")
        database.expire(key, 100)

        return database.get(key)

    with ThreadPoolExecutor(max_workers=10) as executor:
        results = list(executor.map(worker, range(10)))

    assert results == [
        f"value_{number}"
        for number in range(10)
    ]

    assert database.dbsize() == 10

    for number in range(10):
        assert database.ttl(f"shared_{number}") >= 0


import threading

from python_server.data_structures import HashTable
from python_server.expiration import ExpirationManager


class Database:
    """Thread-safe in-memory database with key expiration support."""

    def __init__(self):
        self.store = HashTable()
        self.expiration = ExpirationManager()
        self.lock = threading.RLock()

    def _remove_if_expired(self, key):
        """Delete a key if its expiration deadline has passed."""

        if self.expiration.is_expired(key):
            self.store.delete(key)
            self.expiration.remove(key)
            return True

        return False

    def set(self, key, value):
        """Store or update a key and clear its previous expiration."""

        with self.lock:
            self.store.insert(key, value)
            self.expiration.remove(key)

        return "OK"

    def get(self, key):
        """Retrieve a value, returning None for missing or expired keys."""

        with self.lock:
            self._remove_if_expired(key)
            return self.store.search(key)

    def delete(self, key):
        """Delete a key and its expiration metadata."""

        with self.lock:
            self._remove_if_expired(key)

            deleted = self.store.delete(key)
            self.expiration.remove(key)

            return deleted

    def exists(self, key):
        """Check whether a key exists and has not expired."""

        with self.lock:
            self._remove_if_expired(key)
            return self.store.contains(key)

    def dbsize(self):
        """Return the number of keys that have not expired."""

        with self.lock:
            for key in self.store.keys():
                self._remove_if_expired(key)

            return len(self.store)

    def flushdb(self):
        """Remove all keys and expiration metadata."""

        with self.lock:
            self.store.clear()
            self.expiration.clear()

        return "OK"

    def expire(self, key, seconds):
        """Set a key's expiration time in seconds."""

        with self.lock:
            self._remove_if_expired(key)

            if not self.store.contains(key):
                return 0

            if seconds <= 0:
                self.store.delete(key)
                self.expiration.remove(key)
                return 1

            self.expiration.set_expiration(key, seconds)

            return 1

    def ttl(self, key):
        """
        Return remaining key lifetime in seconds.

        -2: key does not exist.
        -1: key exists without expiration.
        >= 0: remaining lifetime.
        """

        with self.lock:
            self._remove_if_expired(key)

            if not self.store.contains(key):
                return -2

            remaining = self.expiration.get_ttl(key)

            if remaining is None:
                return -1

            return remaining

    def persist(self, key):
        """Remove a key's expiration without deleting the key."""

        with self.lock:
            self._remove_if_expired(key)

            if not self.store.contains(key):
                return 0

            return 1 if self.expiration.persist(key) else 0

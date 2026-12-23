
import threading

from python_server.data_structures import HashTable


class Database:
    """Thread-safe in-memory database built using a custom hash table."""

    def __init__(self):
        self.store = HashTable()
        self.lock = threading.RLock()

    def set(self, key, value):
        """Store or update a key-value pair."""

        with self.lock:
            self.store.insert(key, value)

        return "OK"

    def get(self, key):
        """Retrieve a value by key."""

        with self.lock:
            return self.store.search(key)

    def delete(self, key):
        """Delete a key."""

        with self.lock:
            return self.store.delete(key)

    def exists(self, key):
        """Check whether a key exists."""

        with self.lock:
            return self.store.contains(key)

    def dbsize(self):
        """Return the number of stored keys."""

        with self.lock:
            return len(self.store)

    def flushdb(self):
        """Remove all entries from the database."""

        with self.lock:
            self.store.clear()

        return "OK"

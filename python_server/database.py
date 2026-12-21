
from python_server.data_structures import HashTable


class Database:
    """In-memory database built using a custom hash table."""

    def __init__(self):
        self.store = HashTable()

    def set(self, key, value):
        """Store or update a key-value pair."""

        self.store.insert(key, value)
        return "OK"

    def get(self, key):
        """Retrieve a value by key."""

        return self.store.search(key)

    def delete(self, key):
        """Delete a key."""

        return self.store.delete(key)

    def exists(self, key):
        """Check whether a key exists."""

        return self.store.contains(key)

    def dbsize(self):
        """Return the number of stored keys."""

        return len(self.store)

    def flushdb(self):
        """Remove all entries from the database."""

        self.store.clear()
        return "OK"

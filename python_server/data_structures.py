class HashNode:
    """Represents one key-value entry."""

    def __init__(self, key, value):
        self.key = key
        self.value = value
        self.next = None


class HashTable:
    """Hash table using separate chaining and dynamic resizing."""

    def __init__(self, capacity=10):
        if capacity <= 0:
            raise ValueError("Capacity must be positive")

        self.capacity = capacity
        self.size = 0
        self.max_load_factor = 0.75
        self.buckets = [None] * capacity

    def _hash(self, key):
        """Convert a string key into a bucket index."""

        if not isinstance(key, str):
            raise TypeError("Keys must be strings")

        hash_value = 5381

        for character in key:
            hash_value = hash_value * 33 + ord(character)

        return hash_value % self.capacity

    def load_factor(self):
        """Calculate the current load factor."""
        return self.size / self.capacity

    def _resize(self, new_capacity):
        """Create a larger bucket array and redistribute entries."""

        old_buckets = self.buckets

        self.capacity = new_capacity
        self.buckets = [None] * new_capacity
        self.size = 0

        for bucket in old_buckets:
            current = bucket

            while current is not None:
                self.insert(current.key, current.value)
                current = current.next

    def insert(self, key, value):
        """Insert or update a key-value pair."""

        index = self._hash(key)
        current = self.buckets[index]

        while current is not None:
            if current.key == key:
                current.value = value
                return

            current = current.next

        new_node = HashNode(key, value)
        new_node.next = self.buckets[index]
        self.buckets[index] = new_node

        self.size += 1

        if self.load_factor() > self.max_load_factor:
            self._resize(self.capacity * 2)

    def search(self, key):
        """Find a value using its key."""

        index = self._hash(key)
        current = self.buckets[index]

        while current is not None:
            if current.key == key:
                return current.value

            current = current.next

        return None

    def delete(self, key):
        """Delete a key-value pair."""

        index = self._hash(key)
        current = self.buckets[index]
        previous = None

        while current is not None:
            if current.key == key:
                if previous is None:
                    self.buckets[index] = current.next
                else:
                    previous.next = current.next

                self.size -= 1
                return True

            previous = current
            current = current.next

        return False

    def contains(self, key):
        """Check whether a key exists."""

        index = self._hash(key)
        current = self.buckets[index]

        while current is not None:
            if current.key == key:
                return True

            current = current.next

        return False

    def keys(self):
        """Return all stored keys."""

        result = []

        for bucket in self.buckets:
            current = bucket

            while current is not None:
                result.append(current.key)
                current = current.next

        return result

    def clear(self):
        """Remove all entries."""

        self.buckets = [None] * self.capacity
        self.size = 0

    def __len__(self):
        return self.size


import time


class ExpirationManager:
    """Track expiration deadlines for database keys."""

    def __init__(self):
        self.expirations = {}

    def set_expiration(self, key, seconds):
        """Set an expiration deadline for a key."""

        if seconds < 0:
            seconds = 0

        deadline = time.monotonic() + seconds

        self.expirations[key] = deadline

    def is_expired(self, key):
        """Check whether a key has passed its deadline."""

        deadline = self.expirations.get(key)

        if deadline is None:
            return False

        return time.monotonic() >= deadline

    def get_ttl(self, key):
        """
        Return remaining lifetime in whole seconds.

        Returns None when the key has no expiration.
        """

        deadline = self.expirations.get(key)

        if deadline is None:
            return None

        remaining = deadline - time.monotonic()

        if remaining <= 0:
            return 0

        return int(remaining)

    def persist(self, key):
        """Remove expiration from a key."""

        if key not in self.expirations:
            return False

        del self.expirations[key]
        return True

    def remove(self, key):
        """Remove expiration metadata for a deleted key."""

        self.expirations.pop(key, None)

    def clear(self):
        """Remove all expiration metadata."""

        self.expirations.clear()

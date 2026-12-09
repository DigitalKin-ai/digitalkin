"""Exceptions for the DigitalKin core package."""

from digitalkin.exceptions import DigitalKinError


class BulkheadFullError(DigitalKinError):
    """Raised when a bulkhead semaphore cannot be acquired within timeout."""


class RedisUnreachableError(DigitalKinError):
    """Raised at gateway boot when Redis ping fails.

    Redis is a required dependency for gateway operation (stream persistence,
    pub/sub signals). Failing fast at boot is preferable to lazy first-request
    failures that surface as opaque task errors.
    """

    def __init__(self, masked_url: str) -> None:
        """Initialize the error with a (masked) Redis URL for context.

        Args:
            masked_url: Redis connection URL with credentials masked.
        """
        super().__init__(f"Redis ping failed at gateway boot ({masked_url})")

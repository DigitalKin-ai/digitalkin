"""Job manager models."""

from enum import Enum, StrEnum


class BackpressureStrategy(StrEnum):
    """Backpressure strategy for module output queue writes."""

    BLOCK = "block"
    DROP_OLDEST = "drop_oldest"
    REJECT = "reject"

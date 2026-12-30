"""Knowledge-specific exceptions."""

from digitalkin.exceptions import DigitalKinError
from digitalkin.models.services.knowledge import ConnectionErrorCode


class KnowledgeServiceError(DigitalKinError):
    """Raised when a knowledge search could not be answered."""


class ConnectionToolError(KnowledgeServiceError):
    """Raised when a connection's tools cannot be loaded or called, for a reason the agent can act on.

    A tool that ran and failed is not one of the codes: that is an output with ``is_error`` set.
    """

    def __init__(self, code: str, message: str) -> None:
        """Keep the protocol code next to the message.

        Args:
            code: The protocol's outcome code; one this SDK does not know reads ``UNKNOWN``, the message keeping it.
            message: What the service said, readable by the agent.
        """
        super().__init__(f"{code}: {message}")
        self.code = ConnectionErrorCode(code)

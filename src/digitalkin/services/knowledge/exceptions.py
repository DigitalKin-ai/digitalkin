"""Knowledge-specific exceptions."""

from digitalkin.exceptions import DigitalKinError


class KnowledgeServiceError(DigitalKinError):
    """Raised when a knowledge search could not be answered."""


class ConnectionToolError(KnowledgeServiceError):
    """Raised when a connection's tools cannot be loaded or called, for a reason the agent can act on.

    ``code`` is one of the protocol's outcomes: ``CONNECTION_NOT_FOUND``, ``CONNECTION_DISABLED``,
    ``CONNECTION_NOT_READY``, ``TOOL_NOT_FOUND``, ``PROVIDER_ERROR``, ``PROVIDER_UNAVAILABLE`` (nothing ran, retry
    later) or ``PROVIDER_TIMEOUT`` (a call got no answer: the tool may have run). A tool that ran and failed is not one
    of them: that is an output with ``is_error`` set.
    """

    def __init__(self, code: str, message: str) -> None:
        """Keep the protocol code next to the message.

        Args:
            code: The protocol's outcome code.
            message: What the service said, readable by the agent.
        """
        super().__init__(f"{code}: {message}")
        self.code = code

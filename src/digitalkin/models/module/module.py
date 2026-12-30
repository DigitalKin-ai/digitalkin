"""Module model."""

from enum import Enum, auto

from pydantic import BaseModel, Field


class ModuleCodeModel(BaseModel):
    """typed error/code model."""

    code: str = Field(...)
    message: str | None = Field(default=None)
    short_description: str | None = Field(default=None)
    retryable: bool | None = Field(default=None)

    def failure_text(self) -> str:
        """Agent-facing text of a module failure frame read from a stream.

        Returns:
            ``[CODE] message`` with the retry hint.
        """
        hint = " Retrying may succeed." if self.retryable is True else ""
        if self.retryable is False:
            hint = " Retrying the same call fails again."
        return f"[{self.code}] {self.message or self.short_description or 'module failed'}{hint}"


class ModuleStatus(Enum):
    """Possible module's state."""

    CREATED = auto()  # Module created but not started
    STARTING = auto()  # Never set by the SDK
    RUNNING = auto()  # Set only during config setup
    STOPPING = auto()  # Run finished or stop() under way
    STOPPED = auto()  # Module stop successfuly
    FAILED = auto()  # Module stopped due to internal error
    CANCELLED = auto()  # Run cancelled (signal, shutdown or timeout)
    NOT_FOUND = auto()


class Module(BaseModel):
    """Module model."""

    name: str
    cost_schema: str
    input_schema: str
    output_schema: str
    setup_schema: str
    secret_schema: str
    type: str
    version: str
    description: str

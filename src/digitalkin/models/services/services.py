"""Service-strategy execution-mode model."""

from enum import Enum, StrEnum


class ServicesMode(StrEnum):
    """Mode for strategy execution."""

    LOCAL = "local"
    REMOTE = "remote"


class Context(Enum):
    """Owner/scope of a record or a file in the storage and filesystem services.

    Mirrors the proto context kinds. MISSIONS/SETUP are the read/write owner contexts.
    USERS is a cross-owner listing scope whose concrete id is resolved server-side from the
    request metadata (the client sends only the kind). ORGANIZATIONS has no backend yet:
    both strategies refuse it before any call.
    """

    UNSPECIFIED = "unspecified"
    MISSIONS = "mission"
    SETUP = "setup"
    USERS = "user"
    ORGANIZATIONS = "organization"

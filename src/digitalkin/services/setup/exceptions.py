"""Exceptions for the setup service."""

from digitalkin.exceptions import DigitalKinError


class SetupServiceError(DigitalKinError):
    """Base exception for Setup service errors."""


class SetupNotFoundError(SetupServiceError, LookupError):
    """The setup, version or structure key a call names does not exist (or the setup is archived)."""

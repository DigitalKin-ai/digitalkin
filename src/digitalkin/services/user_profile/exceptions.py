"""Exceptions for the user profile service."""

from digitalkin.exceptions import DigitalKinError


class UserProfileServiceError(DigitalKinError):
    """Base exception for UserProfile service errors."""


class ResourceNotFoundError(UserProfileServiceError, LookupError):
    """The access check does not know the resource: no such record, or an id that is not ``table:id``."""

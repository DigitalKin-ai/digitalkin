"""Exceptions for the DigitalKin utils package."""

from digitalkin.exceptions import DigitalKinError


class UnsafePackageError(DigitalKinError):
    """Raised when security constraints are violated during package discovery."""


class DiscoveryError(DigitalKinError):
    """Raised when discovery fails due to invalid inputs."""

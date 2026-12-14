"""Fixtures of the registry service tests: the real client on a real channel to the registry double."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from tests.services.registry.registry_wire import RegistryWire

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.registry import get_registry_settings

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@pytest.fixture
async def registry_wire(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RegistryWire]:
    """A ``GrpcRegistry`` dialled to a fresh registry double; one attempt per call, breaker reset.

    Yields:
        The client, the peer it dials and the catalog behind it.
    """
    monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
    get_client_settings.cache_clear()
    get_registry_settings.cache_clear()
    CircuitBreaker.clear_all()
    async with RegistryWire() as dialled:
        yield dialled
    get_registry_settings.cache_clear()

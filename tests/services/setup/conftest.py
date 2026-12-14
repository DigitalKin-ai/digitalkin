"""Fixtures of the setup service tests: the real client on a real channel to the backend double."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from tests.services.setup.setup_wire import SetupWire

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.settings.client.client import get_client_settings

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@pytest.fixture
async def wire(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[SetupWire]:
    """A ``GrpcSetup`` dialled to a fresh backend double; one attempt per call, breaker reset.

    Yields:
        The client, the peer it dials and the backend state behind it.
    """
    monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
    get_client_settings.cache_clear()
    CircuitBreaker.clear_all()
    async with SetupWire() as dialled:
        yield dialled

"""ModuleServicer against Horizon's answers: the access check of ConfigSetupModule, a missing setup.

The servicer's ``user_profile`` is the production ``GrpcUserProfile`` and its ``setup`` the production
``GrpcSetup``, each dialled to a double that answers as Horizon. The access check (services-provider
``user-profile/index.ts:183-185``, ``access.service.ts:425-432``) answers the ``NOT_FOUND`` status for a
record it does not hold or an id that is not a plain ``table:id``, and it runs before GetSetup: a setup
that never existed is therefore not found there, never "denied". Its ownership read keeps ARCHIVED rows,
so an archived setup passes the check and GetSetup answers it NOT_FOUND (``setup/index.ts:105-113``).
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

import grpc
import pytest
from agentic_mesh_protocol.module.v1 import module_dto_pb2
from agentic_mesh_protocol.setup.v1 import setup_messages_pb2
from google.protobuf import json_format, struct_pb2

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.setup.exceptions import SetupNotFoundError
from digitalkin.services.user_profile import GrpcUserProfile
from tests.grpc_server.grpc_server_support import ProbeModule, ServedModule
from tests.services.setup.setup_wire import SetupWire
from tests.services.user_profile.user_profile_backend import UserProfileBackend

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.grpc, pytest.mark.timeout(30)]


class Stage:
    """A served module whose access check and setup reads dial the Horizon-shaped doubles."""

    def __init__(self, served: ServedModule, access: UserProfileBackend, wire: SetupWire) -> None:
        self.served = served
        self.access = access
        self.wire = wire

    @staticmethod
    def request(setup_id: str) -> module_dto_pb2.ConfigSetupModuleRequest:
        return module_dto_pb2.ConfigSetupModuleRequest(
            mission_id="missions:1",
            setup_version=setup_messages_pb2.SetupVersion(
                id="setup_versions:9",
                setup_id=setup_id,
                version="v7",
                content=json_format.ParseDict({"model_name": "gpt"}, struct_pb2.Struct()),
            ),
            content=json_format.ParseDict({"model_name": "gpt"}, struct_pb2.Struct()),
        )

    async def refused(self, setup_id: str) -> tuple[grpc.StatusCode, str]:
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await self.served.stub.ConfigSetupModule(self.request(setup_id))
        return error.value.code(), error.value.details() or ""


@pytest.fixture
async def stage(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Stage]:
    monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
    get_client_settings.cache_clear()
    CircuitBreaker.clear_all()
    async with SetupWire() as wire, UserProfileBackend() as access, ServedModule(ProbeModule, monkeypatch) as served:
        client = GrpcUserProfile("", "", "", access.config())
        served.servicer.user_profile = client
        served.servicer.setup = wire.client
        yield Stage(served, access, wire)
        await client.close()


@pytest.mark.security
class TestConfigAccessCheck:
    async def test_a_setup_the_access_check_does_not_hold_is_not_found_and_logged_once(
        self, stage: Stage, caplog: pytest.LogCaptureFixture
    ) -> None:
        stage.access.absent = {("setup_id", "setups:9")}

        with caplog.at_level(logging.INFO, logger="digitalkin"):
            refused = await stage.refused("setups:9")

        assert refused == (grpc.StatusCode.NOT_FOUND, "setup setups:9 not found")
        (record,) = [r for r in caplog.records if "setups:9" in r.getMessage()]
        assert (record.levelno, record.getMessage()) == (
            logging.WARNING,
            "Configuration refused: setup setups:9 is unknown to the access check",
        )
        assert stage.served.redis.published == []

    async def test_a_setup_not_granted_is_denied(self, stage: Stage) -> None:
        assert await stage.refused("setups:9") == (grpc.StatusCode.PERMISSION_DENIED, "access denied to setup setups:9")

    @pytest.mark.parametrize(
        ("status", "details"),
        [
            (grpc.StatusCode.UNAUTHENTICATED, "Missing task authentication"),
            (grpc.StatusCode.UNAVAILABLE, "ipv4:10.255.255.1:50599 connection refused"),
        ],
    )
    async def test_a_check_without_verdict_is_internal_and_its_text_stays_in_the_log(
        self, stage: Stage, caplog: pytest.LogCaptureFixture, status: grpc.StatusCode, details: str
    ) -> None:
        """Horizon stores the abort details in the mission metadata: they name the check, never the peer."""
        stage.access.grants = {("setup_id", "setups:9")}
        stage.access.faults["CheckResourceAccess"] = [(status, details)] * 3

        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            refused = await stage.refused("setups:9")

        assert refused == (grpc.StatusCode.INTERNAL, "access check of setup setups:9 failed")
        logged = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Configuration refused")]
        assert len(logged) == 1
        assert f"[{status.name}]" in logged[0]
        assert stage.served.redis.published == []

    async def test_a_granted_setup_is_configured(self, stage: Stage) -> None:
        stage.access.grants = {("setup_id", "setups:9")}

        response: Any = await stage.served.stub.ConfigSetupModule(stage.request("setups:9"))

        assert response.result.identifier == "setup_versions:9"


@pytest.mark.regression
class TestResolveSetupNotFound:
    """``resolve_setup`` documents SetupNotFoundError for a missing or archived setup, whichever peer says so."""

    async def test_a_setup_that_never_existed_is_not_found_not_denied(self, stage: Stage) -> None:
        stage.access.absent = {("setup_id", "setups:never")}

        with pytest.raises(
            SetupNotFoundError,
            match=r"^setup_id setups:never not found: Resource not found: RESOURCE_TYPE_SETUP/setups:never$",
        ):
            await stage.served.servicer.resolve_setup("setups:never", "missions:1")
        assert stage.wire.peer.sent("GetSetup") == []

    async def test_an_archived_setup_passes_the_check_and_is_not_found_by_the_setup_service(self, stage: Stage) -> None:
        gone = await stage.wire.client.create_setup({"name": "gone", "content": {}})
        await stage.wire.client.delete_setup({"setup_id": gone.id})
        stage.access.grants = {("setup_id", gone.id)}

        with pytest.raises(SetupNotFoundError, match=rf"\[NOT_FOUND\] Setup not found with id {gone.id}$"):
            await stage.served.servicer.resolve_setup(gone.id, "missions:1")
        assert stage.served.servicer._setup_cache == {}

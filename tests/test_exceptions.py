"""The SDK's exception classes: what each ``except`` clause catches, what a raise site carries, what it leaks.

Contract: ``digitalkin/exceptions.py`` ("Root exception for the DigitalKin SDK"; ``DigitalKinError``: "Base exception
for all DigitalKin errors"); ``docs/module_authoring.md`` (``from digitalkin import M2MAtCapacityError,
M2MCallTimeout, M2MTargetUnavailable`` then ``except (M2MAtCapacityError, M2MTargetUnavailable, M2MCallTimeout)``;
"``M2MAtCapacityError``: No outbound call slot freed in time"); ``GrpcClientWrapper.exec_grpc_query`` (an open
circuit fails "with ``CircuitOpenError`` wrapped in ``ServerError``", a ``PERMISSION_DENIED`` reply is a
``PermissionDeniedError``); ``RedisUnreachableError`` is built "with a (masked) Redis URL"; re-wrap sites keep the
original error as ``__cause__`` (``raise ... from``).

Raise sites are driven for real: ``DefaultSetup``, ``ModuleDiscoverer.get_trigger`` with real trigger handlers,
``M2MCallRegistry`` slots, and ``GatewayServicer.start`` against a closed local port.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, ClassVar, Literal

import pytest
from pydantic import ValidationError

import digitalkin
from digitalkin.core.exceptions import BulkheadFullError, RedisUnreachableError
from digitalkin.core.task_manager.redis.redis_client import RedisClient
from digitalkin.exceptions import DigitalKinError
from digitalkin.grpc_servers import exceptions as grpc_exceptions
from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.grpc_servers.m2m_call_registry import M2MCallRegistry
from digitalkin.models.module.base_types import DataTrigger
from digitalkin.modules.trigger_handler import TriggerHandler
from digitalkin.services.communication import exceptions as communication_exceptions
from digitalkin.services.registry.exceptions import (
    InvalidStatusError,
    ModuleAlreadyExistsError,
    RegistryModuleNotFoundError,
    RegistryServiceError,
)
from digitalkin.services.setup.default_setup import DefaultSetup
from digitalkin.services.setup.exceptions import SetupServiceError
from digitalkin.services.task_manager.exceptions import TaskManagerServiceError
from digitalkin.services.user_profile.exceptions import UserProfileServiceError
from digitalkin.utils.package_discover import ModuleDiscoverer
from tests.advanced.cross_cutting_support import Settings

pytestmark = [pytest.mark.comp_models]


@pytest.mark.contract
class TestCatchContract:
    """The ``except`` clause a caller writes catches what the SDK raises, and only that."""

    @pytest.mark.parametrize(
        ("raised", "caught_by", "caught"),
        [
            # GrpcClientWrapper callers write ``except PermissionDeniedError`` before ``except ServerError``.
            (grpc_exceptions.PermissionDeniedError, grpc_exceptions.ServerError, True),
            (grpc_exceptions.PermissionDeniedError, DigitalKinError, True),
            (grpc_exceptions.ReflectionError, grpc_exceptions.ServerError, True),
            (grpc_exceptions.ConfigurationError, grpc_exceptions.ServerError, True),
            (grpc_exceptions.ServerStateError, grpc_exceptions.ServerError, True),
            (grpc_exceptions.ServerError, grpc_exceptions.PermissionDeniedError, False),
            # Never escapes exec_grpc_query: it is wrapped in ServerError there.
            (grpc_exceptions.CircuitOpenError, grpc_exceptions.ServerError, False),
            (RegistryModuleNotFoundError, RegistryServiceError, True),
            (ModuleAlreadyExistsError, RegistryServiceError, True),
            (InvalidStatusError, RegistryServiceError, True),
            (RegistryModuleNotFoundError, ModuleAlreadyExistsError, False),
        ],
    )
    def test_except_clause_catches_exactly_its_family(self, raised: type, caught_by: type, caught: bool) -> None:
        assert issubclass(raised, caught_by) is caught

    def test_documented_import_path_gives_the_classes_the_sdk_raises(self) -> None:
        documented = {
            "M2MAtCapacityError": digitalkin.M2MAtCapacityError,
            "M2MCallTimeout": digitalkin.M2MCallTimeout,
            "M2MTargetUnavailable": digitalkin.M2MTargetUnavailable,
        }

        assert documented == {
            "M2MAtCapacityError": grpc_exceptions.M2MAtCapacityError,
            "M2MCallTimeout": communication_exceptions.M2MCallTimeout,
            "M2MTargetUnavailable": communication_exceptions.M2MTargetUnavailable,
        }
        assert set(documented) <= set(digitalkin.__all__)

    async def test_documented_except_catches_a_call_slot_that_never_frees(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Settings.apply(
            monkeypatch, {"DIGITALKIN_M2M_CALL_MAX_CONCURRENT": "2", "DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S": "0.05"}
        )
        registry = M2MCallRegistry()
        await registry.acquire_slot()
        await registry.acquire_slot()

        with pytest.raises((
            digitalkin.M2MAtCapacityError,
            digitalkin.M2MTargetUnavailable,
            digitalkin.M2MCallTimeout,
        )) as raised:
            await registry.acquire_slot()

        assert type(raised.value) is digitalkin.M2MAtCapacityError
        assert str(raised.value) == "call slot not acquired within 0.05s (max_concurrent=2)"
        assert isinstance(raised.value.__cause__, asyncio.TimeoutError)
        # The refused caller took nothing: one release lets exactly one more caller in.
        registry.release_slot()
        await registry.acquire_slot()
        with pytest.raises(digitalkin.M2MAtCapacityError):
            await registry.acquire_slot()

    def test_every_sdk_exception_is_a_digitalkin_error(self) -> None:
        sdk_exceptions = [
            BulkheadFullError,
            RedisUnreachableError,
            grpc_exceptions.CircuitOpenError,
            grpc_exceptions.M2MAtCapacityError,
            communication_exceptions.M2MCallTimeout,
            communication_exceptions.M2MTargetUnavailable,
            RegistryServiceError,
            SetupServiceError,
            TaskManagerServiceError,
            UserProfileServiceError,
        ]

        assert [cls.__name__ for cls in sdk_exceptions if not issubclass(cls, DigitalKinError)] == []


@pytest.mark.unit
class TestRegistryErrorDetails:
    """Registry errors carry the id or status a caller reports, in a fixed message."""

    @pytest.mark.parametrize(
        ("error", "attribute", "value", "message"),
        [
            (
                RegistryModuleNotFoundError("modules:m-1"),
                "module_id",
                "modules:m-1",
                "Module 'modules:m-1' not found in registry",
            ),
            (
                ModuleAlreadyExistsError("modules:m-2"),
                "module_id",
                "modules:m-2",
                "Module 'modules:m-2' already registered",
            ),
            (InvalidStatusError(99), "status", 99, "Invalid module status: 99"),
        ],
    )
    def test_detail_and_message(self, error: RegistryServiceError, attribute: str, value: Any, message: str) -> None:
        assert (vars(error)[attribute], str(error), error.args) == (value, message, (message,))


class _SearchByText(DataTrigger):
    protocol: Literal["search"] = "search"
    text: str = ""


class _SearchByVector(DataTrigger):
    protocol: Literal["search"] = "search"
    vector: tuple[float, ...] = ()


class _SearchByImage(DataTrigger):
    protocol: Literal["search"] = "search"
    image: str = ""


class _TextHandler(TriggerHandler):
    protocol = "search"
    description: ClassVar[str] = "text search"
    input_format = _SearchByText
    output_format = _SearchByText

    async def handle(self, input_data: Any, setup_data: Any, context: Any) -> None:
        return None


class _VectorHandler(_TextHandler):
    description: ClassVar[str] = "vector search"
    input_format = _SearchByVector


@pytest.mark.regression
class TestCauseChaining:
    """A re-wrapped error keeps what really failed as ``__cause__``, and the failed call leaves nothing behind."""

    @pytest.mark.parametrize(
        "setup",
        [
            {"name": "n", "content": "not-a-dict"},
            {"name": "n", "content": ["a", "list"]},
            {"name": ["not", "a", "string"], "content": {"model": "m"}},
        ],
        ids=["content-string", "content-list", "name-list"],
    )
    async def test_default_setup_wraps_the_validation_error_and_stores_nothing(self, setup: dict[str, Any]) -> None:
        service = DefaultSetup()

        with pytest.raises(ValueError, match=r"^Validation failed for SetupData: ") as raised:
            await service.create_setup(setup)

        assert type(raised.value.__cause__) is ValidationError
        assert (service.setups, service.versions) == ({}, {})
        created = await service.create_setup({"name": "after", "content": {"model": "m"}})
        assert list(service.setups) == [created.id]

    @pytest.mark.parametrize("setup", [{"name": "", "content": {"model": "m"}}, {"content": {"model": "m"}}])
    async def test_default_setup_refuses_a_nameless_setup_and_stores_nothing(self, setup: dict[str, Any]) -> None:
        service = DefaultSetup()

        with pytest.raises(ValueError, match=r"^name is required$") as raised:
            await service.create_setup(setup)

        # Refused by the service itself, not re-wrapped: nothing to chain, and nothing kept of the refused setup.
        assert (raised.value.__cause__, service.setups, service.versions) == (None, {}, {})

    def test_get_trigger_picks_the_handler_of_the_input_type_not_the_first(self) -> None:
        text, vector = _TextHandler(None), _VectorHandler(None)  # type: ignore[arg-type]
        handlers = {"search": (text, vector)}

        # The ``protocol`` argument is ignored: the input's own protocol decides.
        picked = [
            ModuleDiscoverer.get_trigger(handlers, protocol, instance)  # type: ignore[arg-type]
            for protocol, instance in (
                ("search", _SearchByVector()),
                ("other", _SearchByVector()),
                ("search", _SearchByText()),
            )
        ]

        assert picked == [vector, vector, text]

    def test_get_trigger_wraps_the_failed_search_for_an_input_no_handler_takes(self) -> None:
        handlers = {"search": (_TextHandler(None), _VectorHandler(None))}  # type: ignore[arg-type]

        with pytest.raises(ValueError, match=r"^No handler for input format 'type\(input_instance\)=") as raised:
            ModuleDiscoverer.get_trigger(handlers, "search", _SearchByImage())  # type: ignore[arg-type]

        assert type(raised.value.__cause__) is StopIteration
        assert "_SearchByImage" in str(raised.value)

    def test_get_trigger_unknown_protocol_is_a_plain_value_error(self) -> None:
        class _Missing(DataTrigger):
            protocol: Literal["missing"] = "missing"

        with pytest.raises(ValueError, match=r"^No handler for protocol 'missing'$") as raised:
            ModuleDiscoverer.get_trigger({"search": (_TextHandler(None),)}, "search", _Missing())  # type: ignore[arg-type]

        assert (raised.value.__cause__, raised.value.__context__) == (None, None)


@pytest.mark.security
class TestBootFailureLeaksNoCredential:
    """A gateway that cannot reach Redis says where it tried, never with which password."""

    @pytest.mark.parametrize(
        ("url", "shown"),
        [
            ("redis://default:s3cr3t-Pw0rd@127.0.0.1:1/0", "redis://default:****@127.0.0.1:1/0"),
            ("redis://:s3cr3t-Pw0rd@127.0.0.1:1/2", "redis://:****@127.0.0.1:1/2"),
            ("rediss://svc:s3cr3t:Pw0rd@127.0.0.1:1/0", "rediss://svc:****@127.0.0.1:1/0"),
            ("redis://user:s3cr3t%40Pw0rd@127.0.0.1:1/0", "redis://user:****@127.0.0.1:1/0"),
        ],
        ids=["user-and-password", "password-only", "password-with-colon", "percent-encoded-password"],
    )
    async def test_unreachable_redis_error_and_log_show_the_url_without_its_password(
        self, url: str, shown: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        client = RedisClient(url)
        try:
            with caplog.at_level(logging.DEBUG, logger="digitalkin"), pytest.raises(RedisUnreachableError) as raised:
                await GatewayServicer(client).start()
        finally:
            await client.close()

        assert str(raised.value) == f"Redis ping failed at gateway boot ({shown})"
        logged = "\n".join(caplog.text.splitlines() + [record.getMessage() for record in caplog.records])
        assert "Redis health check failed for " + shown in logged
        assert [secret for secret in ("s3cr3t", "Pw0rd") if secret in str(raised.value) or secret in logged] == []

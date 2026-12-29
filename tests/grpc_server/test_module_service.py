"""ModuleServicer over a real gRPC round-trip, serving real modules.

``ServedModule`` builds the servicer through its own ``__init__`` (LOCAL services, real
``SingleJobManager``) and puts it behind a real ``grpc.aio`` server with the interceptors
``ModuleServer`` installs. Requests and replies cross protobuf serialization, the config setup runs
the real ``BaseModule.start_config_setup`` pipeline, and only Redis (the fan-out publish) is a fake.
The status mapping of a failed job is the one place where the job manager is scripted.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Literal

import grpc
import pytest
from agentic_mesh_protocol.module.v1 import module_dto_pb2
from agentic_mesh_protocol.setup.v1 import setup_messages_pb2
from google.protobuf import json_format, struct_pb2

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers import module_servicer as module_servicer_module
from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.models.module.module import ModuleCodeModel
from digitalkin.models.settings.server.servicer import get_module_servicer_settings
from digitalkin.models.settings.task_manager import get_job_manager_settings
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.setup.exceptions import SetupNotFoundError
from digitalkin.services.setup.setup_strategy import SetupVersionData
from digitalkin.services.user_profile.user_profile_strategy import UserProfileStrategy
from tests.grpc_server.grpc_server_support import (
    BareModule,
    CodeFieldModule,
    CostedModule,
    ProbeModule,
    ServedModule,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.grpc, pytest.mark.timeout(30)]

MODULE_ID = "modules:probe"

# (rpc, request message, ``ModuleResult`` outcome field, module classmethod, text of the INTERNAL abort)
SCHEMA_RPCS = [
    ("GetModuleInput", "GetModuleInputRequest", "input_schema", "get_input_format", "input format"),
    ("GetModuleOutput", "GetModuleOutputRequest", "output_schema", "get_output_format", "output format"),
    ("GetModuleSetup", "GetModuleSetupRequest", "setup_schema", "get_setup_format", "setup format"),
    ("GetModuleSecret", "GetModuleSecretRequest", "secret_schema", "get_secret_format", "secret format"),
    (
        "GetConfigSetupModule",
        "GetConfigSetupModuleRequest",
        "config_setup_schema",
        "get_config_setup_format",
        "config setup format",
    ),
    ("GetModuleCost", "GetModuleCostRequest", "cost_schema", "get_cost_format", "cost format"),
    (
        "GetModuleSelectInput",
        "GetModuleSelectInputRequest",
        "select_input_schema",
        "get_select_input_format",
        "select input format",
    ),
]


class BrokenSchemaModule(ProbeModule):
    """Every schema builder fails."""

    name = "BrokenSchemaModule"

    @classmethod
    async def _fail(cls, **_kwargs: Any) -> str:
        error = ToolError("Server says: pr1vate")
        msg = "schema build failed"
        raise RuntimeError(msg) from error

    get_input_format = get_output_format = get_setup_format = get_secret_format = _fail
    get_config_setup_format = get_cost_format = get_select_input_format = _fail


class _DenyList(UserProfileStrategy):
    """Access backend refusing the listed setups; records every check."""

    def __init__(self, *denied: str) -> None:
        super().__init__(mission_id="", setup_id="", setup_version_id="")
        self.denied = set(denied)
        self.checks: list[tuple[str, str]] = []

    async def get_user_profile(self) -> dict[str, Any] | None:
        return None

    async def check_resource_access(
        self, resource: Literal["setup_id", "module_id", "mission_id", "storage_id", "file_id"], resource_id: str
    ) -> bool:
        self.checks.append((resource, resource_id))
        return resource_id not in self.denied


class _SetupBackend:
    """Setup service boundary: counts fetches, can be gated, failed, or emptied per setup id."""

    def __init__(self) -> None:
        self.fetches: list[dict[str, str]] = []
        self.gate: asyncio.Event | None = None
        self.error: Exception | None = None
        self.missing: set[str] = set()

    async def get_setup(self, setup_dict: dict[str, str]) -> Any:
        self.fetches.append(dict(setup_dict))
        fetch_number = len(self.fetches)
        if self.gate is not None:
            await self.gate.wait()
        if self.error is not None:
            raise self.error
        if setup_dict["setup_id"] in self.missing:
            # As GrpcSetup and DefaultSetup: a missing setup raises, get_setup never answers None.
            raise SetupNotFoundError(setup_dict["setup_id"])
        version = SetupVersionData.model_construct(
            id=f"setup_versions:{fetch_number}", setup_id=setup_dict["setup_id"], content={"fetch": fetch_number}
        )
        return SimpleNamespace(current_setup_version=version)


class _Call:
    """Request builders and the error-unwrapping call used by every class below."""

    @staticmethod
    def schema_request(request_name: str, module_id: str = MODULE_ID, *, llm_format: bool = False) -> Any:
        request = module_dto_pb2.__dict__[request_name](module_id=module_id)
        if "llm_format" in request.DESCRIPTOR.fields_by_name:
            request.llm_format = llm_format
        return request

    @staticmethod
    def config_request(
        content: dict[str, Any],
        version_content: dict[str, Any] | None = None,
        setup_id: str = "setups:9",
    ) -> module_dto_pb2.ConfigSetupModuleRequest:
        return module_dto_pb2.ConfigSetupModuleRequest(
            mission_id="missions:1",
            setup_version=setup_messages_pb2.SetupVersion(
                id="setup_versions:9",
                setup_id=setup_id,
                version="v7",
                content=json_format.ParseDict(
                    content if version_content is None else version_content, struct_pb2.Struct()
                ),
            ),
            content=json_format.ParseDict(content, struct_pb2.Struct()),
        )

    @staticmethod
    async def failure(call: Any) -> tuple[grpc.StatusCode, str]:
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await call
        return error.value.code(), error.value.details()


@pytest.fixture
async def served(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[ServedModule]:
    async with ServedModule(ProbeModule, monkeypatch) as module:
        yield module


@pytest.mark.contract
class TestSchemaRpcs:
    """Each schema RPC answers with its own ``ModuleResult`` outcome, identified by the module id."""

    @pytest.mark.parametrize("llm_format", [False, True])
    @pytest.mark.parametrize(("rpc", "request_name", "field", "builder", "_label"), SCHEMA_RPCS)
    async def test_reply_carries_the_schema_of_that_rpc_in_the_requested_form(
        self, served: ServedModule, rpc: str, request_name: str, field: str, builder: str, _label: str, llm_format: bool
    ) -> None:
        builders = {
            "get_input_format": ProbeModule.get_input_format,
            "get_output_format": ProbeModule.get_output_format,
            "get_setup_format": ProbeModule.get_setup_format,
            "get_secret_format": ProbeModule.get_secret_format,
            "get_config_setup_format": ProbeModule.get_config_setup_format,
            "get_cost_format": ProbeModule.get_cost_format,
        }
        if builder in builders:
            expected = json.loads(await builders[builder](llm_format=llm_format))
        else:
            expected = json.loads(await ProbeModule.get_select_input_format())

        response = await served.stub.__dict__[rpc](_Call.schema_request(request_name, llm_format=llm_format))

        assert response.result.WhichOneof("outcome") == field
        assert json_format.MessageToDict(response.result, preserving_proto_field_name=True) == {
            "identifier": MODULE_ID,
            field: expected,
        }

    async def test_setup_forms_differ_by_the_fields_they_are_documented_to_carry(self, served: ServedModule) -> None:
        """Runtime setup: hidden fields, no config-only ones. Config setup: the reverse. LLM form: wrapped."""
        runtime = await served.stub.GetModuleSetup(_Call.schema_request("GetModuleSetupRequest"))
        config = await served.stub.GetConfigSetupModule(_Call.schema_request("GetConfigSetupModuleRequest"))
        config_llm = await served.stub.GetConfigSetupModule(
            _Call.schema_request("GetConfigSetupModuleRequest", llm_format=True)
        )

        runtime_fields = set(runtime.result.setup_schema["properties"])
        assert {"temperature", "max_tokens", "seen_user"} <= runtime_fields
        assert "model_name" not in runtime_fields
        assert set(config.result.config_setup_schema["properties"]) == {"model_name", "temperature", "max_tokens"}
        assert set(config_llm.result.config_setup_schema) == {"json_schema", "ui_schema"}
        assert config.result.config_setup_schema["properties"]["max_tokens"]["default"] == 1024

    async def test_input_schema_offers_the_module_trigger_and_the_sdk_utility_protocols(
        self, served: ServedModule
    ) -> None:
        response = await served.stub.GetModuleInput(_Call.schema_request("GetModuleInputRequest"))

        mapping = dict(response.result.input_schema["properties"]["root"]["discriminator"]["mapping"])
        assert set(mapping) == {"probe", "healthcheck_ping", "healthcheck_services", "healthcheck_status"}
        assert "cost_limits" in response.result.input_schema["properties"]

    async def test_cost_schema_lists_every_declared_cost_under_its_key(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Two costs, one without a description and one with a rate past 2**53."""
        async with ServedModule(CostedModule, monkeypatch) as costed:
            plain = await costed.stub.GetModuleCost(_Call.schema_request("GetModuleCostRequest"))
            llm = await costed.stub.GetModuleCost(_Call.schema_request("GetModuleCostRequest", llm_format=True))

        assert json_format.MessageToDict(plain.result.cost_schema) == {
            "llm_input": {
                "name": "llm_input",
                "type": "TOKEN_INPUT",
                "description": "prompt tokens",
                "unit": "token",
                "rate": 0.25,
            },
            "search": {"name": "search", "type": "API_CALL", "description": None, "unit": "call", "rate": 2**53 + 2},
        }
        assert set(llm.result.cost_schema) == {"json_schema", "ui_schema"}
        assert plain.result.identifier == llm.result.identifier == MODULE_ID

    @pytest.mark.parametrize("llm_format", [False, True])
    async def test_module_without_costs_answers_ok_with_an_empty_cost_schema(
        self, monkeypatch: pytest.MonkeyPatch, llm_format: bool
    ) -> None:
        """No costs is a valid state, not a missing method: UNIMPLEMENTED would fail every schema read of the tool."""
        async with ServedModule(BareModule, monkeypatch) as bare:
            response = await bare.stub.GetModuleCost(
                _Call.schema_request("GetModuleCostRequest", llm_format=llm_format)
            )

        assert (response.result.identifier, json_format.MessageToDict(response.result.cost_schema)) == (MODULE_ID, {})


@pytest.mark.validation
class TestSchemaRpcRefusals:
    async def test_input_of_another_module_is_not_found(self, served: ServedModule) -> None:
        code, details = await _Call.failure(
            served.stub.GetModuleInput(_Call.schema_request("GetModuleInputRequest", "modules:other"))
        )

        assert code == grpc.StatusCode.NOT_FOUND
        assert details == "module modules:other is not served here (this module is modules:probe)"

    @pytest.mark.parametrize(
        ("module_id", "violation"),
        [
            ("", "module_id: value is required"),
            ("probe", "module_id: does not have prefix `modules:`"),
            ("modules:" + "x" * 249, "module_id: must be at most 256 characters"),
        ],
        ids=["empty", "no_prefix", "257_chars"],
    )
    @pytest.mark.parametrize(("rpc", "request_name", "_field", "_builder", "_label"), SCHEMA_RPCS)
    async def test_malformed_module_id_is_refused_before_the_servicer(
        self,
        served: ServedModule,
        rpc: str,
        request_name: str,
        _field: str,
        _builder: str,
        _label: str,
        module_id: str,
        violation: str,
    ) -> None:
        code, details = await _Call.failure(served.stub.__dict__[rpc](_Call.schema_request(request_name, module_id)))

        assert code == grpc.StatusCode.INVALID_ARGUMENT
        assert details.startswith(f"invalid {request_name}: ")
        assert violation in details.removeprefix(f"invalid {request_name}: ").split("; ")

    async def test_longest_valid_module_id_reaches_the_servicer(self, served: ServedModule) -> None:
        """256 characters pass the validation: the refusal that follows is the servicer's own NOT_FOUND."""
        longest = "modules:" + "x" * 248

        code, details = await _Call.failure(
            served.stub.GetModuleInput(_Call.schema_request("GetModuleInputRequest", longest))
        )

        assert code == grpc.StatusCode.NOT_FOUND
        assert longest in details

    @pytest.mark.parametrize(
        ("rpc", "request_name", "detail"),
        [
            ("GetModuleInput", "GetModuleInputRequest", "BareModule' class does not define an 'input_format'."),
            ("GetModuleOutput", "GetModuleOutputRequest", "'BareModule' class does not define an 'output_format'."),
            ("GetModuleSecret", "GetModuleSecretRequest", "BareModule' class does not define a 'secret_format'."),
            ("GetModuleSetup", "GetModuleSetupRequest", "'BareModule' class does not define a 'setup_format'."),
            (
                "GetConfigSetupModule",
                "GetConfigSetupModuleRequest",
                "'BareModule' class does not define a 'setup_format'.",
            ),
        ],
    )
    async def test_module_without_the_format_is_unimplemented(
        self, monkeypatch: pytest.MonkeyPatch, rpc: str, request_name: str, detail: str
    ) -> None:
        async with ServedModule(BareModule, monkeypatch) as bare:
            code, details = await _Call.failure(bare.stub.__dict__[rpc](_Call.schema_request(request_name)))

        assert code == grpc.StatusCode.UNIMPLEMENTED
        assert details.endswith(detail)

    @pytest.mark.parametrize(("rpc", "request_name", "_field", "_builder", "label"), SCHEMA_RPCS)
    async def test_failing_schema_builder_is_internal_and_names_the_schema(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        rpc: str,
        request_name: str,
        _field: str,
        _builder: str,
        label: str,
    ) -> None:
        with caplog.at_level("INFO", logger="digitalkin"):
            async with ServedModule(BrokenSchemaModule, monkeypatch) as broken:
                code, details = await _Call.failure(broken.stub.__dict__[rpc](_Call.schema_request(request_name)))

        assert code == grpc.StatusCode.INTERNAL
        assert details == f"Failed to get {label}: schema build failed"
        assert f"Failed to get the {label} of module BrokenSchemaModule" in caplog.text
        assert "RuntimeError: schema build failed" in caplog.text
        assert "pr1vate" not in caplog.text


@pytest.mark.lifecycle
class TestConfigSetupModule:
    """The real config-setup pipeline: validate, run the module, cache, fan out, answer."""

    async def test_answer_is_the_setup_the_module_produced(self, served: ServedModule) -> None:
        """The module doubles ``max_tokens`` past 2**53 and reads a request header; config-only fields are gone."""
        response = await served.stub.ConfigSetupModule(
            _Call.config_request({"model_name": "gpt", "temperature": 0.1, "max_tokens": 2**52 + 1}),
            metadata=(("x-user", "u-42"),),
        )

        result = response.result
        assert result.WhichOneof("outcome") == "setup_version"
        assert result.identifier == "setup_versions:9"
        assert (result.setup_version.id, result.setup_version.setup_id, result.setup_version.version) == (
            "setup_versions:9",
            "setups:9",
            "v7",
        )
        assert json_format.MessageToDict(result.setup_version.content) == {
            "temperature": 0.1,
            "max_tokens": 2**53 + 2,
            "seen_user": "u-42",
        }

    async def test_configured_setup_replaces_the_cached_one_and_drops_that_setup_tools_only(
        self, served: ServedModule
    ) -> None:
        servicer = served.servicer
        stale = SetupVersionData.model_construct(id="setup_versions:old", setup_id="setups:9", content={"old": True})
        other = SetupVersionData.model_construct(id="setup_versions:o", setup_id="setups:other", content={})
        servicer._cache_setup("setups:9", stale)
        servicer._cache_setup("setups:other", other)
        servicer.set_tool_cache("setups:9", "stale tools")
        servicer.set_tool_cache("setups:other", "other tools")

        await served.stub.ConfigSetupModule(_Call.config_request({"model_name": "gpt", "max_tokens": 10}))

        resolved = await servicer.resolve_setup("setups:9", "missions:1")
        assert (resolved.id, resolved.setup_id) == ("setup_versions:9", "setups:9")
        assert resolved.content == {"temperature": 0.5, "max_tokens": 20, "seen_user": ""}
        assert await servicer.resolve_setup("setups:other", "missions:1") is other
        assert servicer.get_tool_cache("setups:9") is None
        assert servicer.get_tool_cache("setups:other") == "other tools"

    async def test_peers_are_told_to_invalidate_setup_then_tools_for_that_setup(self, served: ServedModule) -> None:
        """``published_at_ns`` is the wall-clock publish time a peer measures the fan-out latency from."""
        before = time.time_ns()
        await served.stub.ConfigSetupModule(_Call.config_request({"model_name": "gpt"}, setup_id="setups:fanout"))
        after = time.time_ns()

        (first_channel, first), (second_channel, second) = served.redis.published
        assert (first_channel, second_channel) == ("signal_ch:_global_", "signal_ch:_global_")
        assert first == {
            "action": "invalidate_setup",
            "setup_id": "setups:fanout",
            "published_at_ns": first["published_at_ns"],
            "origin": SharedRedisListener.PROCESS_ID,
        }
        assert second == {**first, "action": "invalidate_tools"}
        assert isinstance(first["published_at_ns"], int)
        assert before <= first["published_at_ns"] <= after

    async def test_fan_out_failure_does_not_fail_the_configuration(self, served: ServedModule) -> None:
        served.redis.fail = True

        response = await served.stub.ConfigSetupModule(_Call.config_request({"model_name": "gpt", "max_tokens": 3}))

        assert response.result.setup_version.content["max_tokens"] == 6
        assert (await served.servicer.resolve_setup("setups:9", "missions:1")).content["max_tokens"] == 6

    async def test_module_failure_is_internal_and_leaves_nothing_cached_or_running(self, served: ServedModule) -> None:
        servicer = served.servicer
        servicer._cache_setup("setups:9", SetupVersionData.model_construct(id="old", setup_id="setups:9", content={}))
        servicer.set_tool_cache("setups:9", "tools")

        code, details = await _Call.failure(
            served.stub.ConfigSetupModule(_Call.config_request({"model_name": "explode"}))
        )

        assert code == grpc.StatusCode.INTERNAL
        assert details == "config setup failed: tool unreachable"
        assert "setups:9" not in servicer._setup_cache
        assert servicer.get_tool_cache("setups:9") == "tools"
        assert served.redis.published == []
        assert servicer.job_manager._config_sessions == {}

    async def test_module_that_does_not_answer_in_time_is_deadline_exceeded(
        self, served: ServedModule, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_JOB_MANAGER_CONFIG_SETUP_TIMEOUT", "0.3")
        get_job_manager_settings.cache_clear()

        code, details = await _Call.failure(
            served.stub.ConfigSetupModule(_Call.config_request({"model_name": "hang"}), timeout=3)
        )

        assert code == grpc.StatusCode.DEADLINE_EXCEEDED
        assert "did not respond within 0.3 seconds" in details
        assert served.servicer.job_manager._config_sessions == {}

    async def test_setup_model_with_a_field_named_code_is_configured(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async with ServedModule(CodeFieldModule, monkeypatch) as coded:
            response = await coded.stub.ConfigSetupModule(_Call.config_request({"code": "SUMMER24", "label": "promo"}))

        assert json_format.MessageToDict(response.result.setup_version.content) == {
            "code": "SUMMER24",
            "label": "promo",
        }


@pytest.mark.validation
class TestConfigSetupRefusals:
    @pytest.mark.parametrize(
        ("content", "version_content", "fields"),
        [
            ({"temperature": "hot", "max_tokens": {"a": 1}}, {}, "temperature, max_tokens"),
            ({"max_tokens": 5}, {"model_name": ["not", "a", "string"]}, "model_name"),
            ({"max_tokens": 1.5}, {}, "max_tokens"),
            ({"max_tokens": 5}, {"model_name": None}, "model_name"),
        ],
        ids=["request_content", "setup_version_content", "fractional_int", "setup_version_null_config_field"],
    )
    async def test_content_not_matching_the_setup_model_names_its_fields(
        self, served: ServedModule, content: dict[str, Any], version_content: dict[str, Any], fields: str
    ) -> None:
        code, details = await _Call.failure(
            served.stub.ConfigSetupModule(_Call.config_request(content, version_content))
        )

        assert code == grpc.StatusCode.INVALID_ARGUMENT
        assert details == (
            f"setup version setup_versions:9 does not match the module's setup model (missing/invalid: {fields})"
        )
        assert served.servicer.job_manager._config_sessions == {}
        assert served.redis.published == []

    async def test_request_without_a_setup_version_is_refused_by_validation(self, served: ServedModule) -> None:
        request = module_dto_pb2.ConfigSetupModuleRequest(
            mission_id="missions:1", content=json_format.ParseDict({"model_name": "gpt"}, struct_pb2.Struct())
        )

        code, details = await _Call.failure(served.stub.ConfigSetupModule(request))

        assert code == grpc.StatusCode.INVALID_ARGUMENT
        assert details == "invalid ConfigSetupModuleRequest: setup_version: value is required"


@pytest.mark.security
class TestConfigSetupAccess:
    async def test_denied_setup_is_refused_before_anything_is_touched(self, served: ServedModule) -> None:
        servicer = served.servicer
        servicer.user_profile = _DenyList("setups:9")
        cached = SetupVersionData.model_construct(id="setup_versions:kept", setup_id="setups:9", content={})
        servicer._cache_setup("setups:9", cached)

        code, details = await _Call.failure(
            served.stub.ConfigSetupModule(_Call.config_request({"model_name": "explode"}))
        )

        assert code == grpc.StatusCode.PERMISSION_DENIED
        assert details == "access denied to setup setups:9"
        assert servicer.user_profile.checks == [("setup_id", "setups:9")]
        assert servicer._setup_cache["setups:9"][1] is cached
        assert served.redis.published == []

    async def test_access_is_checked_on_the_setup_being_configured_not_on_a_neighbour(
        self, served: ServedModule
    ) -> None:
        served.servicer.user_profile = _DenyList("setups:someone-else")

        response = await served.stub.ConfigSetupModule(_Call.config_request({"model_name": "gpt"}))

        assert response.result.identifier == "setup_versions:9"
        assert served.servicer.user_profile.checks == [("setup_id", "setups:9")]


@pytest.mark.security
class TestConfigSetupFailureText:
    """A config-setup failure reaches the caller as text, so it goes through ``ToolError.redact``.

    Every other module failure text is redacted (changelog 1.0.7): a library error quoting a URL key or a
    bearer token must not hand the credential to whoever called ``ConfigSetupModule``.
    """

    async def test_module_failure_text_carries_no_credential(self, served: ServedModule) -> None:
        code, details = await _Call.failure(served.stub.ConfigSetupModule(_Call.config_request({"model_name": "leak"})))

        assert code == grpc.StatusCode.INTERNAL
        assert details.startswith("config setup failed: ")
        assert "https://api.example.com/v1/models" in details
        assert "sk-live-4242" not in details
        assert "tok-9f8e7d" not in details

    async def test_start_failure_text_carries_no_credential(
        self, served: ServedModule, caplog: pytest.LogCaptureFixture
    ) -> None:
        served.servicer.job_manager = _ScriptedJobs(
            start_error=RuntimeError(
                "cannot reach redis://default:s3cr3t-pass@cache.internal:6379/0 (Authorization: Bearer tok-9f8e7d)"
            )
        )

        code, details = await _Call.failure(served.stub.ConfigSetupModule(_Call.config_request({"model_name": "gpt"})))

        assert code == grpc.StatusCode.INTERNAL
        assert details.startswith("module failed to start config setup: cannot reach redis://")
        assert "Failed to start the configuration of setup" in caplog.text
        for text in (details, caplog.text):
            assert "s3cr3t-pass" not in text
            assert "tok-9f8e7d" not in text


@pytest.mark.regression
class TestConfigSetupFailureLog:
    """A failed configuration is one error line with its setup and job, never the module's message."""

    async def test_a_module_that_raises_also_logs_its_traceback(
        self, served: ServedModule, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level("DEBUG", logger="digitalkin"):
            await _Call.failure(served.stub.ConfigSetupModule(_Call.config_request({"model_name": "leak"})))

        raised, answered = [record for record in caplog.records if record.levelno >= logging.WARNING]
        assert raised.getMessage().startswith("Configuration of a setup by module ")
        assert raised.exc_info is not None
        assert answered.getMessage().startswith("Configuration of setup setups:")
        assert answered.getMessage().endswith(": [INTERNAL]")
        assert answered.exc_info is None
        assert "tok-9f8e7d" not in caplog.text

    @pytest.mark.parametrize("code", ["DEADLINE_EXCEEDED", "INTERNAL"])
    async def test_a_failure_answered_without_raising_is_logged_by_the_servicer(
        self, served: ServedModule, caplog: pytest.LogCaptureFixture, code: str
    ) -> None:
        served.servicer.job_manager = _ScriptedJobs(ModuleCodeModel(code=code, message="Server says: pr1vate"))

        with caplog.at_level("INFO", logger="digitalkin"):
            await _Call.failure(served.stub.ConfigSetupModule(_Call.config_request({"model_name": "gpt"})))

        (record,) = [record for record in caplog.records if record.levelno >= logging.WARNING]
        assert record.levelno == logging.ERROR
        assert record.getMessage() == f"Configuration of setup setups:9 failed in job job-1: [{code}]"
        assert "pr1vate" not in caplog.text


class _ScriptedJobs:
    """Job manager boundary for the status mapping: answers a prepared job outcome."""

    def __init__(self, outcome: Any = None, start_error: Exception | None = None) -> None:
        self.outcome = outcome
        self.start_error = start_error
        self.started: list[tuple[Any, ...]] = []
        self.tasks: dict[str, Any] = {}

    async def create_config_setup_instance_job(
        self,
        config_setup_data: Any,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        request_metadata: Any = None,
    ) -> str:
        if self.start_error is not None:
            raise self.start_error
        self.started.append((config_setup_data.model_dump(), mission_id, setup_id, setup_version_id, request_metadata))
        return "job-1"

    async def generate_config_setup_module_response(self, job_id: str) -> Any:
        assert job_id == "job-1"
        return self.outcome


@pytest.mark.contract
class TestFailedJobStatus:
    """A failed job names its gRPC status (with or without the ``StatusCode.`` prefix); a free code is INTERNAL."""

    @pytest.mark.parametrize("as_dict", [False, True], ids=["model", "queue_dict"])
    @pytest.mark.parametrize(
        ("code", "message", "status", "details"),
        [
            ("StatusCode.DEADLINE_EXCEEDED", "too slow", grpc.StatusCode.DEADLINE_EXCEEDED, "too slow"),
            ("StatusCode.NOT_FOUND", "Module job-1 not found", grpc.StatusCode.NOT_FOUND, "Module job-1 not found"),
            ("INVALID_ARGUMENT", "bad", grpc.StatusCode.INVALID_ARGUMENT, "bad"),
            ("PERMISSION_DENIED", "no", grpc.StatusCode.PERMISSION_DENIED, "no"),
            ("INTERNAL", "config setup failed: x", grpc.StatusCode.INTERNAL, "config setup failed: x"),
            ("MODULE_FAILED", "tool unreachable", grpc.StatusCode.INTERNAL, "tool unreachable"),
            ("not_found", "lowercase is a free code", grpc.StatusCode.INTERNAL, "lowercase is a free code"),
            ("OK", "a failure cannot be OK", grpc.StatusCode.INTERNAL, "a failure cannot be OK"),
            ("StatusCode.OK", "nor prefixed OK", grpc.StatusCode.INTERNAL, "nor prefixed OK"),
            ("UNAVAILABLE", None, grpc.StatusCode.UNAVAILABLE, "Config setup failed"),
            ("MODULE_FAILED", "", grpc.StatusCode.INTERNAL, "Config setup failed"),
        ],
    )
    async def test_abort_status_and_message(
        self,
        served: ServedModule,
        code: str,
        message: str | None,
        status: grpc.StatusCode,
        details: str,
        as_dict: bool,
    ) -> None:
        outcome = ModuleCodeModel(code=code, message=message)
        jobs = _ScriptedJobs(outcome.model_dump(mode="json") if as_dict else outcome)
        served.servicer.job_manager = jobs

        assert await _Call.failure(served.stub.ConfigSetupModule(_Call.config_request({"model_name": "gpt"}))) == (
            status,
            details,
        )
        assert "setups:9" not in served.servicer._setup_cache
        assert served.redis.published == []

    async def test_job_that_cannot_start_is_internal_and_is_never_awaited(self, served: ServedModule) -> None:
        jobs = _ScriptedJobs(start_error=RuntimeError("no free slot"))
        served.servicer.job_manager = jobs

        code, details = await _Call.failure(served.stub.ConfigSetupModule(_Call.config_request({"model_name": "gpt"})))

        assert (code, details) == (grpc.StatusCode.INTERNAL, "module failed to start config setup: no free slot")
        assert served.redis.published == []

    async def test_job_receives_the_request_content_the_ids_and_the_caller_headers(self, served: ServedModule) -> None:
        """The job runs on ``content``, not on ``setup_version.content``; ids are not swapped."""
        jobs = _ScriptedJobs({"temperature": 0.25})
        served.servicer.job_manager = jobs

        response = await served.stub.ConfigSetupModule(
            _Call.config_request({"model_name": "from-content", "max_tokens": 7}, {"model_name": "from-version"}),
            metadata=(("x-user", "u-42"), ("x-mission-id", "missions:header")),
        )

        ((config, mission_id, setup_id, setup_version_id, headers),) = jobs.started
        assert (config["model_name"], config["max_tokens"]) == ("from-content", 7)
        assert (mission_id, setup_id, setup_version_id) == ("missions:1", "setups:9", "setup_versions:9")
        assert (headers["x-user"], headers["x-mission-id"]) == ("u-42", "missions:header")
        assert json_format.MessageToDict(response.result.setup_version.content) == {"temperature": 0.25}


class _Clock:
    """Stands in for ``time`` inside ``module_servicer``."""

    def __init__(self) -> None:
        self.now = 1_000.0

    def monotonic(self) -> float:
        return self.now

    def time_ns(self) -> int:
        return int(self.now * 1e9)


@pytest.fixture
def resolving(served: ServedModule, monkeypatch: pytest.MonkeyPatch) -> tuple[Any, _SetupBackend, _DenyList, _Clock]:
    """The served servicer with a counting setup backend, an access backend and a controlled clock."""
    backend, access, clock = _SetupBackend(), _DenyList(), _Clock()
    served.servicer.setup = backend
    served.servicer.user_profile = access
    monkeypatch.setattr(module_servicer_module, "time", clock)
    return served.servicer, backend, access, clock


@pytest.mark.security
class TestResolveSetupAccess:
    async def test_denied_setup_is_never_fetched(self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock]) -> None:
        servicer, backend, access, _ = resolving
        access.denied = {"setups:x"}

        with pytest.raises(PermissionDeniedError, match=r"^access denied to setup setups:x$"):
            await servicer.resolve_setup("setups:x", "missions:m")

        assert access.checks == [("setup_id", "setups:x")]
        assert backend.fetches == []

    async def test_cached_setup_is_still_refused_once_access_is_revoked(
        self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock]
    ) -> None:
        """The cache is shared by every caller of the process: the access check runs before the cache hit."""
        servicer, backend, access, _ = resolving
        await servicer.resolve_setup("setups:a", "missions:owner")
        await servicer.resolve_setup("setups:b", "missions:owner")

        access.denied = {"setups:a"}

        with pytest.raises(PermissionDeniedError):
            await servicer.resolve_setup("setups:a", "missions:intruder")
        assert (await servicer.resolve_setup("setups:b", "missions:intruder")).setup_id == "setups:b"
        assert [fetch["setup_id"] for fetch in backend.fetches] == ["setups:a", "setups:b"]
        assert access.checks[-2:] == [("setup_id", "setups:a"), ("setup_id", "setups:b")]

    async def test_caller_joining_a_fetch_in_flight_is_checked_too(
        self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock]
    ) -> None:
        servicer, backend, access, _ = resolving
        backend.gate = asyncio.Event()
        leader = asyncio.create_task(servicer.resolve_setup("setups:a", "missions:owner"))
        while not backend.fetches:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0)

        access.denied = {"setups:a"}
        with pytest.raises(PermissionDeniedError):
            await servicer.resolve_setup("setups:a", "missions:intruder")

        backend.gate.set()
        assert (await leader).setup_id == "setups:a"


@pytest.mark.unit
class TestResolveSetupCache:
    async def test_hit_within_ttl_and_refetch_exactly_at_ttl(
        self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        servicer, backend, _, clock = resolving
        monkeypatch.setenv("DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_TTL", "60")
        get_module_servicer_settings.cache_clear()
        first = await servicer.resolve_setup("setups:a", "missions:1")

        clock.now += 59.999
        assert await servicer.resolve_setup("setups:a", "missions:2") is first
        clock.now += 0.001
        second = await servicer.resolve_setup("setups:a", "missions:3")

        assert backend.fetches == [
            {"setup_id": "setups:a", "mission_id": "missions:1"},
            {"setup_id": "setups:a", "mission_id": "missions:3"},
        ]
        assert (first.content, second.content) == ({"fetch": 1}, {"fetch": 2})

    async def test_a_hit_does_not_extend_the_ttl(
        self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        servicer, backend, _, clock = resolving
        monkeypatch.setenv("DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_TTL", "60")
        get_module_servicer_settings.cache_clear()
        await servicer.resolve_setup("setups:a", "missions:1")

        clock.now += 40
        await servicer.resolve_setup("setups:a", "missions:1")
        clock.now += 20
        await servicer.resolve_setup("setups:a", "missions:1")

        assert len(backend.fetches) == 2

    async def test_full_cache_evicts_the_oldest_setup_only(
        self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        servicer, backend, _, _ = resolving
        monkeypatch.setenv("DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_MAX", "2")
        get_module_servicer_settings.cache_clear()
        for setup_id in ("setups:a", "setups:b", "setups:c"):
            await servicer.resolve_setup(setup_id, "missions:1")

        await servicer.resolve_setup("setups:b", "missions:1")
        await servicer.resolve_setup("setups:c", "missions:1")
        assert len(backend.fetches) == 3

        await servicer.resolve_setup("setups:a", "missions:1")
        assert [fetch["setup_id"] for fetch in backend.fetches] == ["setups:a", "setups:b", "setups:c", "setups:a"]

    async def test_unknown_setup_is_a_lookup_error_and_is_asked_again_next_time(
        self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock]
    ) -> None:
        servicer, backend, _, _ = resolving
        backend.missing = {"setups:ghost"}

        for _ in range(2):
            with pytest.raises(LookupError) as error:
                await servicer.resolve_setup("setups:ghost", "missions:1")
            assert error.value.args == ("setups:ghost",)

        backend.missing = set()
        assert (await servicer.resolve_setup("setups:ghost", "missions:1")).content == {"fetch": 3}

    async def test_invalidate_setup_cache_forces_a_refetch_of_every_setup(
        self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock]
    ) -> None:
        servicer, backend, _, _ = resolving
        for setup_id in ("setups:a", "setups:b"):
            await servicer.resolve_setup(setup_id, "missions:1")

        servicer.invalidate_setup_cache()
        for setup_id in ("setups:a", "setups:b"):
            await servicer.resolve_setup(setup_id, "missions:1")

        assert len(backend.fetches) == 4


@pytest.mark.concurrency
class TestResolveSetupCoalescing:
    async def test_concurrent_cold_callers_share_one_fetch_per_setup(
        self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock]
    ) -> None:
        servicer, backend, access, _ = resolving
        backend.gate = asyncio.Event()
        callers = [
            asyncio.create_task(servicer.resolve_setup(f"setups:{'ab'[i % 2]}", f"missions:{i}")) for i in range(8)
        ]
        while len(access.checks) < 8:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0)
        await asyncio.sleep(0.01)

        backend.gate.set()
        results = await asyncio.gather(*callers)

        assert sorted(fetch["setup_id"] for fetch in backend.fetches) == ["setups:a", "setups:b"]
        assert len({id(r) for r in results}) == 2
        assert [r.setup_id for r in results] == ["setups:a", "setups:b"] * 4

    async def test_failed_fetch_reaches_every_waiter_and_the_next_call_fetches_again(
        self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock]
    ) -> None:
        servicer, backend, access, _ = resolving
        backend.gate, backend.error = asyncio.Event(), ConnectionError("setup service down")
        callers = [asyncio.create_task(servicer.resolve_setup("setups:a", "missions:1")) for _ in range(3)]
        while len(access.checks) < 3:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0)
        await asyncio.sleep(0.01)

        backend.gate.set()
        outcomes = await asyncio.gather(*callers, return_exceptions=True)

        assert [type(o) for o in outcomes] == [ConnectionError] * 3
        assert len(backend.fetches) == 1
        backend.error = None
        assert (await servicer.resolve_setup("setups:a", "missions:1")).content == {"fetch": 2}

    async def test_cancelling_the_fetching_caller_does_not_cancel_the_callers_waiting_on_it(
        self, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock]
    ) -> None:
        servicer, backend, access, _ = resolving
        backend.gate = asyncio.Event()
        leader = asyncio.create_task(servicer.resolve_setup("setups:a", "missions:cancelled"))
        while not backend.fetches:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0)
        waiter = asyncio.create_task(servicer.resolve_setup("setups:a", "missions:bystander"))
        while len(access.checks) < 2:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0)
        await asyncio.sleep(0.01)

        leader.cancel()
        backend.gate.set()
        outcome = (await asyncio.gather(waiter, return_exceptions=True))[0]

        assert not isinstance(outcome, BaseException), f"bystander got {outcome!r}"
        assert outcome.setup_id == "setups:a"

    async def test_fetch_in_flight_during_a_configuration_does_not_replace_the_configured_setup(
        self, served: ServedModule, resolving: tuple[Any, _SetupBackend, _DenyList, _Clock]
    ) -> None:
        """ConfigSetupModule drops the cached setup "so concurrent/subsequent starts refetch the reconfigured version"."""
        servicer, backend, _, _ = resolving
        backend.gate = asyncio.Event()
        before = asyncio.create_task(servicer.resolve_setup("setups:9", "missions:before"))
        while not backend.fetches:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0)

        await served.stub.ConfigSetupModule(_Call.config_request({"model_name": "gpt", "max_tokens": 10}))
        backend.gate.set()
        assert (await before).content == {"fetch": 1}

        after = await servicer.resolve_setup("setups:9", "missions:after")
        assert (after.id, after.content.get("max_tokens")) == ("setup_versions:9", 20)

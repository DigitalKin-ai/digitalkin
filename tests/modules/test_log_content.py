"""What the module layer logs: identities, types and sizes, never what a user, a model or a server wrote.

``pr1vate`` stands for content. Each test also reads the identity the line must hold, so an empty log is no pass.
"""

import asyncio
import contextlib
import gzip
import io
import logging
import socket
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Annotated, Any

import httpx
import pytest
from pydantic import Field, TypeAdapter

from digitalkin.core.job_manager.single_job_manager import SingleJobManager
from digitalkin.logger import logger
from digitalkin.models.module.module import ModuleCodeModel
from digitalkin.models.module.setup_types import SetupModel
from digitalkin.models.module.tool_cache import ToolModuleInfo
from digitalkin.models.module.tool_reference import ToolReference, ToolSelection, tool_reference_input
from digitalkin.models.module.utility import StreamErrorOutput, StreamFrame
from digitalkin.modules.tool_error import ToolError
from digitalkin.modules.tool_http import ToolHttpClient
from digitalkin.utils.dynamic_schema import Dynamic
from tests.modules._test_base_module import LcHarness, LcSetup, LcSink
from tests.modules.tool_slice_support import InMemoryRegistry, SchemaCommunication
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.comp_modules, pytest.mark.unit, pytest.mark.security]


@pytest.fixture
def logged() -> Iterator[io.StringIO]:
    """Everything the SDK logger renders at debug, tracebacks included, but for the lines that show content on purpose.

    Yields:
        The rendered lines, ``LEVEL message``.
    """
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.addFilter(WrittenLog.hides_content)
    handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
    previous = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    yield stream
    logger.removeHandler(handler)
    logger.setLevel(previous)


class TestToolHttp:
    """The request is named by service, method and path; the server's answer goes to the agent only."""

    @staticmethod
    def _client(answer: httpx.Response | Exception, retries: int = 0) -> ToolHttpClient:
        def respond(request: httpx.Request) -> httpx.Response:
            if isinstance(answer, Exception):
                raise answer
            return answer

        return ToolHttpClient(
            "PubMed", retries=retries, max_retry_wait_s=0.0, http2=False, transport=httpx.MockTransport(respond)
        )

    @staticmethod
    def _at(logged: io.StringIO, level: str) -> list[str]:
        return [line for line in logged.getvalue().splitlines() if line.startswith(level)]

    @pytest.mark.parametrize("status", [401, 404, 500])
    async def test_an_error_body_reaches_the_agent_and_not_the_log(self, logged: io.StringIO, status: int) -> None:
        client = self._client(httpx.Response(status, text="no record named pr1vate"))

        with pytest.raises(ToolError, match="no record named pr1vate") as raised:
            await client.request("GET", "https://api.x/v1/search?q=pr1vate")

        assert raised.value.message.startswith(f"PubMed GET /v1/search: HTTP {status}")
        assert f"PubMed GET api.x/v1/search: HTTP {status}" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    @pytest.mark.parametrize(
        ("method", "answer", "cause", "attempts"),
        [
            ("GET", httpx.Response(401, text="pr1vate"), "HTTP 401", 1),
            ("GET", httpx.Response(500, text="pr1vate"), "HTTP 500", 1),
            ("GET", httpx.Response(503, text="pr1vate"), "HTTP 503", 3),
            ("GET", httpx.ConnectError("pr1vate"), "ConnectError", 3),
            ("POST", httpx.ReadTimeout("pr1vate"), "ReadTimeout", 1),
        ],
        ids=["401", "500", "503-resent", "connect-resent", "post-timeout"],
    )
    async def test_a_failure_the_trigger_swallows_is_one_warning(
        self, logged: io.StringIO, method: str, answer: httpx.Response | Exception, cause: str, attempts: int
    ) -> None:
        with contextlib.suppress(ToolError):
            await self._client(answer, retries=2).request(method, "https://api.x/v1/search?q=pr1vate")

        assert self._at(logged, "WARNING") == [
            f"WARNING Request failed: PubMed {method} api.x/v1/search: {cause} (attempt {attempts})"
        ]
        assert sum("resend" in line for line in self._at(logged, "DEBUG")) == attempts - 1
        assert "pr1vate" not in logged.getvalue()

    async def test_a_hop_that_does_not_answer_is_the_one_named(self, logged: io.StringIO) -> None:
        def respond(request: httpx.Request) -> httpx.Response:
            if request.url.host == "api.x":
                return httpx.Response(303, headers={"location": "https://files.y/export?k=pr1vate"})
            msg = "pr1vate"
            raise httpx.ConnectError(msg)

        client = ToolHttpClient("PubMed", http2=False, transport=httpx.MockTransport(respond))

        with contextlib.suppress(ToolError):
            await client.request("POST", "https://api.x/v1/search")

        assert self._at(logged, "WARNING") == [
            "WARNING Request failed: PubMed GET files.y/export: ConnectError (attempt 1)"
        ]
        assert "pr1vate" not in logged.getvalue()

    async def test_a_missing_resource_is_no_warning(self, logged: io.StringIO) -> None:
        with contextlib.suppress(ToolError):
            await self._client(httpx.Response(404)).request("GET", "https://api.x/v1/items/42")

        assert self._at(logged, "WARNING") == []
        assert "Request failed: PubMed GET api.x/v1/items/42: HTTP 404 (attempt 1)" in logged.getvalue()

    @pytest.mark.parametrize(
        ("answer", "cause"),
        [
            (httpx.Response(200, text="<p>pr1vate</p>"), "a non-JSON body of 14 bytes"),
            (httpx.Response(200, text="pr1vate" * 20), "an answer larger than 100 bytes"),
            (httpx.Response(302, headers={"location": "https://api.x/v1/search?pr1vate"}), "more than 5 redirects"),
            (
                httpx.Response(200, headers={"content-encoding": "gzip"}, content=gzip.compress(b"pr1vate")),
                "an encoded body although identity was asked",
            ),
        ],
        ids=["not-json", "too-large", "redirects", "encoded"],
    )
    async def test_an_answer_that_cannot_be_used_is_one_warning(
        self, logged: io.StringIO, answer: httpx.Response, cause: str
    ) -> None:
        client = self._client(answer)
        client.max_bytes = 100

        with contextlib.suppress(ToolError):
            await client.get_json("https://api.x/v1/search")

        assert self._at(logged, "WARNING") == [f"WARNING Request failed: PubMed GET api.x/v1/search: {cause}"]
        assert "pr1vate" not in logged.getvalue()


    @pytest.mark.parametrize(
        ("url", "error", "line"),
        [
            ("ftp://api.x/pr1vate", None, "URL refused for Web: only http and https URLs with a host are fetched"),
            ("https://api.x/pr1vate", socket.gaierror("pr1vate"), "Host api.x refused for Web: it does not resolve"),
            (
                "https://api.x/pr1vate",
                UnicodeError("pr1vate"),
                "Host api.x refused for Web: it cannot be encoded for DNS",
            ),
        ],
        ids=["scheme", "dns", "encoding"],
    )
    async def test_a_url_the_guard_refuses_is_one_warning(
        self, logged: io.StringIO, monkeypatch: pytest.MonkeyPatch, url: str, error: Exception | None, line: str
    ) -> None:
        async def refuses(*_: Any, **__: Any) -> Any:
            assert error is not None
            raise error

        monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", refuses)

        with contextlib.suppress(ToolError):
            await ToolHttpClient("Web", http2=False, ssrf_guard=True).request("GET", url)

        assert self._at(logged, "WARNING") == [f"WARNING {line}"]
        assert "pr1vate" not in logged.getvalue()


class TestToolErrorOfAModule:
    """The message of a ToolError goes to the agent only; the log tells its type and where it was raised."""

    class QuotaError(ToolError):
        """A ToolError of a module."""

    @pytest.mark.parametrize("error_cls", [ToolError, QuotaError])
    @pytest.mark.parametrize("step", ["run", "initialize"])
    async def test_the_log_tells_where_it_was_raised(
        self, logged: io.StringIO, step: str, error_cls: type[ToolError]
    ) -> None:
        def fails(*_: Any) -> None:
            msg = "HTTP 500. Server says: pr1vate"
            raise error_cls(msg, retryable=True)

        module_cls = (
            LcHarness.module_cls(handlers={"lc_beta": fails})
            if step == "run"
            else LcHarness.module_cls(initialize=fails)
        )
        sink = LcSink()

        await LcHarness.instance(module_cls).start(
            module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), sink
        )

        assert sink.sent[0].message == "HTTP 500. Server says: pr1vate"
        line = fails.__code__.co_firstlineno + 2
        assert (
            f"failed: {error_cls.__name__} raised at {__file__}:{line} in {fails.__qualname__} (retryable True)"
            in logged.getvalue()
        )
        assert "pr1vate" not in logged.getvalue()

    async def test_the_type_of_its_cause_is_told(self, logged: io.StringIO) -> None:
        def fails(*_: Any) -> None:
            cause, msg = ValueError("pr1vate"), "Server says: pr1vate"
            raise ToolError(msg) from cause

        module_cls = LcHarness.module_cls(handlers={"lc_beta": fails})

        await LcHarness.instance(module_cls).start(
            module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), LcSink()
        )

        assert f" in {fails.__qualname__} (retryable None, caused by ValueError)" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    async def test_a_tool_error_behind_another_error(self, logged: io.StringIO) -> None:
        def fails(*_: Any) -> None:
            msg = "Server says: pr1vate"
            try:
                raise self.QuotaError(msg)
            except ToolError as error:
                wrapped = "search unavailable"
                raise RuntimeError(wrapped) from error

        module_cls = LcHarness.module_cls(handlers={"lc_beta": fails})

        await LcHarness.instance(module_cls).start(
            module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), LcSink()
        )

        assert "RuntimeError: search unavailable" in logged.getvalue()
        assert "QuotaError" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    async def test_a_tool_error_of_a_configuration(self, logged: io.StringIO) -> None:
        class Configured(LcHarness.module_cls()):  # type: ignore[misc]
            async def run_config_setup(self, context: Any, config_setup_data: Any) -> Any:
                msg = "Server says: pr1vate"
                raise ToolError(msg)

        sink = LcSink()

        await LcHarness.instance(Configured).start_config_setup(LcSetup(), sink)

        assert sink.sent[0].message == "config setup failed: Server says: pr1vate"
        assert ", in run_config_setup\n" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()


class TestFailureChains:
    """An error raised while another is handled prints it too: no ToolError message through that chain either."""

    @pytest.mark.parametrize(
        ("step", "refused", "line"),
        [
            ("run", ModuleCodeModel, "Failure of module lifecycle_module could not be sent to the client"),
            ("initialize", "stream.end", "Stream of module lifecycle_module could not be ended"),
            ("cleanup", None, "Cleanup of module lifecycle_module failed"),
            ("flush", None, "File history of module lifecycle_module could not be flushed"),
            ("cost", None, "Pending costs of module lifecycle_module could not be sent"),
        ],
    )
    async def test_a_failure_of_the_end_of_a_run(
        self, logged: io.StringIO, step: str, refused: type | str | None, line: str
    ) -> None:
        async def fails(*_: Any) -> None:
            msg = "Server says: pr1vate"
            raise ToolError(msg)

        hooks: dict[str, Any] = {"handlers": {"lc_beta": fails}} if step == "run" else {step: fails}
        module_cls = LcHarness.module_cls(**({} if step == "cost" else hooks))
        module = LcHarness.instance(module_cls)
        if step == "cost":
            module.context.cost.flush = fails

        await module.start(
            module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), LcSink(refuse=refused)
        )

        assert line in logged.getvalue()
        assert "Traceback" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    async def test_the_recovery_of_costs(self, logged: io.StringIO) -> None:
        def fails(*_: Any) -> None:
            msg = "Server says: pr1vate"
            raise ToolError(msg)

        manager = SimpleNamespace(
            module_class=SimpleNamespace(services_config=SimpleNamespace(init_strategy=fails)), _outbox=None
        )

        await SingleJobManager._recover_costs(manager)  # type: ignore[arg-type]

        assert "Cost outbox recovery failed" in logged.getvalue()
        assert "Traceback" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()


class TestDynamicValue:
    """A failing fetcher is named by its field and the type of its error, whose text is not shown."""

    @pytest.mark.parametrize(
        "error",
        [httpx.ConnectError("no route to https://api.x/models/pr1vate"), ToolError("Server says: pr1vate")],
        ids=["httpx", "tool-error"],
    )
    async def test_the_error_of_a_fetcher(self, logged: io.StringIO, error: Exception) -> None:
        def fails() -> list[str]:
            raise error

        class Setup(SetupModel):
            model: Annotated[str, Dynamic(enum=fails)] = "a"

        await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert f"Dynamic values of setup field model could not be resolved: enum ({type(error).__name__})\n" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()


class TestCostLimits:
    """The limits of an input belong to the caller: neither their names nor their values are logged."""

    async def test_a_run_under_limits(self, logged: io.StringIO) -> None:
        module_cls = LcHarness.module_cls()
        module_input = module_cls.create_input_model({
            "root": {"protocol": "lc_beta", "count": 1},
            "cost_limits": [{"limit_type": "quantity", "name": "pr1vate", "type": "api_call", "max_value": 3}],
        })

        await LcHarness.instance(module_cls).start(module_input, LcSetup(), LcSink())

        assert "pr1vate" not in logged.getvalue()


class TestToolSelection:
    """A selection is named by its setup id; the names and values the user typed stay out."""

    @pytest.mark.parametrize("row", [{"setupId": "", "note": "pr1vate"}, {"setupId": 0, "note": "pr1vate"}])
    def test_an_incomplete_selection(self, logged: io.StringIO, row: dict[str, Any]) -> None:
        TypeAdapter(tool_reference_input()).validate_python([row])

        assert "without a setup id" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    @pytest.mark.parametrize("missing", ["module", "schemas"])
    async def test_the_name_of_a_tool_that_does_not_resolve(self, logged: io.StringIO, missing: str) -> None:
        registry = InMemoryRegistry()
        registry.add_tool("setups:t", "modules:t", "pr1vate")
        if missing == "module":
            del registry.modules["modules:t"]
        reference = ToolReference(selected_tools=[ToolSelection(setup_id="setups:t", triggers={})])

        assert await reference.resolve(registry, SchemaCommunication({})) == []

        assert "setups:t" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    @pytest.mark.parametrize("failing", ["get_setup", "schemas", "gather"])
    async def test_the_answer_of_a_failing_service(
        self, logged: io.StringIO, monkeypatch: pytest.MonkeyPatch, failing: str
    ) -> None:
        async def fails(*_: Any, **__: Any) -> Any:
            error = ToolError("Server says: pr1vate")
            msg = "service down"
            raise RuntimeError(msg) from error

        class Setup(SetupModel):
            search: ToolReference = Field(default_factory=ToolReference)

        registry, communication = InMemoryRegistry(), SchemaCommunication({})
        registry.add_tool("setups:t", "modules:t", "name")
        target, method = {
            "get_setup": (registry, "get_setup"),
            "schemas": (ToolModuleInfo, "from_module_info"),
            "gather": (ToolReference, "resolve"),
        }[failing]
        monkeypatch.setattr(target, method, fails)
        reference = ToolReference(selected_tools=[ToolSelection(setup_id="setups:t", triggers={})])

        assert (await Setup(search=reference).build_tool_cache(registry, communication)).entries == {}

        assert "setups:t" in logged.getvalue()
        assert "Traceback" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    def test_a_tool_name_without_ascii(self, logged: io.StringIO) -> None:
        assert ToolModuleInfo(tool_name="私的").slug.startswith("tool_")

        assert "私的" not in logged.getvalue()


class TestPeerFrame:
    """A frame of a peer is named by its kind, its known fields and its size."""

    @pytest.mark.parametrize("code", ["pr1vate", None, ["pr1vate"]])
    def test_a_malformed_sentinel(self, logged: io.StringIO, code: Any) -> None:
        kind = StreamFrame.classify({"root": {"protocol": "stream.error", "code": code, "pr1vate": "pr1vate"}})

        assert isinstance(kind, StreamErrorOutput)
        assert "read as non-fatal (code unknown)" in logged.getvalue()
        assert "StreamErrorOutput" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

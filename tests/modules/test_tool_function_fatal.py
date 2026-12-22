"""Tool function built by ModuleContext: the call it sends and how it reads the frames a tool module answers.

A fatal ``stream.error``, a ``stream.cancelled`` or a module failure frame must abort the tool call with
``ToolCallError``, never surface as a benign result dict: otherwise the parent run never reaches a terminal state.
"""

import asyncio
import json
from typing import Any

import pytest
from google.protobuf import struct_pb2

from digitalkin.models.module.module_context import ModuleContext, Session
from digitalkin.models.module.request_metadata import RequestMetadata
from digitalkin.models.module.tool_cache import ToolCache, ToolDefinition, ToolModuleInfo
from digitalkin.models.services.registry import RegistryModuleType
from digitalkin.services.communication.exceptions import ToolCallError

pytestmark = [pytest.mark.comp_modules]


class _Peer:
    """Communication boundary: records each ``call_module`` call and replays the frames a tool module would send."""

    def __init__(self, *frames: dict[str, Any] | Exception | None) -> None:
        self.frames = frames
        self.calls: list[dict[str, Any]] = []
        self.seen: list[dict] = []
        self.sent = 0
        self.closed = 0
        self.cancelled = 0
        self.silent = asyncio.Event()

    async def call_module(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        try:
            for frame in self.frames:
                yield await self.deliver(frame)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.closed += 1

    async def deliver(self, frame: dict[str, Any] | Exception | None) -> struct_pb2.Struct:
        if isinstance(frame, Exception):
            raise frame
        if frame is None:
            # A module that went silent: the stream stays open until its reader is cancelled.
            self.silent.set()
            await asyncio.Event().wait()
        self.sent += 1
        wire = struct_pb2.Struct()
        wire.update(frame)
        # Through the wire bytes, as the gateway delivers it.
        return struct_pb2.Struct.FromString(wire.SerializeToString())

    def tool(self, *names: str, setup_id: str = "setups:tool", tool_name: str = "Google Search (v2)") -> ToolModuleInfo:
        return ToolModuleInfo(
            module_id="modules:search",
            module_type=RegistryModuleType.TOOL_MODULE,
            address="search.internal",
            port=50151,
            version="1.0.0",
            module_name="SearchTool",
            setup_id=setup_id,
            tool_name=tool_name,
            tools=[ToolDefinition(name=name, description=f"Runs {name}.") for name in names or ("search",)],
        )

    def function(self, request_metadata: RequestMetadata | None = None) -> Any:
        info = self.tool()
        session = Session(
            job_id="jobs:1", mission_id="missions:agent", setup_id="setups:agent", setup_version_id="setup_versions:1"
        )
        return ModuleContext._create_single_tool_function(self, session, info, info.tools[0], request_metadata)  # type: ignore[arg-type]

    async def drain(self, **kwargs: Any) -> tuple[list[dict], ToolCallError | None]:
        """Run the tool function to its end; returns what it yielded and the ToolCallError that ended it, if any."""
        self.seen = []
        try:
            async for output in self.function()(**kwargs):
                # Appended one by one: the frames yielded before a failure must survive the raise.
                self.seen.append(output)
        except ToolCallError as error:
            return self.seen, error
        return self.seen, None


@pytest.mark.unit
class TestToolCall:
    async def test_calls_the_tools_module_with_the_tools_setup_and_the_callers_mission(self) -> None:
        peer = _Peer({"root": {"protocol": "message", "content": "ok"}})
        seen, error = await peer.drain(query="cats", limit=3, filters={"lang": ["fr", "en"]})
        assert (seen, error) == ([{"root": {"protocol": "message", "content": "ok"}}], None)
        assert peer.calls == [
            {
                "module_address": "search.internal",
                "module_port": 50151,
                "input_data": {
                    "root": {"query": "cats", "limit": 3, "filters": {"lang": ["fr", "en"]}, "protocol": "search"}
                },
                "setup_id": "setups:tool",
                "mission_id": "missions:agent",
                "metadata": None,
            }
        ]

    async def test_a_protocol_argument_from_the_model_cannot_reroute_the_call(self) -> None:
        peer = _Peer()
        await peer.drain(protocol="healthcheck_services", query="x")
        assert peer.calls[0]["input_data"] == {"root": {"protocol": "search", "query": "x"}}

    @pytest.mark.parametrize(
        ("raw", "forwarded"),
        [
            ({}, None),
            ({"grpc-timeout": "5S"}, None),
            (
                {
                    "authorization": "Bearer T",
                    "x-tenant-id": "t-1",
                    "grpc-timeout": "5S",
                    "grpc-accept-encoding": "gzip",
                },
                {"authorization": "Bearer T", "x-tenant-id": "t-1"},
            ),
        ],
    )
    async def test_forwards_the_request_metadata_without_grpc_reserved_keys(
        self, raw: dict[str, str], forwarded: dict[str, str] | None
    ) -> None:
        peer = _Peer()
        assert [output async for output in peer.function(RequestMetadata(raw))()] == []
        assert peer.calls[0]["metadata"] == forwarded

    async def test_each_call_opens_its_own_stream(self) -> None:
        peer = _Peer({"root": {"protocol": "message", "content": "ok"}})
        function = peer.function()
        first = [output async for output in function(query="a")]
        second = [output async for output in function(query="b")]
        assert first == second == [{"root": {"protocol": "message", "content": "ok"}}]
        assert [call["input_data"]["root"]["query"] for call in peer.calls] == ["a", "b"]
        assert peer.closed == 2

    async def test_a_context_builds_one_function_per_tool_each_bound_to_its_own_protocol(self) -> None:
        peer = _Peer()
        cache = ToolCache()
        cache.add(peer.tool("search", "fetch_page", "summarize"))
        cache.add(peer.tool("other", setup_id="setups:other", tool_name="Other"))
        cache.add_dynamic(peer.tool("loaded", setup_id="setups:dynamic", tool_name="Loaded At Runtime"))
        context = ModuleContext(
            communication=peer,  # type: ignore[arg-type]
            cost=None,  # type: ignore[arg-type]
            filesystem=None,  # type: ignore[arg-type]
            graph=None,  # type: ignore[arg-type]
            identity=None,  # type: ignore[arg-type]
            knowledge=None,  # type: ignore[arg-type]
            registry=None,  # type: ignore[arg-type]
            secret=None,  # type: ignore[arg-type]
            storage=None,  # type: ignore[arg-type]
            user_profile=None,  # type: ignore[arg-type]
            session={
                "job_id": "jobs:1",
                "mission_id": "missions:agent",
                "setup_id": "setups:agent",
                "setup_version_id": "setup_versions:1",
            },
            tool_cache=cache,
            request_metadata={"x-tenant-id": "t-1", "grpc-timeout": "5S"},
        )
        functions = context.create_tool_functions("setups:tool")
        assert [(definition.name, function.__name__, function.__doc__) for definition, function in functions] == [
            ("search", "google_search_v2__search", "Runs search."),
            ("fetch_page", "google_search_v2__fetch_page", "Runs fetch_page."),
            ("summarize", "google_search_v2__summarize", "Runs summarize."),
        ]
        for _, function in reversed(functions):
            assert [output async for output in function(url="u")] == []
        assert [call["input_data"] for call in peer.calls] == [
            {"root": {"url": "u", "protocol": "summarize"}},
            {"root": {"url": "u", "protocol": "fetch_page"}},
            {"root": {"url": "u", "protocol": "search"}},
        ]
        assert {(call["setup_id"], call["mission_id"]) for call in peer.calls} == {("setups:tool", "missions:agent")}
        assert [call["metadata"] for call in peer.calls] == [{"x-tenant-id": "t-1"}] * 3
        assert [definition.name for definition, _ in context.create_tool_functions("setups:dynamic")] == ["loaded"]
        assert context.create_tool_functions("setups:unknown") == []
        assert context.create_tool_functions("google_search_v2") == []


@pytest.mark.wire
@pytest.mark.regression
class TestFramesFromThePeer:
    async def test_domain_frames_come_back_as_json_dicts_in_order(self) -> None:
        peer = _Peer(
            {"root": {"protocol": "message", "content": "a", "count": 3, "ratio": 1.5, "big": 2**53 + 1}},
            {"root": {"protocol": "result", "items": [1, "x", None, True, {"k": []}], "code": "NOT_A_FAILURE"}},
            {"code": 404, "message": "a numeric code is a domain frame"},
            {"root": {"content": "no protocol"}},
            {},
        )
        seen, error = await peer.drain()
        assert error is None
        assert seen == [
            # Struct numbers are doubles: every number arrives as a float, and 2**53 + 1 as 2**53.
            {"root": {"protocol": "message", "content": "a", "count": 3, "ratio": 1.5, "big": 2**53}},
            {"root": {"protocol": "result", "items": [1, "x", None, True, {"k": []}], "code": "NOT_A_FAILURE"}},
            {"code": 404, "message": "a numeric code is a domain frame"},
            {"root": {"content": "no protocol"}},
            {},
        ]
        assert [type(seen[0]["root"][key]) for key in ("count", "ratio", "big")] == [float, float, float]
        # Plain JSON dicts, as the return type says: a wire Struct compares equal to a dict but is not one.
        assert [type(frame) for frame in seen] == [dict] * 5
        assert [type(seen[1]["root"]), type(seen[1]["root"]["items"]), type(seen[1]["root"]["items"][4])] == [
            dict,
            list,
            dict,
        ]
        assert json.loads(json.dumps(seen)) == seen

    @pytest.mark.parametrize(
        ("error_frame", "text"),
        [
            (
                {"protocol": "stream.error", "code": "SETUP_ACCESS_DENIED", "message": "denied", "fatal": True},
                "[SETUP_ACCESS_DENIED] denied",
            ),
            (
                {"protocol": "stream.error", "code": "CODE_OF_A_NEWER_PEER", "message": "quota spent", "fatal": True},
                "[CODE_OF_A_NEWER_PEER] quota spent",
            ),
            (
                {"protocol": "stream.error", "code": "SETUP_ACCESS_DENIED", "fatal": True},
                "[SETUP_ACCESS_DENIED] No successful response received from module",
            ),
            ({"protocol": "stream.error", "message": "no code", "fatal": True}, "no code"),
            ({"protocol": "stream.error", "fatal": True}, "No successful response received from module"),
            (
                {
                    "fatal": True,
                    "seq": 7,
                    "message": "fields in another order",
                    "code": "INTERNAL",
                    "protocol": "stream.error",
                },
                "[INTERNAL] fields in another order",
            ),
        ],
    )
    async def test_a_fatal_stream_error_aborts_the_call_after_the_frames_before_it(
        self, error_frame: dict[str, Any], text: str
    ) -> None:
        peer = _Peer(
            {"root": {"protocol": "message", "content": "partial"}},
            {"root": {"protocol": "stream.error", "code": "TRANSIENT", "message": "retrying", "fatal": False}},
            {"root": error_frame},
            {"root": {"protocol": "message", "content": "must never be read"}},
            {"root": {"protocol": "stream.end"}},
        )
        seen, error = await peer.drain()
        assert seen == [
            {"root": {"protocol": "message", "content": "partial"}},
            {"root": {"protocol": "stream.error", "code": "TRANSIENT", "message": "retrying", "fatal": False}},
        ]
        assert error is not None
        assert str(error) == text
        assert peer.sent == 3

    @pytest.mark.parametrize(
        "diagnostic",
        [
            {"protocol": "stream.error", "code": "TRANSIENT", "message": "retrying", "fatal": False},
            {"protocol": "stream.error", "code": "SETUP_ACCESS_DENIED", "message": "an older peer sends no fatal"},
            {"protocol": "stream.error"},
            {"protocol": "stream.error", "code": "CODE_OF_A_NEWER_PEER", "message": "m", "fatal": False},
            # A peer in another language may send fatal as JSON null or an empty string: only fatal=true ends a call.
            {"protocol": "stream.error", "code": "TRANSIENT", "message": "null fatal", "fatal": None},
            {"protocol": "stream.error", "code": "TRANSIENT", "message": "empty fatal", "fatal": ""},
        ],
    )
    async def test_a_stream_error_that_is_not_fatal_is_yielded_and_the_call_goes_on(
        self, diagnostic: dict[str, Any]
    ) -> None:
        peer = _Peer({"root": diagnostic}, {"root": {"protocol": "message", "content": "done"}})
        seen, error = await peer.drain()
        assert error is None
        assert seen == [{"root": diagnostic}, {"root": {"protocol": "message", "content": "done"}}]

    @pytest.mark.parametrize(
        ("cancelled", "text"),
        [
            ({"protocol": "stream.cancelled", "reason": "user_stop"}, "[CANCELLED] user_stop"),
            ({"protocol": "stream.cancelled"}, "[CANCELLED] cancelled"),
            ({"protocol": "stream.cancelled", "reason": ""}, "[CANCELLED] cancelled"),
            ({"reason": "shutdown", "seq": 12, "protocol": "stream.cancelled"}, "[CANCELLED] shutdown"),
        ],
    )
    async def test_a_cancelled_stream_aborts_the_call(self, cancelled: dict[str, Any], text: str) -> None:
        peer = _Peer(
            {"root": {"protocol": "message", "content": "partial"}},
            {"root": cancelled},
            {"root": {"protocol": "stream.end"}},
        )
        seen, error = await peer.drain()
        assert seen == [{"root": {"protocol": "message", "content": "partial"}}]
        assert str(error) == text
        assert peer.sent == 2

    @pytest.mark.parametrize(
        ("failure", "text"),
        [
            (
                {"code": "MODULE_FAILED", "message": "upstream 503", "retryable": True},
                "[MODULE_FAILED] upstream 503 Retrying may succeed.",
            ),
            (
                {"code": "MODULE_FAILED", "message": "bad query", "retryable": False},
                "[MODULE_FAILED] bad query Retrying the same call fails again.",
            ),
            ({"code": "MODULE_FAILED", "message": "unknown"}, "[MODULE_FAILED] unknown"),
            ({"code": "MODULE_FAILED", "message": "unknown", "retryable": None}, "[MODULE_FAILED] unknown"),
            ({"code": "MODULE_INIT_FAILED", "short_description": "init failed"}, "[MODULE_INIT_FAILED] init failed"),
            ({"code": "CODE_OF_A_NEWER_PEER"}, "[CODE_OF_A_NEWER_PEER] module failed"),
            (
                {"retryable": True, "extra_of_a_newer_peer": {"a": 1}, "message": "m", "code": "MODULE_FAILED"},
                "[MODULE_FAILED] m Retrying may succeed.",
            ),
        ],
    )
    async def test_a_module_failure_frame_aborts_the_call_with_its_code_message_and_retry_hint(
        self, failure: dict[str, Any], text: str
    ) -> None:
        peer = _Peer(
            {"root": {"protocol": "message", "content": "partial"}},
            failure,
            {"root": {"protocol": "message", "content": "must never be read"}},
        )
        seen, error = await peer.drain()
        assert seen == [{"root": {"protocol": "message", "content": "partial"}}]
        assert str(error) == text
        assert peer.sent == 2

    @pytest.mark.parametrize(
        ("malformed", "prefix", "detail"),
        [
            ({"root": {"protocol": "stream.error", "code": 500, "message": "boom", "fatal": True}}, "[", "boom"),
            ({"root": {"protocol": "stream.error", "message": ["boom", 2], "fatal": True}}, "", "boom"),
            ({"root": {"protocol": "stream.cancelled", "reason": 7}}, "[CANCELLED] ", "7"),
            ({"root": {"protocol": "stream.cancelled", "reason": {"by": "boom"}}}, "[CANCELLED] ", "boom"),
            ({"code": "MODULE_FAILED", "message": {"detail": "boom"}}, "[MODULE_FAILED] ", "boom"),
            ({"code": "MODULE_FAILED", "message": "boom", "retryable": "maybe"}, "[MODULE_FAILED] boom", "boom"),
        ],
    )
    async def test_a_terminal_frame_that_does_not_validate_still_aborts_the_call(
        self, malformed: dict[str, Any], prefix: str, detail: str
    ) -> None:
        # A peer in another version or language: wrong field types must never turn a failure into a result.
        peer = _Peer(
            {"root": {"protocol": "message", "content": "partial"}},
            malformed,
            {"root": {"protocol": "message", "content": "must never be read"}},
        )
        seen, error = await peer.drain()
        assert seen == [{"root": {"protocol": "message", "content": "partial"}}]
        assert error is not None
        assert str(error).startswith(prefix)
        assert detail in str(error)
        assert peer.sent == 2

    @pytest.mark.parametrize("protocol", [["message"], {"name": "message"}])
    async def test_a_domain_frame_with_a_structured_protocol_field_comes_back_as_given(self, protocol: Any) -> None:
        peer = _Peer(
            {"root": {"protocol": protocol, "content": "a"}}, {"root": {"protocol": "message", "content": "b"}}
        )
        seen, error = await peer.drain()
        assert error is None
        assert seen == [
            {"root": {"protocol": protocol, "content": "a"}},
            {"root": {"protocol": "message", "content": "b"}},
        ]

    async def test_a_transport_failure_mid_stream_reaches_the_caller_unchanged(self) -> None:
        cut = ConnectionError("stream cut")
        peer = _Peer({"root": {"protocol": "message", "content": "partial"}}, cut)
        with pytest.raises(ConnectionError) as exc:
            await peer.drain()
        assert exc.value is cut
        assert peer.seen == [{"root": {"protocol": "message", "content": "partial"}}]
        assert peer.closed == 1


@pytest.mark.lifecycle
class TestStreamRelease:
    @pytest.mark.parametrize(
        "ending",
        [
            {"root": {"protocol": "stream.error", "code": "SETUP_ACCESS_DENIED", "message": "denied", "fatal": True}},
            {"root": {"protocol": "stream.cancelled", "reason": "user_stop"}},
            {"code": "MODULE_FAILED", "message": "upstream 503"},
        ],
    )
    async def test_an_aborted_call_has_closed_the_module_stream_when_the_error_reaches_the_caller(
        self, ending: dict[str, Any]
    ) -> None:
        peer = _Peer({"root": {"protocol": "message", "content": "partial"}}, ending, {"root": {"protocol": "late"}})
        seen, error = await peer.drain()
        assert error is not None
        assert len(seen) == 1
        assert peer.closed == 1

    async def test_a_consumer_that_stops_early_closes_the_module_stream(self) -> None:
        peer = _Peer(*[{"root": {"protocol": "message", "content": str(index)}} for index in range(5)])
        outputs = peer.function()()
        assert await anext(outputs) == {"root": {"protocol": "message", "content": "0"}}
        await outputs.aclose()
        assert (peer.sent, peer.closed) == (1, 1)

    async def test_a_cancel_of_the_caller_reaches_the_silent_module_stream_as_a_cancellation(self) -> None:
        peer = _Peer({"root": {"protocol": "message", "content": "partial"}}, None)
        reading = asyncio.ensure_future(peer.drain())
        await peer.silent.wait()
        reading.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reading
        # The module stream saw the cancel itself (it is what tells the remote task to stop), and is closed.
        assert (peer.seen, peer.cancelled, peer.closed) == (
            [{"root": {"protocol": "message", "content": "partial"}}],
            1,
            1,
        )

    async def test_a_stream_read_to_its_end_is_closed_once(self) -> None:
        peer = _Peer(
            {"root": {"protocol": "message", "content": "a"}}, {"root": {"protocol": "message", "content": "b"}}
        )
        seen, error = await peer.drain()
        assert (len(seen), error, peer.sent, peer.closed) == (2, None, 2, 1)

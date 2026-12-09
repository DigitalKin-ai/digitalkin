"""Langfuse/OTel tracing.

OTel caps a span at 128 attributes by default and evicts the *oldest* when full. openinference emits
several attributes per conversation message plus one per tool schema, so a long run blew past the cap
and the first casualties were ``input.value`` and ``llm.invocation_parameters``, exactly what Langfuse
renders as Input and modelParameters.

The export is read by a local OTLP collector (127.0.0.1), so the endpoint, the credentials and the
spans are what Langfuse would receive. agno's instrumentation is patched globally by
``AgnoInstrumentor().instrument()``, so it stays a recorded stand-in.
"""

import base64
import gzip
import logging
import threading
import zlib
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from unittest.mock import MagicMock

import pytest
from opentelemetry import trace as trace_api
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import NonRecordingSpan, SpanContext, StatusCode

from digitalkin.community.langfuse import LangfuseTracing
from digitalkin.community.langfuse import tracing as tracing_module

pytestmark = [pytest.mark.comp_community]


class _Collector:
    """Langfuse's OTLP traces endpoint on a local port: every POST's path, headers and decoded spans."""

    def __init__(self) -> None:
        self.posts: list[tuple[str, dict[str, str], ExportTraceServiceRequest]] = []
        collector = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                encoding = self.headers.get("Content-Encoding")
                if encoding == "gzip":
                    body = gzip.decompress(body)
                elif encoding == "deflate":
                    body = zlib.decompress(body)
                collector.posts.append((
                    self.path,
                    {k.lower(): v for k, v in self.headers.items()},
                    ExportTraceServiceRequest.FromString(body),
                ))
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *_: Any) -> None:
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}"
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def spans(self) -> dict[str, Any]:
        """Every exported span by name."""
        return {
            span.name: span
            for _, _, request in self.posts
            for resource in request.resource_spans
            for scope in resource.scope_spans
            for span in scope.spans
        }

    @staticmethod
    def attributes(span: Any) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for attribute in span.attributes:
            value = attribute.value
            kind = value.WhichOneof("value")
            out[attribute.key] = (
                tuple(v.string_value for v in value.array_value.values)
                if kind == "array_value"
                else getattr(value, kind)
            )
        return out


def _openinference_attributes(message_count: int, tool_count: int) -> dict[str, Any]:
    """The attribute pattern and ordering openinference emits per LLM call."""
    attributes: dict[str, Any] = {
        "openinference.span.kind": "LLM",
        "input.mime_type": "application/json",
        "input.value": '{"messages": [...]}',
        "llm.invocation_parameters": '{"model": "claude-opus-5"}',
    }
    for i in range(message_count):
        for field in ("role", "content", "tool_calls.0.id"):
            attributes[f"llm.input_messages.{i}.message.{field}"] = "x"
    for i in range(tool_count):
        attributes[f"llm.tools.{i}.tool.json_schema"] = "{}"
    return attributes


def _record_generation(provider: TracerProvider) -> Any:
    tracer = provider.get_tracer("test")
    with tracer.start_as_current_span("LiteLLM.ainvoke_stream", attributes=_openinference_attributes(30, 40)) as span:
        span.set_attribute("llm.model_name", "claude-opus-5")
        span.set_attribute("output.value", "...")
    return span


@pytest.fixture(autouse=True)
def _restore_otel_context_filters() -> Iterator[None]:
    """``init_tracer_provider`` adds a filter to a process-wide logger; each test starts from the same set."""
    otel_logger = logging.getLogger("opentelemetry.context")
    before = list(otel_logger.filters)
    yield
    otel_logger.filters[:] = before


@pytest.fixture
def collector() -> Iterator[_Collector]:
    collector = _Collector()
    yield collector
    collector.close()


@pytest.fixture
def installed(monkeypatch: pytest.MonkeyPatch, collector: _Collector) -> Iterator[tuple[MagicMock, MagicMock]]:
    """Langfuse enabled against the local collector; the global provider install and agno's patching recorded.

    Yields:
        The recorded ``set_tracer_provider`` and the recorded agno instrumentor.
    """
    instrumentor = MagicMock()
    set_provider = MagicMock()
    monkeypatch.setattr(tracing_module, "AgnoInstrumentor", MagicMock(return_value=instrumentor))
    monkeypatch.setattr(tracing_module.trace_api, "set_tracer_provider", set_provider)
    monkeypatch.setenv("LANGFUSE_PUBLIC_KEY", "pk-lf-1")
    monkeypatch.setenv("LANGFUSE_SECRET_KEY", "sk-lf-2")
    monkeypatch.setenv("LANGFUSE_BASE_URL", collector.url)
    monkeypatch.setenv("LANGFUSE_ENVIRONMENT", "production")
    yield set_provider, instrumentor
    for call in set_provider.call_args_list:
        call.args[0].shutdown()


@pytest.mark.regression
class TestTracerProvider:
    def test_the_attribute_cap_keeps_the_input_a_default_provider_evicts(
        self, installed: tuple[MagicMock, MagicMock]
    ) -> None:
        set_provider, instrumentor = installed
        evicted = _record_generation(TracerProvider())

        LangfuseTracing.init_tracer_provider()

        provider = set_provider.call_args.args[0]
        kept = _record_generation(provider)
        assert (evicted.dropped_attributes > 0, "input.value" in evicted.attributes) == (True, False)
        assert (
            kept.dropped_attributes,
            kept.attributes["input.value"],
            kept.attributes["llm.invocation_parameters"],
        ) == (
            0,
            '{"messages": [...]}',
            '{"model": "claude-opus-5"}',
        )
        (call,) = instrumentor.instrument.call_args_list
        config = call.kwargs["config"]
        assert call.kwargs["tracer_provider"] is provider
        assert (config.hide_input_messages, config.hide_output_messages, config.hide_llm_tools) == (True, True, True)

    @pytest.mark.idempotency
    def test_init_installs_once(self, installed: tuple[MagicMock, MagicMock]) -> None:
        set_provider, instrumentor = installed

        LangfuseTracing.init_tracer_provider()
        LangfuseTracing.init_tracer_provider()

        assert (set_provider.call_count, instrumentor.instrument.call_count) == (1, 1)

    @pytest.mark.parametrize("keys", [{}, {"LANGFUSE_PUBLIC_KEY": "pk-lf-1"}, {"LANGFUSE_SECRET_KEY": "sk-lf-2"}])
    def test_without_both_keys_nothing_is_installed_and_the_filter_is_added_once(
        self, monkeypatch: pytest.MonkeyPatch, keys: dict[str, str]
    ) -> None:
        set_provider = MagicMock()
        monkeypatch.setattr(tracing_module.trace_api, "set_tracer_provider", set_provider)
        for name, value in keys.items():
            monkeypatch.setenv(name, value)
        otel_logger = logging.getLogger("opentelemetry.context")
        filters_before = len(otel_logger.filters)

        LangfuseTracing.init_tracer_provider()
        LangfuseTracing.init_tracer_provider()

        set_provider.assert_not_called()
        assert len(otel_logger.filters) == filters_before + 1

    def test_the_detach_error_is_dropped_and_other_otel_records_kept(self) -> None:
        otel_logger = logging.getLogger("opentelemetry.context")
        records: list[str] = []
        handler = logging.Handler()
        handler.emit = lambda record: records.append(record.getMessage())  # type: ignore[method-assign]
        otel_logger.addHandler(handler)
        try:
            LangfuseTracing.init_tracer_provider()
            otel_logger.error("Failed to detach context")
            otel_logger.error("Failed to attach context")
            otel_logger.warning("Overriding of current TracerProvider is not allowed")
        finally:
            otel_logger.removeHandler(handler)

        assert records == ["Failed to attach context", "Overriding of current TracerProvider is not allowed"]


@pytest.mark.wire
class TestExport:
    def test_a_run_reaches_the_langfuse_endpoint_with_its_credentials_and_baggage(
        self, installed: tuple[MagicMock, MagicMock], collector: _Collector, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        set_provider, _ = installed
        LangfuseTracing.init_tracer_provider()
        provider: TracerProvider = set_provider.call_args.args[0]
        monkeypatch.setattr(tracing_module.trace_api, "get_tracer", provider.get_tracer)

        with (
            LangfuseTracing.run_span(
                trace_name="ArchetypeIsaac",
                tags=("isaac",),
                user_id="user-1",
                session_id="mission-1",
                input_text="Bonjour",
            ) as headers,
            provider.get_tracer("openinference.instrumentation.agno").start_as_current_span("Agent.arun"),
        ):
            pass
        assert provider.force_flush(5_000)

        credentials = base64.b64encode(b"pk-lf-1:sk-lf-2").decode()
        assert {(path, sent["authorization"]) for path, sent, _ in collector.posts} == {
            ("/api/public/otel/v1/traces", f"Basic {credentials}")
        }
        spans = collector.spans()
        run, child = spans["kin.run"], spans["Agent.arun"]
        assert headers == {
            "langfuse_existing_trace_id": run.trace_id.hex(),
            "langfuse_parent_observation_id": run.span_id.hex(),
        }
        assert (child.trace_id, child.parent_span_id) == (run.trace_id, run.span_id)
        assert self._baggage(_Collector.attributes(child)) == {
            "langfuse.user.id": "user-1",
            "langfuse.session.id": "mission-1",
        }
        assert _Collector.attributes(run)["langfuse.trace.tags"] == ("isaac", "env:production")

    @pytest.mark.edge_case
    def test_a_base_url_with_a_trailing_slash_reaches_the_same_endpoint(
        self, installed: tuple[MagicMock, MagicMock], collector: _Collector, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LANGFUSE_BASE_URL", f"{collector.url}/")
        set_provider, _ = installed
        LangfuseTracing.init_tracer_provider()
        provider: TracerProvider = set_provider.call_args.args[0]

        with provider.get_tracer("test").start_as_current_span("kin.run"):
            pass
        assert provider.force_flush(5_000)

        assert [path for path, _, _ in collector.posts] == ["/api/public/otel/v1/traces"]

    @staticmethod
    def _baggage(attributes: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in attributes.items() if k in {"langfuse.user.id", "langfuse.session.id"}}


@pytest.mark.unit
class TestHeaders:
    def test_trace_headers_are_empty_outside_a_span(self) -> None:
        assert LangfuseTracing.trace_headers() == {}

    @pytest.mark.parametrize(
        ("trace_id", "span_id", "headers"),
        [
            (0x1, 0x2, ("00000000000000000000000000000001", "0000000000000002")),
            (2**128 - 1, 2**64 - 1, ("f" * 32, "f" * 16)),
            (0xABC << 64, 0xDEF, ("0000000000000abc0000000000000000", "0000000000000def")),
        ],
        ids=["leading-zeros", "all-bits", "mixed"],
    )
    def test_trace_headers_are_the_zero_padded_hex_ids_of_the_current_span(
        self, trace_id: int, span_id: int, headers: tuple[str, str]
    ) -> None:
        span = NonRecordingSpan(SpanContext(trace_id=trace_id, span_id=span_id, is_remote=False))

        with trace_api.use_span(span):
            got = LangfuseTracing.trace_headers()

        assert got == {"langfuse_existing_trace_id": headers[0], "langfuse_parent_observation_id": headers[1]}

    @pytest.mark.parametrize(
        ("tags", "trace_headers", "extra"),
        [
            (
                ["isaac", "digitalkin"],
                {"langfuse_existing_trace_id": "t", "langfuse_parent_observation_id": "s"},
                {
                    "langfuse_existing_trace_id": "t",
                    "langfuse_parent_observation_id": "s",
                },
            ),
            (iter(["isaac", "digitalkin"]), None, {}),
            ((tag for tag in ("isaac", "digitalkin")), {}, {}),
        ],
        ids=["list-with-span", "iterator-no-span", "generator-empty-span"],
    )
    def test_proxy_headers(self, tags: Any, trace_headers: dict[str, str] | None, extra: dict[str, str]) -> None:
        headers = LangfuseTracing.proxy_headers("mission-1", "user-1", "ArchetypeIsaac", tags, trace_headers)

        assert headers == {
            "langfuse_session_id": "mission-1",
            "langfuse_trace_user_id": "user-1",
            "langfuse_trace_name": "ArchetypeIsaac",
            "langfuse_tags": "isaac,digitalkin",
            **extra,
        }


@pytest.mark.lifecycle
class TestRunSpan:
    @pytest.fixture
    def exporter(self, monkeypatch: pytest.MonkeyPatch) -> Iterator[InMemorySpanExporter]:
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        monkeypatch.setattr(tracing_module.trace_api, "get_tracer", provider.get_tracer)
        monkeypatch.setenv("LANGFUSE_ENVIRONMENT", "production")
        yield exporter
        provider.shutdown()

    def test_run_span_sets_the_langfuse_attributes(self, exporter: InMemorySpanExporter) -> None:
        with LangfuseTracing.run_span(
            trace_name="ArchetypeIsaac",
            tags=(tag for tag in ("isaac", "digitalkin")),
            user_id="user-1",
            session_id="mission-1",
            metadata={"mission_id": "mission-1", "setup_version_id": None, "mode": "agent", "empty": ""},
            input_text="x" * 999 + "yz",
        ) as headers:
            inside = (
                tracing_module.baggage.get_baggage("langfuse.user.id"),
                tracing_module.baggage.get_baggage("langfuse.session.id"),
            )

        (span,) = exporter.get_finished_spans()
        assert isinstance(span, ReadableSpan)
        assert inside == ("user-1", "mission-1")
        assert tracing_module.baggage.get_baggage("langfuse.user.id") is None
        assert headers == {
            "langfuse_existing_trace_id": format(span.context.trace_id, "032x"),
            "langfuse_parent_observation_id": format(span.context.span_id, "016x"),
        }
        assert (span.name, dict(span.attributes or {})) == (
            "kin.run",
            {
                "langfuse.user.id": "user-1",
                "langfuse.session.id": "mission-1",
                "langfuse.trace.name": "ArchetypeIsaac",
                "langfuse.trace.tags": ("isaac", "digitalkin", "env:production"),
                "langfuse.trace.metadata.mission_id": "mission-1",
                "langfuse.trace.metadata.mode": "agent",
                "langfuse.trace.metadata.empty": "",
                "langfuse.trace.metadata.env": "production",
                "langfuse.trace.input": "x" * 999 + "y",
            },
        )

    def test_no_input_and_no_metadata_set_no_attribute(self, exporter: InMemorySpanExporter) -> None:
        with LangfuseTracing.run_span(trace_name="t", tags=[], user_id="u", session_id="s"):
            pass

        (span,) = exporter.get_finished_spans()
        assert sorted(span.attributes or {}) == [
            "langfuse.session.id",
            "langfuse.trace.metadata.env",
            "langfuse.trace.name",
            "langfuse.trace.tags",
            "langfuse.user.id",
        ]

    def test_a_run_that_raises_ends_its_span_as_an_error_and_drops_its_baggage(
        self, exporter: InMemorySpanExporter
    ) -> None:
        msg = "model down"
        run = LangfuseTracing.run_span(trace_name="t", tags=[], user_id="user-1", session_id="mission-1")
        with pytest.raises(RuntimeError, match=msg), run:
            raise RuntimeError(msg)

        (span,) = exporter.get_finished_spans()
        assert (span.status.status_code, [e.name for e in span.events]) == (StatusCode.ERROR, ["exception"])
        assert tracing_module.baggage.get_baggage("langfuse.user.id") is None
        assert tracing_module.baggage.get_baggage("langfuse.session.id") is None

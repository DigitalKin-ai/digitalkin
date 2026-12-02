"""How the graph toolkit reports each family of failure: what the agent should do next, never an exception."""

import json
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.community.agno.toolkits.graph import GraphTools, TripleIn
from digitalkin.community.agno.toolkits.graph import kit as kit_module
from digitalkin.services.graph.errors import (
    GateViolationError,
    GraphInvalidRequestError,
    GraphTransportError,
    GraphUnsupportedError,
)
from tests.community.agno.toolkits.graph_support import Out
from tests.community.agno.toolkits.test_graph_tools import StubGraph

pytestmark = pytest.mark.unit

CHANGE = [TripleIn(subject="a", predicate="b", object="c")]


class TestFamilies:
    """One test per error family: the family, the wording and what the agent is told to do."""

    @staticmethod
    async def refused(error: BaseException) -> dict[str, Any]:
        return Out.refused(await GraphTools(StubGraph(error)).edit("g", add_triples=CHANGE))  # type: ignore[arg-type]

    async def test_invalid_request_tells_the_agent_to_fix_its_input(self) -> None:
        refusal = await self.refused(GraphInvalidRequestError("invalid ApplyPatchRequest: patch: too many operations"))
        assert refusal["family"] == "invalid_input"
        assert refusal["reason"] == "INVALID_REQUEST"
        assert "Fix the input" in refusal["message"]
        assert "too many operations" in refusal["detail"]
        assert "retry later" not in refusal["message"]

    @pytest.mark.parametrize("error", [GraphUnsupportedError("filesystem transfers"), NotImplementedError("zstd")])
    async def test_unsupported_is_not_retried(self, error: BaseException) -> None:
        refusal = await self.refused(error)
        assert refusal["family"] == "unsupported"
        assert refusal["reason"] == "UNSUPPORTED"
        assert "do not retry" in refusal["message"]

    async def test_retryable_transport_error_says_retry_later(self) -> None:
        refusal = await self.refused(
            GraphTransportError("UNAVAILABLE", "shard down", reason="GRAPH_SUSPECT", retryable=True)
        )
        assert refusal["family"] == "unavailable"
        assert refusal["reason"] == "GRAPH_SUSPECT"
        assert "retry later" in refusal["message"]
        assert "status: UNAVAILABLE" in refusal["hints"]

    @pytest.mark.parametrize("code", ["PERMISSION_DENIED", "UNAUTHENTICATED"])
    async def test_access_errors_are_not_retried(self, code: str) -> None:
        refusal = await self.refused(GraphTransportError(code, "no token"))
        assert refusal["family"] == "permission"
        assert refusal["reason"] == code
        assert "do not retry" in refusal["message"]
        assert "retry later" not in refusal["message"]

    async def test_other_final_transport_errors_say_retrying_does_not_help(self) -> None:
        refusal = await self.refused(GraphTransportError("INTERNAL", "boom"))
        assert refusal["family"] == "service_failure"
        assert "will not help" in refusal["message"]

    async def test_a_service_refusal_stays_structured(self) -> None:
        refusal = await self.refused(GateViolationError(graph_enums_pb2.GATE_VIOLATION, "closed vocabulary"))
        assert refusal["family"] == "gate_violation"
        assert refusal["reason"] == "GATE_VIOLATION"

    async def test_an_unexpected_exception_hides_its_text_and_asks_to_retry(self) -> None:
        refusal = await self.refused(RuntimeError("SECRET-HOST-10.0.0.1"))
        assert refusal["family"] == "unavailable"
        assert "retry later" in refusal["message"]
        assert "SECRET-HOST" not in json.dumps(refusal)

    @pytest.mark.parametrize(
        "call",
        [
            lambda k: k.describe(graph_id="g"),
            lambda k: k.search(["g"], sparql="ASK {}"),
            lambda k: k.validate("g", add_triples=[{"subject": "a", "predicate": "b", "object": "c"}]),
            lambda k: k.inspect("g", uris=["a"]),
            lambda k: k.import_graph("g", content="x"),
            lambda k: k.export_graph("g"),
            lambda k: k.schema("g"),
        ],
    )
    async def test_every_protocol_maps_a_transport_error(self, call: Any) -> None:
        kit = GraphTools(StubGraph(GraphTransportError("PERMISSION_DENIED", "no")))  # type: ignore[arg-type]
        assert Out.refused(await call(kit))["family"] in {"permission", "invalid_input"}


class TestLogging:
    """Failures are logged with the session ids, local values in the message."""

    @staticmethod
    def kit(error: BaseException) -> GraphTools:
        context = SimpleNamespace(
            session=SimpleNamespace(
                mission_id="missions:1",
                setup_version_id="sv-1",
                current_ids=lambda: {"mission_id": "missions:1", "job_id": "j1"},
            ),
            callbacks=SimpleNamespace(),
        )
        return GraphTools(StubGraph(error), context)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "error",
        [
            GraphInvalidRequestError("bad"),
            GraphUnsupportedError("no"),
            GraphTransportError("UNAVAILABLE", retryable=True),
            GraphTransportError("PERMISSION_DENIED"),
        ],
    )
    async def test_known_failures_warn_with_the_ids(
        self, error: BaseException, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log = MagicMock()
        monkeypatch.setattr(kit_module, "logger", log)
        Out.refused(await self.kit(error).edit("g", add_triples=CHANGE))
        log.warning.assert_called_once()
        assert log.warning.call_args.kwargs["extra"] == {"mission_id": "missions:1", "job_id": "j1"}
        assert log.warning.call_args.args[1] == "edit"

    async def test_unexpected_failures_log_the_traceback_with_the_ids(self, monkeypatch: pytest.MonkeyPatch) -> None:
        log = MagicMock()
        monkeypatch.setattr(kit_module, "logger", log)
        Out.refused(await self.kit(RuntimeError("x")).edit("g", add_triples=CHANGE))
        log.exception.assert_called_once()
        assert log.exception.call_args.kwargs["extra"] == {"mission_id": "missions:1", "job_id": "j1"}

    async def test_without_a_context_no_extra_is_attached(self, monkeypatch: pytest.MonkeyPatch) -> None:
        log = MagicMock()
        monkeypatch.setattr(kit_module, "logger", log)
        Out.refused(await GraphTools(StubGraph(RuntimeError("x"))).edit("g", add_triples=CHANGE))  # type: ignore[arg-type]
        assert log.exception.call_args.kwargs["extra"] is None

"""A request that breaks the proto rules is ``GraphInvalidRequestError`` on every path; one at the bound is accepted.

Three paths refuse it: the local engine, the gRPC client before sending (``prepare``) and, when the client does not
check, the server's request validation (``INVALID_ARGUMENT``, including the message-level CEL rules that have no field
path): the SDK ``ValidationServerInterceptor`` in process, the shard's own on the live backend. The refusal names the
field (``snake_case`` in the SDK, ``camelCase`` on the shard) or the CEL rule. None of them ends in ``UNKNOWN``,
which would open the circuit breaker.
"""

import logging
import re
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Backend, Harness, UncheckedGrpcGraph

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.services.graph import GraphInvalidRequestError, GraphStrategy

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Malformed:
    """One malformed request per rule family: the call, and what the refusal must name."""

    @staticmethod
    async def drain(stream: Any) -> list[Any]:
        return [f async for f in stream]

    @staticmethod
    def field(path: str) -> str:
        """A pattern matching a field path in ``snake_case`` or ``camelCase``."""
        camel = re.sub(r"_([a-z0-9])", lambda m: m.group(1).upper(), path)
        return f"({re.escape(path)}|{re.escape(camel)})"

    @classmethod
    def cases(cls) -> dict[str, tuple[Callable[[GraphStrategy], Awaitable[Any]], str]]:
        """The malformed calls by name, each with the pattern its refusal must contain."""
        f = cls.field
        return {
            "create_without_schema_mode": (
                lambda g: g.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref())),
                f("schema_mode"),
            ),
            "get_without_ref": (lambda g: g.get_graph(graph_dto_pb2.GetGraphRequest()), f("ref")),
            "drop_expected_version_zero": (
                lambda g: g.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref())),
                f("expected_version"),
            ),
            "patch_create_without_schema_mode": (
                lambda g: g.apply_patch(Req.patch("g", ("a", "p", "1"), create_if_missing=True)),
                "apply_patch.create_needs_mode",
            ),
            "patch_without_operations": (
                lambda g: g.apply_patch(
                    graph_dto_pb2.ApplyPatchRequest(
                        ref=Build.ref(), patch=graph_messages_pb2.PatchBody(), expected_version=1
                    )
                ),
                "set operations or sparql_update, not both, and not neither",
            ),
            "patch_over_1000_operations": (
                lambda g: g.apply_patch(
                    Req.patch("g", *((f"s{i}", "p", "o") for i in range(1001)), expected_version=1)
                ),
                f("patch.operations"),
            ),
            "rules_without_change": (
                lambda g: g.set_graph_rules(graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), expected_version=1)),
                "set_graph_rules_request.not_empty",
            ),
            "batch_duplicate_graph": (
                lambda g: g.apply_batch(Req.batch(("a", ("x", "p", "1"), 1), ("a", ("x", "p", "2"), 1))),
                "apply_batch.distinct_graphs",
            ),
            "batch_single_item": (lambda g: g.apply_batch(Req.batch(("a", ("x", "p", "1"), 1))), f("items")),
            "diff_from_after_to": (
                lambda g: cls.drain(
                    g.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=5, to_version=2))
                ),
                "diff_versions.order",
            ),
            "query_without_dataset": (
                lambda g: cls.drain(g.query(graph_dto_pb2.QueryRequest(sparql="SELECT * WHERE {?s ?p ?o}"))),
                "dataset",
            ),
            "query_timeout_over_30s": (
                lambda g: cls.drain(g.query(Req.select("g", timeout_ms=30_001))),
                f("timeout_ms"),
            ),
            "pin_without_sha": (
                lambda g: g.pin_ontology(graph_dto_pb2.PinOntologyRequest(content=b"x")),
                f("expected_sha256"),
            ),
            "restore_target_zero": (
                lambda g: g.restore_version(graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), expected_version=1)),
                f("target_version"),
            ),
            "strict_without_ontology": (
                lambda g: g.create_graph(Req.create(schema_mode=graph_enums_pb2.STRICT)),
                "create_graph.strict_needs_ontology",
            ),
            "users_graph_public": (
                lambda g: g.create_graph(Req.create(visibility=common_enums_pb2.PUBLIC)),
                "create_graph.users_not_public",
            ),
            "graph_id_with_slash": (lambda g: g.create_graph(Req.create("a/b")), f("ref.graph_id")),
            "graph_id_of_256_chars": (lambda g: g.create_graph(Req.create("x" * 256)), f("ref.graph_id")),
            "key_of_15_chars": (lambda g: g.create_graph(Req.create(idempotency_key="k" * 15)), f("idempotency_key")),
            "key_of_129_chars": (lambda g: g.create_graph(Req.create(idempotency_key="k" * 129)), f("idempotency_key")),
        }

    @classmethod
    def names(cls) -> list[str]:
        return list(cls.cases())


@pytest.mark.parity
class TestEveryPathRefuses:
    @pytest.mark.parametrize("name", Malformed.names())
    async def test_refused_before_sending(
        self, name: str, harness: Harness, alice: GraphStrategy, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        call, named = Malformed.cases()[name]
        with pytest.raises(GraphInvalidRequestError, match=named):
            await call(alice)
        logged = [m for m in caplog.messages if m.startswith("[VALIDATE GRAPH-")]
        if harness.kind == "default":
            assert len(logged) == 1
            assert re.fullmatch(r"\[VALIDATE GRAPH-EMBEDDED-PREPARE\] \w+Request refused by the proto rules", logged[0])
        else:
            assert logged == []


@pytest.mark.wire
class TestServerValidation:
    """A client that does not check: the server's own validation refuses, with ``INVALID_ARGUMENT``."""

    @pytest.mark.parametrize("kind", Backend.all()[1:])
    @pytest.mark.parametrize("name", Malformed.names())
    async def test_server_refuses_what_the_client_did_not_check(
        self, name: str, harness: Harness, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        client = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
        call, named = Malformed.cases()[name]
        with pytest.raises(GraphInvalidRequestError, match=named):
            await call(client)
        logged = [m for m in caplog.messages if m.startswith("[VALIDATE GRAPH-ERROR-MAP]")]
        assert logged == ["[VALIDATE GRAPH-ERROR-MAP] INVALID_ARGUMENT -> GraphInvalidRequestError"]
        breaker = CircuitBreaker.get_or_create("GraphService")
        assert (breaker.state, breaker._failure_count) == (CBState.CLOSED, 0)

    @pytest.mark.parametrize("kind", Backend.all()[1:])
    async def test_invalid_requests_never_open_the_circuit(self, harness: Harness) -> None:
        client = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
        cases = Malformed.cases()
        for _ in range(8):  # fail_max is 5: UNKNOWN would have opened it
            for name in ("diff_from_after_to", "batch_duplicate_graph"):
                with pytest.raises(GraphInvalidRequestError):
                    await cases[name][0](client)
        breaker = CircuitBreaker.get_or_create("GraphService")
        assert (breaker.state, breaker._failure_count) == (CBState.CLOSED, 0)
        assert (await client.create_graph(Req.create())).graph.version == 1


@pytest.mark.parity
class TestBounds:
    """A value at its bound passes the rules: the refusal starts one past it."""

    @pytest.mark.parametrize(
        "graph_id",
        ["x" * 255, "é" * 255, "\U0001d53e" * 255, "Graph id: déjà vu (ünïcode) ✓"],
        ids=["ascii-255", "latin-255", "astral-255", "mixed"],
    )
    async def test_graph_id_up_to_255_characters(self, graph_id: str, harness: Harness, alice: GraphStrategy) -> None:
        created = await alice.create_graph(Req.create(graph_id))
        assert created.graph.ref.graph_id == graph_id
        page = await alice.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))
        assert [g.ref.graph_id for g in page.graphs] == [graph_id]

    @pytest.mark.parametrize("length", [16, 128])
    async def test_idempotency_key_of_16_to_128_characters(self, length: int, alice: GraphStrategy) -> None:
        created = await alice.create_graph(Req.create(idempotency_key="k" * length))
        assert (created.graph.version, created.idempotent_replay) == (1, False)
        again = await alice.create_graph(Req.create(idempotency_key="k" * length))
        assert (again.graph.graph_uid, again.idempotent_replay) == (created.graph.graph_uid, True)

    async def test_query_timeout_of_30_seconds(self, alice: GraphStrategy) -> None:
        await alice.create_graph(Req.create())
        frames = await Malformed.drain(alice.query(Req.select("g", timeout_ms=30_000)))
        assert [f.WhichOneof("frame") for f in frames] == ["header", "trailer"]

    async def test_patch_of_1000_operations(self, alice: GraphStrategy) -> None:
        await alice.create_graph(Req.create())
        result = await alice.apply_patch(
            Req.patch("g", *((f"s{i}", "p", "o") for i in range(1000)), expected_version=1)
        )
        assert (result.triples_added, result.graph.triple_count) == (1000, 1000)

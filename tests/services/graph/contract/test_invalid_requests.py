"""A request that breaks the proto rules: refused as ``GraphInvalidRequestError`` on every path.

Three paths refuse it: the local engine, the gRPC client before sending (``prepare``) and, when the client does not
check, the server's ``ValidationServerInterceptor`` (``INVALID_ARGUMENT``, including the message-level CEL rules that
have no field path). None of them may end in ``UNKNOWN`` (which would open the circuit breaker).
"""

from collections.abc import Awaitable, Callable
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness, UncheckedGrpcGraph

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.services.graph import GraphInvalidRequestError, GraphStrategy

pytestmark = pytest.mark.contract

Call = Callable[[GraphStrategy], Awaitable[Any]]


async def drain(stream: Any) -> list[Any]:
    return [f async for f in stream]


class Malformed:
    """One malformed request per rule family, as a call on a strategy."""

    CASES: ClassVar[dict[str, Call]] = {
        "create_without_schema_mode": lambda g: g.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref())),
        "get_without_ref": lambda g: g.get_graph(graph_dto_pb2.GetGraphRequest()),
        "drop_expected_version_zero": lambda g: g.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref())),
        "patch_create_without_schema_mode": lambda g: g.apply_patch(
            Req.patch("g", ("a", "p", "1"), create_if_missing=True)
        ),
        "patch_without_operations": lambda g: g.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=graph_messages_pb2.PatchBody(), expected_version=1)
        ),
        "rules_without_change": lambda g: g.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), expected_version=1)
        ),
        "batch_duplicate_graph": lambda g: g.apply_batch(Req.batch(("a", ("x", "p", "1"), 1), ("a", ("x", "p", "2"), 1))),
        "batch_single_item": lambda g: g.apply_batch(Req.batch(("a", ("x", "p", "1"), 1))),
        "diff_from_after_to": lambda g: drain(
            g.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=5, to_version=2))
        ),
        "query_without_dataset": lambda g: drain(g.query(graph_dto_pb2.QueryRequest(sparql="SELECT * WHERE {?s ?p ?o}"))),
        "pin_without_sha": lambda g: g.pin_ontology(graph_dto_pb2.PinOntologyRequest(content=b"x")),
        "restore_target_zero": lambda g: g.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), expected_version=1)
        ),
    }


class TestEveryPathRefuses:
    @pytest.mark.parametrize("name", list(Malformed.CASES))
    async def test_refused_on_the_strategy_under_test(self, name: str, alice: GraphStrategy) -> None:
        with pytest.raises(GraphInvalidRequestError):
            await Malformed.CASES[name](alice)

    @pytest.mark.grpc
    @pytest.mark.parametrize("name", list(Malformed.CASES))
    async def test_server_validation_refuses_what_the_client_did_not_check(self, name: str) -> None:
        harness = Harness("grpc")
        try:
            client = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
            with pytest.raises(GraphInvalidRequestError, match=r"invalid|dataset"):
                await Malformed.CASES[name](client)
            assert CircuitBreaker.get_or_create("GraphService").state == CBState.CLOSED
        finally:
            await harness.close()

    @pytest.mark.grpc
    async def test_invalid_requests_never_open_the_circuit(self) -> None:
        harness = Harness("grpc")
        try:
            client = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
            for _ in range(8):  # fail_max is 5: UNKNOWN would have opened it
                for name in ("diff_from_after_to", "batch_duplicate_graph"):
                    with pytest.raises(GraphInvalidRequestError):
                        await Malformed.CASES[name](client)
            breaker = CircuitBreaker.get_or_create("GraphService")
            assert (breaker.state, breaker._failure_count) == (CBState.CLOSED, 0)
        finally:
            await harness.close()


class TestMessageLevelRules:
    @pytest.mark.grpc
    @pytest.mark.parametrize(
        ("name", "rule"),
        [("diff_from_after_to", "diff_versions.order"), ("batch_duplicate_graph", "apply_batch")],
    )
    async def test_text_names_the_cel_rule(self, name: str, rule: str) -> None:
        harness = Harness("grpc")
        try:
            client = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
            with pytest.raises(GraphInvalidRequestError) as info:
                await Malformed.CASES[name](client)
            assert rule in str(info.value)
        finally:
            await harness.close()

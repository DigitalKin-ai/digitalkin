"""Error parity: the same request is refused the same way (class, reason, every field) on both strategies.

Each scenario runs once on DefaultGraph and once on GrpcGraph over a server wrapping DefaultGraph, and the outcomes
are compared: an in-band refusal must come back as the same exception class carrying the same ``GraphError``;
a malformed request as ``GraphInvalidRequestError``; an unsupported feature as ``NotImplementedError``.
"""

from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import TTL, Req
from tests.services.graph.contract.conftest import Harness

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.services.graph import GraphInvalidRequestError, GraphServiceError, GraphStrategy, GraphTransportError

pytestmark = pytest.mark.contract

ORGS = graph_enums_pb2.ORGANIZATIONS


class Run:
    """Reduce a call to what both strategies must agree on."""

    @staticmethod
    async def outcome(call: Callable[[], Awaitable[Any]]) -> tuple[Any, ...]:
        try:
            result = await call()
        except GraphServiceError as e:
            wire = e.to_proto()
            verdicts = [(v.gate_id, v.status, v.row_count) for v in wire.gate_report.verdicts]
            wire.ClearField("gate_report")  # receipts carry timestamps and durations: compare the verdicts
            return ("refused", type(e).__name__, e.reason_name, wire.SerializeToString(deterministic=True), verdicts)
        except GraphInvalidRequestError:
            return ("invalid",)
        except NotImplementedError:
            return ("unsupported",)
        except GraphTransportError as e:
            return ("transport", e.code, e.reason, e.retryable)
        if isinstance(result, list):
            return ("ok", [f.WhichOneof("frame") for f in result])
        return ("ok", type(result).__name__)

    @staticmethod
    async def frames(stream: Any) -> list[Any]:
        return [f async for f in stream]


class Scenarios:  # ruff: ignore[too-many-public-methods]
    """One refusal each; ``alice`` and ``bob`` are members of one organization, ``mallory`` of another."""

    @staticmethod
    async def graph_not_found(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        return await Run.outcome(lambda: alice.get_graph(Req.get("nope")))

    @staticmethod
    async def graph_already_exists(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        return await Run.outcome(lambda: alice.create_graph(Req.create()))

    @staticmethod
    async def version_conflict(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        return await Run.outcome(lambda: alice.apply_patch(Req.patch("g", ("a", "p", "1"), expected_version=9)))

    @staticmethod
    async def idempotency_key_reused(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        await alice.apply_patch(
            Req.patch("g", ("a", "p", "1"), create_if_missing=True, schema_mode=graph_enums_pb2.OPEN, idempotency_key="k" * 20)
        )
        return await Run.outcome(lambda: alice.apply_patch(Req.patch("g", ("a", "p", "OTHER"), idempotency_key="k" * 20)))

    @staticmethod
    async def gate_violation(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        return await Run.outcome(
            lambda: alice.apply_patch(Req.patch("g", ("a", "bad", "x"), expected_version=1, call_gates=[Req.gate()]))
        )

    @staticmethod
    async def definition_invalid(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        bad = graph_messages_pb2.GateDefinition(gate_id="SYNTAX", sparql="SELEC nope", pass_when=graph_enums_pb2.EMPTY)
        return await Run.outcome(lambda: alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[bad])))

    @staticmethod
    async def strict_without_ontology(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        return await Run.outcome(lambda: alice.create_graph(Req.create(schema_mode=graph_enums_pb2.STRICT)))

    @staticmethod
    async def query_syntax(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        return await Run.outcome(lambda: Run.frames(alice.query(Req.select("g", sparql="SELEC ?s"))))

    @staticmethod
    async def query_rejected(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        sparql = "SELECT ?s WHERE { SERVICE <http://x/> { ?s ?p ?o } }"
        return await Run.outcome(lambda: Run.frames(alice.query(Req.select("g", sparql=sparql))))

    @staticmethod
    async def query_on_missing_graph(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        return await Run.outcome(lambda: Run.frames(alice.query(Req.select("nope"))))

    @staticmethod
    async def named_query_not_found(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        query = graph_messages_pb2.NamedQuery(query_id="q", sparql="SELECT ?s WHERE { ?s ?p ?o }")
        sha = (await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query]))).query_set_sha256
        request = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=sha,
            query_id="missing",
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))]),
        )
        return await Run.outcome(lambda: Run.frames(alice.run_named_query(request)))

    @staticmethod
    async def patch_too_large_for_limits(h: Harness) -> tuple[Any, ...]:
        limits = graph_messages_pb2.GraphLimits(
            max_triples_per_graph=10, max_triples_per_organization=10, max_graphs_per_scope=9,
            max_operations_per_patch=1, max_dataset_graphs=5,
        )  # fmt: skip
        alice = await h.caller("alice", limits=limits)
        await alice.create_graph(Req.create())
        return await Run.outcome(lambda: alice.apply_patch(Req.patch("g", ("a", "p", "1"), ("a", "p", "2"), expected_version=1)))

    @staticmethod
    async def triple_quota(h: Harness) -> tuple[Any, ...]:
        limits = graph_messages_pb2.GraphLimits(
            max_triples_per_graph=1, max_triples_per_organization=10, max_graphs_per_scope=9,
            max_operations_per_patch=9, max_dataset_graphs=5,
        )  # fmt: skip
        alice = await h.caller("alice", limits=limits)
        await alice.create_graph(Req.create())
        return await Run.outcome(lambda: alice.apply_patch(Req.patch("g", ("a", "p", "1"), ("a", "p", "2"), expected_version=1)))

    @staticmethod
    async def request_over_the_size_cap(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        big = graph_dto_pb2.PinOntologyRequest(  # content within its own cap, request over the 3.5 MiB cap
            expected_sha256="a" * 64, format=graph_enums_pb2.N_TRIPLES, content=b"a" * 3_670_000
        )
        return await Run.outcome(lambda: alice.pin_ontology(big))

    @staticmethod
    async def not_responsible(h: Harness) -> tuple[Any, ...]:
        alice, bob = await h.caller("alice"), await h.caller("bob")
        await alice.create_graph(Req.create("shared", visibility=common_enums_pb2.INTERNAL))
        acl = await alice.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=Build.ref("shared")))
        view = graph_messages_pb2.AclEntry(
            role=common_enums_pb2.ORG_MEMBER, action=graph_enums_pb2.VIEW, state=graph_enums_pb2.ENTRY_ACTIVE
        )
        await alice.set_graph_acl(
            graph_dto_pb2.SetGraphAclRequest(
                ref=Build.ref("shared"), visibility=common_enums_pb2.INTERNAL, entries=[view], expected_acl_version=acl.acl_version
            )
        )
        return await Run.outcome(lambda: bob.apply_patch(Req.patch("shared", ("a", "p", "1"), expected_version=1)))

    @staticmethod
    async def role_denied_on_organization_graph(h: Harness) -> tuple[Any, ...]:
        alice, bob = await h.caller("alice"), await h.caller("bob")
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("org", ORGS), schema_mode=graph_enums_pb2.OPEN))
        return await Run.outcome(
            lambda: bob.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref("org", ORGS), expected_version=1))
        )

    @staticmethod
    async def other_organization_cannot_see(h: Harness) -> tuple[Any, ...]:
        alice, mallory = await h.caller("alice"), await h.caller("mallory", org="evil")
        await alice.create_graph(Req.create())
        return await Run.outcome(lambda: mallory.get_graph(Req.get("g")))

    @staticmethod
    async def rdf_parse(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        return await Run.outcome(lambda: alice.import_graph(Req.header(), [b"this is ((( not turtle"]))

    @staticmethod
    async def empty_import(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        return await Run.outcome(lambda: alice.import_graph(Req.header(), [b"@prefix ex: <http://example.org/> ."]))

    @staticmethod
    async def import_sha_mismatch(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        return await Run.outcome(lambda: alice.import_graph(Req.header(sha256="0" * 64), [TTL]))

    @staticmethod
    async def batch_item_missing_graph(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create("a"))
        return await Run.outcome(lambda: alice.apply_batch(Req.batch(("a", ("x", "p", "1"), 1), ("zzz", ("x", "p", "2"), 1))))

    @staticmethod
    async def batch_cas_conflict_names_the_item(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create("a"))
        await alice.create_graph(Req.create("b"))
        return await Run.outcome(lambda: alice.apply_batch(Req.batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 5))))

    @staticmethod
    async def version_not_restorable(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        await Req.history(alice)
        return await Run.outcome(
            lambda: alice.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=Build.ref("g"), target_version=99, expected_version=3)
            )
        )

    @staticmethod
    async def diff_on_missing_graph(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        request = graph_dto_pb2.DiffVersionsRequest(ref=Build.ref("nope"), from_version=1, to_version=2)
        return await Run.outcome(lambda: Run.frames(alice.diff_versions(request)))

    @staticmethod
    async def export_on_missing_graph(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        request = graph_dto_pb2.ExportRequest(ref=Build.ref("nope"), format=graph_enums_pb2.N_TRIPLES)
        return await Run.outcome(lambda: Run.frames(alice.export_graph(request)))

    @staticmethod
    async def import_into_filesystem_is_unsupported(h: Harness) -> tuple[Any, ...]:
        alice = await h.caller("alice")
        return await Run.outcome(lambda: alice.import_graph(Req.header(file_id="files:x"), []))

    @classmethod
    def names(cls) -> list[str]:
        return [n for n, v in vars(cls).items() if isinstance(v, staticmethod)]


@pytest.fixture
async def pair():
    CircuitBreaker.clear_all()
    local, remote = Harness("default"), Harness("grpc")
    yield local, remote
    await local.close()
    await remote.close()


@pytest.mark.grpc
class TestRefusalParity:
    @pytest.mark.parametrize("name", Scenarios.names())
    async def test_same_outcome_on_both_strategies(self, name: str, pair: tuple[Harness, Harness]) -> None:
        scenario = vars(Scenarios)[name].__func__
        local, remote = pair
        expected = await scenario(local)
        got = await scenario(remote)
        assert got == expected

    @pytest.mark.parametrize("name", Scenarios.names())
    async def test_scenario_is_refused_not_accepted(self, name: str, pair: tuple[Harness, Harness]) -> None:
        """Guard the scenarios: each one ends in a refusal (``ok`` would mean it proves nothing)."""
        outcome = await vars(Scenarios)[name].__func__(pair[0])
        assert outcome[0] != "ok", outcome

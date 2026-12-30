"""What the facade promises: one RPC per call, SDK errors unchanged, no protobuf in public signatures.

Also the pager and the codec helpers the facade is built on.
"""

import inspect
import typing
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from google.protobuf.message import Message
from pydantic import BaseModel
from tests.services.graph.client.conftest import Ex, RecordingGraph

import digitalkin.services.graph.client as package
from digitalkin.services.graph import (
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphStrategy,
    GraphTransportError,
    GraphUnsupportedError,
    KnowledgeGraphError,
    VersionConflictError,
)
from digitalkin.services.graph.client import (
    IRI,
    Acl,
    AclEntry,
    FileRef,
    GateDefinition,
    GatePassRule,
    Gates,
    GraphAction,
    GraphHandle,
    GraphSelection,
    ImportMode,
    KnowledgeGraph,
    NamedQueries,
    NamedQuery,
    Ontologies,
    OrgRole,
    Patch,
    RdfFormat,
    Rules,
    SchemaMode,
    Scope,
    Versions,
    models,
)
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.client.paging import Pager
from digitalkin.services.graph.client.terms import Terms

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class Refusing(RecordingGraph):
    """A real engine whose request validation raises a chosen error: every RPC records its request, then fails."""

    def __init__(self, error: KnowledgeGraphError) -> None:
        """Build the engine.

        Args:
            error: Raised by every RPC.
        """
        super().__init__("missions:m1", "setups:s1", "setup_versions:sv-0000000001")
        self.error = error

    def prepare(self, request: Message) -> Any:
        """Refuse every request.

        Args:
            request: The request.

        Raises:
            KnowledgeGraphError: The chosen error.
        """
        raise self.error


class Calls:
    """One facade call per RPC of the strategy."""

    SHA = "a" * 64

    @staticmethod
    async def drain(stream: Any) -> None:
        """Read a stream to its end."""
        async with stream as s:
            async for _ in s:
                pass

    @classmethod
    def table(cls) -> dict[str, Callable[[KnowledgeGraph], Awaitable[Any]]]:
        """``{rpc: call}``: the facade call that reaches each RPC."""
        patch = Patch().add(Ex.iri("a"), Ex.iri("p"), 1)
        return {
            "create_graph": lambda k: k.personal("g").create(),
            "get_graph": lambda k: k.personal("g").get(),
            "list_graphs": lambda k: anext(k.graphs()),
            "drop_graph": lambda k: k.personal("g").drop(expected_version=1),
            "apply_patch": lambda k: k.personal("g").patch(patch),
            "apply_batch": lambda k: k.batch(
                k.personal("g").bind(patch, expected_version=1), k.personal("h").bind(patch, expected_version=1)
            ),
            "validate": lambda k: k.personal("g").validate(),
            "query": lambda k: cls.drain(k.query("SELECT ?s WHERE { ?s ?p ?o }", over=[k.personal("g")])),
            "register_queries": lambda k: k.queries.register([
                NamedQuery(query_id="q", sparql="SELECT ?s WHERE { ?s ?p ?o }")
            ]),
            "run_named_query": lambda k: cls.drain(
                k.queries.run(cls.SHA, "q", over=GraphSelection(scopes=(Scope.USERS,)))
            ),
            "diff_versions": lambda k: cls.drain(k.personal("g").versions.diff(to_version=1)),
            "import_graph": lambda k: k.personal("g").load(b"x", format=RdfFormat.TURTLE, mode=ImportMode.MERGE),
            "export_graph": lambda k: cls.drain(k.personal("g").export(format=RdfFormat.TURTLE)),
            "snapshot": lambda k: k.personal("g").versions.snapshot(),
            "list_versions": lambda k: anext(k.personal("g").versions.list()),
            "restore_version": lambda k: k.personal("g").versions.restore(1, expected_version=2),
            "pin_ontology": lambda k: k.ontologies.pin(b"", format=RdfFormat.TURTLE, expected_sha256=cls.SHA),
            "get_ontology": lambda k: k.ontologies.get(cls.SHA),
            "register_gates": lambda k: k.gates.register([
                GateDefinition(gate_id="G", sparql="x", pass_when=GatePassRule.EMPTY)
            ]),
            "list_gates": lambda k: anext(k.gates.list()),
            "get_query_set": lambda k: anext(k.queries.list(cls.SHA)),
            "set_graph_rules": lambda k: k.personal("g").rules.set(expected_version=1, gate_set_sha256=cls.SHA),
            "get_graph_acl": lambda k: k.personal("g").acl.get(),
            "set_graph_acl": lambda k: k.personal("g").acl.set(
                [AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)], expected_acl_version=1
            ),
            "set_graph_responsible": lambda k: k.personal("g").acl.set_responsible("users:bob", expected_acl_version=1),
            "list_acl_history": lambda k: anext(k.personal("g").acl.history()),
        }


@pytest.mark.wire
class TestOneRpcPerCall:
    def test_the_table_covers_the_26_rpcs(self) -> None:
        assert sorted(Calls.table()) == sorted(GraphStrategy.__abstractmethods__)
        assert len(GraphStrategy.__abstractmethods__) == 26

    @pytest.mark.parametrize("rpc", sorted(Calls.table()))
    async def test_the_call_reaches_its_rpc_and_the_error_comes_back_unchanged(self, rpc: str) -> None:
        error = KnowledgeGraphError("refused by the test engine")
        engine = Refusing(error)
        with pytest.raises(KnowledgeGraphError) as caught:
            await Calls.table()[rpc](KnowledgeGraph(engine))
        assert caught.value is error
        assert [name for name, _ in engine.requests] == [rpc]

    async def test_a_transport_error_keeps_its_fields(self) -> None:
        failure = GraphTransportError("UNAVAILABLE", "down", reason="GRAPH_SUSPECT", retryable=True)
        engine = Refusing(failure)
        with pytest.raises(GraphTransportError) as caught:
            await KnowledgeGraph(engine).personal("g").get()
        assert caught.value is failure
        assert (caught.value.code, caught.value.reason, caught.value.retryable, caught.value.partial) == (
            "UNAVAILABLE",
            "GRAPH_SUSPECT",
            True,
            False,
        )


@pytest.mark.parity
class TestErrorsSurfaceAsSdkErrors:
    async def test_a_refusal(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError) as caught:
            await kg.personal("nope").drop(expected_version=1)
        assert (caught.value.reason, caught.value.message, caught.value.partial) == (
            graph_enums_pb2.GRAPH_NOT_FOUND,
            "graph 'nope' not found",
            False,
        )

    async def test_a_conflict_carries_both_versions(self, kg: KnowledgeGraph) -> None:
        handle = kg.personal("v")
        await handle.patch(Patch().add(Ex.iri("a"), Ex.iri("p"), 1), create=SchemaMode.OPEN)
        with pytest.raises(VersionConflictError) as caught:
            await handle.patch(Patch().add(Ex.iri("a"), Ex.iri("p"), 2), expected_version=9)
        assert (caught.value.reason, caught.value.expected_version, caught.value.actual_version) == (
            graph_enums_pb2.VERSION_CONFLICT,
            9,
            1,
        )

    async def test_an_invalid_request(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await kg.personal("v").drop(expected_version=0)
        assert str(caught.value) == "invalid DropGraphRequest: expected_version: must be greater than or equal to 1"

    async def test_an_unsupported_feature(self, kg: KnowledgeGraph) -> None:
        await kg.personal("v").create()
        with pytest.raises(GraphUnsupportedError) as caught:
            await kg.personal("v").load(FileRef(file_id="files:abc"), format=RdfFormat.TURTLE)
        assert isinstance(caught.value, NotImplementedError)


@pytest.mark.contract
class TestBuilderErrors:
    def test_a_patch_refuses_an_unbounded_removal(self) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            Patch().remove_matching()
        assert str(caught.value) == "remove_matching needs a subject or a predicate"

    def test_an_empty_iri_is_refused(self) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            IRI("")
        assert str(caught.value) == "an IRI cannot be empty"


@pytest.mark.contract
class TestNoProtobufInPublicSignatures:
    @staticmethod
    def mentions_proto(annotation: object) -> bool:
        """Whether an annotation names a protobuf type."""
        text = repr(annotation)
        return "_pb2" in text or "google.protobuf" in text

    @pytest.mark.parametrize(
        ("cls", "known"),
        [
            (KnowledgeGraph, "query"),
            (GraphHandle, "patch"),
            (Versions, "restore"),
            (Acl, "set_responsible"),
            (Rules, "set"),
            (Ontologies, "pin"),
            (Gates, "register"),
            (NamedQueries, "run"),
        ],
    )
    def test_annotations(self, cls: type, known: str) -> None:
        checked, offending = [], []
        for name, member in inspect.getmembers(cls):
            if name.startswith("_") or not callable(member):
                continue
            checked.append(name)
            offending += [f"{name}.{arg}" for arg, h in typing.get_type_hints(member).items() if self.mentions_proto(h)]
        assert (known in checked, offending) == (True, [])

    def test_models_hold_no_protobuf(self) -> None:
        offending = [
            f"{model.__name__}.{field}"
            for _, model in inspect.getmembers(models, inspect.isclass)
            if model.__module__ == models.__name__ and issubclass(model, BaseModel)
            for field, info in model.model_fields.items()
            if self.mentions_proto(info.annotation)
        ]
        assert offending == []

    def test_public_exports_resolve_and_are_documented(self) -> None:
        assert [name for name in package.__all__ if name not in vars(package)] == []
        members = [("KnowledgeGraph", KnowledgeGraph), *inspect.getmembers(KnowledgeGraph, inspect.isfunction)]
        undocumented = [name for name, member in members if not name.startswith("_") and not inspect.getdoc(member)]
        assert undocumented == []


@pytest.mark.contract
class TestEscapeHatch:
    def test_the_strategy_is_the_port(self) -> None:
        port = RecordingGraph("missions:m1", "setups:s1", "setup_versions:sv-0000000001")
        assert KnowledgeGraph(port).port is port

    async def test_a_raw_call_through_the_port(self, kg: KnowledgeGraph) -> None:
        created = await kg.personal("g").create()
        raw = await kg.port.get_graph(
            graph_dto_pb2.GetGraphRequest(ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"))
        )
        assert (raw.graph.version, raw.graph.graph_uid) == (1, created.graph_uid)


@pytest.mark.unit
class TestPager:
    class Source:
        """A listing of ``range(total)`` served offset by offset."""

        def __init__(self, total: int, cap: int | None = None, reports_total: bool = True) -> None:
            """Build the listing.

            Args:
                total: Items in the listing.
                cap: Server-side page cap.
                reports_total: Whether ``total_count`` is sent.
            """
            self.total, self.cap, self.reports_total = total, cap, reports_total
            self.calls: list[tuple[int, int]] = []

        async def fetch(self, offset: int, limit: int) -> tuple[list[int], int]:
            """Serve one page."""
            self.calls.append((offset, limit))
            size = min(limit, self.cap) if self.cap else limit
            return list(range(offset, min(offset + size, self.total))), self.total if self.reports_total else 0

    async def test_follows_until_the_total(self) -> None:
        source = self.Source(5)
        assert [i async for i in Pager.iterate(source.fetch, page_size=2)] == [0, 1, 2, 3, 4]
        assert source.calls == [(0, 2), (2, 2), (4, 2)]

    async def test_a_server_cap_below_the_page_size_is_not_the_end(self) -> None:
        source = self.Source(5, cap=2)
        assert [i async for i in Pager.iterate(source.fetch, page_size=4)] == [0, 1, 2, 3, 4]
        assert source.calls == [(0, 4), (2, 4), (4, 4)]

    async def test_without_a_total_it_stops_on_an_empty_page(self) -> None:
        source = self.Source(3, reports_total=False)
        assert [i async for i in Pager.iterate(source.fetch, page_size=2)] == [0, 1, 2]
        assert source.calls == [(0, 2), (2, 2), (3, 2)]

    async def test_an_exact_multiple_stops_on_the_total(self) -> None:
        source = self.Source(4)
        assert [i async for i in Pager.iterate(source.fetch, page_size=2)] == [0, 1, 2, 3]
        assert source.calls == [(0, 2), (2, 2)]

    async def test_empty_listing(self) -> None:
        source = self.Source(0)
        assert [i async for i in Pager.iterate(source.fetch)] == []
        assert source.calls == [(0, 50)]

    async def test_stops_reading_when_the_consumer_stops(self) -> None:
        source = self.Source(100)
        async for _ in Pager.iterate(source.fetch, page_size=10):
            break
        assert source.calls == [(0, 10)]


@pytest.mark.edge_case
class TestCodecDetails:
    @pytest.mark.parametrize(
        ("seconds", "millis"),
        [(None, None), (0.0004, 1), (1, 1000), (2.5, 2500), (0.0011, 2), (30.0, 30_000), (0, 1), (-5, 1)],
    )
    def test_timeout_conversion(self, seconds: float | None, millis: int | None) -> None:
        assert GraphCodec.timeout_ms(seconds) == millis

    @pytest.mark.parametrize("key", ["mine-000000000000000", "é" * 16, "k" * 128])
    def test_a_caller_key_is_kept(self, key: str) -> None:
        assert GraphCodec.key(key) == key

    @pytest.mark.parametrize("given", [None, ""])
    def test_a_missing_key_is_a_fresh_uuid4(self, given: str | None) -> None:
        keys = [GraphCodec.key(given) for _ in range(50)]
        assert len(set(keys)) == 50
        assert {uuid.UUID(k).version for k in keys} == {4}
        assert {len(k) for k in keys} == {36}

    def test_a_float_is_coerced_to_a_double(self) -> None:
        assert (Terms.coerce(1.5).lexical, Terms.coerce(1.5).datatype) == ("1.5", Ex.XSD + "double")

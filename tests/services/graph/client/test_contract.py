"""What the facade promises: one RPC per call, SDK errors unchanged, no protobuf in public signatures."""

import inspect
import typing

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_messages_pb2
from pydantic import BaseModel
from tests.services.graph.client.conftest import Iri

import digitalkin.services.graph.client as package
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.services.graph import (
    DefaultGraph,
    EmbeddedGraphDb,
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

a, p = Iri.of("a"), Iri.of("p")
SHA = "a" * 64
PATCH = Patch().add(a, p, 1)


async def drain(stream) -> None:
    async with stream as s:
        async for _ in s:
            pass


# (RPC called by the facade, the facade call)
CALLS = {
    "create_graph": lambda k: k.personal("g").create(),
    "get_graph": lambda k: k.personal("g").get(),
    "list_graphs": lambda k: anext(k.graphs()),
    "drop_graph": lambda k: k.personal("g").drop(expected_version=1),
    "apply_patch": lambda k: k.personal("g").patch(PATCH),
    "apply_batch": lambda k: k.batch(
        k.personal("g").bind(PATCH, expected_version=1), k.personal("h").bind(PATCH, expected_version=1)
    ),
    "validate": lambda k: k.personal("g").validate(),
    "query": lambda k: drain(k.query("SELECT ?s WHERE { ?s ?p ?o }", over=[k.personal("g")])),
    "register_queries": lambda k: k.queries.register([NamedQuery(query_id="q", sparql="SELECT ?s WHERE { ?s ?p ?o }")]),
    "run_named_query": lambda k: drain(k.queries.run(SHA, "q", over=GraphSelection(scopes=(Scope.USERS,)))),
    "diff_versions": lambda k: drain(k.personal("g").versions.diff(to_version=1)),
    "import_graph": lambda k: k.personal("g").load(b"", format=RdfFormat.TURTLE, mode=ImportMode.MERGE),
    "export_graph": lambda k: drain(k.personal("g").export(format=RdfFormat.TURTLE)),
    "snapshot": lambda k: k.personal("g").versions.snapshot(),
    "list_versions": lambda k: anext(k.personal("g").versions.list()),
    "restore_version": lambda k: k.personal("g").versions.restore(1, expected_version=2),
    "pin_ontology": lambda k: k.ontologies.pin(b"", format=RdfFormat.TURTLE, expected_sha256=SHA),
    "get_ontology": lambda k: k.ontologies.get(SHA),
    "register_gates": lambda k: k.gates.register([GateDefinition(gate_id="G", sparql="x", pass_when=GatePassRule.EMPTY)]),
    "list_gates": lambda k: anext(k.gates.list()),
    "get_query_set": lambda k: anext(k.queries.list(SHA)),
    "set_graph_rules": lambda k: k.personal("g").rules.set(expected_version=1, gate_set_sha256=SHA),
    "get_graph_acl": lambda k: k.personal("g").acl.get(),
    "set_graph_acl": lambda k: k.personal("g").acl.set(
        [AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)], expected_acl_version=1
    ),
    "set_graph_responsible": lambda k: k.personal("g").acl.set_responsible("users:bob", expected_acl_version=1),
    "list_acl_history": lambda k: anext(k.personal("g").acl.history()),
}


class Marker(KnowledgeGraphError):
    """Raised by the armed RPC to prove the facade lets an SDK error through untouched."""


class TestOneRpcPerCall:
    def test_the_table_covers_the_26_rpcs(self) -> None:
        assert len(CALLS) == 26
        assert set(CALLS) == set(GraphStrategy.__abstractmethods__)

    @pytest.mark.parametrize("rpc", sorted(CALLS))
    async def test_the_call_reaches_its_rpc_and_the_error_comes_back_unchanged(self, rpc, monkeypatch) -> None:
        port = DefaultGraph("missions:m", "setups:s", "setup_versions:sv-0000000001", db=EmbeddedGraphDb())
        kg = KnowledgeGraph(port)
        error = Marker("boom")
        hit: list[str] = []

        def arm(name: str):
            if name in {"query", "run_named_query", "diff_versions", "export_graph"}:

                def stream(*args):
                    async def gen():
                        hit.append(name)
                        raise error
                        yield

                    return gen()

                return stream

            async def unary(*args):
                hit.append(name)
                raise error

            return unary

        for name in CALLS:
            if name != rpc:
                monkeypatch.setattr(port, name, arm(name + "_UNEXPECTED"), raising=True)
        monkeypatch.setattr(port, rpc, arm(rpc))
        with pytest.raises(Marker) as caught:
            await CALLS[rpc](kg)
        assert caught.value is error
        assert hit == [rpc]


class TestErrorsSurfaceAsSdkErrors:
    async def test_refusal_invalid_request_unsupported_and_transport(self, kg: KnowledgeGraph, kind: str) -> None:
        with pytest.raises(GraphNotFoundError):
            await kg.personal("nope").drop(expected_version=1)
        with pytest.raises(VersionConflictError):
            await kg.personal("v").patch(PATCH, create=SchemaMode.OPEN)
            await kg.personal("v").patch(PATCH, expected_version=9)
        with pytest.raises(GraphUnsupportedError if kind == "grpc" else NotImplementedError):
            await kg.personal("v").load(FileRef(file_id="files:abc"), format=RdfFormat.TURTLE)

    async def test_transport_error_keeps_its_fields(self, monkeypatch) -> None:
        port = DefaultGraph("missions:m", "setups:s", "setup_versions:sv-0000000001", db=EmbeddedGraphDb())
        failure = GraphTransportError("UNAVAILABLE", "down", reason="GRAPH_SUSPECT", retryable=True)

        async def fail(request):
            raise failure

        monkeypatch.setattr(port, "get_graph", fail)
        with pytest.raises(GraphTransportError) as caught:
            await KnowledgeGraph(port).personal("g").get()
        assert (caught.value.code, caught.value.reason, caught.value.retryable) == ("UNAVAILABLE", "GRAPH_SUSPECT", True)

    async def test_builder_errors_are_sdk_errors(self) -> None:
        with pytest.raises(GraphInvalidRequestError):
            Patch().remove_matching()
        with pytest.raises(KnowledgeGraphError):
            IRI("")


class TestNoProtobufInPublicSignatures:
    @staticmethod
    def mentions_proto(annotation: object) -> bool:
        text = repr(annotation)
        return "_pb2" in text or "google.protobuf" in text

    @pytest.mark.parametrize("cls", [KnowledgeGraph, GraphHandle, Versions, Acl, Rules, Ontologies, Gates, NamedQueries])
    def test_annotations(self, cls) -> None:
        checked = 0
        for name, member in inspect.getmembers(cls):
            if name.startswith("_") or not callable(member):
                continue
            hints = typing.get_type_hints(member)
            assert not any(self.mentions_proto(h) for h in hints.values()), f"{cls.__name__}.{name}"
            checked += 1
        assert checked

    def test_models_hold_no_protobuf(self) -> None:
        for _, model in inspect.getmembers(models, inspect.isclass):
            if model.__module__ == models.__name__ and issubclass(model, BaseModel):
                for field, info in model.model_fields.items():
                    assert not self.mentions_proto(info.annotation), f"{model.__name__}.{field}"

    def test_public_exports_have_docstrings_and_all_resolves(self) -> None:
        for name in package.__all__:
            assert name in vars(package), name
        assert package.KnowledgeGraph.__doc__
        for name, member in inspect.getmembers(KnowledgeGraph, inspect.isfunction):
            if not name.startswith("_"):
                assert member.__doc__, name


class TestModuleContextGraph:
    def test_module_context_holds_a_knowledge_graph(self) -> None:
        port = DefaultGraph("m", "s", "v")
        assert ModuleContext.__annotations__["graph"] is KnowledgeGraph
        assert KnowledgeGraph(port).port is port

    async def test_port_is_the_escape_hatch(self, kg: KnowledgeGraph) -> None:
        await kg.personal("g").create()
        raw = await kg.port.get_graph(
            graph_dto_pb2.GetGraphRequest(ref=graph_messages_pb2.GraphRef(scope="USERS", graph_id="g"))
        )
        assert raw.graph.version == 1


class TestPager:
    @staticmethod
    def source(total: int, cap: int | None = None, reports_total: bool = True):
        calls: list[tuple[int, int]] = []

        async def fetch(offset: int, limit: int):
            calls.append((offset, limit))
            size = min(limit, cap) if cap else limit
            items = list(range(offset, min(offset + size, total)))
            return items, total if reports_total else 0

        return fetch, calls

    async def test_follows_until_the_total(self) -> None:
        fetch, calls = self.source(5)
        assert [i async for i in Pager.iterate(fetch, page_size=2)] == [0, 1, 2, 3, 4]
        assert calls == [(0, 2), (2, 2), (4, 2)]

    async def test_a_server_cap_below_the_page_size_is_not_the_end(self) -> None:
        fetch, calls = self.source(5, cap=2)
        assert len([i async for i in Pager.iterate(fetch, page_size=4)]) == 5
        assert calls == [(0, 4), (2, 4), (4, 4)]

    async def test_without_a_total_it_stops_on_an_empty_page(self) -> None:
        fetch, calls = self.source(3, reports_total=False)
        assert len([i async for i in Pager.iterate(fetch, page_size=2)]) == 3
        assert calls[-1] == (3, 2)

    async def test_empty_listing(self) -> None:
        fetch, calls = self.source(0)
        assert [i async for i in Pager.iterate(fetch)] == []
        assert len(calls) == 1

    async def test_stops_reading_when_the_consumer_stops(self) -> None:
        fetch, calls = self.source(100)
        async for _ in Pager.iterate(fetch, page_size=10):
            break
        assert calls == [(0, 10)]


class TestCodecDetails:
    @pytest.mark.parametrize(("seconds", "millis"), [(None, None), (0.0004, 1), (1, 1000), (2.5, 2500), (0.0011, 2)])
    def test_timeout_conversion(self, seconds, millis) -> None:
        assert GraphCodec.timeout_ms(seconds) == millis

    def test_idempotency_keys(self) -> None:
        assert GraphCodec.key("mine-000000000000000") == "mine-000000000000000"
        generated = {GraphCodec.key(None) for _ in range(50)}
        assert len(generated) == 50
        assert all(len(k) == 36 for k in generated)

    def test_terms_coerce_is_total_on_literal_values(self) -> None:
        assert Terms.coerce(1.5).datatype.endswith("double")

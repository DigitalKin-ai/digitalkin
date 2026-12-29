"""Fixtures and builders of the graph service tests."""

import logging
from collections.abc import AsyncIterator
from typing import Any

import protovalidate
import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GraphStrategy
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.embedded.gates import EmbeddedGates

EX = "http://example.org/"


class Build:
    """Request builders and readers shared by the graph tests."""

    @staticmethod
    def ref(graph_id: str = "g", scope: int = graph_enums_pb2.USERS) -> graph_messages_pb2.GraphRef:
        return graph_messages_pb2.GraphRef(scope=scope, graph_id=graph_id)  # type: ignore[arg-type]

    @staticmethod
    def term(value: str | int) -> graph_messages_pb2.Term:
        if isinstance(value, int):
            return graph_messages_pb2.Term(
                literal=graph_messages_pb2.Literal(
                    lexical=str(value), datatype="http://www.w3.org/2001/XMLSchema#integer"
                )
            )
        if value.startswith('"'):
            return graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=value.strip('"')))
        return graph_messages_pb2.Term(iri=EX + value)

    @staticmethod
    def literal(lexical: str, datatype: str = "", language: str = "") -> graph_messages_pb2.Term:
        """A literal term, spelled out (``datatype`` empty = xsd:string)."""
        return graph_messages_pb2.Term(
            literal=graph_messages_pb2.Literal(lexical=lexical, datatype=datatype, language=language)
        )

    @classmethod
    def triple(cls, s: str, p: str, o: str | int | graph_messages_pb2.Term) -> graph_messages_pb2.Triple:
        obj = o if isinstance(o, graph_messages_pb2.Term) else cls.term(o)
        return graph_messages_pb2.Triple(subject=cls.term(s), predicate=cls.term(p), object=obj)

    @classmethod
    def add(cls, *triples: tuple[str, str, Any]) -> graph_messages_pb2.PatchBody:
        return graph_messages_pb2.PatchBody(
            operations=[graph_messages_pb2.PatchOperation(add=cls.triple(*t)) for t in triples]
        )

    @classmethod
    def remove(cls, s: str, p: str, o: str | int) -> graph_messages_pb2.PatchOperation:
        """One ``remove`` operation."""
        return graph_messages_pb2.PatchOperation(remove=cls.triple(s, p, o))

    @classmethod
    def patch(
        cls, graph_id: str = "g", scope: int = graph_enums_pb2.USERS, *triples: tuple[str, str, Any], **kw: Any
    ) -> graph_dto_pb2.ApplyPatchRequest:
        if kw.get("create_if_missing"):
            kw.setdefault("schema_mode", graph_enums_pb2.OPEN)  # the request validation wants it with create_if_missing
        return graph_dto_pb2.ApplyPatchRequest(ref=cls.ref(graph_id, scope), patch=cls.add(*triples), **kw)

    @classmethod
    def ops(cls, graph_id: str, *ops: graph_messages_pb2.PatchOperation, **kw: Any) -> graph_dto_pb2.ApplyPatchRequest:
        """A patch of explicit operations on a personal graph."""
        return graph_dto_pb2.ApplyPatchRequest(
            ref=cls.ref(graph_id), patch=graph_messages_pb2.PatchBody(operations=list(ops)), **kw
        )

    @staticmethod
    def entry(action: int = graph_enums_pb2.VIEW, **subject: Any) -> graph_messages_pb2.AclEntry:
        """An ACL entry as a caller sends it: subject and action."""
        return graph_messages_pb2.AclEntry(action=action, **subject)  # type: ignore[arg-type]

    @classmethod
    def acl(
        cls,
        graph_id: str,
        scope: int,
        entries: tuple[graph_messages_pb2.AclEntry, ...] = (),
        visibility: int = common_enums_pb2.VISIBILITY_UNSPECIFIED,
        expected: int = 1,
        key: str = "",
    ) -> graph_dto_pb2.SetGraphAclRequest:
        """A ``SetGraphAclRequest``."""
        return graph_dto_pb2.SetGraphAclRequest(
            ref=cls.ref(graph_id, scope),
            entries=list(entries),
            visibility=visibility,  # type: ignore[arg-type]
            expected_acl_version=expected,
            idempotency_key=key,
        )

    @staticmethod
    def gate(
        gate_id: str = "NO-BAD",
        sparql: str | None = None,
        pass_when: int = graph_enums_pb2.EMPTY,
        **kw: Any,
    ) -> graph_messages_pb2.GateDefinition:
        """A custom gate, by default: no subject has an ``ex:bad`` value."""
        return graph_messages_pb2.GateDefinition(
            gate_id=gate_id,
            sparql=sparql or f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{EX}bad> ?o }} }}",
            pass_when=pass_when,  # type: ignore[arg-type]
            **kw,
        )

    @staticmethod
    def named(*ids: str, scope: int = graph_enums_pb2.USERS, at: int | None = None) -> graph_dto_pb2.DatasetGraphs:
        """A dataset of named graphs, each read at ``at`` when given."""
        graphs = []
        for graph_id in ids:
            dataset_graph = graph_messages_pb2.DatasetGraph(ref=Build.ref(graph_id, scope))
            if at is not None:
                dataset_graph.at_version = at
            graphs.append(dataset_graph)
        return graph_dto_pb2.DatasetGraphs(graphs=graphs)

    @staticmethod
    async def create(
        g: GraphStrategy, graph_id: str = "g", scope: int = graph_enums_pb2.USERS, **kw: Any
    ) -> graph_messages_pb2.GraphInfo:
        """Create an (OPEN unless said otherwise) graph and return its ``GraphInfo``."""
        kw.setdefault("schema_mode", graph_enums_pb2.OPEN)
        return (await g.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref(graph_id, scope), **kw))).graph

    @staticmethod
    async def get(
        g: GraphStrategy, graph_id: str = "g", scope: int = graph_enums_pb2.USERS, **kw: Any
    ) -> graph_dto_pb2.GraphDetails:
        """``GetGraph`` on a graph named by id and scope."""
        return await g.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref(graph_id, scope), **kw))

    @staticmethod
    async def frames(stream: AsyncIterator[Any]) -> list[Any]:
        """Drain a response stream."""
        return [frame async for frame in stream]

    @staticmethod
    def rows(frames: list[Any]) -> list[list[str]]:
        """The SELECT rows of a stream, each value as its IRI or lexical form ("" for unbound)."""
        out = []
        for frame in frames:
            if frame.WhichOneof("frame") == "solutions":
                out.extend([t.iri or t.literal.lexical for t in row.values] for row in frame.solutions.rows)
        return out

    @staticmethod
    async def content(g: GraphStrategy, graph_id: str = "g", scope: int = graph_enums_pb2.USERS) -> list[list[str]]:
        """Every triple of the head of a graph, sorted, as ``[s, p, o]`` lists."""
        frames = [
            f
            async for f in g.query(
                graph_dto_pb2.QueryRequest(
                    sparql="SELECT ?s ?p ?o WHERE { ?s ?p ?o } ORDER BY ?s ?p ?o",
                    graphs=Build.named(graph_id, scope=scope),
                )
            )
        ]
        return Build.rows(frames)

    @staticmethod
    async def pin(g: GraphStrategy, extra: str = "") -> str:
        """Pin an ontology declaring ``ex:Thing`` and ``ex:knows`` (plus ``extra`` N-Triples) and return its sha256.

        The strict profile wants a class and a property (tool-rdf-kg ``ENDPOINTS.md`` §16).
        """
        doc = (
            f"<{EX}Thing> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://www.w3.org/2002/07/owl#Class> .\n"
            f"<{EX}knows> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> "
            "<http://www.w3.org/2002/07/owl#ObjectProperty> .\n" + extra
        ).encode()
        sha = GraphCanonicalizer.digest({q.triple for q in ox.parse(doc, format=ox.RdfFormat.N_TRIPLES)})
        await g.pin_ontology(
            graph_dto_pb2.PinOntologyRequest(expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=doc)
        )
        return sha

    @staticmethod
    def valid(message: Any) -> Any:
        """Return ``message`` once it passes the proto validation rules (``buf.validate``) of its type."""
        protovalidate.validate(message)
        return message

    @staticmethod
    def starting(caplog: pytest.LogCaptureFixture, start: str) -> list[str]:
        """The messages captured so far that start with ``start``."""
        return [m for m in caplog.messages if m.startswith(start)]

    @staticmethod
    def one_passes(monkeypatch: pytest.MonkeyPatch) -> list[int]:
        """The touched nodes of each gate that runs once over the graph from now on, in order."""
        passes: list[int] = []
        run = EmbeddedGates._query_once

        def once(*args: Any) -> None:
            passes.append(len(args[3]))
            run(*args)

        monkeypatch.setattr(EmbeddedGates, "_query_once", once)
        return passes


@pytest.fixture
def db() -> EmbeddedGraphDb:
    return EmbeddedGraphDb()


def make(
    db: EmbeddedGraphDb, user: str = "alice", org: str = "acme", role: int = common_enums_pb2.ORG_MEMBER, **kw: Any
) -> DefaultGraph:
    return DefaultGraph(
        "missions:m1",
        "setups:s1",
        "setup_versions:sv-0000000001",
        user_id=f"users:{user}",
        organization_id=f"organizations:{org}-00000000",
        org_role=role,  # type: ignore[arg-type]
        db=db,
        **kw,
    )


@pytest.fixture
def alice(db: EmbeddedGraphDb) -> DefaultGraph:
    return make(db, "alice")


@pytest.fixture
def bob(db: EmbeddedGraphDb) -> DefaultGraph:
    return make(db, "bob")


@pytest.fixture
def admin(db: EmbeddedGraphDb) -> DefaultGraph:
    return make(db, "root", role=common_enums_pb2.ORG_ADMIN)


@pytest.fixture
def mallory(db: EmbeddedGraphDb) -> DefaultGraph:
    return make(db, "mallory", org="evil")


@pytest.fixture
def logs(caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch) -> pytest.LogCaptureFixture:
    """The capture fixture, the ``digitalkin`` logger (which does not propagate) routed to it."""
    monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
    return caplog

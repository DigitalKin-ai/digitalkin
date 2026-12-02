"""Valid requests (they pass the ``buf.validate`` rules) shared by the contract tests."""

import hashlib
from typing import Any

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build

from digitalkin.services.graph import GraphStrategy
from digitalkin.services.graph.canonical import GraphCanonicalizer


class Req:
    """Request builders and the documents they carry."""

    RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
    OWL = "http://www.w3.org/2002/07/owl#"
    CLASS_ONLY = f"<{EX}Thing> <{RDF_TYPE}> <{OWL}Class> .".encode()
    ONTOLOGY = CLASS_ONLY + f"\n<{EX}knows> <{RDF_TYPE}> <{OWL}ObjectProperty> .\n".encode()
    TTL = b'@prefix ex: <http://example.org/> .\nex:a ex:p "1" , "2" .\nex:b ex:p ex:a .\n'

    @staticmethod
    def create(graph_id: str = "g", **kw: Any) -> graph_dto_pb2.CreateGraphRequest:
        kw.setdefault("schema_mode", graph_enums_pb2.OPEN)
        return graph_dto_pb2.CreateGraphRequest(ref=Build.ref(graph_id), **kw)

    @staticmethod
    def get(graph_id: str = "g", **kw: Any) -> graph_dto_pb2.GetGraphRequest:
        return graph_dto_pb2.GetGraphRequest(ref=Build.ref(graph_id), **kw)

    @staticmethod
    def patch(graph_id: str, *triples: tuple[str, str, str | int], **kw: Any) -> graph_dto_pb2.ApplyPatchRequest:
        return graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(graph_id), patch=Build.add(*triples), **kw)

    @staticmethod
    def remove(graph_id: str, triple: tuple[str, str, str | int], **kw: Any) -> graph_dto_pb2.ApplyPatchRequest:
        op = graph_messages_pb2.PatchOperation(remove=Build.triple(*triple))
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref(graph_id), patch=graph_messages_pb2.PatchBody(operations=[op]), **kw
        )

    @staticmethod
    def batch(*items: tuple[str, tuple[str, str, str], int | None], **kw: Any) -> graph_dto_pb2.ApplyBatchRequest:
        req = graph_dto_pb2.ApplyBatchRequest(**kw)
        for graph_id, triple, expected in items:
            item = req.items.add(ref=Build.ref(graph_id), patch=Build.add(triple))
            if expected is not None:
                item.expected_version = expected
        return req

    @staticmethod
    def select(
        *graph_ids: str, sparql: str = "SELECT ?s ?o WHERE { ?s ?p ?o }", **kw: Any
    ) -> graph_dto_pb2.QueryRequest:
        graphs = graph_dto_pb2.DatasetGraphs(
            graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref(g)) for g in graph_ids]
        )
        return graph_dto_pb2.QueryRequest(sparql=sparql, graphs=graphs, **kw)

    @staticmethod
    def gate(gate_id: str = "NO-BAD", variable: str = "focus", **kw: Any) -> graph_messages_pb2.GateDefinition:
        """A gate that fails on any ``ex:bad`` triple of the data graph.

        Args:
            gate_id: The gate id.
            variable: The projected variable (``focus`` binds the touched subject of a LOCAL gate).
            **kw: Other ``GateDefinition`` fields.

        Returns:
            The gate.
        """
        return graph_messages_pb2.GateDefinition(
            gate_id=gate_id,
            sparql=f"SELECT ?{variable} WHERE {{ GRAPH {{{{data}}}} {{ ?{variable} <{EX}bad> ?o }} }}",
            pass_when=graph_enums_pb2.EMPTY,
            **kw,
        )

    @staticmethod
    def header(graph_id: str = "g", **kw: Any) -> graph_dto_pb2.ImportHeader:
        kw.setdefault("mode", graph_enums_pb2.MERGE)
        kw.setdefault("format", graph_enums_pb2.TURTLE)
        kw.setdefault("create_if_missing", True)
        kw.setdefault("schema_mode", graph_enums_pb2.OPEN)
        return graph_dto_pb2.ImportHeader(ref=Build.ref(graph_id), **kw)

    @classmethod
    def sha(cls, document: bytes | None = None) -> str:
        """The canonical sha256 of an N-Triples document.

        Args:
            document: The document; ``ONTOLOGY`` when omitted. The strict profile wants a class and a property
                (tool-rdf-kg ``ENDPOINTS.md`` §16), so ``CLASS_ONLY`` is refused.

        Returns:
            The hex digest.
        """
        triples = {q.triple for q in ox.parse(document or cls.ONTOLOGY, format=ox.RdfFormat.N_TRIPLES)}
        return GraphCanonicalizer.digest(triples)

    @classmethod
    def pin(cls, document: bytes | None = None, **kw: Any) -> graph_dto_pb2.PinOntologyRequest:
        """A pin of ``document`` (see ``sha`` for the default) under its own sha."""
        content = document or cls.ONTOLOGY
        return graph_dto_pb2.PinOntologyRequest(
            expected_sha256=cls.sha(content), format=graph_enums_pb2.N_TRIPLES, content=content, **kw
        )

    @staticmethod
    async def frames(stream: Any) -> list[Any]:
        return [f async for f in stream]

    @staticmethod
    def digest(data: bytes) -> str:
        return hashlib.sha256(data).hexdigest()

    @staticmethod
    async def history(g: GraphStrategy, graph_id: str = "g") -> None:
        """Three versions of an open graph: v1 create, v2 adds ``a p 1``, v3 adds ``a p 2`` (objects are IRIs)."""
        await g.create_graph(Req.create(graph_id))
        await g.apply_patch(Req.patch(graph_id, ("a", "p", "1"), expected_version=1))
        await g.apply_patch(Req.patch(graph_id, ("a", "p", "2"), expected_version=2))


TTL = Req.TTL  # read by tests/services/graph/client (W1)
ONTOLOGY = Req.ONTOLOGY  # read by client/test_registries.py (W1)

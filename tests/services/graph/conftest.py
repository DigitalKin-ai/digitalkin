"""Fixtures and builders of the graph service tests."""

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb

EX = "http://example.org/"


class Build:
    """Request builders."""

    @staticmethod
    def ref(graph_id: str = "g", scope: int = graph_enums_pb2.USERS) -> graph_messages_pb2.GraphRef:
        return graph_messages_pb2.GraphRef(scope=scope, graph_id=graph_id)

    @staticmethod
    def term(value: str | int) -> graph_messages_pb2.Term:
        if isinstance(value, int):
            return graph_messages_pb2.Term(
                literal=graph_messages_pb2.Literal(lexical=str(value), datatype="http://www.w3.org/2001/XMLSchema#integer")
            )
        if value.startswith('"'):
            return graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=value.strip('"')))
        return graph_messages_pb2.Term(iri=EX + value)

    @classmethod
    def triple(cls, s: str, p: str, o: str | int) -> graph_messages_pb2.Triple:
        return graph_messages_pb2.Triple(subject=cls.term(s), predicate=cls.term(p), object=cls.term(o))

    @classmethod
    def add(cls, *triples: tuple[str, str, str | int]) -> graph_messages_pb2.PatchBody:
        return graph_messages_pb2.PatchBody(
            operations=[graph_messages_pb2.PatchOperation(add=cls.triple(*t)) for t in triples]
        )

    @classmethod
    def patch(cls, graph_id="g", scope=graph_enums_pb2.USERS, *triples, **kw) -> graph_dto_pb2.ApplyPatchRequest:
        if kw.get("create_if_missing"):
            kw.setdefault("schema_mode", graph_enums_pb2.OPEN)  # the request validation wants it with create_if_missing
        return graph_dto_pb2.ApplyPatchRequest(ref=cls.ref(graph_id, scope), patch=cls.add(*triples), **kw)


@pytest.fixture
def db() -> EmbeddedGraphDb:
    return EmbeddedGraphDb()


def make(db: EmbeddedGraphDb, user: str = "alice", org: str = "acme", role: int = common_enums_pb2.ORG_MEMBER, **kw) -> DefaultGraph:
    return DefaultGraph(
        "missions:m1",
        "setups:s1",
        "setup_versions:sv-0000000001",
        user_id=f"users:{user}",
        organization_id=f"organizations:{org}-00000000",
        org_role=role,
        db=db,
        **kw,
    )


@pytest.fixture
def alice(db) -> DefaultGraph:
    return make(db, "alice")


@pytest.fixture
def bob(db) -> DefaultGraph:
    return make(db, "bob")


@pytest.fixture
def admin(db) -> DefaultGraph:
    return make(db, "root", role=common_enums_pb2.ORG_ADMIN)


@pytest.fixture
def mallory(db) -> DefaultGraph:
    return make(db, "mallory", org="evil")

"""Facade fixtures: a ``KnowledgeGraph`` per caller, over ``DefaultGraph`` and over ``GrpcGraph`` (in-process server)."""

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from tests.services.graph.contract.conftest import KINDS, Harness

from digitalkin.services.graph.client import IRI, KnowledgeGraph

EX = "http://example.org/"


class Iri:
    """Short IRIs of the example namespace."""

    @staticmethod
    def of(name: str) -> IRI:
        return IRI(EX + name)


@pytest.fixture(params=KINDS)
def kind(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture
async def harness(kind: str):
    h = Harness(kind)
    yield h
    await h.close()


@pytest.fixture
async def kg(harness: Harness) -> KnowledgeGraph:
    return KnowledgeGraph(await harness.caller("alice"))


@pytest.fixture
async def kg_bob(harness: Harness) -> KnowledgeGraph:
    return KnowledgeGraph(await harness.caller("bob"))


@pytest.fixture
async def kg_admin(harness: Harness) -> KnowledgeGraph:
    return KnowledgeGraph(await harness.caller("root", role=common_enums_pb2.ORG_ADMIN))

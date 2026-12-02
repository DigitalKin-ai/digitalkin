"""DEV-987 acceptance tests of the graph toolkit: lone surrogates, NFC, literal cut, no graph value in messages."""

import json
import unicodedata
from collections.abc import Awaitable, Callable, Iterator
from typing import ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2
from google.protobuf.struct_pb2 import Struct

from digitalkin.community.agno.toolkits.graph import ClassDef, EntityIn, GraphTools, TripleIn
from digitalkin.community.agno.toolkits.graph.text import Clip
from digitalkin.services.graph import DefaultGraph
from digitalkin.services.graph.errors import GateViolationError, QueryRefusedError
from tests.community.agno.toolkits.graph_support import Out, Setup
from tests.community.agno.toolkits.test_graph_tools import STEPS, StubGraph

pytestmark = pytest.mark.unit

LONE = "bad\ud800text"


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


@pytest.fixture
async def seeded() -> GraphTools:
    kit = await Setup.strict(Setup.graph())
    Out.ok(await kit.edit("main", add_entities=STEPS, expected_version=0))
    return kit


class TestLoneSurrogate:
    """C-3: refused with a clear invalid-input error, nothing written."""

    CALLS: ClassVar[dict[str, Callable[[GraphTools], Awaitable[str]]]] = {
        "graph_id": lambda k: k.edit("main" + LONE, add_entities=STEPS),
        "entity uri": lambda k: k.edit("main", add_entities=[EntityIn(uri=LONE, rdf_type="Step")], expected_version=1),
        "rdf_type": lambda k: k.edit("main", add_entities=[EntityIn(uri="x", rdf_type=LONE)], expected_version=1),
        "label": lambda k: k.edit(
            "main", add_entities=[EntityIn(uri="x", rdf_type="Step", label=LONE)], expected_version=1
        ),
        "nested property": lambda k: k.edit(
            "main",
            add_entities=[EntityIn(uri="x", rdf_type="Step", properties=[TripleIn(predicate="note", object=LONE)])],
            expected_version=1,
        ),
        "triple object": lambda k: k.edit(
            "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=LONE)], expected_version=1
        ),
        "triple predicate": lambda k: k.edit(
            "main", add_triples=[TripleIn(subject="step_a", predicate=LONE, object="x")], expected_version=1
        ),
        "removed entity": lambda k: k.edit("main", remove_entities=[LONE], expected_version=1),
        "removed triple": lambda k: k.edit(
            "main", remove_triples=[TripleIn(subject="step_a", predicate="note", object=LONE)], expected_version=1
        ),
        "validate": lambda k: k.validate("main", add_triples=[TripleIn(subject="a", predicate="note", object=LONE)]),
        "sparql": lambda k: k.search(["main"], sparql=f'SELECT ?s WHERE {{ ?s ?p "{LONE}" }}'),
        "named parameter": lambda k: k.search(["main"], query="q", parameters={"p": LONE}),
        "search graph id": lambda k: k.search(["main" + LONE], sparql="ASK {}"),
        "inspect term": lambda k: k.inspect("main", uris=[LONE]),
        "inspect query": lambda k: k.inspect("main", sparql=LONE),
        "describe task": lambda k: k.describe(LONE, graph_id="main"),
        "import content": lambda k: k.import_graph("main", content=LONE),
        "schema class": lambda k: k.schema("open", classes=[ClassDef(uri=LONE)]),
        "export name": lambda k: k.export_graph("main", file_name=LONE),
    }

    @pytest.mark.parametrize("name", list(CALLS))
    async def test_refused_and_nothing_written(self, seeded: GraphTools, name: str) -> None:
        refusal = Out.refused(await self.CALLS[name](seeded))
        assert refusal["family"] == "invalid_input"
        assert refusal["reason"] == "LONE_SURROGATE"
        assert "surrogate" in refusal["detail"]
        assert "\ud800" not in json.dumps(refusal)
        described = Out.ok(await seeded.describe())
        assert [(g["graph_id"], g["version"], g["triples"]) for g in described["graphs"]] == [("main", 1, 3)]

    async def test_a_valid_astral_character_is_not_a_surrogate(self, seeded: GraphTools) -> None:
        out = Out.ok(
            await seeded.edit(
                "main",
                add_triples=[TripleIn(subject="step_a", predicate="note", object="rocket \U0001f680")],
                expected_version=1,
            )
        )
        assert out["triples_added"] == 1


class TestNormalization:
    """C-2: NFC and NFD spellings are the same triple."""

    async def test_nfc_and_nfd_literal_are_one_triple(self, seeded: GraphTools) -> None:
        nfc, nfd = unicodedata.normalize("NFC", "café"), unicodedata.normalize("NFD", "café")
        assert nfc != nfd
        first = Out.ok(
            await seeded.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=nfc)], expected_version=1
            )
        )
        second = Out.ok(
            await seeded.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=nfd)], expected_version=2
            )
        )
        assert first["triples_added"] == 1
        assert second["triples_added"] == 0
        assert second["unchanged"] is True
        rows = Out.ok(await seeded.search(["main"], sparql="SELECT ?n WHERE { kg:step_a kg:note ?n }"))["rows"]
        assert rows == [{"n": nfc}]

    async def test_nfd_local_name_is_the_nfc_node(self, seeded: GraphTools) -> None:
        nfc, nfd = unicodedata.normalize("NFC", "étape"), unicodedata.normalize("NFD", "étape")
        Out.ok(await seeded.edit("main", add_entities=[EntityIn(uri=nfc, rdf_type="Step")], expected_version=1))
        again = Out.ok(await seeded.edit("main", add_entities=[EntityIn(uri=nfd, rdf_type="Step")], expected_version=2))
        assert again["unchanged"] is True

    async def test_nfd_graph_id_is_the_same_graph(self) -> None:
        kit = GraphTools(Setup.graph())
        nfc, nfd = unicodedata.normalize("NFC", "idée"), unicodedata.normalize("NFD", "idée")
        Out.ok(await kit.import_graph(nfc, content="@prefix kg: <kin://kg/> .\nkg:a kg:p kg:b .\n"))
        out = Out.ok(await kit.describe(graph_id=nfd))
        assert out["graph"]["graph_id"] == nfc
        assert [g["graph_id"] for g in Out.ok(await kit.describe())["graphs"]] == [nfc]

    async def test_nfd_query_finds_the_nfc_data(self, seeded: GraphTools) -> None:
        nfc, nfd = unicodedata.normalize("NFC", "café"), unicodedata.normalize("NFD", "café")
        Out.ok(
            await seeded.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=nfc)], expected_version=1
            )
        )
        rows = Out.ok(await seeded.search(["main"], sparql=f'SELECT ?s WHERE {{ ?s kg:note "{nfd}" }}'))["rows"]
        assert rows == [{"s": "step_a"}]

    async def test_nfd_import_content_is_normalized(self) -> None:
        kit = GraphTools(Setup.graph())
        nfd = unicodedata.normalize("NFD", "café")
        Out.ok(await kit.import_graph("g", content=f'@prefix kg: <kin://kg/> .\nkg:a kg:p "{nfd}" .\n'))
        Out.ok(
            await kit.import_graph(
                "g", content=f'@prefix kg: <kin://kg/> .\nkg:a kg:p "{unicodedata.normalize("NFC", "café")}" .\n'
            )
        )
        assert Out.ok(await kit.export_graph("g"))["triple_count"] == 1


class TestLiteralCut:
    """C-11: literals cut at 500 characters with ``…(+n)``."""

    BIG = "x" * 10_000

    async def test_search_cell_is_cut(self, seeded: GraphTools) -> None:
        Out.ok(
            await seeded.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=self.BIG)], expected_version=1
            )
        )
        rows = Out.ok(await seeded.search(["main"], sparql="SELECT ?n WHERE { kg:step_a kg:note ?n }"))["rows"]
        assert rows == [{"n": "x" * 500 + "…(+9500)"}]

    async def test_construct_triples_and_export_are_cut(self, seeded: GraphTools) -> None:
        Out.ok(
            await seeded.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=self.BIG)], expected_version=1
            )
        )
        built = Out.ok(await seeded.search(["main"], sparql="CONSTRUCT { ?s kg:note ?o } WHERE { ?s kg:note ?o }"))
        assert built["triples"][0]["o"] == "x" * 500 + "…(+9500)"
        exported = Out.ok(await seeded.export_graph("main"))
        assert self.BIG not in exported["text"]
        assert "x" * 500 in exported["text"]

    async def test_short_literals_are_untouched(self) -> None:
        assert Clip.text("x" * 500) == "x" * 500
        assert Clip.text("x" * 501) == "x" * 500 + "…(+1)"

    async def test_gate_rows_are_cut(self) -> None:
        row = Struct()
        row.update({"value": self.BIG})
        report = graph_messages_pb2.GateReport(
            verdicts=[
                graph_messages_pb2.GateVerdict(gate_id="G", status=graph_enums_pb2.FAIL, rows=[row], hints=[self.BIG])
            ]
        )
        error = GateViolationError(graph_enums_pb2.GATE_VIOLATION, self.BIG, gate_report=report, hints=[self.BIG])

        class Stub(StubGraph):
            pass

        kit = GraphTools(Stub(error))  # type: ignore[arg-type]
        refusal = Out.refused(await kit.edit("g", add_triples=[TripleIn(subject="a", predicate="b", object="c")]))
        assert refusal["gates"][0]["rows"] == [{"value": "x" * 500 + "…(+9500)"}]
        assert refusal["gates"][0]["hints"] == ["x" * 500 + "…(+9500)"]
        assert refusal["detail"] == "x" * 500 + "…(+9500)"
        assert refusal["hints"] == ["x" * 500 + "…(+9500)"]
        assert len(json.dumps(refusal)) < 5000

    async def test_map_terms_are_cut(self, seeded: GraphTools) -> None:
        Out.ok(
            await seeded.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=self.BIG)], expected_version=1
            )
        )
        text = await seeded.describe()
        assert self.BIG not in text


class TestMessageCarriesNoGraphValue:
    """C-11: graph values live in structured data, never in the human message."""

    SECRET = "SECRET-VALUE-9f3"

    async def test_real_refusal_message_is_static(self, seeded: GraphTools) -> None:
        Out.ok(
            await seeded.edit(
                "main",
                add_entities=[
                    EntityIn(
                        uri="cap",
                        rdf_type="Capability",
                        properties=[TripleIn(predicate="healthStatus", object=self.SECRET)],
                    )
                ],
                expected_version=1,
            )
        )
        raw = await seeded.edit(
            "main", add_triples=[TripleIn(subject="cap", predicate="healthStatus", object="DOWN")], expected_version=2
        )
        env = json.loads(raw)
        assert self.SECRET not in env["error"]
        assert self.SECRET not in env["metadata"]["refusal"]["message"]
        assert env["metadata"]["refusal"]["gates"][0]["gate"].startswith("ONT-FUNCTIONAL")

    @pytest.mark.parametrize(
        "error",
        [
            GateViolationError(graph_enums_pb2.GATE_VIOLATION, f"value {SECRET} is wrong", hints=[f"drop {SECRET}"]),
            QueryRefusedError(
                graph_enums_pb2.QUERY_REJECTED,
                f"unknown term {SECRET}",
                did_you_mean={SECRET: [f"{SECRET}2"]},
            ),
        ],
    )
    async def test_service_message_is_moved_to_detail(self, error: Exception) -> None:
        kit = GraphTools(StubGraph(error))  # type: ignore[arg-type]
        env = json.loads(await kit.edit("g", add_triples=[TripleIn(subject="a", predicate="b", object="c")]))
        refusal = env["metadata"]["refusal"]
        assert self.SECRET not in env["error"]
        assert self.SECRET not in refusal["message"]
        assert self.SECRET in refusal["detail"]

    async def test_summary_carries_no_graph_value(self, seeded: GraphTools) -> None:
        env = json.loads(
            await seeded.edit(
                "main",
                add_triples=[TripleIn(subject="step_a", predicate="note", object=self.SECRET)],
                expected_version=1,
            )
        )
        assert self.SECRET not in json.dumps(env["metadata"])

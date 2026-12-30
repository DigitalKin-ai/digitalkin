"""Hostile text at the toolkit boundary: lone surrogates, Unicode forms, oversized values, graph values in messages."""

import json
import unicodedata
from collections.abc import Awaitable, Callable, Iterator
from typing import ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.community.agno.toolkits.graph import ClassDef, EntityIn, GraphTools, TripleIn
from tests.community.agno.toolkits.graph_support import Look, Out, Refusals, Setup, Telos

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_community, pytest.mark.timeout(60)]


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


@pytest.fixture
async def seeded() -> GraphTools:
    kit = await Setup.strict(Setup.graph())
    Out.ok(await kit.edit("main", add_entities=Telos.steps(), expected_version=0))
    return kit


class Lone:
    """Calls carrying a lone surrogate (``U+D800`` at index 3 of ``TEXT``) in each argument."""

    TEXT: ClassVar[str] = "bad\ud800text"
    CALLS: ClassVar[dict[str, tuple[str, str, int, Callable[[GraphTools], Awaitable[str]]]]] = {
        "graph_id": ("edit", "graph_id", 7, lambda k: k.edit("main" + Lone.TEXT, add_entities=Telos.steps())),
        "entity uri": (
            "edit",
            "add_entities",
            3,
            lambda k: k.edit("main", add_entities=[EntityIn(uri=Lone.TEXT, rdf_type="Step")], expected_version=1),
        ),
        "rdf_type": (
            "edit",
            "add_entities",
            3,
            lambda k: k.edit("main", add_entities=[EntityIn(uri="x", rdf_type=Lone.TEXT)], expected_version=1),
        ),
        "label": (
            "edit",
            "add_entities",
            3,
            lambda k: k.edit(
                "main", add_entities=[EntityIn(uri="x", rdf_type="Step", label=Lone.TEXT)], expected_version=1
            ),
        ),
        "nested property": (
            "edit",
            "add_entities",
            3,
            lambda k: k.edit(
                "main",
                add_entities=[
                    EntityIn(uri="x", rdf_type="Step", properties=[TripleIn(predicate="note", object=Lone.TEXT)])
                ],
                expected_version=1,
            ),
        ),
        "triple object": (
            "edit",
            "add_triples",
            3,
            lambda k: k.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=Lone.TEXT)], expected_version=1
            ),
        ),
        "triple predicate": (
            "edit",
            "add_triples",
            3,
            lambda k: k.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate=Lone.TEXT, object="x")], expected_version=1
            ),
        ),
        "removed entity": (
            "edit",
            "remove_entities",
            3,
            lambda k: k.edit("main", remove_entities=[Lone.TEXT], expected_version=1),
        ),
        "removed triple": (
            "edit",
            "remove_triples",
            3,
            lambda k: k.edit(
                "main",
                remove_triples=[TripleIn(subject="step_a", predicate="note", object=Lone.TEXT)],
                expected_version=1,
            ),
        ),
        "validate": (
            "validate",
            "add_triples",
            3,
            lambda k: k.validate("main", add_triples=[TripleIn(subject="a", predicate="note", object=Lone.TEXT)]),
        ),
        "sparql": (
            "search",
            "sparql",
            28,
            lambda k: k.search(["main"], sparql=f'SELECT ?s WHERE {{ ?s ?p "{Lone.TEXT}" }}'),
        ),
        "named parameter": (
            "search",
            "parameters",
            3,
            lambda k: k.search(["main"], query="q", parameters={"p": Lone.TEXT}),
        ),
        "search graph id": ("search", "graph_ids", 7, lambda k: k.search(["main" + Lone.TEXT], sparql="ASK {}")),
        "inspect term": ("inspect", "uris", 3, lambda k: k.inspect("main", uris=[Lone.TEXT])),
        "inspect query": ("inspect", "sparql", 3, lambda k: k.inspect("main", sparql=Lone.TEXT)),
        "describe task": ("describe", "task", 3, lambda k: k.describe(Lone.TEXT, graph_id="main")),
        "import content": ("import", "content", 3, lambda k: k.import_graph("main", content=Lone.TEXT)),
        "schema class": ("schema", "classes", 3, lambda k: k.schema("open", classes=[ClassDef(uri=Lone.TEXT)])),
        "export name": ("export", "file_name", 3, lambda k: k.export_graph("main", file_name=Lone.TEXT)),
        "rules ontology": ("define_rules", "ontology", 3, lambda k: k.define_rules("r", Lone.TEXT)),
        "drop graph id": ("drop", "graph_id", 7, lambda k: k.drop_graph("main" + Lone.TEXT, expected_version=1)),
        "rules gate": (
            "define_rules",
            "gates",
            3,
            lambda k: k.define_rules(
                "r", Telos.ONTOLOGY, gates=[{"gate_id": "G", "sparql": Lone.TEXT, "description": "d"}]
            ),
        ),
    }


@pytest.mark.validation
class TestLoneSurrogate:
    """A lone surrogate anywhere in the arguments is refused before any call, naming the argument and position."""

    @pytest.mark.parametrize("name", list(Lone.CALLS))
    async def test_refused_and_nothing_written(self, seeded: GraphTools, name: str) -> None:
        tool, field, index, call = Lone.CALLS[name]
        raw = await call(seeded)
        assert "\ud800" not in raw
        assert Out.of(raw) == {
            "error": f"Invalid input in '{field}' (LONE_SURROGATE); nothing was written.",
            "metadata": {
                "success": False,
                "tool": tool,
                "refusal": Refusals.local(
                    field,
                    "LONE_SURROGATE",
                    f"'{field}' holds a lone surrogate (U+D800 at index {index}) that UTF-8 cannot encode; "
                    "nothing was written",
                    ["resend the text without the unpaired surrogate character"],
                ),
                "summary": {"operation": tool},
            },
        }
        assert [(g["graph_id"], g["version"], g["triples"]) for g in Out.ok(await seeded.describe())["graphs"]] == [
            ("main", 1, 3)
        ]

    async def test_a_valid_astral_character_is_stored_as_sent(self, seeded: GraphTools) -> None:
        note = [TripleIn(subject="step_a", predicate="note", object="rocket \U0001f680")]
        out = Out.ok(await seeded.edit("main", add_triples=note, expected_version=1))
        assert (out["graph_version"], out["triples_added"]) == (2, 1)
        rows = Out.ok(await seeded.search(["main"], sparql="SELECT ?n WHERE { kg:step_a kg:note ?n }"))["rows"]
        assert rows == [{"n": "rocket \U0001f680"}]


@pytest.mark.edge_case
class TestNormalization:
    """NFC and NFD spellings name the same triple, node, graph and query value."""

    NFC: ClassVar[str] = unicodedata.normalize("NFC", "café")
    NFD: ClassVar[str] = unicodedata.normalize("NFD", "café")

    def test_the_two_spellings_differ(self) -> None:
        assert (len(self.NFC), len(self.NFD)) == (4, 5)

    async def test_an_nfd_literal_is_the_stored_nfc_triple(self, seeded: GraphTools) -> None:
        first = Out.ok(
            await seeded.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=self.NFC)], expected_version=1
            )
        )
        second = Out.ok(
            await seeded.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=self.NFD)], expected_version=2
            )
        )
        assert (first["graph_version"], first["triples_added"]) == (2, 1)
        assert (second["graph_version"], second["triples_added"], second["unchanged"]) == (2, 0, True)
        rows = Out.ok(await seeded.search(["main"], sparql="SELECT ?n WHERE { kg:step_a kg:note ?n }"))["rows"]
        assert rows == [{"n": self.NFC}]

    async def test_an_nfd_local_name_is_the_nfc_node(self, seeded: GraphTools) -> None:
        nfc, nfd = unicodedata.normalize("NFC", "étape"), unicodedata.normalize("NFD", "étape")
        Out.ok(await seeded.edit("main", add_entities=[EntityIn(uri=nfc, rdf_type="Step")], expected_version=1))
        again = Out.ok(await seeded.edit("main", add_entities=[EntityIn(uri=nfd, rdf_type="Step")], expected_version=2))
        assert (again["graph_version"], again["unchanged"]) == (2, True)
        assert Look.nt(nfc, "a", "Step") in await Look.ntriples(seeded)

    async def test_an_nfd_graph_id_is_the_same_graph(self) -> None:
        kit = GraphTools(Setup.graph())
        nfc, nfd = unicodedata.normalize("NFC", "idée"), unicodedata.normalize("NFD", "idée")
        Out.ok(await kit.import_graph(nfc, content="@prefix kg: <kin://kg/> .\nkg:a kg:p kg:b .\n"))
        assert Out.ok(await kit.describe(graph_id=nfd))["graph"]["graph_id"] == nfc
        assert [g["graph_id"] for g in Out.ok(await kit.describe())["graphs"]] == [nfc]

    async def test_an_nfd_query_finds_the_nfc_data(self, seeded: GraphTools) -> None:
        Out.ok(
            await seeded.edit(
                "main", add_triples=[TripleIn(subject="step_a", predicate="note", object=self.NFC)], expected_version=1
            )
        )
        rows = Out.ok(await seeded.search(["main"], sparql=f'SELECT ?s WHERE {{ ?s kg:note "{self.NFD}" }}'))["rows"]
        assert rows == [{"s": "step_a"}]

    async def test_imported_nfd_content_is_stored_as_nfc(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.import_graph("g", content=f'@prefix kg: <kin://kg/> .\nkg:a kg:p "{self.NFD}" .\n'))
        again = Out.ok(await kit.import_graph("g", content=f'@prefix kg: <kin://kg/> .\nkg:a kg:p "{self.NFC}" .\n'))
        assert (again["graph_version"], again["unchanged"]) == (1, True)
        assert await Look.ntriples(kit, "g") == [f'<kin://kg/a> <kin://kg/p> "{self.NFC}" .']


@pytest.mark.performance
class TestLiteralCut:
    """Every graph value an answer carries is cut at 500 characters with ``…(+n)``; the graph keeps it whole."""

    BIG: ClassVar[str] = "x" * 10_000
    CUT: ClassVar[str] = "x" * 500 + "…(+9500)"

    @pytest.fixture
    async def noted(self, seeded: GraphTools) -> GraphTools:
        note = [TripleIn(subject="step_a", predicate="note", object=self.BIG)]
        Out.ok(await seeded.edit("main", add_triples=note, expected_version=1))
        return seeded

    async def test_a_search_cell_is_cut(self, noted: GraphTools) -> None:
        rows = Out.ok(await noted.search(["main"], sparql="SELECT ?n WHERE { kg:step_a kg:note ?n }"))["rows"]
        assert rows == [{"n": self.CUT}]
        length = Out.ok(await noted.search(["main"], sparql="SELECT (STRLEN(?n) AS ?l) WHERE { kg:step_a kg:note ?n }"))
        assert length["rows"] == [{"l": "10000"}]

    @pytest.mark.parametrize(("length", "cell"), [(500, "x" * 500), (501, "x" * 500 + "…(+1)")])
    async def test_the_cut_starts_past_500_characters(self, seeded: GraphTools, length: int, cell: str) -> None:
        note = [TripleIn(subject="step_a", predicate="note", object="x" * length)]
        Out.ok(await seeded.edit("main", add_triples=note, expected_version=1))
        rows = Out.ok(await seeded.search(["main"], sparql="SELECT ?n WHERE { kg:step_a kg:note ?n }"))["rows"]
        assert rows == [{"n": cell}]

    async def test_a_constructed_triple_is_cut(self, noted: GraphTools) -> None:
        built = Out.ok(await noted.search(["main"], sparql="CONSTRUCT { ?s kg:note ?o } WHERE { ?s kg:note ?o }"))
        assert built["triples"] == [{"s": "step_a", "p": "note", "o": self.CUT}]

    async def test_an_inline_export_cuts_the_literal_in_its_line(self, noted: GraphTools) -> None:
        text = Out.ok(await noted.export_graph("main", format="ntriples"))["text"]
        assert sorted(text.splitlines()) == sorted([
            Look.nt("step_a", "a", "Step"),
            f'<kin://kg/step_a> <kin://kg/note> "{self.CUT}" .',
            Look.nt("step_b", "a", "Step"),
            Look.nt("step_b", "dependsOn", "step_a"),
        ])

    async def test_a_gate_row_is_cut(self) -> None:
        gate = graph_messages_pb2.GateDefinition(
            gate_id="LONG-NOTE",
            sparql="SELECT ?focus ?v WHERE { ?focus <kin://kg/note> ?v FILTER(STRLEN(?v) > 1000) }",
            pass_when=graph_enums_pb2.EMPTY,
            severity=graph_enums_pb2.BLOCKING,
            description="notes stay short",
        )
        kit = await Setup.strict(Setup.graph(), extra_gates=[gate])
        Out.ok(await kit.edit("main", add_entities=Telos.steps(), expected_version=0))
        note = [TripleIn(subject="step_a", predicate="note", object=self.BIG)]
        refusal = Out.refused(await kit.edit("main", add_triples=note, expected_version=1))
        assert refusal["gates"] == [
            {
                "gate": "LONG-NOTE",
                "status": "FAIL",
                "severity": "BLOCKING",
                "row_count": 1,
                "rows": [{"v": '"' + "x" * 499 + "…(+9502)", "focus": "<kin://kg/step_a>"}],
                "hints": ["LONG-NOTE: notes stay short"],
            }
        ]
        assert await Look.head(kit) == (1, 3)

    async def test_a_term_of_the_map_is_cut(self) -> None:
        kit = GraphTools(Setup.graph())
        name = "p" * 1000
        Out.ok(await kit.import_graph("g", content=f"@prefix kg: <kin://kg/> .\nkg:a kg:{name} kg:b .\n"))
        (brief,) = Out.ok(await kit.describe())["graphs"]
        assert brief["top_predicates"] == [{"term": "p" * 500 + "…(+500)", "count": 1}]


@pytest.mark.security
class TestMessageCarriesNoGraphValue:
    """Graph values stay in the structured data: the message and the summary are static."""

    SECRET: ClassVar[str] = "SECRET-VALUE-9f3"

    async def test_a_gate_refusal_keeps_the_value_in_its_rows(self) -> None:
        cap = EntityIn(uri="cap", rdf_type="Capability", properties=[TripleIn(predicate="healthStatus", object="OK")])
        second = [TripleIn(subject="cap", predicate="healthStatus", object=self.SECRET)]
        gate = graph_messages_pb2.GateDefinition(
            gate_id="NO-SECRET",
            sparql=f'SELECT ?focus ?v WHERE {{ ?focus <kin://kg/healthStatus> ?v FILTER(?v = "{self.SECRET}") }}',
            pass_when=graph_enums_pb2.EMPTY,
            severity=graph_enums_pb2.BLOCKING,
            description="no secret status",
        )
        kit = await Setup.strict(Setup.graph(), extra_gates=[gate])
        Out.ok(await kit.edit("other", add_entities=[cap], expected_version=0))
        env = Out.of(await kit.edit("other", add_triples=second, expected_version=1))
        refusal = env["metadata"]["refusal"]
        assert env["error"] == refusal["message"] == "A blocking gate failed; nothing was written."
        assert refusal["detail"] == "a blocking gate failed"
        assert [g["gate"] for g in refusal["gates"]] == ["FUNCTIONAL", "NO-SECRET"]
        assert refusal["gates"][1]["rows"] == [{"v": f'"{self.SECRET}"', "focus": "<kin://kg/cap>"}]
        outside = {k: v for k, v in env["metadata"].items() if k != "refusal"}
        assert self.SECRET not in json.dumps([env["error"], outside, refusal["message"], refusal["detail"]])

    async def test_a_summary_carries_no_graph_value(self, seeded: GraphTools) -> None:
        note = [TripleIn(subject="step_a", predicate="note", object=self.SECRET)]
        raw = await seeded.edit("main", add_triples=note, expected_version=1)
        assert Out.summary(raw) == {
            "operation": "edit",
            "graph": "main",
            "scope": "user",
            "version": 2,
            "shard": "local",
            "gates": {"passed": 9, "failed": 0},
        }

    async def test_an_input_refusal_names_the_argument_not_its_value(self, seeded: GraphTools) -> None:
        steps = [EntityIn(uri=f"{self.SECRET}/x", rdf_type="Step")]
        env = Out.of(await seeded.edit("main", add_entities=steps, expected_version=1))
        assert env["error"] == "Invalid input in 'uri' (IRI_CONVENTION); nothing was written."
        assert env["metadata"]["refusal"]["detail"] == "'uri' holds a bare name with '/'; the IRI policy forbids it"
        assert env["metadata"]["refusal"]["hints"] == [f"write the name with '_' instead of '/': {self.SECRET}_x"]

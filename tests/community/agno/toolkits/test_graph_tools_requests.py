"""What the toolkit sends: requests valid for the service, the schema mode of creations, escaping, paging, ids."""

import asyncio
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any, ClassVar
from unittest.mock import Mock

import protovalidate
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.community.agno.toolkits.graph import ClassDef, EntityIn, GraphTools, TripleIn
from digitalkin.community.agno.toolkits.graph.catalog import OntologyCatalog
from digitalkin.services.graph.rules.examples import ExampleBuilder
from tests.community.agno.toolkits.graph_support import (
    Broken,
    KitLog,
    Out,
    QuerySet,
    Recorder,
    Refusals,
    Setup,
    Telos,
)

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_community, pytest.mark.timeout(60)]


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


@pytest.fixture
def recorder() -> Recorder:
    return Setup.graph(engine=Recorder)


class Sent:
    """Reads what a ``Recorder`` validated."""

    TURTLE: ClassVar[str] = "@prefix kg: <kin://kg/> .\nkg:a kg:p kg:b .\n"

    @staticmethod
    def creations(recorder: Recorder) -> list[tuple[str, str, int, bool]]:
        """The creating writes: request type, graph id, schema mode and whether an ontology is bound.

        Args:
            recorder: The engine.

        Returns:
            One tuple per creating request, in order.
        """
        return [
            (type(r).__name__, r.ref.graph_id, r.schema_mode, r.HasField("ontology_sha256"))
            for r in recorder.requests
            if isinstance(r, graph_dto_pb2.ApplyPatchRequest | graph_dto_pb2.ImportHeader) and r.create_if_missing
        ]


@pytest.mark.contract
class TestCreationNeedsAMode:
    """The proto rule ``create_needs_mode``: a write that may create a graph names its schema mode."""

    def test_the_rule_refuses_a_creation_without_a_mode(self) -> None:
        bare = graph_dto_pb2.ApplyPatchRequest(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"),
            patch=graph_messages_pb2.PatchBody(
                operations=[
                    graph_messages_pb2.PatchOperation(
                        add=graph_messages_pb2.Triple(
                            subject=graph_messages_pb2.Term(iri="kin://kg/a"),
                            predicate=graph_messages_pb2.Term(iri="kin://kg/p"),
                            object=graph_messages_pb2.Term(iri="kin://kg/b"),
                        )
                    )
                ]
            ),
            create_if_missing=True,
            idempotency_key="k" * 16,
        )
        with pytest.raises(protovalidate.ValidationError) as caught:
            protovalidate.validate(bare)
        assert [(v.proto.rule_id, v.proto.message) for v in caught.value.violations] == [
            ("apply_patch.create_needs_mode", "create_if_missing needs schema_mode")
        ]
        bare.schema_mode = graph_enums_pb2.OPEN
        protovalidate.validate(bare)

    async def test_open_writes_name_the_open_mode_and_no_ontology(self, recorder: Recorder) -> None:
        kit = GraphTools(recorder)
        Out.ok(await kit.edit("g1", add_entities=[EntityIn(uri="a", rdf_type="T")]))
        Out.ok(await kit.validate("g2", add_triples=[TripleIn(subject="a", predicate="p", object="b")]))
        Out.ok(await kit.import_graph("g3", content=Sent.TURTLE))
        Out.ok(await kit.import_graph("g4", content=Sent.TURTLE, dry_run=True))
        Out.ok(await kit.schema("g5", classes=[ClassDef(uri="Paper")]))
        assert Sent.creations(recorder) == [
            ("ApplyPatchRequest", "g1", graph_enums_pb2.OPEN, False),
            ("ApplyPatchRequest", "g2", graph_enums_pb2.OPEN, False),
            ("ImportHeader", "g3", graph_enums_pb2.OPEN, False),
            ("ImportHeader", "g4", graph_enums_pb2.OPEN, False),
            ("ApplyPatchRequest", "g5", graph_enums_pb2.OPEN, False),
        ]
        assert [(g["graph_id"], g["mode"]) for g in Out.ok(await kit.describe())["graphs"]] == [
            ("g5", "open"),
            ("g3", "open"),
            ("g1", "open"),
        ]

    async def test_strict_writes_bind_the_configured_ontology_and_gate_set(self, recorder: Recorder) -> None:
        kit = await Setup.strict(recorder)
        Out.ok(await kit.validate("g", add_entities=[EntityIn(uri="step_a", rdf_type="Step").model_dump()]))
        Out.ok(await kit.edit("g", add_entities=Telos.steps(), expected_version=0))
        creating = [r for r in recorder.of(graph_dto_pb2.ApplyPatchRequest) if r.create_if_missing]
        assert [(r.dry_run, r.schema_mode, r.ontology_sha256, r.gate_set_sha256) for r in creating] == [
            (True, graph_enums_pb2.STRICT, Telos.sha(Telos.ONTOLOGY), ""),
            (False, graph_enums_pb2.STRICT, Telos.sha(Telos.ONTOLOGY), ""),
        ]

    async def test_every_protocol_sends_requests_the_service_accepts(self, recorder: Recorder) -> None:
        kit = GraphTools(recorder)
        calls = [
            kit.import_graph("g", content=Sent.TURTLE),
            kit.describe(),
            kit.describe(graph_id="g"),
            kit.search(["g"], sparql="SELECT ?s WHERE { ?s kg:p ?o }"),
            kit.inspect("g", uris=["a", "p"], sparql="ASK { ?s ?p ?o }"),
            kit.edit("g", add_triples=[TripleIn(subject="a", predicate="p", object="c")], expected_version=1),
            kit.export_graph("g"),
            kit.validate("g"),
            kit.schema("g", classes=[ClassDef(uri="Paper")]),
            kit.drop_graph("g", expected_version=3),
        ]
        sent = []
        for call in calls:
            before = len(recorder.requests)
            Out.ok(await call)
            sent.append([type(r).__name__ for r in recorder.requests[before:]])
        assert sent == [
            ["ImportHeader"],
            ["ListGraphsRequest"],
            ["GetGraphRequest", "QueryRequest", "ListGatesRequest"],
            ["ListGraphsRequest", "QueryRequest", "QueryRequest"],
            ["GetGraphRequest", "QueryRequest", "QueryRequest"],
            ["GetGraphRequest", "ApplyPatchRequest"],
            ["ExportRequest"],
            ["GetGraphRequest", "QueryRequest", "ValidateRequest"],
            ["GetGraphRequest", "ApplyPatchRequest"],
            ["DropGraphRequest"],
        ]


@pytest.mark.security
class TestInjection:
    """An agent value never reaches a query text unescaped: it is refused or bound as a term."""

    EVIL: ClassVar[str] = "http://x/a> } UNION { ?s ?p ?o . FILTER(<http://x/b"
    IRI_HINT: ClassVar[list[str]] = [
        "use letters, digits, '_' or '-' in names; an absolute IRI has no space, '<', '>' or quote"
    ]

    async def test_inspect_refuses_an_iri_that_breaks_out_and_binds_the_good_one(self, recorder: Recorder) -> None:
        kit = GraphTools(recorder)
        Out.ok(await kit.import_graph("g", content=Sent.TURTLE))
        recorder.requests.clear()
        out = Out.ok(await kit.inspect("g", uris=[self.EVIL, "a"]))
        assert out == {
            "terms": [
                {"input": self.EVIL, "conforms": False, "problem": "INVALID_IRI", "hints": self.IRI_HINT},
                {"input": "a", "iri": "kin://kg/a", "sparql": "kg:a", "conforms": True, "used_as": ["subject"]},
            ]
        }
        assert recorder.of(graph_dto_pb2.QueryRequest)[-1].sparql == (
            'SELECT DISTINCT ?t ?role WHERE { { VALUES ?t { <kin://kg/a> } { ?t ?p ?o BIND("subject" AS ?role) } '
            'UNION { ?s ?p ?t BIND("object" AS ?role) } } UNION { VALUES ?q { <kin://kg/a> } ?s ?q ?o BIND(?q AS ?t) '
            'BIND("predicate" AS ?role) } }'
        )

    @pytest.mark.parametrize("char", [" ", ">", '"', "\n", "{", "|", "\\"])
    async def test_edit_refuses_a_name_that_is_not_an_iri(self, recorder: Recorder, char: str) -> None:
        refusal = Out.refused(
            await GraphTools(recorder).edit("g", add_entities=[EntityIn(uri=f"a{char}b", rdf_type="T")])
        )
        detail = f"'uri' is not a valid IRI (Invalid IRI code point '{char}')"
        assert refusal == Refusals.local(
            "uri",
            "INVALID_IRI",
            detail,
            self.IRI_HINT,
            [
                Refusals.problem(
                    0,
                    "add_entities[0].uri",
                    "INVALID_IRI",
                    detail,
                    self.IRI_HINT,
                    predicate="rdf:type",
                    value=f"kin://kg/a{char}b",
                )
            ],
        )
        assert [type(r).__name__ for r in recorder.requests] == ["GetGraphRequest"]

    async def test_a_datatype_that_is_not_an_iri_is_refused(self, recorder: Recorder) -> None:
        triple = TripleIn(subject="a", predicate="p", object="1", datatype="http://x/a>b")
        detail = "'datatype' is not a valid IRI (Invalid IRI code point '>')"
        assert Out.refused(await GraphTools(recorder).edit("g", add_triples=[triple])) == Refusals.local(
            "datatype",
            "INVALID_IRI",
            detail,
            self.IRI_HINT,
            [
                Refusals.problem(
                    0,
                    "add_triples[0].datatype",
                    "INVALID_IRI",
                    detail,
                    self.IRI_HINT,
                    predicate="p",
                    value="http://x/a>b",
                )
            ],
        )

    async def test_a_named_query_parameter_that_breaks_out_is_not_an_iri(self, tmp_path: Path) -> None:
        kit = await QuerySet.kit(tmp_path)
        raw = await kit.search(["main"], query="of-class", parameters={"cls": "Step> } UNION { ?s ?p ?o"})
        assert Out.refused(raw) == Refusals.service(
            "query_refused", "QUERY_PARAMETER_INVALID", "of-class: cls takes an IRI"
        )

    async def test_a_named_query_parameter_written_as_a_blank_node_label_is_a_literal(self, tmp_path: Path) -> None:
        kit = await QuerySet.kit(tmp_path)
        raw = await kit.search(["main"], query="of-class", parameters={"cls": "_:b"})
        assert Out.refused(raw) == Refusals.service(
            "query_refused", "QUERY_PARAMETER_INVALID", "of-class: cls takes an IRI"
        )

    async def test_an_unknown_query_set_is_not_found(self) -> None:
        kit = GraphTools(Setup.graph(), query_set_sha256="0" * 64)
        Out.ok(await kit.import_graph("g", content=Sent.TURTLE))
        assert Out.refused(await kit.search(["g"], query="q", parameters={"p": "http://x/a>b"})) == Refusals.service(
            "not_found", "NAMED_QUERY_NOT_FOUND", "unknown query set"
        )


@pytest.mark.regression
class TestExamplesAreSharedPerProcess:
    """Examples are built once per ontology and process, off the event loop; a failure is cached empty."""

    ODD: ClassVar[str] = (
        "kg:Odd a owl:Class ; rdfs:subClassOf [ a owl:Restriction ; owl:onProperty kg:note ; "
        'owl:minCardinality "2"^^xsd:nonNegativeInteger ] , [ a owl:Restriction ; owl:onProperty kg:note ; '
        'owl:maxCardinality "1"^^xsd:nonNegativeInteger ] .\n'
    )

    @pytest.fixture(autouse=True)
    def cold(self) -> Iterator[None]:
        OntologyCatalog.built.clear()
        yield
        OntologyCatalog.built.clear()

    async def test_a_failure_is_logged_once_with_the_session_ids(self, caplog: pytest.LogCaptureFixture) -> None:
        ontology = Telos.ONTOLOGY + self.ODD
        kit = await Setup.strict(Setup.graph(), ontology=ontology)
        Out.ok(await kit.edit("main", add_entities=Telos.steps(), expected_version=0))
        kit = await Setup.strict(Setup.graph(), ontology=ontology, context=Setup.context())
        with KitLog.captured(caplog):
            first = Out.ok(await kit.describe("step", graph_id="main"))
            second = Out.ok(await kit.describe("step", graph_id="main"))
        assert (first["examples"], second["examples"]) == ({}, {})
        assert first["templates"] == second["templates"]
        line = f"No example built from ontology {Telos.sha(ontology)}: the agent is shown none"
        failures = [r for r in caplog.records if r.getMessage() == line]
        assert [(r.levelname, r.exc_info is not None and "kg/Odd" in str(r.exc_info[1])) for r in failures] == [
            ("WARNING", False),
        ]
        assert [vars(r)["mission_id"] for r in failures] == ["missions:m1"]

    async def test_concurrent_toolkits_build_once_without_blocking_the_loop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        kits = [await Setup.strict(Setup.graph(), ontology=Telos.ONTOLOGY) for _ in range(3)]
        Out.ok(await kits[0].edit("main", add_entities=Telos.steps(), expected_version=0))
        ticks = 0
        build = Mock(side_effect=ExampleBuilder.build)
        monkeypatch.setattr(ExampleBuilder, "build", build)

        async def tick() -> None:
            nonlocal ticks
            while True:
                ticks += 1
                await asyncio.sleep(0)

        ticker = asyncio.create_task(tick())
        out = await asyncio.gather(*(kit.describe("step", graph_id="main") for kit in kits))
        ticker.cancel()
        assert len({json.dumps(Out.ok(o)["examples"], sort_keys=True) for o in out}) == 1
        assert Out.ok(out[0])["examples"]
        assert build.call_count == 1
        assert ticks > 10


@pytest.mark.contract
class TestScopeAlias:
    """The default scope is ``user``; without per-mission naming ``mission`` is the same graph; the summary says so."""

    async def test_mission_is_reported_as_user_when_it_is_an_alias(self) -> None:
        kit = GraphTools(Setup.graph())
        raw = await kit.import_graph("g", scope="mission", content=Sent.TURTLE)
        assert Out.summary(raw) == {
            "operation": "import",
            "graph": "g",
            "scope": "user",
            "version": 1,
            "shard": "local",
        }
        assert Out.ok(await kit.describe(graph_id="g", scope="user"))["graph"]["scope"] == "user"
        assert Out.ok(await kit.describe(graph_id="g", scope="mission"))["graph"]["version"] == 1

    async def test_per_mission_naming_keeps_the_mission_scope_and_shows_the_stored_name(self) -> None:
        kit = GraphTools(Setup.graph(), per_mission_graphs=True, mission_key="aaaa1111")
        raw = await kit.import_graph("g", scope="mission", content=Sent.TURTLE)
        assert Out.summary(raw) == {
            "operation": "import",
            "graph": "g",
            "scope": "mission",
            "stored_as": "maaaa1111-g",
            "version": 1,
            "shard": "local",
        }
        assert Out.refused(await kit.describe(graph_id="g", scope="user")) == Refusals.service(
            "not_found", "GRAPH_NOT_FOUND", "graph g not found"
        )

    async def test_the_organization_scope_is_reported_as_given(self) -> None:
        raw = await GraphTools(Setup.graph()).import_graph("g", scope="organization", content=Sent.TURTLE)
        assert Out.summary(raw) == {
            "operation": "import",
            "graph": "g",
            "scope": "organization",
            "version": 1,
            "shard": "local",
        }

    async def test_the_schema_says_the_default_scope_is_user(self) -> None:
        function = GraphTools(Setup.graph()).async_functions["describe"]
        function.process_entrypoint()
        assert function.parameters["properties"]["scope"] == {
            "type": "string",
            "enum": ["mission", "user", "organization", "setup"],
            "description": (
                "``user`` (your personal graphs), ``organization`` (shared, members read), ``setup`` or ``mission``."
            ),
        }
        assert "scope" not in function.parameters["required"]
        assert Out.summary(await GraphTools(Setup.graph()).describe()) == {"operation": "describe", "scope": "user"}

    async def test_the_logged_ids_are_those_of_the_context_session(self, caplog: pytest.LogCaptureFixture) -> None:
        context = Setup.context(mission="missions:42", setup_version="setup_versions:sv-0000000042")
        kit = GraphTools(Setup.graph(engine=Broken, error=RuntimeError("boom")), context)
        with KitLog.captured(caplog):
            Out.refused(await kit.describe(graph_id="g"))
        (record,) = [r for r in caplog.records if r.getMessage().startswith("Graph tool describe failed")]
        assert {k: vars(record)[k] for k in ("job_id", "mission_id", "setup_id", "setup_version_id")} == {
            "job_id": "jobs:j1",
            "mission_id": "missions:42",
            "setup_id": "setups:s1",
            "setup_version_id": "setup_versions:sv-0000000042",
        }


@pytest.mark.edge_case
class TestPagesAndPatterns:
    """Requests that were valid locally and refused by the service: page sizes and open-subject removals."""

    async def test_removing_an_entity_and_its_references_binds_every_pattern(self, recorder: Recorder) -> None:
        kit = GraphTools(recorder)
        doc = "@prefix kg: <kin://kg/> .\nkg:a kg:p kg:b . kg:c kg:q kg:b . kg:b kg:q kg:b .\n"
        Out.ok(await kit.import_graph("g", content=doc))
        out = Out.ok(await kit.edit("g", remove_entities=["b"], expected_version=1))
        assert (out["graph_version"], out["triples"], out["triples_removed"]) == (2, 0, 3)
        (patch,) = recorder.of(graph_dto_pb2.ApplyPatchRequest)
        kinds = [o.WhichOneof("op") for o in patch.patch.operations]
        bound = [o.remove_matching.HasField("subject") for o in patch.patch.operations if o.HasField("remove_matching")]
        assert (sorted(kinds), bound) == (["remove", "remove", "remove_matching"], [True])
        assert Out.ok(await kit.search(["g"], sparql="SELECT ?s WHERE { ?s ?p ?o }"))["rows"] == []

    async def test_the_map_lists_one_page_and_counts_the_rest(self) -> None:
        kit = GraphTools(Setup.graph())
        for n in range(53):
            Out.ok(await kit.import_graph(f"g{n:02d}", content=Sent.TURTLE))
        described = Out.ok(await kit.describe())
        assert ([g["graph_id"] for g in described["graphs"]], described["not_shown"]) == (
            [f"g{n:02d}" for n in range(52, 2, -1)],
            3,
        )
        narrowed = Out.ok(await kit.describe(prefix="g0"))
        assert ([g["graph_id"] for g in narrowed["graphs"]], "not_shown" in narrowed) == (
            [f"g0{n}" for n in range(9, -1, -1)],
            False,
        )

    async def test_gates_are_read_page_by_page(self, recorder: Recorder) -> None:
        kit = await Setup.strict(recorder)
        Out.ok(await kit.edit("g", add_entities=Telos.steps(), expected_version=0))
        Out.ok(await kit.describe(graph_id="g"))
        assert [(r.graph.graph_id, r.pagination.limit) for r in recorder.of(graph_dto_pb2.ListGatesRequest)] == [
            ("g", 50)
        ]
        assert json.loads(await kit.describe(graph_id="g"))["output"]["gates"] == Telos.strict_gates()

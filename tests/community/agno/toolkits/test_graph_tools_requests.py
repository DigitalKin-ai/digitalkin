"""Requests the graph toolkit builds are valid for the service; addressing, injection, caching regressions."""

import json
from collections.abc import AsyncIterator, Callable, Iterator
from types import SimpleNamespace
from typing import Any

import protovalidate
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.community.agno.toolkits.graph import ClassDef, EntityIn, GraphTools, TripleIn
from digitalkin.community.agno.toolkits.graph import catalog as catalog_module
from digitalkin.services.graph import DefaultGraph
from digitalkin.services.graph.graph_strategy import GraphStrategy
from digitalkin.services.graph.rules.examples import GenerationError
from tests.community.agno.toolkits.graph_support import Out, Setup
from tests.community.agno.toolkits.test_graph_tools import STEPS

pytestmark = pytest.mark.unit

TURTLE = "@prefix kg: <kin://kg/> .\nkg:a kg:p kg:b .\n"


class Checked:
    """A local strategy that validates every request like the server does before running it, and records them."""

    STREAMS = frozenset({"query", "run_named_query", "export_graph"})

    def __init__(self, inner: DefaultGraph) -> None:
        self.inner = inner
        self.requests: list[Any] = []

    def __getattr__(self, name: str) -> Callable[..., Any]:
        target = getattr(self.inner, name)
        if name in self.STREAMS:

            def stream(request: Any) -> AsyncIterator[Any]:
                self.requests.append(GraphStrategy.validate_request(request))
                return target(request)

            return stream
        if name == "import_graph":

            async def load(header: Any, chunks: Any) -> Any:
                self.requests.append(GraphStrategy.validate_request(header))
                return await target(header, chunks)

            return load

        async def call(request: Any) -> Any:
            self.requests.append(GraphStrategy.validate_request(request))
            return await target(request)

        return call

    def of(self, kind: type) -> list[Any]:
        return [r for r in self.requests if isinstance(r, kind)]


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


class TestCreationNeedsAMode:
    """The proto rule ``create_needs_mode``: a write that creates a graph names its schema mode."""

    def test_the_rule_exists(self) -> None:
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
        )
        with pytest.raises(protovalidate.ValidationError):
            protovalidate.validate(bare)

    async def test_open_mode_writes_name_open(self) -> None:
        checked = Checked(Setup.graph())
        kit = GraphTools(checked)  # type: ignore[arg-type]
        Out.ok(await kit.edit("g1", add_entities=[EntityIn(uri="a", rdf_type="T")]))
        Out.ok(await kit.validate("g2", add_triples=[TripleIn(subject="a", predicate="p", object="b")]))
        Out.ok(await kit.import_graph("g3", content=TURTLE))
        Out.ok(await kit.import_graph("g4", content=TURTLE, dry_run=True))
        creating = [r for r in checked.of(graph_dto_pb2.ApplyPatchRequest) if r.create_if_missing]
        creating += [r for r in checked.of(graph_dto_pb2.ImportHeader) if r.create_if_missing]
        assert len(creating) == 4
        assert {r.schema_mode for r in creating} == {graph_enums_pb2.OPEN}
        assert not any(r.HasField("ontology_sha256") for r in creating)

    async def test_the_first_edit_creates_an_open_graph(self) -> None:
        kit = GraphTools(Checked(Setup.graph()))  # type: ignore[arg-type]
        out = Out.ok(await kit.edit("g", add_entities=[EntityIn(uri="a", rdf_type="T")]))
        assert out["created"] is True
        assert Out.ok(await kit.describe(graph_id="g"))["graph"]["mode"] == "open"

    async def test_strict_mode_writes_bind_the_ontology(self) -> None:
        checked = Checked(Setup.graph())
        kit = await Setup.strict(checked)  # type: ignore[arg-type]
        Out.ok(await kit.validate("g", add_entities=[EntityIn(uri="step_a", rdf_type="Step").model_dump()]))
        Out.ok(await kit.edit("g", add_entities=STEPS, expected_version=0))
        creating = [r for r in checked.of(graph_dto_pb2.ApplyPatchRequest) if r.create_if_missing]
        assert len(creating) == 2
        assert {r.schema_mode for r in creating} == {graph_enums_pb2.STRICT}
        assert all(r.HasField("ontology_sha256") and r.HasField("gate_set_sha256") for r in creating)

    async def test_schema_declarations_create_an_open_graph(self) -> None:
        checked = Checked(Setup.graph())
        kit = GraphTools(checked)  # type: ignore[arg-type]
        Out.ok(await kit.schema("g", classes=[ClassDef(uri="Paper")]))
        (request,) = checked.of(graph_dto_pb2.ApplyPatchRequest)
        assert request.schema_mode == graph_enums_pb2.OPEN

    async def test_every_protocol_sends_valid_requests(self) -> None:
        checked = Checked(Setup.graph())
        kit = GraphTools(checked)  # type: ignore[arg-type]
        Out.ok(await kit.import_graph("g", content=TURTLE))
        Out.ok(await kit.describe())
        Out.ok(await kit.describe(graph_id="g"))
        Out.ok(await kit.search(["g"], sparql="SELECT ?s WHERE { ?s kg:p ?o }"))
        Out.ok(await kit.inspect("g", uris=["a", "p"], sparql="ASK { ?s ?p ?o }"))
        Out.ok(await kit.edit("g", add_triples=[TripleIn(subject="a", predicate="p", object="c")], expected_version=1))
        Out.ok(await kit.export_graph("g"))
        Out.ok(await kit.validate("g"))
        assert {type(r).__name__ for r in checked.requests} >= {
            "ImportHeader",
            "QueryRequest",
            "ApplyPatchRequest",
            "ExportRequest",
            "ValidateRequest",
            "GetGraphRequest",
        }

    def test_strict_without_an_ontology_is_refused_at_construction(self) -> None:
        with pytest.raises(ValueError, match="ontology_sha256"):
            GraphTools(Setup.graph(), schema_mode="strict")


class TestInjection:
    """S7: an agent IRI never reaches the query text unescaped."""

    EVIL = "http://x/a> } UNION { ?s ?p ?o . FILTER(<http://x/b"

    async def test_inspect_refuses_an_iri_that_breaks_out(self) -> None:
        checked = Checked(Setup.graph())
        kit = GraphTools(checked)  # type: ignore[arg-type]
        Out.ok(await kit.import_graph("g", content=TURTLE))
        out = Out.ok(await kit.inspect("g", uris=[self.EVIL, "a"]))
        bad, good = out["terms"]
        assert bad["conforms"] is False
        assert bad["problem"] == "INVALID_IRI"
        assert good["conforms"] is True
        sent = [r.sparql for r in checked.of(graph_dto_pb2.QueryRequest)]
        assert all("UNION { ?s ?p ?o . FILTER" not in text for text in sent)
        assert any("<kin://kg/a>" in text for text in sent)

    @pytest.mark.parametrize("name", ["a b", "a>b", 'a"b', "a\nb", "a{b}", "a|b", "a\\b"])
    async def test_edit_refuses_names_that_are_not_iris(self, name: str) -> None:
        kit = GraphTools(Setup.graph())
        refusal = Out.refused(await kit.edit("g", add_entities=[EntityIn(uri=name, rdf_type="T")]))
        assert refusal["reason"] == "INVALID_IRI"
        assert refusal["family"] == "invalid_input"

    async def test_a_datatype_that_is_not_an_iri_is_refused(self) -> None:
        kit = GraphTools(Setup.graph())
        refusal = Out.refused(
            await kit.edit("g", add_triples=[TripleIn(subject="a", predicate="p", object="1", datatype="http://x/a>b")])
        )
        assert refusal["reason"] == "INVALID_IRI"

    async def test_a_named_query_parameter_cannot_inject(self) -> None:
        kit = GraphTools(Setup.graph(), query_set_sha256="0" * 64)
        refusal = Out.refused(await kit.search(["g"], query="q", parameters={"p": "http://x/a>b"}))
        assert refusal["family"] in {"invalid_input", "not_found"}


class TestExamplesAreNotCachedOnFailure:
    async def test_a_failed_generation_is_retried(self, monkeypatch: pytest.MonkeyPatch) -> None:
        kit = await Setup.strict(Setup.graph())
        Out.ok(await kit.edit("main", add_entities=STEPS, expected_version=0))
        real = catalog_module.ExampleBuilder.build
        calls: list[int] = []

        def flaky(*args: Any, **kwargs: Any) -> dict[str, str]:
            calls.append(1)
            if len(calls) == 1:
                msg = "transient"
                raise GenerationError(msg)
            return real(*args, **kwargs)

        monkeypatch.setattr(catalog_module.ExampleBuilder, "build", flaky)
        first = Out.ok(await kit.describe(graph_id="main", task="step"))
        second = Out.ok(await kit.describe(graph_id="main", task="step"))
        third = Out.ok(await kit.describe(graph_id="main", task="step"))
        assert first["examples"] == {}
        assert "Step" in second["examples"]
        assert third["examples"] == second["examples"]
        assert len(calls) == 2


class TestScopeAlias:
    """Without per-mission naming, ``mission`` and ``user`` are one graph; the summary says so."""

    @staticmethod
    def summary(raw: str) -> dict[str, Any]:
        return json.loads(raw)["metadata"]["summary"]

    async def test_mission_is_reported_as_user_when_it_is_an_alias(self) -> None:
        kit = GraphTools(Setup.graph())
        mission = await kit.import_graph("g", content=TURTLE)
        assert self.summary(mission)["scope"] == "user"
        assert "stored_as" not in self.summary(mission)
        described = await kit.describe(graph_id="g", scope="user")
        assert Out.ok(described)["graph"]["scope"] == "user"
        assert Out.ok(await kit.describe(graph_id="g", scope="mission"))["graph"]["version"] == 1

    async def test_per_mission_naming_keeps_the_mission_scope_and_shows_the_stored_name(self) -> None:
        kit = GraphTools(Setup.graph(), per_mission_graphs=True, mission_key="aaaa1111")
        raw = await kit.import_graph("g", content=TURTLE)
        assert self.summary(raw)["scope"] == "mission"
        assert self.summary(raw)["stored_as"] == "maaaa1111-g"
        user = await kit.describe(graph_id="g", scope="user")
        assert Out.refused(user)["family"] == "not_found"

    async def test_other_scopes_are_reported_as_given(self) -> None:
        kit = GraphTools(Setup.graph())
        raw = await kit.import_graph("g", scope="organization", content=TURTLE)
        assert self.summary(raw)["scope"] == "organization"

    async def test_the_tool_documents_the_alias(self) -> None:
        function = GraphTools(Setup.graph()).async_functions["describe"]
        function.process_entrypoint()
        assert "``mission`` is ``user`` unless graphs are per mission" in json.dumps(function.parameters)


def test_logged_ids_are_the_session_ids() -> None:
    context = SimpleNamespace(
        session=SimpleNamespace(
            mission_id="missions:1", setup_version_id="sv-1", current_ids=lambda: {"mission_id": "missions:1"}
        ),
        callbacks=SimpleNamespace(),
    )
    kit = GraphTools(Setup.graph(), context)  # type: ignore[arg-type]
    assert kit._addr.ids() == {"mission_id": "missions:1"}


class TestPagesAndPatterns:
    """Requests that were valid locally and refused by the service: page sizes and open-subject removals."""

    async def test_removing_an_entity_and_its_references_binds_every_pattern(self) -> None:
        checked = Checked(Setup.graph())
        kit = GraphTools(checked)  # type: ignore[arg-type]
        Out.ok(
            await kit.import_graph(
                "g", content="@prefix kg: <kin://kg/> .\nkg:a kg:p kg:b . kg:c kg:q kg:b . kg:b kg:q kg:b .\n"
            )
        )
        out = Out.ok(await kit.edit("g", remove_entities=["b"], expected_version=1))
        assert out["triples_removed"] == 3
        (patch,) = [r for r in checked.of(graph_dto_pb2.ApplyPatchRequest) if r.patch.operations]
        for operation in patch.patch.operations:
            if operation.HasField("remove_matching"):
                assert operation.remove_matching.HasField("subject")
        assert sum(1 for o in patch.patch.operations if o.HasField("remove")) == 2
        assert Out.ok(await kit.search(["g"], sparql="SELECT ?s WHERE { ?s ?p ?o }"))["rows"] == []

    async def test_the_map_lists_at_most_a_page_and_counts_the_rest(self) -> None:
        kit = GraphTools(Checked(Setup.graph()))  # type: ignore[arg-type]
        for n in range(53):
            Out.ok(await kit.import_graph(f"g{n:02d}", content=TURTLE))
        described = Out.ok(await kit.describe())
        assert len(described["graphs"]) == 50
        assert described["not_shown"] == 3
        assert "not_shown" not in Out.ok(await kit.describe(prefix="g0"))

    async def test_gates_and_queries_are_read_page_by_page(self) -> None:
        checked = Checked(Setup.graph())
        kit = await Setup.strict(checked)  # type: ignore[arg-type]
        Out.ok(await kit.edit("g", add_entities=STEPS, expected_version=0))
        Out.ok(await kit.describe(graph_id="g"))
        sizes = {r.pagination.limit for r in checked.of(graph_dto_pb2.ListGatesRequest)}
        assert sizes == {50}

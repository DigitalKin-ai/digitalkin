"""The flow of docs/knowledge_graph.md, end to end, on both engines."""

import pytest

from digitalkin.services.graph.client import (
    IRI,
    ImportMode,
    KnowledgeGraph,
    Literal,
    Patch,
    RdfFormat,
    SchemaMode,
    ValidationVerdict,
)

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


@pytest.mark.contract
class TestDocumentedFlow:
    NS = "http://example.org/"

    def iri(self, name: str) -> IRI:
        """An IRI of the example namespace."""
        return IRI(self.NS + name)

    async def test_documented_flow(self, kg: KnowledgeGraph) -> None:
        notes = kg.personal("notes")
        ada = self.iri("ada")
        patch = (
            Patch()
            .add(ada, self.iri("name"), "Ada")
            .add(ada, self.iri("born"), 1815)
            .add(ada, self.iri("nickname"), "Countess")
            .remove_matching(subject=ada, predicate=self.iri("nickname"))
            .replace(ada, self.iri("role"), "mathematician")
        )
        result = await notes.patch(patch, create=SchemaMode.OPEN)
        assert (result.version, result.created, result.graph.triple_count) == (1, True, 3)
        checked = await notes.validate(patch)
        assert (checked.ok, checked.verdict, checked.graph_version) == (True, ValidationVerdict.WOULD_PASS, 1)
        audit = await notes.validate()
        assert (audit.ok, audit.verdict) == (True, ValidationVerdict.AUDIT_PASS)

        async with kg.query(
            f"SELECT ?s ?n WHERE {{ ?s <{self.NS}name> ?n }} ORDER BY ?n", over=[notes], bindings={"s": ada}
        ) as rows:
            got = [row async for row in rows]
        assert got == [{"s": ada, "n": Literal("Ada")}]
        assert rows.trailer is not None
        assert (rows.trailer.row_count, rows.truncated) == (1, False)
        assert await kg.ask(f"ASK {{ ?s <{self.NS}born> 1815 }}", over=[notes]) is True
        assert await kg.ask(f"ASK {{ ?s <{self.NS}nickname> ?n }}", over=[notes]) is False

        async with notes.export(format=RdfFormat.TURTLE) as chunks:
            data = b"".join([c async for c in chunks])
        other = kg.personal("copy")
        loaded = await other.load(data, format=RdfFormat.TURTLE, mode=ImportMode.MERGE, create=SchemaMode.OPEN)
        assert (loaded.created, loaded.version, loaded.triples_added) == (True, 1, 3)
        batch = await kg.batch(
            notes.bind(Patch().add(self.iri("x"), self.iri("p"), 1), expected_version=1),
            other.bind(Patch().add(self.iri("x"), self.iri("p"), 2), expected_version=1),
        )
        assert [(r.graph.ref.graph_id, r.version) for r in batch.results] == [("notes", 2), ("copy", 2)]
        assert sorted([i.ref.graph_id async for i in kg.graphs()]) == ["copy", "notes"]

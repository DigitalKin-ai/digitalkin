"""The flow of docs/knowledge_graph.md, end to end."""

from digitalkin.services.graph.client import IRI, ImportMode, KnowledgeGraph, Patch, RdfFormat, SchemaMode

EX = "http://example.org/"


async def test_documented_flow(kg: KnowledgeGraph) -> None:
    notes = kg.personal("notes")
    patch = (
        Patch()
        .add(IRI(EX + "ada"), IRI(EX + "name"), "Ada")
        .add(IRI(EX + "ada"), IRI(EX + "born"), 1815)
        .add(IRI(EX + "ada"), IRI(EX + "nickname"), "Countess")
        .remove_matching(subject=IRI(EX + "ada"), predicate=IRI(EX + "nickname"))
        .replace(IRI(EX + "ada"), IRI(EX + "role"), "mathematician")
    )
    result = await notes.patch(patch, create=SchemaMode.OPEN)
    assert (result.version, result.created) == (1, True)
    assert (await notes.validate(patch)).ok
    assert (await notes.validate()).ok

    async with kg.query(
        f"SELECT ?s ?n WHERE {{ ?s <{EX}name> ?n }} ORDER BY ?n", over=[notes], bindings={"s": IRI(EX + "ada")}
    ) as rows:
        names = [row["n"].value async for row in rows]  # type: ignore[union-attr]
    assert names == ["Ada"]
    assert rows.trailer is not None
    assert rows.trailer.row_count == 1
    assert await kg.ask(f"ASK {{ ?s <{EX}born> 1815 }}", over=[notes])

    async with notes.export(format=RdfFormat.TURTLE) as chunks:
        data = b"".join([c async for c in chunks])
    other = kg.personal("copy")
    await other.load(data, format=RdfFormat.TURTLE, mode=ImportMode.MERGE, create=SchemaMode.OPEN)
    batch = await kg.batch(
        notes.bind(Patch().add(IRI(EX + "x"), IRI(EX + "p"), 1), expected_version=1),
        other.bind(Patch().add(IRI(EX + "x"), IRI(EX + "p"), 2), expected_version=1),
    )
    assert [r.version for r in batch.results] == [2, 2]
    assert sorted([i.ref.graph_id async for i in kg.graphs()]) == ["copy", "notes"]

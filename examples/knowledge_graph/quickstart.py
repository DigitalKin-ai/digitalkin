"""Knowledge graph quickstart: pin an ontology, create a strict graph, write, get refused, query.

Runs on the local engine (``DefaultGraph``, pyoxigraph), the same code a module runs on ``context.graph``. Pinning
compiles the ontology into built-in gates (closed vocabulary, domain, range, functional...), on the local engine as
on the graph service; a strict graph bound to it runs them on every write.

    uv run python examples/knowledge_graph/quickstart.py
"""

import asyncio
from pathlib import Path

from agentic_mesh_protocol.common.v1 import common_enums_pb2

from digitalkin.services.graph import DefaultGraph, KnowledgeGraphError
from digitalkin.services.graph.client import IRI, KnowledgeGraph, Patch, RdfFormat, SchemaMode


class KnowledgeGraphQuickstart:
    """One personal graph of a project plan, bound to ``ontology.ttl``."""

    def __init__(self) -> None:
        """Open a local engine acting as one user of one organization."""
        self.kg = KnowledgeGraph(
            DefaultGraph(
                "missions:m1",
                "setups:s1",
                "setup_versions:sv-0000000001",
                user_id="users:alice",
                organization_id="organizations:acme-00000000",
                org_role=common_enums_pb2.ORG_MEMBER,
            )
        )
        self.kg_ns = "kin://kg/"

    async def run(self) -> None:
        """Pin, create, write, refuse, query."""
        kg, ns = self.kg, self.kg_ns
        ontology = (Path(__file__).parent / "ontology.ttl").read_bytes()
        pinned = await kg.ontologies.pin(ontology, format=RdfFormat.TURTLE)
        sha = pinned.ontology.sha256
        print("ontology pinned:", sha)

        plan = kg.personal("plan")
        project, task = IRI(ns + "launch"), IRI(ns + "task_1")
        rdf_type = IRI("http://www.w3.org/1999/02/22-rdf-syntax-ns#type")
        written = await plan.patch(
            Patch()
            .add(project, rdf_type, IRI(ns + "Project"))
            .add(task, rdf_type, IRI(ns + "Task"))
            .add(project, IRI(ns + "hasTask"), task)
            .add(task, IRI(ns + "title"), "Write the press release")
            .add(task, IRI(ns + "estimateDays"), 3),
            create=SchemaMode.STRICT,
            ontology_sha256=sha,
        )
        print("created at version", written.graph.version, "with", written.triples_added, "triples")

        try:
            await plan.patch(Patch().add(task, IRI(ns + "owner"), "bob"), expected_version=written.graph.version)
        except KnowledgeGraphError as e:
            print("refused, graph unchanged:", type(e).__name__, e)

        async with kg.query(
            "SELECT ?title ?days WHERE { ?t <kin://kg/title> ?title ; <kin://kg/estimateDays> ?days }", over=[plan]
        ) as rows:
            async for row in rows:
                print("task:", row["title"].value, "-", row["days"].value, "days")


if __name__ == "__main__":
    asyncio.run(KnowledgeGraphQuickstart().run())

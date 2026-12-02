"""Builders shared by the graph toolkit tests: a strict TELOS-like ontology compiled onto a local DefaultGraph."""

import json
from typing import Any

import pyoxigraph as ox
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.community.agno.toolkits.graph import GraphTools
from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.rules.compiler import RuleCompiler

ONTOLOGY = """
@prefix kg: <kin://kg/> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

kg:AcyclicProperty a owl:Class .
kg:Cut a owl:Class ; rdfs:label "Cut" .
kg:Step a owl:Class ; rdfs:label "Step" ; rdfs:comment "One step of a delegation workflow" .
kg:Clause a owl:Class .
kg:Plan a owl:Class .
kg:Capability a owl:Class ; rdfs:label "Capability" .
kg:Characteristic a owl:Class ;
    rdfs:subClassOf [ a owl:Restriction ; owl:onProperty kg:targetValue ; owl:cardinality "1"^^xsd:nonNegativeInteger ] .

kg:dependsOn a owl:ObjectProperty, kg:AcyclicProperty ; rdfs:domain kg:Step ; rdfs:range kg:Step .
kg:hasCapability a owl:ObjectProperty ; rdfs:domain kg:Step ; rdfs:range kg:Capability .
kg:hasCharacteristic a owl:ObjectProperty ; rdfs:domain kg:Clause ; rdfs:range kg:Characteristic .
kg:hasClause a owl:ObjectProperty ; rdfs:domain kg:Step ; rdfs:range kg:Clause .
kg:hasPlan a owl:ObjectProperty ; rdfs:domain kg:Step ; rdfs:range kg:Plan .
kg:hasStep a owl:ObjectProperty ; rdfs:domain kg:Cut ; rdfs:range kg:Step .
kg:healthStatus a owl:DatatypeProperty, owl:FunctionalProperty ; rdfs:domain kg:Capability ; rdfs:range xsd:string .
kg:registrySetupId a owl:DatatypeProperty, owl:FunctionalProperty ; rdfs:domain kg:Capability ; rdfs:range xsd:string .
kg:measurableBy a owl:DatatypeProperty ; rdfs:domain kg:Characteristic ; rdfs:range xsd:string .
kg:stopCondition a owl:DatatypeProperty ; rdfs:domain kg:Plan ; rdfs:range xsd:string .
kg:note a owl:DatatypeProperty ; rdfs:domain kg:Step ; rdfs:range xsd:string .
kg:targetValue a owl:DatatypeProperty, owl:FunctionalProperty ;
    rdfs:label "target value" ; rdfs:domain kg:Characteristic ; rdfs:range xsd:double .
"""


class Setup:
    """Local graph strategies and strict toolkits."""

    db: EmbeddedGraphDb = EmbeddedGraphDb()

    @classmethod
    def reset(cls) -> None:
        """Start the next test on an empty database (every strategy of a test shares ``Setup.db``)."""
        cls.db = EmbeddedGraphDb()

    @classmethod
    def graph(cls, user: str = "alice", mission: str = "m1", **kwargs: Any) -> DefaultGraph:
        """A local graph strategy for one user of one organization.

        Args:
            user: User name.
            mission: Mission id.
            **kwargs: ``DefaultGraph`` keyword arguments (``limits``...).

        Returns:
            The strategy; state is shared by every instance of the process.
        """
        return DefaultGraph(
            f"missions:{mission}",
            "setups:s1",
            "setup_versions:sv-0000000001",
            user_id=f"users:{user}",
            organization_id="organizations:acme-00000000",
            org_role=common_enums_pb2.ORG_MEMBER,
            db=cls.db,
            **kwargs,
        )

    @staticmethod
    async def strict(
        graph: DefaultGraph,
        extra_gates: list[graph_messages_pb2.GateDefinition] | None = None,
        ontology: str = ONTOLOGY,
        **options: Any,
    ) -> GraphTools:
        """Pin the ontology, register its compiled gates and return a toolkit creating strict graphs.

        Args:
            graph: The strategy.
            extra_gates: Custom gates added to the compiled ones.
            ontology: The strict ontology (Turtle).
            **options: ``GraphTools`` keyword arguments.

        Returns:
            The toolkit.
        """
        sha = GraphCanonicalizer.digest_document(ontology, ox.RdfFormat.TURTLE)
        await graph.pin_ontology(
            graph_dto_pb2.PinOntologyRequest(
                expected_sha256=sha, format=graph_enums_pb2.TURTLE, content=ontology.encode()
            )
        )
        rules = RuleCompiler.compile(ontology=ontology)
        gates = await graph.register_gates(
            graph_dto_pb2.RegisterGatesRequest(gates=[*rules.gates, *(extra_gates or [])], ontology_sha256=sha)
        )
        return GraphTools(
            graph, schema_mode="strict", ontology_sha256=sha, gate_set_sha256=gates.gate_set_sha256, **options
        )


class Out:
    """Reads the envelope of a tool call."""

    @staticmethod
    def of(raw: str) -> dict[str, Any]:
        """Parse an envelope.

        Args:
            raw: The tool return value.

        Returns:
            The envelope.
        """
        return json.loads(raw)

    @classmethod
    def ok(cls, raw: str) -> dict[str, Any]:
        """The output of a successful call.

        Args:
            raw: The tool return value.

        Returns:
            The ``output``.
        """
        env = cls.of(raw)
        assert env["metadata"]["success"] is True, env
        return env["output"]

    @classmethod
    def refused(cls, raw: str) -> dict[str, Any]:
        """The structured refusal of a refused call.

        Args:
            raw: The tool return value.

        Returns:
            The ``refusal``.
        """
        env = cls.of(raw)
        assert env["metadata"]["success"] is False, env
        assert env["error"] == env["metadata"]["refusal"]["message"]
        return env["metadata"]["refusal"]

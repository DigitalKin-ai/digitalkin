"""Generated instances: valid for every compiled gate, and for the independent SHACL oracle."""

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2
from tests.services.graph.rules.helpers import ONTOLOGY, SHAPES, Harness
from tests.services.graph.testing.schemas import Schemas

from digitalkin.services.graph.testing import DefaultSchema, GateEvaluator, InstanceGenerator

pytestmark = pytest.mark.unit


class TestInstances:
    @pytest.fixture(params=["rules-tests", "default", "advanced"])
    def rules(self, request):
        return {
            "rules-tests": Schemas.rules_tests,
            "default": DefaultSchema.rules,
            "advanced": Schemas.advanced,
        }[request.param]()

    def test_every_class_has_an_instance_every_gate_accepts(self, rules) -> None:
        generator = InstanceGenerator(rules)
        instances = generator.instances()
        assert set(instances) == set(generator.schema.classes)
        assert instances
        for kind, triples in instances.items():
            assert ox.Triple(InstanceGenerator.root(kind), ox.NamedNode("http://www.w3.org/1999/02/22-rdf-syntax-ns#type"), kind) in triples
            verdicts = GateEvaluator.verdicts(GateEvaluator.unbudgeted(rules.gates), triples)
            assert [v.gate_id for v in verdicts if v.status != graph_enums_pb2.PASS] == [], kind

    def test_generation_is_deterministic(self, rules) -> None:
        assert InstanceGenerator(rules).instances() == InstanceGenerator(rules).instances()

    def test_instances_have_a_few_triples(self) -> None:
        for triples in InstanceGenerator(DefaultSchema.rules()).instances().values():
            assert len(triples) <= 6

    def test_a_typed_value_gets_a_cluster_of_its_class(self) -> None:
        instances = InstanceGenerator(DefaultSchema.rules()).instances()
        employee = instances[ox.NamedNode("http://example.org/Employee")]
        works_for = next(t for t in employee if t.predicate.value.endswith("worksFor"))
        assert any(t.subject == works_for.object and t.object.value.endswith("Organization") for t in employee)

    def test_marker_classes_are_not_instantiated(self) -> None:
        classes = {c.value for c in InstanceGenerator(Schemas.rules_tests()).instances()}
        assert "http://example.org/AcyclicProperty" not in classes

    def test_instances_pass_the_shacl_oracle(self) -> None:
        """pySHACL, which shares no code with the gates, finds no violation or warning on a generated instance."""
        rules = Schemas.rules_tests()
        for kind, triples in InstanceGenerator(rules).instances().items():
            ttl = ox.serialize(sorted(triples, key=str), format=ox.RdfFormat.TURTLE).decode()
            assert Harness.oracle(ONTOLOGY, SHAPES, ttl) == set(), kind

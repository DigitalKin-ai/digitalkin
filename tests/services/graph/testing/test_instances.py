"""Generated instances: valid for every compiled gate, and for the independent SHACL oracle."""

import operator

import pyoxigraph as ox
import pytest
from tests.services.graph.rules.helpers import Harness, Rules
from tests.services.graph.testing.schemas import Schemas

from digitalkin.services.graph.rules.compiler import CompiledRules
from digitalkin.services.graph.testing import DefaultSchema, GateEvaluator, InstanceGenerator

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


@pytest.mark.contract
class TestInstances:
    @pytest.fixture(
        params=[
            ("rules-tests", {"Agent": 1, "Employee": 2, "Person": 2, "Thing": 1}),
            ("default", {"Agent": 2, "Employee": 5, "Organization": 2, "Person": 2, "Task": 2, "Thing": 1}),
            ("advanced", {"Account": 1, "Ledger": 1}),
        ],
        ids=operator.itemgetter(0),
    )
    def schema(self, request: pytest.FixtureRequest) -> tuple[CompiledRules, dict[str, int]]:
        name, sizes = request.param
        build = {"rules-tests": Schemas.rules_tests, "default": DefaultSchema.rules, "advanced": Schemas.advanced}[name]
        return build(), sizes

    def test_one_instance_per_instantiable_class_with_its_triple_count(
        self, schema: tuple[CompiledRules, dict[str, int]]
    ) -> None:
        rules, sizes = schema
        instances = InstanceGenerator(rules).instances()
        assert {k.value.removeprefix(Schemas.EX): len(v) for k, v in instances.items()} == sizes

    def test_every_instance_is_typed_by_its_root_and_every_gate_passes(
        self, schema: tuple[CompiledRules, dict[str, int]]
    ) -> None:
        rules, _ = schema
        gates = GateEvaluator.unbudgeted(rules.gates)
        rdf_type = ox.NamedNode("http://www.w3.org/1999/02/22-rdf-syntax-ns#type")
        instances = InstanceGenerator(rules).instances()
        assert {
            k: ox.Triple(InstanceGenerator.root(k), rdf_type, k) in v for k, v in instances.items()
        } == dict.fromkeys(instances, True)
        assert {k: GateEvaluator.failing(gates, v) for k, v in instances.items()} == {key: {} for key in instances}

    def test_generation_is_deterministic(self, schema: tuple[CompiledRules, dict[str, int]]) -> None:
        rules, _ = schema
        assert InstanceGenerator(rules).instances() == InstanceGenerator(rules).instances()

    def test_a_typed_value_gets_a_cluster_of_its_class(self) -> None:
        employee = InstanceGenerator(DefaultSchema.rules()).instances()[ox.NamedNode(Schemas.EX + "Employee")]
        assert sorted(map(str, employee)) == [
            '<urn:dk:gen:Employee/worksFor0> <http://example.org/name> "A"',
            "<urn:dk:gen:Employee/worksFor0> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/Organization>",
            '<urn:dk:gen:Employee> <http://example.org/name> "A"',
            "<urn:dk:gen:Employee> <http://example.org/worksFor> <urn:dk:gen:Employee/worksFor0>",
            "<urn:dk:gen:Employee> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/Employee>",
        ]


@pytest.mark.parity
class TestOracle:
    def test_instances_pass_the_shacl_oracle(self) -> None:
        """pySHACL, which shares no code with the gates, finds no violation or warning on a generated instance."""
        instances = InstanceGenerator(Schemas.rules_tests()).instances()
        found = {
            k.value: Harness.oracle(
                Rules.ONTOLOGY,
                Rules.SHAPES,
                ox.serialize(sorted(v, key=str), format=ox.RdfFormat.TURTLE).decode(),
            )
            for k, v in instances.items()
        }
        assert found == {key: set() for key in (k.value for k in instances)}

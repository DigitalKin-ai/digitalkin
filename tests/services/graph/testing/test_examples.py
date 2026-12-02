"""Examples of the toolkit's ``describe``: one small valid instance per class, as Turtle."""

import pyoxigraph as ox
import pytest

from digitalkin.services.graph.testing import DefaultSchema, ExampleBuilder, GateEvaluator

pytestmark = pytest.mark.unit


class TestExamples:
    def test_one_valid_snippet_per_class(self) -> None:
        rules = DefaultSchema.rules()
        examples = ExampleBuilder.build(rules)
        assert set(examples) == {
            f"http://example.org/{n}" for n in ("Agent", "Employee", "Organization", "Person", "Task", "Thing")
        }
        gates = GateEvaluator.unbudgeted(rules.gates)
        for kind, snippet in examples.items():
            triples = [q.triple for q in ox.parse(snippet, format=ox.RdfFormat.TURTLE)]
            assert 1 <= len(triples) <= 6
            assert any(t.object == ox.NamedNode(kind) for t in triples), kind
            assert GateEvaluator.failing(gates, triples) == {}, kind

    def test_prefixes_shorten_the_snippets(self) -> None:
        examples = ExampleBuilder.build(DefaultSchema.rules(), prefixes={"ex": "http://example.org/"})
        assert "ex:Person" in examples["http://example.org/Person"]
        assert "@prefix ex:" in examples["http://example.org/Person"]

    def test_examples_are_deterministic(self) -> None:
        rules = DefaultSchema.rules()
        assert ExampleBuilder.build(rules) == ExampleBuilder.build(rules)

"""Examples of the toolkit's ``describe``: one small valid instance per class, as Turtle."""

from typing import ClassVar

import pyoxigraph as ox
import pytest

from digitalkin.services.graph.testing import DefaultSchema, ExampleBuilder, GateEvaluator

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Snippets:
    """The examples the default schema yields, as the agent reads them."""

    FULL: ClassVar[dict[str, str]] = {
        "http://example.org/Agent": '<urn:dk:gen:Agent> <http://example.org/name> "A" ;\n\ta <http://example.org/Agent> .\n',
        "http://example.org/Employee": (
            '<urn:dk:gen:Employee/worksFor0> <http://example.org/name> "A" ;\n\ta <http://example.org/Organization> .\n'
            '<urn:dk:gen:Employee> <http://example.org/name> "A" ;\n'
            "\t<http://example.org/worksFor> <urn:dk:gen:Employee/worksFor0> ;\n\ta <http://example.org/Employee> .\n"
        ),
        "http://example.org/Organization": (
            '<urn:dk:gen:Organization> <http://example.org/name> "A" ;\n\ta <http://example.org/Organization> .\n'
        ),
        "http://example.org/Person": '<urn:dk:gen:Person> <http://example.org/name> "A" ;\n\ta <http://example.org/Person> .\n',
        "http://example.org/Task": '<urn:dk:gen:Task> <http://example.org/title> "" ;\n\ta <http://example.org/Task> .\n',
        "http://example.org/Thing": "<urn:dk:gen:Thing> a <http://example.org/Thing> .\n",
    }


@pytest.mark.contract
class TestExamples:
    def test_one_snippet_per_class_with_the_fewest_triples_the_schema_needs(self) -> None:
        assert ExampleBuilder.build(DefaultSchema.rules()) == Snippets.FULL

    def test_every_snippet_passes_every_gate(self) -> None:
        rules = DefaultSchema.rules()
        gates = GateEvaluator.unbudgeted(rules.gates)
        failing = {
            kind: GateEvaluator.failing(gates, [q.triple for q in ox.parse(text, format=ox.RdfFormat.TURTLE)])
            for kind, text in ExampleBuilder.build(rules).items()
        }
        assert failing == {key: {} for key in Snippets.FULL}

    def test_prefixes_shorten_the_snippets(self) -> None:
        examples = ExampleBuilder.build(DefaultSchema.rules(), prefixes={"ex": "http://example.org/"})
        assert examples["http://example.org/Person"] == (
            '@prefix ex: <http://example.org/> .\n<urn:dk:gen:Person> ex:name "A" ;\n\ta ex:Person .\n'
        )
        assert (
            examples["http://example.org/Thing"]
            == "@prefix ex: <http://example.org/> .\n<urn:dk:gen:Thing> a ex:Thing .\n"
        )

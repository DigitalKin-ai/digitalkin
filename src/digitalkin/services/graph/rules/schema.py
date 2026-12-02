"""Read-only view of a compiled schema (classes, properties, superclasses) and the built-in default schema."""

import pyoxigraph as ox

from digitalkin.services.graph.rules.closure import OntologyClosure
from digitalkin.services.graph.rules.compiler import CompiledRules, RuleCompiler
from digitalkin.services.graph.rules.triple_index import TripleIndex, Vocab


class SchemaView:
    """Classes, properties and superclass sets of a ``CompiledRules``.

    Attributes:
        classes: Instantiable classes (declared or named by a shape target), marker classes left out, sorted.
        props: Declared properties, sorted.
        supers: Each class with its superclasses.
    """

    def __init__(self, rules: CompiledRules) -> None:
        """Read the closed ontology and the mutation targets.

        Args:
            rules: The compiled rules.
        """
        idx = TripleIndex(rules.closed_ontology)
        classes = {
            s
            for kind in OntologyClosure.CLASS_TYPES
            for s in idx.subjects(Vocab.TYPE, ox.NamedNode(kind))
            if isinstance(s, ox.NamedNode)
        }
        props = {
            s
            for kind in OntologyClosure.PROPERTY_TYPES
            for s in idx.subjects(Vocab.TYPE, ox.NamedNode(kind))
            if isinstance(s, ox.NamedNode)
        }
        kinds = OntologyClosure.PROPERTY_TYPES | OntologyClosure.CLASS_TYPES
        markers = {
            o for p in props for o in idx.objects(p, Vocab.TYPE) if isinstance(o, ox.NamedNode) and o.value not in kinds
        }
        for m in rules.mutations:
            classes.update(ox.NamedNode(t.strip("<>")) for t in m.targets if t.startswith("<"))
        self.classes = sorted(classes - markers - props, key=str)
        self.props = sorted(props, key=str)
        self.supers = {
            c: {c, *(o for o in idx.objects(c, Vocab.SUBCLASS) if isinstance(o, ox.NamedNode))} for c in self.classes
        }


class DefaultSchema:
    """The schema of the load graphs and the shared generated cases: people, organizations, tasks."""

    P = """@prefix ex: <http://example.org/> . @prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> . @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix sh: <http://www.w3.org/ns/shacl#> .
"""

    ONTOLOGY = (
        P
        + """
ex:Agent a owl:Class . ex:Thing a owl:Class . ex:Organization a owl:Class ; rdfs:subClassOf ex:Agent .
ex:AcyclicProperty a owl:Class . ex:Task a owl:Class .
ex:Person a owl:Class ; rdfs:subClassOf ex:Agent .
ex:Employee a owl:Class ;
  rdfs:subClassOf ex:Person , [ a owl:Restriction ; owl:onProperty ex:name ; owl:minCardinality 1 ] .
ex:name a owl:DatatypeProperty ; rdfs:domain ex:Agent ; rdfs:range xsd:string .
ex:age a owl:DatatypeProperty ; rdfs:domain ex:Person ; rdfs:range xsd:integer .
ex:status a owl:DatatypeProperty . ex:nick a owl:DatatypeProperty . ex:salary a owl:DatatypeProperty .
ex:title a owl:DatatypeProperty ; rdfs:domain ex:Task ; rdfs:range xsd:string .
ex:knows a owl:ObjectProperty ; rdfs:domain ex:Person ; rdfs:range ex:Person .
ex:worksFor a owl:ObjectProperty ; rdfs:domain ex:Employee ; rdfs:range ex:Organization .
ex:email a owl:DatatypeProperty , owl:FunctionalProperty ; rdfs:domain ex:Person .
ex:dependsOn a owl:ObjectProperty , ex:AcyclicProperty ; rdfs:domain ex:Task ; rdfs:range ex:Task .
"""
    )

    SHAPES = (
        P
        + """
ex:prefixes a owl:Ontology ; sh:declare [ sh:prefix "ex" ; sh:namespace "http://example.org/"^^xsd:anyURI ] .
ex:AgentShape a sh:NodeShape ; sh:targetClass ex:Agent ;
  sh:property [ sh:path ex:name ; sh:minCount 1 ; sh:maxCount 1 ; sh:datatype xsd:string ; sh:pattern "^[A-Z]" ] .
ex:PersonShape a sh:NodeShape ; sh:targetClass ex:Person ;
  sh:property [ sh:path ex:age ; sh:datatype xsd:integer ; sh:minInclusive 0 ; sh:maxExclusive 150 ] ;
  sh:property [ sh:path ex:status ; sh:in ( "active" "inactive" ) ] ;
  sh:property [ sh:path ex:knows ; sh:class ex:Person ; sh:severity sh:Warning ] ;
  sh:property [ sh:path ex:nick ; sh:minLength 2 ; sh:maxLength 5 ] ;
  sh:property [ sh:path [ sh:inversePath ex:knows ] ; sh:maxCount 2 ] .
ex:EmployeeShape a sh:NodeShape ; sh:targetClass ex:Employee ;
  sh:property [ sh:path ex:worksFor ; sh:minCount 1 ; sh:class ex:Organization ] ;
  sh:sparql [ a sh:SPARQLConstraint ; sh:prefixes ex:prefixes ;
    sh:select "SELECT $this ?value WHERE { $this ex:salary ?value . FILTER(?value < 0) }" ] .
ex:TaskShape a sh:NodeShape ; sh:targetClass ex:Task ;
  sh:property [ sh:path ex:title ; sh:minCount 1 ; sh:datatype xsd:string ] .
"""
    )

    @classmethod
    def rules(cls) -> CompiledRules:
        """Compile the default schema.

        Returns:
            The compiled rules (strict built-ins included).
        """
        return RuleCompiler.compile(ontology=cls.ONTOLOGY, shapes=cls.SHAPES)

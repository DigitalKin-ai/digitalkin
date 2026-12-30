"""Harness of the graph toolkit tests: the TELOS-like ontology on a local DefaultGraph, the gRPC fake peer, envelopes."""

import contextlib
import json
import logging
from collections.abc import Generator, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from google.protobuf.message import Message

from digitalkin.community.agno.toolkits.graph import EntityIn, GraphTools, RolePolicy, TripleIn
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.module.module_context import Session
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GraphStrategy, GrpcGraph
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.rules import RuleFolder, RulePinner
from digitalkin.services.graph.testing import GraphFaults, GraphServicer
from digitalkin.services.user_profile.default_user_profile import DefaultUserProfile

if TYPE_CHECKING:
    import grpc


class Telos:
    """The strict TELOS-like ontology and the two steps most tests start from."""

    ONTOLOGY: ClassVar[str] = """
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
    GATE_TEXT: ClassVar[dict[str, str]] = {
        "ACYCLIC": "<kin://kg/dependsOn> is acyclic (declared AcyclicProperty): no node reaches itself.",
        "CARDINALITY": (
            "owl:min/max/exact cardinality restrictions hold for every instance of the restricted class (closed-world "
            "reading: a missing value is a violation; values of sub-…(+18)"
        ),
        "CLOSED-VOCAB": (
            "Strict mode: every predicate used in the data is declared in the ontology (or is rdf:type/rdfs:label/"
            "rdfs:comment), and every rdf:type is a declared class (owl:…(+50)"
        ),
        "FUNCTIONAL": (
            "An owl:FunctionalProperty has at most one value (one RDF term) per subject, counting the values of its "
            "sub-properties."
        ),
        "IRI-NO-SLASH": (
            "No kin:// IRI (of any base) has a '/' in its local name (such IRIs cannot be written as kg:x in SPARQL)."
        ),
        "NON-EMPTY": (
            "Strict mode: the data graph holds at least one entity typed with a class declared in the ontology (an "
            "emptied or untyped graph is refused)."
        ),
        "RANGE": (
            "Every value of a property with an rdfs:range matches it (a super-property's range applies to its "
            "sub-properties): a well-formed, finite literal of the datatype …(+204)"
        ),
        "SCHEMA-DOMAIN": (
            "Every subject of a property with an rdfs:domain is typed with that class (or a subclass); a "
            "super-property's domain applies to its sub-properties (rdfs:subPrope…(+8)"
        ),
        "SCHEMA-FROZEN": (
            "Strict mode: the data holds no schema-level triple and adds nothing to a term the ontology defines."
        ),
    }

    @classmethod
    def gates(cls, *names: str, custom: dict[str, str] | None = None) -> list[dict[str, Any]]:
        """Gate families as ``describe`` lists them: one blocking ``EMPTY`` gate each, in the given order.

        Args:
            *names: Built-in families.
            custom: Custom gate id to its description, listed after the built-ins.

        Returns:
            The entries.
        """
        texts = {**{n: cls.GATE_TEXT[n] for n in names}, **(custom or {})}
        return [
            {"gate": n, "count": 1, "severity": "BLOCKING", "pass_when": "EMPTY", "description": t}
            for n, t in texts.items()
        ]

    @classmethod
    def strict_gates(cls) -> list[dict[str, Any]]:
        """The nine families a graph of this ontology enforces, sorted by id.

        Returns:
            The entries.
        """
        return cls.gates(*sorted(cls.GATE_TEXT))

    @staticmethod
    def steps() -> list[EntityIn]:
        """Two steps, ``step_b`` depending on ``step_a`` (3 triples).

        Returns:
            The entities.
        """
        return [
            EntityIn(uri="step_a", rdf_type="Step"),
            EntityIn(uri="step_b", rdf_type="Step", properties=[TripleIn(predicate="dependsOn", object="step_a")]),
        ]

    @staticmethod
    def sha(ontology: str) -> str:
        """Canonical sha256 of an ontology, as the service pins it.

        Args:
            ontology: Turtle text.

        Returns:
            The hex digest.
        """
        return GraphCanonicalizer.digest_document(ontology, ox.RdfFormat.TURTLE)


class Setup:
    """Local graph strategies over one shared in-memory database, and strict toolkits."""

    db: EmbeddedGraphDb = EmbeddedGraphDb()

    @classmethod
    def reset(cls) -> None:
        """Start the next test on an empty database (every strategy of a test shares ``Setup.db``)."""
        cls.db = EmbeddedGraphDb()

    @classmethod
    def graph(
        cls,
        user: str = "alice",
        mission: str = "m1",
        role: int = common_enums_pb2.ORG_MEMBER,
        engine: type[DefaultGraph] = DefaultGraph,
        **kwargs: Any,
    ) -> DefaultGraph:
        """A local graph strategy for one user of the ``acme`` organization.

        Args:
            user: User name.
            mission: Mission id.
            role: ``OrgRole`` of the caller.
            engine: ``DefaultGraph`` or a subclass of it (a recorder, a faulty peer).
            **kwargs: Other ``engine`` keyword arguments (``limits``...).

        Returns:
            The strategy; its state is ``Setup.db``.
        """
        return engine(
            f"missions:{mission}",
            "setups:s1",
            "setup_versions:sv-0000000001",
            user_id=f"users:{user}",
            organization_id="organizations:acme-00000000",
            org_role=role,
            db=cls.db,
            **kwargs,
        )

    @staticmethod
    async def strict(
        graph: GraphStrategy,
        extra_gates: list[graph_messages_pb2.GateDefinition] | None = None,
        ontology: str = Telos.ONTOLOGY,
        **options: Any,
    ) -> GraphTools:
        """Pin the ontology (the engine compiles its built-ins) and return a toolkit creating strict graphs.

        Args:
            graph: The strategy.
            extra_gates: Custom gates registered as the gate set new graphs bind.
            ontology: The strict ontology (Turtle).
            **options: ``GraphTools`` keyword arguments.

        Returns:
            The toolkit.
        """
        sha = Telos.sha(ontology)
        await graph.pin_ontology(
            graph_dto_pb2.PinOntologyRequest(
                expected_sha256=sha, format=graph_enums_pb2.TURTLE, content=ontology.encode()
            )
        )
        gate_sha = ""
        if extra_gates:
            gate_sha = (
                await graph.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=extra_gates, ontology_sha256=sha))
            ).gate_set_sha256
        return GraphTools(graph, schema_mode="strict", ontology_sha256=sha, gate_set_sha256=gate_sha, **options)

    @staticmethod
    def context(mission: str = "missions:m1", setup_version: str = "setup_versions:sv-0000000001") -> Any:
        """A module context as the toolkit reads it: a real ``Session`` and no ``send_message`` callback.

        Args:
            mission: Mission id of the session.
            setup_version: Setup version id of the session.

        Returns:
            The context.
        """
        return SimpleNamespace(
            session=Session(job_id="jobs:j1", mission_id=mission, setup_id="setups:s1", setup_version_id=setup_version),
            callbacks=SimpleNamespace(),
            agui_run=None,
        )


class Roles:
    """Toolkits of one caller of the ``acme`` organization, whose role the user profile reports."""

    @staticmethod
    def context(profile: dict[str, Any] | None) -> Any:
        """A module context whose user profile holds ``profile`` (none: the profile service finds nothing).

        Args:
            profile: The profile fields (``org_role``), or ``None``.

        Returns:
            The context.
        """
        context = Setup.context()
        strategy = DefaultUserProfile("missions:m1", "setups:s1", "setup_versions:sv-0000000001")
        if profile is not None:
            strategy.add_user_profile(profile)
        context.user_profile = strategy
        return context

    @classmethod
    def kit(
        cls,
        role: int,
        user: str = "alice",
        policy: RolePolicy | None = None,
        graph: DefaultGraph | None = None,
    ) -> GraphTools:
        """A toolkit for a user holding ``role``, on the shared ``Setup.db``, with the policy on.

        Args:
            role: The ``OrgRole`` of the service and of the profile.
            user: User name.
            policy: The policy (default: ``RolePolicy(enabled=True)``).
            graph: The engine to use (a recorder), default one of ``user`` holding ``role``.

        Returns:
            The toolkit.
        """
        return GraphTools(
            graph or Setup.graph(user, role=role),
            cls.context({"org_role": role}),
            role_policy=policy or RolePolicy(enabled=True),
        )


class QuerySet:
    """A pinned query set: one parametrized query and one view."""

    @staticmethod
    async def kit(folder: Path) -> GraphTools:
        """Pin the query set, then a strict toolkit offering it, with the two steps written.

        Args:
            folder: An empty directory.

        Returns:
            The toolkit.
        """
        (folder / "queries").mkdir()
        (folder / "views").mkdir()
        (folder / "queries" / "of-class.sparql").write_text(
            "# @id of-class\n# @version 1\n# @kind query\n# @message Instances of a class.\n# @param cls iri required\n"
            "SELECT ?s ?cls WHERE { ?s a ?cls }\n"
        )
        (folder / "views" / "step-list.sparql").write_text(
            "# @id step-list\n# @version 1\n# @kind view\n# @message The steps.\n"
            "SELECT ?s WHERE { ?s a <kin://kg/Step> } ORDER BY ?s\n"
        )
        (folder / "views" / "step-list.template.md").write_text("# Steps\n{{#rows}}- {{s}}\n{{/rows}}")
        graph = Setup.graph()
        pinned = await RulePinner.pin(graph, RuleFolder.load(folder))
        kit = await Setup.strict(graph, query_set_sha256=pinned.query_set_sha256, views=pinned.views)
        Out.ok(await kit.edit("main", add_entities=Telos.steps(), expected_version=0))
        return kit


class Look:
    """Reads back what a graph holds, through the toolkit itself."""

    @staticmethod
    async def head(kit: GraphTools, graph: str = "main", scope: str = "user") -> tuple[int, int]:
        """Version and triple count of a graph (``(0, 0)`` for a strict graph not created yet).

        Args:
            kit: The toolkit.
            graph: Graph name.
            scope: Tool scope.

        Returns:
            ``(version, triples)``.
        """
        section = Out.ok(await kit.describe(graph_id=graph, scope=scope, budget_tokens=50))["graph"]
        return section["version"], section["triples"]

    @staticmethod
    async def ntriples(kit: GraphTools, graph: str = "main", scope: str = "user") -> list[str]:
        """The triples of a graph as sorted N-Triples lines.

        Args:
            kit: The toolkit.
            graph: Graph name.
            scope: Tool scope.

        Returns:
            The lines.
        """
        return sorted(
            Out.ok(await kit.export_graph(graph, scope=scope, format="ntriples", max_triples=10_000))[
                "text"
            ].splitlines()
        )

    @staticmethod
    def nt(subject: str, predicate: str, obj: str) -> str:
        """One N-Triples line of ``kg:`` names; ``a`` is ``rdf:type``, a quoted object is kept as written.

        Args:
            subject: Bare subject name.
            predicate: Bare predicate name, or ``a``.
            obj: Bare object name, or a literal already written in N-Triples (starting with a quote).

        Returns:
            The line.
        """
        pred = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>" if predicate == "a" else f"<kin://kg/{predicate}>"
        tail = obj if obj.startswith('"') else f"<kin://kg/{obj}>"
        return f"<kin://kg/{subject}> {pred} {tail} ."


class Recorder(DefaultGraph):
    """The local engine, recording every request it validates (each RPC validates its request first)."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Start with no request.

        Args:
            *args: ``DefaultGraph`` arguments.
            **kwargs: ``DefaultGraph`` keyword arguments.
        """
        super().__init__(*args, **kwargs)
        self.requests: list[Message] = []

    def prepare(self, request: Any) -> Any:
        """Validate a request as the server does, and record the validated copy.

        Args:
            request: The request.

        Returns:
            The validated copy.
        """
        prepared = super().prepare(request)
        self.requests.append(prepared)
        return prepared

    def of(self, kind: type[Message]) -> list[Any]:
        """The recorded requests of one type, in order.

        Args:
            kind: The request message type.

        Returns:
            The requests.
        """
        return [r for r in self.requests if isinstance(r, kind)]


class Broken(DefaultGraph):
    """The local engine raising one scripted exception for every request: failures no peer sends (a bug, a cancel)."""

    def __init__(self, *args: Any, error: BaseException, **kwargs: Any) -> None:
        """Script the exception.

        Args:
            *args: ``DefaultGraph`` arguments.
            error: Raised by every call.
            **kwargs: ``DefaultGraph`` keyword arguments.
        """
        super().__init__(*args, **kwargs)
        self.error = error
        self.calls: list[str] = []

    def prepare(self, request: Any) -> Any:
        """Record the request type, then raise the scripted exception.

        Args:
            request: The request.

        Raises:
            BaseException: The scripted exception.
        """
        self.calls.append(type(request).__name__)
        raise self.error


class Wire:
    """``GrpcGraph`` clients of in-process ``GraphServicer`` servers, with ``GraphFaults`` first in the chain."""

    def __init__(self) -> None:
        """Start with no server."""
        self.servers: list[grpc.aio.Server] = []
        self.clients: list[GrpcGraph] = []

    async def client(self, strategy: GraphStrategy, faults: GraphFaults | None = None) -> GrpcGraph:
        """Serve a strategy and return a client of it.

        Args:
            strategy: What the server runs.
            faults: The fault interceptor, placed first.

        Returns:
            The client.
        """
        server, port = await GraphServicer.start(strategy, faults)
        self.servers.append(server)
        client = GrpcGraph(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            ClientConfig(host="127.0.0.1", port=port, security=SecurityMode.INSECURE),
            timeout=10,
            stream_timeout=10,
        )
        self.clients.append(client)
        return client

    async def close(self) -> None:
        """Close every client and server, and reset the shared circuit breakers."""
        for client in self.clients:
            await client.close()
        for server in self.servers:
            await server.stop(None)
        await GrpcClientWrapper.close_all_cached_channels()
        CircuitBreaker.clear_all()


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
        assert "error" not in env, env
        return env["output"]

    @classmethod
    def refused(cls, raw: str) -> dict[str, Any]:
        """The structured refusal of a refused call; the top-level error is its static message.

        Args:
            raw: The tool return value.

        Returns:
            The ``refusal``.
        """
        env = cls.of(raw)
        assert env["metadata"]["success"] is False, env
        assert "output" not in env, env
        assert env["error"] == env["metadata"]["refusal"]["message"]
        return env["metadata"]["refusal"]

    @classmethod
    def summary(cls, raw: str) -> dict[str, Any]:
        """The summary of any call.

        Args:
            raw: The tool return value.

        Returns:
            ``metadata.summary``.
        """
        return cls.of(raw)["metadata"]["summary"]


class Refusals:
    """Exact refusals the toolkit builds itself, and the static messages of each family."""

    MESSAGES: ClassVar[dict[str, str]] = {
        "gate_violation": "A blocking gate failed; nothing was written.",
        "version_conflict": "The graph version is not the one expected; nothing was written.",
        "query_refused": "The query was refused.",
        "dataset_too_large": "The selected graphs are too large to read in one query.",
        "quota": "A size or quota limit is exceeded; nothing was written.",
        "not_found": "The graph, query or version was not found.",
        "already_exists": "A graph with this name already exists.",
        "permission": "The caller is not allowed to do this on this graph.",
        "ontology": "The ontology does not fit this graph.",
        "definition_invalid": "A rule definition is refused.",
        "document": "The document does not parse or holds no triple.",
        "idempotency": "The idempotency key was already used by another request.",
        "version_not_restorable": "The version cannot be restored.",
        "batch": "A batch item is refused.",
        "refused": "The graph service refused the call.",
    }

    @staticmethod
    def local(
        field: str,
        reason: str,
        detail: str,
        hints: list[str] | None = None,
        problems: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """A refusal of the toolkit's own input check (nothing sent).

        Args:
            field: The argument at fault.
            reason: The ``InvalidReason``.
            detail: The static detail.
            hints: The hints.
            problems: Every refused operation, when the check collects them.

        Returns:
            The refusal as the agent receives it.
        """
        out = {
            "family": "invalid_input",
            "reason": reason,
            "message": f"Invalid input in '{field}' ({reason}); nothing was written.",
            "detail": detail,
            "hints": hints or [],
            "patch": [],
        }
        return {**out, "problems": problems} if problems is not None else out

    @classmethod
    def problem(
        cls, operation: int | None, field: str, reason: str, detail: str, hints: list[str], **extra: str
    ) -> dict[str, Any]:
        """One refused operation of a local refusal.

        Args:
            operation: Patch index, when the operation has one.
            field: Path of the input at fault.
            reason: The ``InvalidReason``.
            detail: The static detail.
            hints: The hints.
            **extra: ``predicate`` and ``value`` when known.

        Returns:
            The problem as the agent receives it.
        """
        out = {"field": field, "reason": reason, "detail": detail, "hints": hints, **extra}
        return {**out, "operation": operation} if operation is not None else out

    @classmethod
    def service(cls, family: str, reason: str, detail: str, **fields: Any) -> dict[str, Any]:
        """A refusal of the graph service, as the agent receives it.

        Args:
            family: The family.
            reason: The ``GraphErrorReason`` name.
            detail: The service message.
            **fields: ``hints``, ``closest``, ``gates``, ``problems``, ``versions``, ``patch`` that are not empty.

        Returns:
            The refusal.
        """
        return {
            "family": family,
            "reason": reason,
            "message": cls.MESSAGES[family],
            "detail": detail,
            "hints": [],
            "closest": {},
            "gates": [],
            "problems": [],
            "patch": [],
            **fields,
        }


class KitLog:
    """Captures the ``digitalkin`` logger with ``caplog``: that logger does not propagate to the root logger."""

    @staticmethod
    @contextlib.contextmanager
    def captured(caplog: pytest.LogCaptureFixture) -> Generator[pytest.LogCaptureFixture, None, None]:
        """Attach the ``caplog`` handler to the ``digitalkin`` logger at INFO for the block.

        Args:
            caplog: The pytest fixture.

        Yields:
            The fixture, collecting the records of the block.
        """
        logger = logging.getLogger("digitalkin")
        logger.addHandler(caplog.handler)
        try:
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                yield caplog
        finally:
            logger.removeHandler(caplog.handler)

    @staticmethod
    def lines(caplog: pytest.LogCaptureFixture, prefix: str = "") -> list[tuple[str, str]]:
        """The captured lines whose message starts with ``prefix``.

        Args:
            caplog: The pytest fixture.
            prefix: Message prefix, e.g. ``[VALIDATE GRAPH-TOOLKIT``.

        Returns:
            ``(level name, message)`` in order.
        """
        return [(r.levelname, r.getMessage()) for r in caplog.records if r.getMessage().startswith(prefix)]

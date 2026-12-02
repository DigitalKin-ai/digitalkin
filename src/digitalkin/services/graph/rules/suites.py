r"""Test suites of a rule folder: ``tests/*.jsonl``, one case per line, replayed with ``Validate`` before pinning.

A case is a JSON object:

* ``name`` (required): shown in a failure.
* ``add`` / ``remove`` (Turtle text, at least one) or ``audit: true`` (whole-graph audit instead of a patch).
* ``expect`` (required): ``pass`` (``WOULD_PASS`` / ``AUDIT_PASS``) or ``fail`` (``WOULD_FAIL`` / ``AUDIT_FAIL``).
* ``failing`` (optional): the exact set of gates of the folder whose status is FAIL (warnings included).

Each case is a dry run on the head of the graph given to the replay, with the folder gates as call gates (more than
the 10 a request carries are sent in several requests; the case fails when any fails). A gate in ``GATE_ERROR`` fails
the case. A gate follows its ``@stages``: a patch case is the edit stage and an ``audit: true`` case the audit stage,
so a gate limited to ``edit`` is tested by patch cases and one limited to ``audit`` by audit cases (a gate limited to
``schema`` or ``import`` never runs in a replay); a ``global`` gate without ``@stages`` runs at the audit only, as
when it is bound. Nothing is written to the graph and no gate or query is registered
by the replay.
"""

import json
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.exceptions import DigitalKinError
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.rdf import GraphTerms
from digitalkin.services.graph.graph_strategy import GraphStrategy
from digitalkin.services.graph.rules.sparql_files import Problem, SparqlFileError


class SuiteFailedError(DigitalKinError):
    """A suite does not hold: pinning is refused and nothing was registered.

    Attributes:
        failures: One line per failing case (``file:line "name": what happened``).
    """

    def __init__(self, failures: list[str]) -> None:
        """Build the error.

        Args:
            failures: One line per failing case.
        """
        self.failures = failures
        super().__init__(f"{len(failures)} suite case(s) failed:\n" + "\n".join(failures))


@dataclass(frozen=True, slots=True)
class SuiteCase:
    """One line of a suite.

    Attributes:
        path: The suite file.
        line: Its line.
        name: The case name.
        patch: The operations (empty for an audit).
        audit: Audit the whole graph instead.
        expect_pass: The expected verdict.
        failing: The expected failing gates (None = not checked).
    """

    path: Path
    line: int
    name: str
    patch: tuple[graph_messages_pb2.PatchOperation, ...]
    audit: bool
    expect_pass: bool
    failing: frozenset[str] | None


class SuiteReader:
    """Reads the ``tests/*.jsonl`` files."""

    KEYS: ClassVar[frozenset[str]] = frozenset({"name", "add", "remove", "audit", "expect", "failing"})
    MAX_OPERATIONS: ClassVar[int] = 1000

    @classmethod
    def read(cls, path: Path) -> list[SuiteCase]:
        """Read and validate a suite file.

        Args:
            path: The ``.jsonl`` file.

        Returns:
            Its cases, in file order.

        Raises:
            SparqlFileError: A line is not a JSON object of the documented shape, or its patch is not valid Turtle.
        """
        cases = []
        for number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if not raw.strip():
                continue
            try:
                item = json.loads(raw)
            except json.JSONDecodeError as e:
                raise SparqlFileError(Problem.SUITE_SYNTAX, path, number, f"not valid JSON: {e.msg}") from e
            cases.append(cls.case(path, number, item))
        return cases

    @classmethod
    def case(cls, path: Path, number: int, item: object) -> SuiteCase:
        """Validate one decoded line.

        Args:
            path: The suite file.
            number: The line.
            item: The decoded JSON value.

        Returns:
            The case.

        Raises:
            SparqlFileError: The line does not have the documented shape.
        """
        if not isinstance(item, dict):
            raise SparqlFileError(Problem.SUITE_SYNTAX, path, number, "a case is a JSON object")
        unknown = sorted(set(item) - cls.KEYS)
        if unknown:
            msg = f"unknown key {unknown[0]!r}; keys are {', '.join(sorted(cls.KEYS))}"
            raise SparqlFileError(Problem.SUITE_SYNTAX, path, number, msg)
        if not isinstance(item.get("name"), str) or not item["name"]:
            raise SparqlFileError(Problem.SUITE_SYNTAX, path, number, "name is required (a non-empty string)")
        if item.get("expect") not in {"pass", "fail"}:
            raise SparqlFileError(Problem.SUITE_SYNTAX, path, number, "expect is required: 'pass' or 'fail'")
        failing = item.get("failing")
        if failing is not None and not (isinstance(failing, list) and all(isinstance(g, str) for g in failing)):
            raise SparqlFileError(Problem.SUITE_SYNTAX, path, number, "failing is a list of gate ids")
        audit = item.get("audit", False)
        if not isinstance(audit, bool):
            raise SparqlFileError(Problem.SUITE_SYNTAX, path, number, "audit is true or false")
        if audit == ("add" in item or "remove" in item):
            msg = "give a patch (add and/or remove, Turtle text) or audit: true, not both and not neither"
            raise SparqlFileError(Problem.SUITE_SYNTAX, path, number, msg)
        return SuiteCase(
            path=path,
            line=number,
            name=item["name"],
            patch=tuple(cls.operations(path, number, item)),
            audit=audit,
            expect_pass=item["expect"] == "pass",
            failing=None if failing is None else frozenset(failing),
        )

    @classmethod
    def operations(cls, path: Path, number: int, item: dict[str, object]) -> list[graph_messages_pb2.PatchOperation]:
        """Turn the ``add`` and ``remove`` Turtle of a case into patch operations.

        Args:
            path: The suite file.
            number: The line.
            item: The decoded case.

        Returns:
            The operations (removals after additions).

        Raises:
            SparqlFileError: Not Turtle text, invalid Turtle, or more operations than a patch holds.
        """
        ops: list[graph_messages_pb2.PatchOperation] = []
        for key in ("add", "remove"):
            if key not in item:
                continue
            text = item[key]
            if not isinstance(text, str):
                raise SparqlFileError(Problem.SUITE_SYNTAX, path, number, f"{key} is Turtle text")
            try:
                triples = [q.triple for q in ox.parse(text.encode(), format=ox.RdfFormat.TURTLE)]
            except (SyntaxError, ValueError) as e:
                raise SparqlFileError(Problem.SUITE_BAD_PATCH, path, number, f"{key} is not valid Turtle: {e}") from e
            ops += [
                graph_messages_pb2.PatchOperation(add=GraphTerms.triple_from_ox(t))
                if key == "add"
                else graph_messages_pb2.PatchOperation(remove=GraphTerms.triple_from_ox(t))
                for t in triples
            ]
        if len(ops) > cls.MAX_OPERATIONS:
            msg = f"{len(ops)} operations, over the {cls.MAX_OPERATIONS} limit"
            raise SparqlFileError(Problem.SUITE_BAD_PATCH, path, number, msg)
        return ops


class SuiteRunner:
    """Replays suites with ``Validate``."""

    CALL_GATES: ClassVar[int] = 10

    @classmethod
    async def replay(
        cls,
        strategy: GraphStrategy,
        ref: graph_messages_pb2.GraphRef,
        gates: list[graph_messages_pb2.GateDefinition],
        cases: list[SuiteCase],
    ) -> None:
        """Replay every case and raise when any differs from its expectation.

        Args:
            strategy: The graph strategy.
            ref: The graph the cases are dry-run against (its head is the state before each patch).
            gates: The gates under test, sent as call gates.
            cases: The cases.

        Raises:
            SuiteFailedError: At least one case fails (all cases are replayed first).
        """
        ours = {g.gate_id for g in gates}
        edit = [g for g in gates if EmbeddedGates.runs_at(EmbeddedGates.describe(g), graph_enums_pb2.STAGE_EDIT)]
        failures: list[str] = []
        for case in cases:
            subject = (
                {"whole_graph": True}
                if case.audit
                else {"patch": graph_messages_pb2.PatchBody(operations=list(case.patch))}
            )
            passed, failed, errors = True, set(), []
            sent = gates if case.audit else edit
            for start in range(0, max(len(sent), 1), cls.CALL_GATES):
                result = await strategy.validate(
                    graph_dto_pb2.ValidateRequest(ref=ref, call_gates=sent[start : start + cls.CALL_GATES], **subject)
                )
                passed &= result.verdict in {graph_enums_pb2.WOULD_PASS, graph_enums_pb2.AUDIT_PASS}
                for v in result.report.verdicts:
                    if v.gate_id in ours and v.status == graph_enums_pb2.FAIL:
                        failed.add(v.gate_id)
                    elif v.status == graph_enums_pb2.GATE_ERROR:
                        errors.append(f"{v.gate_id}: {'; '.join(v.hints) or 'gate error'}")
            where = f'{case.path}:{case.line} "{case.name}"'
            if errors:
                failures.append(f"{where}: gate error ({'; '.join(errors)})")
            elif passed != case.expect_pass:
                failures.append(f"{where}: expected {'pass' if case.expect_pass else 'fail'}, got the opposite")
            elif case.failing is not None and case.failing != failed:
                failures.append(f"{where}: expected failing gates {sorted(case.failing)}, got {sorted(failed)}")
        if failures:
            raise SuiteFailedError(failures)

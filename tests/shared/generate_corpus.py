"""Generate ``acl.jsonl`` and ``hashes.jsonl`` of the shared graph corpus.

Run from the repository root: ``uv run python tests/shared/generate_corpus.py``. The other files
(``queries``, ``verdicts``, ``literals``) are written by hand. ``acl.jsonl`` holds the rights matrix as
the ``agentic_mesh_protocol.graph.v1`` comments state it (``GraphScope``, ``GraphAction``, ``AclEntry``,
``GraphErrorReason``) and the graph service decided it (DEV-1000, ``graph-acl.matrix.json``), written independently
of any implementation: ``AclMatrix.decide`` is the oracle.
``hashes.jsonl`` holds the ``rdfc10-xsd`` digests; they come from ``digitalkin.services.graph.canonical``.
"""

import json
from pathlib import Path
from typing import Any

import pyoxigraph as ox

from digitalkin.services.graph.canonical import GraphCanonicalizer


class AclMatrix:
    """The rights matrix of the proto comments and the service, as an oracle and a generator of cases."""

    ACTIONS = ("VIEW", "VIEW_CURRENT", "EDIT", "SET_CURRENT_VERSION", "ARCHIVE", "GRANT", "SET_RULES")
    READ = frozenset({"VIEW", "VIEW_CURRENT"})

    @classmethod
    def decide(cls, graph: dict[str, Any], caller: dict[str, Any], action: str) -> dict[str, Any]:
        """Decide one (graph, caller, action).

        Args:
            graph: The graph block of a case.
            caller: The caller block of a case.
            action: The ``GraphAction`` name the RPC needs.

        Returns:
            ``{"allowed": true}`` or ``{"allowed": false, "reason": <GraphErrorReason name>}``.
        """
        scope = graph["scope"]
        in_org = caller["org"] == graph["organization"]
        admin = caller["org_role"] == "ORG_ADMIN"
        held: set[str] = set()
        if scope == "USERS":
            if in_org and caller["user"] == graph["responsible"]:
                held = set(cls.ACTIONS)
            elif in_org and graph["visibility"] == "INTERNAL" and cls._granted(graph, caller):
                held = set(cls.READ)
        elif scope == "ORGANIZATIONS":
            if in_org:
                full = caller["user"] == graph["responsible"] or admin
                held = set(cls.ACTIONS) if full else cls.READ | cls._granted(graph, caller)
        else:
            if in_org:
                held = set(cls.ACTIONS) if caller["setup_owner"] or admin else set(cls.READ)
            elif graph["setup"]["public"] or caller["producer_grant"]:
                held = {"VIEW_CURRENT"}
            if graph["setup"]["version"] == "past":
                held &= cls.READ
        if action in held:
            if action not in cls.READ and graph["status"] == "READ_ONLY":
                return {"allowed": False, "reason": "READ_ONLY_SCOPE"}
            return {"allowed": True}
        if not held:
            return cls._hidden()
        if scope == "SETUP_VERSIONS":
            return {"allowed": False, "reason": "ACTION_DENIED" if action == "VIEW" else "SETUP_VERSION_READ_ONLY"}
        if scope == "USERS":
            return {"allowed": False, "reason": "READ_ONLY_SCOPE"}
        return {"allowed": False, "reason": "ROLE_DENIED" if action == "EDIT" else "NOT_RESPONSIBLE"}

    @staticmethod
    def _hidden() -> dict[str, Any]:
        """A graph the caller cannot read does not exist for them."""
        return {"allowed": False, "reason": "GRAPH_NOT_FOUND"}

    @staticmethod
    def _granted(graph: dict[str, Any], caller: dict[str, Any]) -> set[str]:
        """The actions the caller's active entries grant, within what the scope lets an entry give.

        A personal graph takes organization and role entries for VIEW, an organization graph role and person
        entries for VIEW or EDIT; a role matches exactly, ``ORG_ROLE_UNSPECIFIED`` counting as member.
        """
        users = graph["scope"] == "USERS"
        subjects, actions = ({"org", "role"}, {"VIEW"}) if users else ({"role", "user"}, {"VIEW", "EDIT"})
        role = caller["org_role"] if caller["org_role"] != "ORG_ROLE_UNSPECIFIED" else "ORG_MEMBER"
        out = set()
        for entry in graph["entries"]:
            kind, _, value = entry["subject"].partition(":")
            if entry["state"] != "ACTIVE" or kind not in subjects or entry["action"] not in actions:
                continue
            if kind == "org" or (kind == "user" and caller["user"] == value) or (kind == "role" and role == value):
                out.add(entry["action"])  # an org entry names the graph's own organization, the caller's
        return out

    @classmethod
    def cases(cls) -> list[dict[str, Any]]:
        """Every (graph variant, caller, action) of the matrix, one case each."""
        out: list[dict[str, Any]] = []

        def caller(user: str, org: str, role: str, *, owner: bool = False, grant: bool = False) -> dict[str, Any]:
            return {"user": user, "org": org, "org_role": role, "setup_owner": owner, "producer_grant": grant}

        def entry(subject: str, action: str = "VIEW", state: str = "ACTIVE") -> dict[str, str]:
            return {"subject": subject, "action": action, "state": state}

        def emit(
            name: str, graph: dict[str, Any], callers: dict[str, dict[str, Any]], actions: tuple[str, ...]
        ) -> None:
            for who, c in callers.items():
                if graph["scope"] == "SETUP_VERSIONS" and c["setup_owner"] != (c["user"] == graph["responsible"]):
                    msg = f"{name}.{who}: setup_owner disagrees with the setup owner"
                    raise ValueError(msg)
                out.extend(
                    {
                        "id": f"{name}.{who}.{action}",
                        "graph": graph,
                        "caller": c,
                        "action": action,
                        "expect": cls.decide(graph, c, action),
                    }
                    for action in actions
                )

        users = {
            "owner": caller("alice", "org-a", "ORG_MEMBER"),
            "owner-admin": caller("alice", "org-a", "ORG_ADMIN"),
            "member": caller("bob", "org-a", "ORG_MEMBER"),
            "admin": caller("carol", "org-a", "ORG_ADMIN"),
            "unspecified": caller("dave", "org-a", "ORG_ROLE_UNSPECIFIED"),
            "owner-other-org": caller("alice", "org-b", "ORG_MEMBER"),
            "stranger": caller("erin", "org-b", "ORG_ADMIN"),
        }
        for label, visibility, entries in (
            ("private", "PRIVATE", []),
            ("private-stale-entry", "PRIVATE", [entry("org")]),
            ("internal-no-entry", "INTERNAL", []),
            ("internal-org", "INTERNAL", [entry("org")]),
            ("internal-org-revoked", "INTERNAL", [entry("org", state="REVOKED")]),
            ("internal-role-admin", "INTERNAL", [entry("role:ORG_ADMIN")]),
            ("internal-role-member", "INTERNAL", [entry("role:ORG_MEMBER")]),
            ("internal-user-entry", "INTERNAL", [entry("user:bob")]),
            ("internal-org-edit", "INTERNAL", [entry("org", "EDIT")]),
        ):
            graph = {
                "scope": "USERS",
                "organization": "org-a",
                "visibility": visibility,
                "responsible": "alice",
                "entries": entries,
                "status": "ACTIVE",
                "setup": None,
            }
            emit(f"users.{label}", graph, users, cls.ACTIONS)
        users_ro = {"owner": users["owner"], "member": users["member"]}
        graph = {
            "scope": "USERS",
            "organization": "org-a",
            "visibility": "INTERNAL",
            "responsible": "alice",
            "entries": [entry("org")],
            "status": "READ_ONLY",
            "setup": None,
        }
        emit("users.read-only", graph, users_ro, ("VIEW", "VIEW_CURRENT", "EDIT"))

        orgs = {
            "responsible": caller("alice", "org-a", "ORG_MEMBER"),
            "admin": caller("carol", "org-a", "ORG_ADMIN"),
            "member": caller("bob", "org-a", "ORG_MEMBER"),
            "member-2": caller("frank", "org-a", "ORG_MEMBER"),
            "unspecified": caller("dave", "org-a", "ORG_ROLE_UNSPECIFIED"),
            "stranger-admin": caller("erin", "org-b", "ORG_ADMIN"),
            "responsible-other-org": caller("alice", "org-b", "ORG_MEMBER"),
        }
        for label, entries in (
            ("no-entry", []),
            ("role-member-edit", [entry("role:ORG_MEMBER", "EDIT")]),
            ("role-admin-edit", [entry("role:ORG_ADMIN", "EDIT")]),
            ("user-bob-edit", [entry("user:bob", "EDIT")]),
            ("user-bob-view", [entry("user:bob", "VIEW")]),
            ("user-bob-edit-revoked", [entry("user:bob", "EDIT", "REVOKED")]),
            ("org-edit", [entry("org", "EDIT")]),
            ("user-bob-grant", [entry("user:bob", "GRANT")]),
        ):
            graph = {
                "scope": "ORGANIZATIONS",
                "organization": "org-a",
                "visibility": "INTERNAL",
                "responsible": "alice",
                "entries": entries,
                "status": "ACTIVE",
                "setup": None,
            }
            emit(f"organizations.{label}", graph, orgs, cls.ACTIONS)
        graph = {
            "scope": "ORGANIZATIONS",
            "organization": "org-a",
            "visibility": "INTERNAL",
            "responsible": "alice",
            "entries": [],
            "status": "READ_ONLY",
            "setup": None,
        }
        emit(
            "organizations.read-only",
            graph,
            {"responsible": orgs["responsible"], "member": orgs["member"]},
            ("VIEW", "EDIT"),
        )

        setups = {
            "owner": caller("owner", "org-a", "ORG_MEMBER", owner=True),
            "owner-admin": caller("owner", "org-a", "ORG_ADMIN", owner=True),
            "admin": caller("carol", "org-a", "ORG_ADMIN"),
            "member": caller("bob", "org-a", "ORG_MEMBER"),
            "unspecified": caller("dave", "org-a", "ORG_ROLE_UNSPECIFIED"),
            "other-org-granted": caller("erin", "org-b", "ORG_MEMBER", grant=True),
            "other-org-admin-granted": caller("gus", "org-b", "ORG_ADMIN", grant=True),
            "other-org": caller("hana", "org-b", "ORG_MEMBER"),
            "owner-left-org": caller("owner", "org-b", "ORG_MEMBER", owner=True),
        }
        for label, public, version in (
            ("private-current", False, "current"),
            ("public-current", True, "current"),
            ("private-past", False, "past"),
            ("public-past", True, "past"),
        ):
            graph = {
                "scope": "SETUP_VERSIONS",
                "organization": "org-a",
                "visibility": None,
                "responsible": "owner",
                "entries": [],
                "status": "ACTIVE",
                "setup": {"public": public, "version": version},
            }
            emit(f"setup-versions.{label}", graph, setups, cls.ACTIONS)
        return out


class HashCases:
    """The cases of ``hashes.jsonl``: a graph, its format and the digest it must have."""

    X = "http://www.w3.org/2001/XMLSchema#"

    @classmethod
    def cases(cls) -> list[dict[str, Any]]:
        """Build the cases; equal digests inside a group are the isomorphism claim itself."""
        x = cls.X
        p = "<http://example.org/p>"
        a = "<http://example.org/a>"

        def lit(lexical: str, datatype: str) -> str:
            return f'{a} {p} "{lexical}"^^<{x}{datatype}> .\n'

        raw: list[tuple[str, str, str, str]] = [
            ("empty", "nt", "", "the empty graph hashes the empty string"),
            ("one-triple", "nt", f"{a} {p} <http://example.org/b> .\n", ""),
            (
                "bnode-label-1",
                "nt",
                f'{a} {p} _:x .\n_:x {p} "v" .\n',
                "blank node renamed: same hash as bnode-label-2",
            ),
            ("bnode-label-2", "nt", f'{a} {p} _:other .\n_:other {p} "v" .\n', ""),
            (
                "bnode-cycle-1",
                "nt",
                f'_:a {p} _:b .\n_:b {p} _:c .\n_:c {p} _:a .\n_:a <http://example.org/n> "1" .\n',
                "isomorphic cycle: same hash as bnode-cycle-2",
            ),
            (
                "bnode-cycle-2",
                "nt",
                f'_:z {p} _:y .\n_:y {p} _:x .\n_:x {p} _:z .\n_:z <http://example.org/n> "1" .\n',
                "",
            ),
            (
                "bnode-symmetric-1",
                "nt",
                f"_:a {p} _:b .\n_:b {p} _:a .\n{a} {p} _:a .\n{a} {p} _:b .\n",
                "two blank nodes no triple tells apart: same hash as bnode-symmetric-2",
            ),
            (
                "bnode-symmetric-2",
                "nt",
                f"{a} {p} _:q .\n{a} {p} _:p .\n_:p {p} _:q .\n_:q {p} _:p .\n",
                "",
            ),
            ("order-1", "nt", f'{a} {p} "1" .\n{a} {p} "2" .\n', "triple order is irrelevant"),
            ("order-2", "nt", f'{a} {p} "2" .\n{a} {p} "1" .\n', ""),
            ("duplicate", "nt", f'{a} {p} "1" .\n{a} {p} "1" .\n{a} {p} "2" .\n', "a repeated triple counts once"),
            ("double-1.0", "nt", lit("1.0", "double"), "1.0 and 1.0E0 and 1e0 as xsd:double: same hash"),
            ("double-1.0E0", "nt", lit("1.0E0", "double"), ""),
            ("double-1e0", "nt", lit("1e0", "double"), ""),
            ("double-1", "nt", lit("1", "double"), ""),
            ("double-2", "nt", lit("2.0", "double"), "another value: another hash"),
            ("integer-1", "nt", lit("1", "integer"), "+1 and 001 as xsd:integer: same hash as 1"),
            ("integer-+1", "nt", lit("+1", "integer"), ""),
            ("integer-001", "nt", lit("001", "integer"), ""),
            (
                "decimal-1.0",
                "nt",
                lit("1.0", "decimal"),
                "datatype is part of the value: decimal 1 differs from integer 1 and double 1.0",
            ),
            (
                "decimal-1.00",
                "nt",
                lit("1.00", "decimal"),
                "1.0, 1.00 and 1 as xsd:decimal: same hash (canonical form 1)",
            ),
            ("decimal-1", "nt", lit("1", "decimal"), ""),
            (
                "decimal-0.50",
                "nt",
                lit("0.50", "decimal"),
                "0.50 and .5 as xsd:decimal: same hash (canonical form 0.5)",
            ),
            ("decimal-.5", "nt", lit(".5", "decimal"), ""),
            ("decimal--0.0", "nt", lit("-0.0", "decimal"), "-0.0 and 0 as xsd:decimal: same hash (canonical form 0)"),
            ("decimal-0", "nt", lit("0", "decimal"), ""),
            ("integer-2^53+1", "nt", lit("9007199254740993", "integer"), "exact: differs from 2^53"),
            ("integer-2^53", "nt", lit("9007199254740992", "integer"), ""),
            ("boolean-true", "nt", lit("true", "boolean"), "1 and true as xsd:boolean: same hash"),
            ("boolean-1", "nt", lit("1", "boolean"), ""),
            ("lang-case-1", "nt", f'{a} {p} "chat"@FR .\n', "language tags compare case-insensitively"),
            ("lang-case-2", "nt", f'{a} {p} "chat"@fr .\n', ""),
            ("string-simple", "nt", f'{a} {p} "s" .\n', "xsd:string is the simple literal"),
            ("string-typed", "nt", lit("s", "string"), ""),
            (
                "turtle-vs-nt-turtle",
                "ttl",
                '@prefix ex: <http://example.org/> .\nex:a ex:p ex:b , "1.0E0"^^<http://www.w3.org/2001/XMLSchema#double> .\n',
                "the same graph written in Turtle and in N-Triples: same hash",
            ),
            (
                "turtle-vs-nt-nt",
                "nt",
                f"{a} {p} <http://example.org/b> .\n{lit('1.0', 'double')}",
                "",
            ),
            (
                "escapes",
                "nt",
                f'{a} {p} "line\\nbreak \\"q\\" back\\\\slash\\ttab \\u00e9 \\U0001F600" .\n',
                "LF, quote, backslash, tab escaped; non-ASCII written raw; see README",
            ),
            (
                "escapes-controls",
                "nt",
                f'{a} {p} "\\u0008\\u0009\\u000A\\u000C\\u000D\\u0000\\u0001\\u001F\\u007F\\u0080" .\n',
                "backspace, tab, LF, form feed, CR as ECHAR; every other control character and DEL as \\uXXXX; U+0080 raw",
            ),
            (
                "sort-bmp-high",
                "nt",
                f'{a} {p} "\\uFFFF" .\n{a} {p} "\\U00010000" .\n',
                "lines sort by code point (UTF-8 bytes), not UTF-16 units: U+FFFF before U+10000",
            ),
        ]
        out = []
        for case_id, fmt, graph, note in raw:
            case = {"id": case_id, "format": fmt, "graph": graph, "sha256": ""}
            case["sha256"] = GraphCanonicalizer.digest_document(
                graph, ox.RdfFormat.TURTLE if fmt == "ttl" else ox.RdfFormat.N_TRIPLES
            )
            if note:
                case["note"] = note
            out.append(case)
        return out


class Generator:
    """Write the generated files next to this script."""

    @classmethod
    def run(cls) -> None:
        """Write ``acl.jsonl`` and ``hashes.jsonl``."""
        here = Path(__file__).parent
        for name, cases in (("acl.jsonl", AclMatrix.cases()), ("hashes.jsonl", HashCases.cases())):
            lines = (json.dumps(c, ensure_ascii=False, separators=(", ", ": ")) for c in cases)
            (here / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
            print(f"{name}: {len(cases)} cases")  # ruff: ignore[print]


if __name__ == "__main__":
    Generator.run()

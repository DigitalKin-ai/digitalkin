r"""Content digests of the local graph engine, with an explicit byte format a TypeScript back can reproduce.

Every digest is the lowercase hex sha256 of a preimage built from three primitives:

- ``u32(n)``: ``n`` as 4 bytes, big-endian;
- ``lp(text)``: ``u32(len(utf8))`` and the UTF-8 bytes of ``text`` (length-prefixed: fields never run together);
- ``term(t)``: ``"I" lp(iri)``, ``"B" lp(label)`` or
  ``"L" lp(lexical) lp(datatype) lp(language) lp(direction)`` (a field that is absent is the empty string).

Sets are written in a fixed order (the UTF-8 byte order of the key), so the digest does not depend on the order
the request listed them in. Each preimage starts with ``lp(tag)``, the tag naming the format and its version:

- ``query_set``  tag ``dk.query-set.v2``, then ``lp(ontology_sha256 or "")``, then per query by ``query_id``:
  ``lp(query_id) lp(version) lp(sparql_sha256) u32(budget_ms or 0)``, ``u32(n_parameters)`` and per parameter by
  ``name``: ``lp(name) u32(kind) lp(datatype) u8(required)``, then ``lp(description)``;
- ``gate_set``   tag ``dk.gate-set.v2``, then ``lp(ontology_sha256 or "")``, then per gate by ``gate_id``:
  ``lp(gate_id) lp(sparql_sha256) u32(pass_when) u32(severity) lp(version) u32(scope_class) u32(budget_ms or 0)
  u32(max_rows or 0)``, ``u32(n_stages)`` and each ``u32(stage)`` ascending, ``u32(n_patterns)`` and each
  ``lp(pattern)`` in byte order, then ``lp(description)``; the fields are those the registered set stores (the
  effective ``scope_class``, the defaulted ``version``);
- ``query``      tag ``dk.query.v1``: ``lp(sparql) u32(n_bindings)`` then per binding by name: ``lp(name) term(value)``;
- ``named_query`` tag ``dk.named-query.v1``: ``lp(query_set_sha256) lp(query_id) u32(n_parameters)`` then per
  parameter by name: ``lp(name) term(value)``;
- ``dataset``    tag ``dk.dataset.v1``: ``"G" u32(n)`` then per named graph, in request order: ``u32(scope) lp(graph_id)
  u8(target) lp(setup)  u8(has_at_version) u32(at_version)`` (target 0 none, 1 setup_id, 2 setup_version_id), or
  ``"F"`` and the filter: ``u32(n) u32(scope)...`` (sorted), ``u8(has_prefix) lp(prefix)``, then the sorted
  responsible user ids and graph uids as ``u32(n) lp(id)...``;
- ``gate_report`` no tag: the sorted lines ``gate_id|sparql_sha256|pass_when|severity|version`` of the gates a verdict
  receipt evaluated, joined by ``\\n`` (``GateReport.gate_set_sha256``);
- ``sparql`` no tag: the query with its whitespace runs collapsed to one space.
"""

import hashlib
import struct
from collections.abc import Iterable

from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_messages_pb2


class GraphDigests:
    """Preimages and digests of query sets, queries, datasets and gate sets."""

    @staticmethod
    def u32(value: int) -> bytes:
        """Write an unsigned 32-bit integer.

        Args:
            value: The integer (0 to 2**32 - 1).

        Returns:
            Four bytes, big-endian.
        """
        return struct.pack(">I", value)

    @classmethod
    def lp(cls, text: str) -> bytes:
        """Write a length-prefixed string.

        Args:
            text: The text.

        Returns:
            ``u32`` of the UTF-8 length, then the UTF-8 bytes.
        """
        data = text.encode()
        return cls.u32(len(data)) + data

    @classmethod
    def term(cls, term: graph_messages_pb2.Term) -> bytes:
        """Write a term.

        Args:
            term: The proto term.

        Returns:
            ``I``, ``B`` or ``L`` and the fields of the branch set (empty for an unset term).
        """
        kind = term.WhichOneof("value")
        if kind == "iri":
            return b"I" + cls.lp(term.iri)
        if kind == "blank_node":
            return b"B" + cls.lp(term.blank_node)
        if kind == "literal":
            lit = term.literal
            return b"L" + cls.lp(lit.lexical) + cls.lp(lit.datatype) + cls.lp(lit.language) + cls.lp(lit.direction)
        return b""

    @classmethod
    def sha(cls, preimage: bytes) -> str:
        """Hash a preimage.

        Args:
            preimage: The bytes.

        Returns:
            The lowercase hex sha256.
        """
        return hashlib.sha256(preimage).hexdigest()

    @classmethod
    def sorted_lines(cls, lines: Iterable[str]) -> str:
        """Hash text lines independently of their order.

        Args:
            lines: The lines.

        Returns:
            The sha256 of the sorted lines joined by a line feed.
        """
        return cls.sha("\n".join(sorted(lines)).encode())

    @classmethod
    def sparql(cls, sparql: str) -> str:
        """Hash a query with its whitespace normalized.

        Args:
            sparql: The query text.

        Returns:
            The hex sha256.
        """
        return cls.sha(" ".join(sparql.split()).encode())

    @classmethod
    def parameters(cls, parameters: Iterable[graph_messages_pb2.QueryParameter]) -> bytes:
        """Write the declared parameters of a query, by name.

        Args:
            parameters: The parameters.

        Returns:
            Their count and fields.
        """
        ordered = sorted(parameters, key=lambda p: p.name.encode())
        out = cls.u32(len(ordered))
        for p in ordered:
            out += cls.lp(p.name) + cls.u32(p.kind) + cls.lp(p.datatype) + (b"\x01" if p.required else b"\x00")
        return out

    @classmethod
    def query_set_preimage(
        cls, queries: Iterable[graph_messages_pb2.NamedQuery], ontology_sha256: str | None = None
    ) -> bytes:
        """Write a named query set.

        Args:
            queries: The queries, each with ``sparql_sha256`` filled.
            ontology_sha256: The ontology the set is registered against, ``None`` for an open set.

        Returns:
            The preimage of ``query_set_sha256``.
        """
        out = cls.lp("dk.query-set.v2") + cls.lp(ontology_sha256 or "")
        for q in sorted(queries, key=lambda q: q.query_id.encode()):
            out += cls.lp(q.query_id) + cls.lp(q.version) + cls.lp(q.sparql_sha256)
            out += cls.u32(q.budget_ms if q.HasField("budget_ms") else 0) + cls.parameters(q.parameters)
            out += cls.lp(q.description)
        return out

    @classmethod
    def query_set(cls, queries: Iterable[graph_messages_pb2.NamedQuery], ontology_sha256: str | None = None) -> str:
        """Identify a named query set.

        Args:
            queries: The queries, each with ``sparql_sha256`` filled.
            ontology_sha256: The ontology the set is registered against, ``None`` for an open set.

        Returns:
            The hex ``query_set_sha256``.
        """
        return cls.sha(cls.query_set_preimage(queries, ontology_sha256))

    @classmethod
    def gate_set_preimage(
        cls, gates: Iterable[graph_messages_pb2.GateDefinition], ontology_sha256: str | None = None
    ) -> bytes:
        """Write a registered gate set.

        Args:
            gates: The gates as the set stores them (``sparql_sha256``, ``scope_class`` and ``version`` filled).
            ontology_sha256: The ontology the set is registered against, ``None`` for an open set.

        Returns:
            The preimage of ``gate_set_sha256``.
        """
        out = cls.lp("dk.gate-set.v2") + cls.lp(ontology_sha256 or "")
        for g in sorted(gates, key=lambda g: g.gate_id.encode()):
            out += cls.lp(g.gate_id) + cls.lp(g.sparql_sha256) + cls.u32(g.pass_when) + cls.u32(g.severity)
            out += cls.lp(g.version) + cls.u32(g.scope_class)
            out += cls.u32(g.budget_ms if g.HasField("budget_ms") else 0)
            out += cls.u32(g.max_rows if g.HasField("max_rows") else 0)
            out += cls.u32(len(g.stages)) + b"".join(cls.u32(stage) for stage in sorted(g.stages))
            patterns = sorted(g.graph_patterns, key=str.encode)
            out += cls.u32(len(patterns)) + b"".join(cls.lp(pattern) for pattern in patterns) + cls.lp(g.description)
        return out

    @classmethod
    def gate_set(cls, gates: Iterable[graph_messages_pb2.GateDefinition], ontology_sha256: str | None = None) -> str:
        """Identify a registered gate set.

        Args:
            gates: The gates as the set stores them.
            ontology_sha256: The ontology the set is registered against, ``None`` for an open set.

        Returns:
            The hex ``gate_set_sha256``.
        """
        return cls.sha(cls.gate_set_preimage(gates, ontology_sha256))

    @classmethod
    def bindings(cls, bindings: Iterable[graph_messages_pb2.Binding]) -> bytes:
        """Write bound values, by name.

        Args:
            bindings: The bindings (query bindings or named-query parameters).

        Returns:
            Their count, names and terms.
        """
        ordered = sorted(bindings, key=lambda b: b.name.encode())
        return cls.u32(len(ordered)) + b"".join(cls.lp(b.name) + cls.term(b.value) for b in ordered)

    @classmethod
    def query_preimage(cls, sparql: str, bindings: Iterable[graph_messages_pb2.Binding]) -> bytes:
        """Write a query and its bindings.

        Args:
            sparql: The query text, as sent.
            bindings: The bound values.

        Returns:
            The preimage of the query digest of a page token.
        """
        return cls.lp("dk.query.v1") + cls.lp(sparql) + cls.bindings(bindings)

    @classmethod
    def query(cls, sparql: str, bindings: Iterable[graph_messages_pb2.Binding]) -> str:
        """Identify an ad-hoc query for a page token.

        Args:
            sparql: The query text, as sent.
            bindings: The bound values.

        Returns:
            The hex digest.
        """
        return cls.sha(cls.query_preimage(sparql, bindings))

    @classmethod
    def named_query_preimage(
        cls, query_set_sha256: str, query_id: str, parameters: Iterable[graph_messages_pb2.Binding]
    ) -> bytes:
        """Write a named query and its parameter values.

        Args:
            query_set_sha256: The set.
            query_id: The query.
            parameters: The bound parameters.

        Returns:
            The preimage of the named-query digest of a page token.
        """
        return cls.lp("dk.named-query.v1") + cls.lp(query_set_sha256) + cls.lp(query_id) + cls.bindings(parameters)

    @classmethod
    def named_query(cls, query_set_sha256: str, query_id: str, parameters: Iterable[graph_messages_pb2.Binding]) -> str:
        """Identify a named query run for a page token.

        Args:
            query_set_sha256: The set.
            query_id: The query.
            parameters: The bound parameters.

        Returns:
            The hex digest.
        """
        return cls.sha(cls.named_query_preimage(query_set_sha256, query_id, parameters))

    @classmethod
    def dataset_preimage(cls, request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest) -> bytes:
        """Write the dataset a query request describes.

        Args:
            request: A query or named-query request.

        Returns:
            The preimage of the dataset digest of a page token.
        """
        out = cls.lp("dk.dataset.v1")
        kind = request.WhichOneof("dataset")
        if kind == "graphs":
            out += b"G" + cls.u32(len(request.graphs.graphs))
            for dg in request.graphs.graphs:
                target = dg.ref.WhichOneof("setup_target")
                setup = {"setup_id": (1, dg.ref.setup_id), "setup_version_id": (2, dg.ref.setup_version_id)}.get(
                    target or "", (0, "")
                )
                out += cls.u32(dg.ref.scope) + cls.lp(dg.ref.graph_id) + bytes([setup[0]]) + cls.lp(setup[1])
                out += (b"\x01" + cls.u32(dg.at_version)) if dg.HasField("at_version") else (b"\x00" + cls.u32(0))
        elif kind == "readable":
            flt = request.readable
            out += b"F" + cls.u32(len(flt.scopes)) + b"".join(cls.u32(s) for s in sorted(flt.scopes))
            out += (
                (b"\x01" + cls.lp(flt.graph_id_prefix)) if flt.HasField("graph_id_prefix") else (b"\x00" + cls.lp(""))
            )
            for ids in (flt.responsible_user_ids, flt.graph_uids):
                out += cls.u32(len(ids)) + b"".join(cls.lp(i) for i in sorted(ids, key=str.encode))
        return out

    @classmethod
    def dataset(cls, request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest) -> str:
        """Identify the dataset of a query request for a page token.

        Args:
            request: A query or named-query request.

        Returns:
            The hex digest.
        """
        return cls.sha(cls.dataset_preimage(request))

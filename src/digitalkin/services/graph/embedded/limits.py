"""The numbers the local engine decides with, in one place (mirrored by ``tests/shared/limits.json``)."""

from dataclasses import dataclass

from agentic_mesh_protocol.graph.v1 import graph_messages_pb2


@dataclass(frozen=True)
class EmbeddedLimits:
    """Defaults of the local engine, taken from the TypeScript graph service.

    The SDK never reads ``tests/shared/limits.json``: a test asserts that this class equals it, so any drift fails.

    Attributes:
        max_triples_per_graph: Triples of one graph.
        max_triples_per_organization: Triples of one organization.
        max_graphs_per_scope: Graphs of one context.
        max_operations_per_patch: Operations of one patch or batch.
        max_request_bytes: Serialized size of one request.
        max_query_timeout_ms: Ceiling of a query deadline.
        max_query_rows: Ceiling of the rows of a query.
        max_query_bytes: Ceiling of the bytes of a query result.
        max_import_bytes: Decompressed bytes of one import.
        chunk_bytes: Payload of one ``DataChunk``.
        versions_retained: Versions ``RestoreVersion`` and ``at_version`` are promised to reach: a floor, never a cap
            (every version stays reachable, as on the graph service).
        max_at_version_triples: Triples of a graph rebuilt for ``at_version``.
        max_dataset_graphs: Graphs of one query dataset.
        max_dataset_triples: Triples of one query dataset.
        engine_slots: Evaluations running at once.
        engine_queue: Evaluations waiting for a slot.
        overdue_hold_s: Seconds a slot stays taken by an evaluation past its deadline.
        org_places: Places (running, queued or held) an organization keeps once every slot is taken.
        gate_budget_local_ms: Default budget of a LOCAL gate.
        gate_budget_path_ms: Default budget of a PATH gate.
        gate_budget_global_ms: Default budget of a GLOBAL gate.
        gate_max_rows_default: Offending rows a gate reports when ``max_rows`` is absent.
        gate_max_rows_cap: Largest ``max_rows`` a gate may ask (the proto validation).
        local_batch_min: A LOCAL gate runs once over the graph, on the GLOBAL budget, above
            ``min(local_batch_max, max(local_batch_min, triples // local_batch_divisor))`` touched nodes, ``triples``
            counted before the write.
        local_batch_divisor: See ``local_batch_min``.
        local_batch_max: See ``local_batch_min``; also the most nodes a gate that cannot run once checks one by one
            (past it, it fails closed).
        audit_ask_nodes: The most subjects an audit asks a LOCAL or PATH ASK gate about, one by one (past it, the
            gate fails closed).
        named_query_budget_ms: Timeout of a named query without ``budget_ms``.
        at_version_rebuild_ms: Deadline of the rebuild of a past version.
        max_at_version_chars: N-Triples characters of a version rebuilt for ``at_version``.
        max_delta_triples: Triples a patch changes once reduced; also the solutions of the ``WHERE`` of a SPARQL
            update and the triples it builds on each side.
        max_delta_bytes: N-Triples text a patch or a SPARQL update changes.
        max_import_merge_triples: Statements of a MERGE import.
        max_ontology_triples: Statements of an ontology document.
        page_rows: Rows of one ``SolutionPage``.
        max_sparql_nesting: Deepest ``(``, ``{`` and ``[`` nesting of a query, a gate or an update.
        max_rewritten_nesting: Deepest nesting of ``STR``, ``isIRI``, ``isURI`` and ``isBLANK`` calls.
        max_regex_chars: Characters of a ``REGEX`` / ``REPLACE`` pattern.
        regex_flags: The flags a ``REGEX`` / ``REPLACE`` may use.
    """

    max_triples_per_graph: int = 10_000_000
    max_triples_per_organization: int = 20_000_000
    max_graphs_per_scope: int = 100
    max_operations_per_patch: int = 1000
    max_request_bytes: int = 3_670_016
    max_query_timeout_ms: int = 30_000
    max_query_rows: int = 100_000
    max_query_bytes: int = 64 * 1024 * 1024
    max_import_bytes: int = 256 * 1024 * 1024
    chunk_bytes: int = 1_048_576
    versions_retained: int = 1000
    max_at_version_triples: int = 1_000_000
    max_dataset_graphs: int = 100
    max_dataset_triples: int = 10_000_000
    engine_slots: int = 8
    engine_queue: int = 32
    overdue_hold_s: int = 300
    org_places: int = 3
    gate_budget_local_ms: int = 250
    gate_budget_path_ms: int = 1000
    gate_budget_global_ms: int = 10_000
    gate_max_rows_default: int = 20
    gate_max_rows_cap: int = 50
    local_batch_min: int = 16
    local_batch_divisor: int = 200
    local_batch_max: int = 500
    audit_ask_nodes: int = 10_000
    named_query_budget_ms: int = 5000
    at_version_rebuild_ms: int = 10_000
    max_at_version_chars: int = 128 * 1024 * 1024
    max_delta_triples: int = 50_000
    max_delta_bytes: int = 64 * 1024 * 1024
    max_import_merge_triples: int = 500_000
    max_ontology_triples: int = 200_000
    page_rows: int = 1000
    max_sparql_nesting: int = 64
    max_rewritten_nesting: int = 3
    max_regex_chars: int = 256
    regex_flags: str = "ismxq"

    def graph_limits(self) -> graph_messages_pb2.GraphLimits:
        """Build the ``GraphLimits`` message these defaults describe.

        Returns:
            The limits, every field set.
        """
        return graph_messages_pb2.GraphLimits(
            max_triples_per_graph=self.max_triples_per_graph,
            max_triples_per_organization=self.max_triples_per_organization,
            max_graphs_per_scope=self.max_graphs_per_scope,
            max_operations_per_patch=self.max_operations_per_patch,
            max_request_bytes=self.max_request_bytes,
            max_query_timeout_ms=self.max_query_timeout_ms,
            max_query_rows=self.max_query_rows,
            max_query_bytes=self.max_query_bytes,
            max_import_bytes=self.max_import_bytes,
            chunk_bytes=self.chunk_bytes,
            versions_retained=self.versions_retained,
            max_at_version_triples=self.max_at_version_triples,
            max_dataset_graphs=self.max_dataset_graphs,
            max_dataset_triples=self.max_dataset_triples,
        )

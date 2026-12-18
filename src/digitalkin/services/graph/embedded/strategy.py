"""Default graph strategy: a local, in-process stand-in for the graph back.

``DefaultGraph`` keeps graphs in a pyoxigraph store and simulates what the back decides: roles and
ACL (responsible user, per-action rights incl. ``VIEW_CURRENT``, entries with ``granted_by`` /
``origin`` and ``ENTRY_REVOKED`` rows that are never deleted, scope ``USERS`` = (user, organization),
no ``MISSIONS``, visibility rules), the graph map with stats, ``GraphFilter`` reads capped by
``max_dataset_graphs`` / ``max_dataset_triples``, CAS versions, a journal behind ``ListVersions`` /
``DiffVersions`` / ``RestoreVersion`` / ``at_version``, idempotency, all-or-nothing ``ApplyBatch``,
``Validate``, a query cost guard (``QUERY_REJECTED``), Turtle / N-Triples / N-Quads / TriG / RDF-XML / JSON-LD
import and export (gzip or none), named queries with bound parameters and custom gates (EMPTY / ASK_FALSE / ASK_TRUE,
severities). Refusals raise the same ``GraphServiceError`` reasons the back would send in-band.

Every RPC validates a copy of its request (``GraphStrategy.prepare``), then runs in a worker thread under the
lock of the ``EmbeddedGraphDb``: the event loop is never blocked and concurrent calls on one db are serialized.
A query takes that lock only to resolve its dataset, then evaluates on an engine thread without it, against
``timeout_ms`` (``QUERY_TIMEOUT``): a query past its deadline blocks no other call. Like one shard of the back, 8
queries run and 32 wait (an organization holding 3 places once all are taken is refused at once); the next is
refused ``UNAVAILABLE`` / ``SHARD_UNAVAILABLE`` (retryable), and a query past its deadline keeps its slot until
its thread returns or 5 minutes elapse. The engine never keeps a second
copy of a graph: patches, SPARQL updates, restores and imports compute deltas on the live store; only a query at a
past version rebuilds that version, in a store that lives as long as the query.

``PinOntology`` checks the strict profile and compiles the service's built-in gates (``EmbeddedBuiltins``: same ids,
rows and hints), run first on every write and audit of a strict graph bound to the ontology.

The size caps of the back hold locally with its reasons, messages and hints: delta and SPARQL update sizes, MERGE
import and ontology statements, import bytes (``PATCH_TOO_LARGE``), SPARQL nesting, regex patterns and rewritten
calls (``QUERY_REJECTED``), solution pages and ``at_version`` text. Every version is kept.

Not enforced locally:
    * SHACL shapes;
    * billing, and the heavy-work slots of a shard (a retryable ``SHARD_UNAVAILABLE``, not a refusal);
    * ``SCHEMA_LOCKED`` and ``FUNCTIONAL_PROPERTY``: reserved, the back never sends them either;
    * Filesystem sources and destinations (``file_id``, ``ExportDestination.FILESYSTEM``,
      ``export_to_filesystem``) and zstd compression raise ``GraphUnsupportedError``;
    * membership of a user in the organization is not checked (no directory locally).

``limits.max_request_bytes`` (at most 3.5 MiB) is enforced by ``prepare`` with ``REQUEST_TOO_LARGE``.

The back is never contacted: state lives in the ``EmbeddedGraphDb`` passed in (``ServicesConfig`` builds one per
process or server); an instance built without one gets a private database.
"""

from digitalkin.services.graph.embedded.transfer import TransferMixin


class DefaultGraph(TransferMixin):  # one method per GraphService RPC
    """Local graph strategy, see the module docstring for what it simulates and what it does not."""

"""Read-only SPARQL over a closed dataset: dataset resolution, page tokens, caps and result frames."""

import asyncio
import base64
import hashlib
import hmac
import itertools
import json
from collections.abc import AsyncIterator, Callable, Iterable, Iterator
from dataclasses import dataclass, field
from typing import Any, cast

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.digests import GraphDigests
from digitalkin.services.graph.embedded.binder import SparqlBinder
from digitalkin.services.graph.embedded.db import GraphRecord
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.embedded.rdf import EmbeddedSparql, GraphTerms
from digitalkin.services.graph.embedded.writes import WriteMixin
from digitalkin.services.graph.errors import GraphInvalidRequestError, GraphServiceError, GraphTransportError


@dataclass
class _Dataset:
    """The closed set of graphs of one query: (record, version read, past)."""

    items: list[tuple[GraphRecord, int, bool]] = field(default_factory=list)
    ontologies: set[str] = field(default_factory=set)


@dataclass
class _Open:
    """A query resolved under the db lock, ready to be evaluated without it.

    A ``check_only`` query is never evaluated. A dataset that reads a past version is evaluated on a private store
    rebuilt by the engine thread (``live`` is false), otherwise on the live store. ``epochs`` (the epoch of each
    graph when the dataset was resolved) tell whether a write staged a delta since: before the rebuild ends for a
    private store (nothing can change it afterwards), when the evaluation starts for the live one.
    """

    frames: list[Any]
    ds: _Dataset
    text: str
    form: graph_enums_pb2.QueryForm
    variables: list[str]
    offset: int
    digest: str
    started: float
    deadline: float
    check_only: bool = False
    live: bool = True
    epochs: list[int] = field(default_factory=list)


class QueryMixin(WriteMixin):  # RPCs are added by the mixins
    """``Query`` and ``RunNamedQuery``.

    A query runs against a deadline (``timeout_ms`` capped by ``max_query_timeout_ms``) checked on every row and by
    the awaiting caller; the frames are built first and yielded afterwards. It holds the db lock only to resolve its
    dataset (records, versions, ACL, guarded text, token); the engine then evaluates and reads the rows on its own
    thread without the lock, so a query past its deadline blocks no other RPC. pyoxigraph answers each query from the
    snapshot taken when ``query`` returns, and a write stages its delta in the live store while its gates run: the
    epoch of every graph read (bumped by each stage and take-back) is compared when ``query`` returns, and a query
    that overlapped a staging is resolved and run once more (the lock makes it wait for the write), then refused
    as retryable. A page token is
    ``base64(payload) "." base64(HMAC-SHA256(db.secret, payload))``: the payload binds the user, the
    organization, the dataset, the query and the frozen ``(graph_uid, version)`` pairs, so a token of another
    caller, query or database is refused.
    """

    def _token(
        self,
        request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest,
        digest: str,
        ds: _Dataset,
        offset: int,
    ) -> str:
        """Sign a page token.

        Args:
            request: The request being answered.
            digest: The query digest (``GraphDigests.query`` / ``named_query``).
            ds: The dataset read, its versions are frozen.
            offset: Rows already returned.

        Returns:
            The opaque token.
        """
        payload = json.dumps(
            {
                "u": self.user_id,
                "o": self.organization_id,
                "d": GraphDigests.dataset(request),
                "h": digest,
                "g": [[r.uid, v] for r, v, _ in ds.items],
                "n": offset,
            },
            separators=(",", ":"),
            sort_keys=True,
        ).encode()
        mac = hmac.new(self.db.secret, payload, hashlib.sha256).digest()
        # TODO(validate): GRAPH-PAGE-TOKEN-HMAC page tokens are HMAC-signed and bound to user, query and frozen versions
        logger.info("[VALIDATE GRAPH-PAGE-TOKEN-HMAC] signed page token issued at offset %d", offset)
        return (
            base64.urlsafe_b64encode(payload).decode().rstrip("=")
            + "."
            + base64.urlsafe_b64encode(mac).decode().rstrip("=")
        )

    def _frozen(
        self,
        request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest,
        token: str,
        digest: str,
    ) -> tuple[list[list[Any]], int]:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Verify a ``page_token`` and read what it froze.

        Args:
            request: The request carrying the token.
            token: The opaque token.
            digest: The digest of the query being run.

        Returns:
            The frozen ``(uid, version)`` pairs and the row offset.

        Raises:
            GraphServiceError: ``QUERY_REJECTED`` for a forged, malformed, foreign or negative-offset token.
        """
        data = self._unseal(token)
        if (
            data is not None
            and (data.get("u"), data.get("o")) == (self.user_id, self.organization_id)
            and (data.get("d"), data.get("h")) == (GraphDigests.dataset(request), digest)
            and type(data.get("n")) is int
            and data["n"] >= 0
        ):
            frozen = data["g"]
            if all(isinstance(g, list) and [type(x) for x in g] == [str, int] for g in frozen):
                return frozen, data["n"]
        # TODO(validate): GRAPH-PAGE-TOKEN-HMAC a forged, foreign or malformed page token is refused
        logger.info("[VALIDATE GRAPH-PAGE-TOKEN-HMAC] page token refused (not signed for this caller and query)")
        raise GraphServiceError.of(graph_enums_pb2.QUERY_REJECTED, "page_token does not belong to this query")

    def _unseal(self, token: str) -> dict[str, Any] | None:
        """Check the signature of a page token and decode its payload.

        Args:
            token: The opaque token.

        Returns:
            The payload, or ``None`` when the token is malformed or not signed by this database.
        """
        try:
            body, mac = token.split(".")
            payload = base64.urlsafe_b64decode(body + "=" * (-len(body) % 4))
            given = base64.urlsafe_b64decode(mac + "=" * (-len(mac) % 4))
            data = json.loads(payload)
        except ValueError:
            return None
        signed = hmac.compare_digest(given, hmac.new(self.db.secret, payload, hashlib.sha256).digest())
        return data if signed and isinstance(data, dict) else None

    def _dataset(
        self, request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest, frozen: list[list[Any]] | None
    ) -> _Dataset:
        """Resolve the closed dataset of a query and apply the dataset caps.

        Args:
            request: A ``QueryRequest`` or ``RunNamedQueryRequest``.
            frozen: ``(graph_uid, version)`` pairs of a ``page_token`` (versions are then frozen).

        Returns:
            The dataset.

        Raises:
            GraphInvalidRequestError: No dataset.
        """
        ds = _Dataset()
        kind = request.WhichOneof("dataset")
        if frozen is not None:
            ds.items = self._frozen_items(frozen)
        elif kind == "graphs":
            ds.items = self._named_items(request.graphs)
        elif kind == "readable":
            ds.items = self._readable_items(request.readable)
        else:
            msg = "a dataset is required"
            raise GraphInvalidRequestError(msg)
        self._check_dataset_caps(ds)
        if request.include_ontology:
            ds.ontologies = {r.ontology_sha for r, _, _ in ds.items if r.ontology_sha}
        return ds

    def _frozen_items(self, frozen: list[list[Any]]) -> list[tuple[GraphRecord, int, bool]]:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Resolve the graphs of a ``page_token`` at their frozen versions.

        Args:
            frozen: ``(graph_uid, version)`` pairs.

        Returns:
            The dataset items.

        Raises:
            GraphServiceError: ``GRAPH_NOT_FOUND`` when a graph is gone, no longer readable, or a past version is
                read without ``VIEW``.
        """
        items = []
        for uid, version in frozen:
            rec = self.db.by_uid.get(uid)
            held = self._actions(rec) if rec is not None else set()
            past = rec is not None and version != rec.version
            if (
                rec is None
                or rec.status == graph_enums_pb2.PURGING
                or not held
                or (past and graph_enums_pb2.VIEW not in held)
            ):
                if past and held and graph_enums_pb2.VIEW not in held:
                    # TODO(validate): GRAPH-PAGE-TOKEN-HMAC a page token over a past version needs VIEW
                    logger.info("[VALIDATE GRAPH-PAGE-TOKEN-HMAC] past version of %s refused: no VIEW", uid)
                raise GraphServiceError.of(graph_enums_pb2.GRAPH_NOT_FOUND, "a graph of the paged query is gone")
            items.append((rec, version, past))
        return items

    def _named_items(self, dataset: graph_dto_pb2.DatasetGraphs) -> list[tuple[GraphRecord, int, bool]]:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Resolve the graphs a query names (at most 16, the request validation), each at the head or at a past version.

        Args:
            dataset: The named graphs.

        Returns:
            The dataset items.

        Raises:
            GraphServiceError: ``GRAPH_NOT_FOUND`` for an unreadable graph or a past version without VIEW.
        """
        items = []
        for dg in dataset.graphs:
            rec = self._get(dg.ref)
            if dg.HasField("at_version"):
                if graph_enums_pb2.VIEW not in self._actions(rec):
                    raise GraphServiceError.of(
                        graph_enums_pb2.GRAPH_NOT_FOUND, f"graph {dg.ref.graph_id!r} not found", ref=dg.ref
                    )
                items.append((rec, dg.at_version, dg.at_version != rec.version))
            else:
                items.append((rec, rec.version, False))
        return items

    def _readable_items(self, flt: graph_dto_pb2.GraphFilter) -> list[tuple[GraphRecord, int, bool]]:
        """Resolve the graphs a filter selects, at their heads.

        Args:
            flt: The filter.

        Returns:
            The dataset items.
        """
        recs = self._select(
            flt.scopes,
            flt.graph_id_prefix if flt.HasField("graph_id_prefix") else None,
            flt.responsible_user_ids,
            flt.graph_uids,
        )
        return [(r, r.version, False) for r in recs]

    def _check_dataset_caps(self, ds: _Dataset) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Apply the graph and triple caps of a dataset and check its past versions exist.

        A past version counts the larger of its own size and the head, which is copied to rebuild it.

        Args:
            ds: The dataset.

        Raises:
            GraphServiceError: ``DATASET_TOO_LARGE``, ``VERSION_CONFLICT`` past the head or ``VERSION_NOT_RESTORABLE``.
        """
        GraphChecks.dataset_graphs(len(ds.items), self.limits.max_dataset_graphs)
        total = 0
        for rec, version, past in ds.items:
            if past:
                self._check_version(rec, version)
            total += (
                max(rec.triple_count, rec.journal[version - 1].info.triple_count_after) if past else rec.triple_count
            )
        if total > self.limits.max_dataset_triples:
            raise GraphServiceError.of(
                graph_enums_pb2.DATASET_TOO_LARGE,
                f"the dataset holds {total} triples, at most {self.limits.max_dataset_triples}",
                hints=["narrow the filter with graph_uids taken from ListGraphs"],
            )

    def _query_header(
        self, ds: _Dataset, form: graph_enums_pb2.QueryForm, variables: list[str]
    ) -> graph_dto_pb2.QueryHeader:
        """Describe the dataset a query reads.

        Args:
            ds: The dataset.
            form: The query form.
            variables: The SELECT variables.

        Returns:
            The query header.
        """
        header = graph_dto_pb2.QueryHeader(form=form, variables=variables, ontology_included=bool(ds.ontologies))
        for rec, version, past in ds.items:
            header.graphs_read.append(
                graph_dto_pb2.GraphVersionRead(
                    ref=self._ref_of(rec),
                    graph_iri=rec.iri,
                    version=version,
                    past_version=past,
                    graph_uid=rec.uid,
                    responsible_user_id=rec.responsible,
                )
            )
        return header

    def _past_store(self, ds: _Dataset) -> ox.Store:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Build the private store a dataset reading a past version is evaluated on (engine thread, no lock).

        SPARQL cannot express "the head minus these triples, plus those" over a dataset, and rewriting the query is not
        possible without parsing it, so the versions the query reads are rebuilt in a store of their own: the journal
        deltas since the version are composed first (no Python set of the graph, only of the deltas), then the live
        graph is streamed in by the engine and the deltas applied. Heads read by the same query are copied beside
        them. The caps were checked when the dataset was resolved; the rebuild is stopped after 10 s, checked per
        journal entry and per triple of a delta, not inside the engine's own steps, and the rebuilt versions together
        hold at most ``max_at_version_chars`` characters (UTF-16 code units) of N-Triples. A write landing meanwhile
        changes the epoch of its graph, and the caller runs the query again.

        Args:
            ds: The dataset.

        Returns:
            The store, dropped when the query ends.

        Raises:
            GraphServiceError: ``AT_VERSION_TOO_LARGE`` past the deadline or the character cap.
        """
        store = ox.Store()
        started = self.db.clock()
        chars = 0
        for rec, version, past in ds.items:
            name = ox.NamedNode(rec.iri)
            added, removed = self._net(rec, version, rec.version, started) if past else ((), ())
            store.extend(self.db.store.quads_for_pattern(None, None, None, name))
            for t in added:
                store.remove(ox.Quad(t.subject, t.predicate, t.object, name))
                self._overdue(rec, started)
            store.extend(GraphTerms.quads(removed, name))
            self._overdue(rec, started)
            if past:
                chars += sum(
                    GraphChecks.utf16(str(q.triple)) + 2 for q in store.quads_for_pattern(None, None, None, name)
                )
                if chars > EmbeddedLimits.max_at_version_chars:
                    # TODO(validate): GRAPH-AT-VERSION-CHARS past versions of one query hold at most 128 Mi characters
                    logger.info("[VALIDATE GRAPH-AT-VERSION-CHARS] rebuild of %s v%d refused", rec.uid, version)
                    raise GraphServiceError.of(
                        graph_enums_pb2.AT_VERSION_TOO_LARGE,
                        f"Rebuilding version {version} holds more than "
                        f"{EmbeddedLimits.max_at_version_chars} characters",
                        hints=["Read the head, or a version closer to it in size; DiffVersions shows what changed."],
                    )
        for sha in ds.ontologies:
            store.extend(self.db.store.quads_for_pattern(None, None, None, ox.NamedNode(f"urn:dk:onto:{sha}")))
        return store

    @staticmethod
    def _execute(store: ox.Store, ds: _Dataset, sparql: str) -> ox.QuerySolutions | ox.QueryBoolean | ox.QueryTriples:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Start a query on a store holding the dataset.

        Args:
            store: The live store, or the private store of a past-version dataset.
            ds: The dataset.
            sparql: The guarded query text, its bindings already in ``VALUES`` blocks.

        Returns:
            The pyoxigraph result, evaluated on the snapshot taken here.

        Raises:
            GraphServiceError: ``QUERY_SYNTAX`` or ``QUERY_PARAMETER_INVALID``.
        """
        names = [ox.NamedNode(rec.iri) for rec, _, _ in ds.items] + [
            ox.NamedNode(f"urn:dk:onto:{s}") for s in ds.ontologies
        ]
        try:
            return store.query(
                sparql,
                prefixes=EmbeddedSparql.PREDECLARED,
                default_graph=[*names],
                named_graphs=[*names],
            )
        except SyntaxError as e:
            raise GraphServiceError.of(graph_enums_pb2.QUERY_SYNTAX, str(e)) from e
        except RuntimeError as e:
            raise GraphServiceError.of(graph_enums_pb2.QUERY_PARAMETER_INVALID, str(e)) from e
        except (OSError, ValueError) as e:
            logger.warning("[embedded graph] the engine failed to start a query: %s", e)
            raise GraphServiceError.of(graph_enums_pb2.QUERY_REJECTED, "the engine failed to evaluate the query") from e

    @staticmethod
    def _engine_rows(result: ox.QuerySolutions | ox.QueryBoolean | ox.QueryTriples, offset: int) -> Iterator[Any]:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Walk the rows of a result from ``offset``, turning an engine failure into a refusal.

        Args:
            result: The SELECT / CONSTRUCT / DESCRIBE result.
            offset: Rows to skip.

        Yields:
            The rows.

        Raises:
            GraphServiceError: ``QUERY_PARAMETER_INVALID`` for a bad binding, ``QUERY_REJECTED`` for any other
                engine failure (the detail is logged, not returned).
        """
        try:
            yield from itertools.islice(cast("Iterable[Any]", result), offset, None)
        except RuntimeError as e:
            raise GraphServiceError.of(graph_enums_pb2.QUERY_PARAMETER_INVALID, str(e)) from e
        except (OSError, ValueError, SyntaxError) as e:
            logger.warning("[embedded graph] the engine failed while reading rows: %s", e)
            raise GraphServiceError.of(graph_enums_pb2.QUERY_REJECTED, "the engine failed to evaluate the query") from e

    def _collect_rows(
        self,
        result: ox.QuerySolutions | ox.QueryBoolean | ox.QueryTriples,
        form: graph_enums_pb2.QueryForm,
        offset: int,
        max_rows: int,
        max_bytes: int,
        trailer: graph_dto_pb2.QueryTrailer,
        deadline: float,
        layout: tuple[list[str], graph_enums_pb2.SolutionEncoding],
    ) -> tuple[list[Any], int]:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Take the rows of a result from ``offset`` up to the row and byte caps and the deadline.

        Bytes count as the graph service counts them: a solution page row by its encoded ``Solution`` plus 4, a
        SPARQL TSV / JSON document by its UTF-8 text (the head always written, then row by row), a CONSTRUCT or
        DESCRIBE by the N-Triples line of each triple, whatever its format. The first row that does not fit stops
        the result, the first one included.

        Args:
            result: The SELECT / CONSTRUCT / DESCRIBE result.
            form: The query form.
            offset: Rows to skip (a ``page_token`` resume point).
            max_rows: Row cap.
            max_bytes: Byte cap.
            trailer: The trailer, whose ``truncated_by`` is set when a cap stops the read.
            deadline: ``db.clock`` time after which the query is stopped.
            layout: The SELECT variables and the encoding of the rows. A ``TERMS`` row is kept as
                ``(Solution, encoded size)``, refused when no page holds it; a TSV or JSON row as its text.

        Returns:
            The rows and their size in bytes.

        Raises:
            GraphServiceError: ``QUERY_TIMEOUT``, ``QUERY_RESULT_TOO_LARGE`` for a solution past one frame, or a
                refusal for an engine failure while iterating.
        """
        variables, encoding = layout
        rows: list[Any] = []
        select = form == graph_enums_pb2.SELECT
        terms = select and encoding in {graph_enums_pb2.SOLUTION_ENCODING_UNSPECIFIED, graph_enums_pb2.TERMS}
        as_json = encoding == graph_enums_pb2.SPARQL_JSON
        used = len(GraphTerms.result_head(variables, as_json=as_json).encode()) if select and not terms else 0
        clock = self.db.clock
        frame_bytes = self.limits.chunk_bytes - 1024
        for row in self._engine_rows(result, offset):
            if clock() > deadline:
                # TODO(validate): GRAPH-QUERY-DEADLINE timeout_ms is enforced on every row: QUERY_TIMEOUT
                logger.info("[VALIDATE GRAPH-QUERY-DEADLINE] query stopped at its deadline after %d rows", len(rows))
                raise GraphServiceError.of(graph_enums_pb2.QUERY_TIMEOUT, "the query exceeded its deadline")
            if len(rows) >= max_rows:
                trailer.truncated_by = graph_enums_pb2.MAX_ROWS  # type: ignore[misc]  # protobuf stub: __slots__
                break
            if terms:
                solution = graph_dto_pb2.Solution(
                    values=[graph_messages_pb2.Term() if t is None else GraphTerms.from_ox(t) for t in row]
                )
                kept: Any = (solution, solution.ByteSize() + 4)
                size = kept[1]
                if size > frame_bytes:
                    # TODO(validate): GRAPH-SOLUTION-PAGE a solution past one 1 MiB frame is QUERY_RESULT_TOO_LARGE
                    logger.info("[VALIDATE GRAPH-SOLUTION-PAGE] a solution of %d bytes refused", size)
                    raise GraphServiceError.of(
                        graph_enums_pb2.QUERY_RESULT_TOO_LARGE,
                        "A solution runs past 1 MiB: no page holds it",
                        hints=["Ask for SPARQL_TSV or SPARQL_JSON: they cut a row across chunks."],
                    )
            elif select:
                kept = GraphTerms.result_row(variables, row, as_json=as_json)
                size = len(kept.encode()) + (1 if as_json and rows else 0)
            else:
                kept = row
                size = len(f"{row} .\n".encode())
            if used + size > max_bytes:
                # TODO(validate): GRAPH-QUERY-BYTES max_bytes counts the encoded rows and may stop at the first one
                logger.info(
                    "[VALIDATE GRAPH-QUERY-BYTES] result stopped at %d rows, %d bytes: a row of %d bytes is past %d",
                    len(rows),
                    used,
                    size,
                    max_bytes,
                )
                trailer.truncated_by = graph_enums_pb2.MAX_BYTES  # type: ignore[misc]  # protobuf stub: __slots__
                break
            rows.append(kept)
            used += size
        return rows, used

    def _solution_frames(self, rows: list[tuple[graph_dto_pb2.Solution, int]], frame: Callable[..., Any]) -> list[Any]:
        """Cut solutions into pages of at most ``page_rows`` rows and one frame (1 MiB less 1 KiB) of bytes.

        Args:
            rows: The solutions with their encoded size.
            frame: The response message class.

        Returns:
            One frame per page.
        """
        frame_bytes = self.limits.chunk_bytes - 1024
        frames: list[Any] = []
        page = graph_dto_pb2.SolutionPage()
        used = 0
        for solution, size in rows:
            if used + size > frame_bytes or len(page.rows) == EmbeddedLimits.page_rows:
                frames.append(frame(solutions=page))
                page, used = graph_dto_pb2.SolutionPage(), 0
            page.rows.append(solution)
            used += size
        if page.rows:
            frames.append(frame(solutions=page))
        # TODO(validate): GRAPH-SOLUTION-PAGE a SolutionPage holds up to 1000 rows and one 1 MiB frame
        logger.info("[VALIDATE GRAPH-SOLUTION-PAGE] %d solutions in %d pages", len(rows), len(frames))
        return frames

    @staticmethod
    def _encode_rows(
        rows: list[Any],
        form: graph_enums_pb2.QueryForm,
        variables: list[str],
        request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest,
    ) -> bytes:
        """Serialize the rows of a result in the encoding the request asks for.

        Args:
            rows: The result rows.
            form: The query form.
            variables: The projected variables.
            request: A ``QueryRequest`` or ``RunNamedQueryRequest``.

        Returns:
            The document.
        """
        if form == graph_enums_pb2.SELECT:
            as_json = request.encoding == graph_enums_pb2.SPARQL_JSON
            head = GraphTerms.result_head(variables, as_json=as_json)
            return (f"{head}{','.join(rows)}]}}}}" if as_json else head + "".join(rows)).encode()
        return cast("bytes", ox.serialize(rows, format=GraphTerms.rdf_format(request.construct_format)))

    def _data_frames(
        self,
        request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest,
        rows: list[Any],
        form: graph_enums_pb2.QueryForm,
        variables: list[str],
        frame: Callable[..., Any],
        *,
        terms: bool,
    ) -> tuple[list[Any], int]:
        """Render the rows of a result as solution pages or as chunks of an encoded document.

        Args:
            request: The request (its encoding and format).
            rows: The rows (``(Solution, size)`` pairs when ``terms``).
            form: The query form.
            variables: The projected variables.
            frame: The response message class.
            terms: The rows travel as solution pages.

        Returns:
            The frames and the size of the encoded document (0 for solution pages).
        """
        if terms:
            return self._solution_frames(rows, frame), 0
        doc = self._encode_rows(rows, form, variables, request)
        size = self.limits.chunk_bytes
        chunks = [
            frame(chunk=graph_messages_pb2.DataChunk(seq=seq, data=doc[start : start + size]))
            for seq, start in enumerate(range(0, len(doc), size))
        ]
        return chunks, len(doc)

    def _query_open(
        self,
        request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest,
        sparql: str,
        substitutions: dict[ox.Variable, Any],
        digest: str,
        frame: Callable[..., Any],
        timeout_ms: int,
        *,
        check_only: bool,
    ) -> _Open:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Guard and parse a query and resolve its dataset (worker thread, under the db lock).

        Args:
            request: A ``QueryRequest`` or ``RunNamedQueryRequest``.
            sparql: The query text.
            substitutions: Bound variables (never interpolated into the text).
            digest: Identifies the query for ``page_token`` checks.
            frame: The response message class (``QueryResponse`` or ``RunNamedQueryResponse``).
            timeout_ms: The deadline of the query.
            check_only: Parse and check without running.

        Returns:
            What the engine step needs.

        Raises:
            GraphServiceError: ``QUERY_PARAMETER_INVALID`` for a blank node binding, ``AT_VERSION_TOO_LARGE`` for a
                past version over the triple cap, besides the dataset refusals.
        """
        started = self.db.clock()
        text = EmbeddedSparql.checked_query(sparql)
        form, variables = EmbeddedSparql.form(text)
        GraphChecks.query_cost(text)
        frozen, offset = (None, 0)
        if request.HasField("page_token"):
            frozen, offset = self._frozen(request, request.page_token, digest)
        ds = self._dataset(request, frozen)
        mask = SparqlBinder.mask(text) if substitutions else ""
        named, read = (SparqlBinder.names(mask), SparqlBinder.read(mask)) if substitutions else (set(), set())
        for variable, term in substitutions.items():
            if variable.value not in named:
                # TODO(validate): GRAPH-BINDING-BLANK-NODE a binding is refused: blank node, not named, not read
                logger.info(
                    "[VALIDATE GRAPH-BINDING-BLANK-NODE] ?%s is bound, but the query does not name it", variable.value
                )
                raise GraphServiceError.of(
                    graph_enums_pb2.QUERY_PARAMETER_INVALID,
                    f"?{variable.value} is bound, but the query does not name it",
                )
            if variable.value not in read:
                logger.info("[VALIDATE GRAPH-BINDING-BLANK-NODE] ?%s is bound, but no WHERE reads it", variable.value)
                raise GraphServiceError.of(
                    graph_enums_pb2.QUERY_PARAMETER_INVALID,
                    f"?{variable.value} is bound, but no WHERE reads it",
                    hints=[
                        "A value used only in the projection stays unbound: bind it inside the WHERE (BIND or VALUES)."
                    ],
                )
            if isinstance(term, ox.BlankNode):
                logger.info("[VALIDATE GRAPH-BINDING-BLANK-NODE] ?%s is bound to a blank node: refused", variable.value)
                raise GraphServiceError.of(
                    graph_enums_pb2.QUERY_PARAMETER_INVALID,
                    f"?{variable.value} is bound to a blank node: a query binds an IRI or a literal",
                )
            if form == graph_enums_pb2.SELECT and variable.value not in variables:
                # TODO(validate): GRAPH-BINDING-VALUES a binding reaches a variable the SELECT does not project
                logger.info(
                    "[VALIDATE GRAPH-BINDING-VALUES] ?%s is bound through VALUES: not in the projection", variable.value
                )
        text = SparqlBinder.bind(text, {v.value: t for v, t in substitutions.items()})
        opened = _Open(
            [frame(header=self._query_header(ds, form, variables))],
            ds,
            text,
            form,
            variables,
            offset,
            digest,
            started,
            started + min(timeout_ms, self.limits.max_query_timeout_ms) / 1000,
            check_only,
        )
        if not check_only:
            for rec, version, past in ds.items:
                if past:
                    self._check_rebuild_cap(rec, version)
            opened.live = not any(past for _, _, past in ds.items)
            opened.epochs = [rec.epoch for rec, _, _ in ds.items]
        return opened

    def _query_run(
        self,
        request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest,
        opened: _Open,
        frame: Callable[..., Any],
    ) -> list[Any] | None:
        """Evaluate a resolved query and produce every frame of the stream (engine thread, without the db lock).

        Args:
            request: A ``QueryRequest`` or ``RunNamedQueryRequest``.
            opened: The resolved query.
            frame: The response message class.

        Returns:
            Header, data frames, trailer; ``None`` when a write staged a delta on a graph of the dataset while the
            query started (what it read may be taken back).
        """
        trailer = graph_dto_pb2.QueryTrailer(truncated_by=graph_enums_pb2.NOT_TRUNCATED)
        store = self.db.store if opened.live else self._past_store(opened.ds)
        if not opened.live and [rec.epoch for rec, _, _ in opened.ds.items] != opened.epochs:
            return None
        result = self._execute(store, opened.ds, opened.text)
        if opened.live and [rec.epoch for rec, _, _ in opened.ds.items] != opened.epochs:
            return None
        frames = list(opened.frames)
        if opened.form == graph_enums_pb2.ASK:
            frames.append(frame(boolean=bool(result)))
            trailer.row_count = trailer.bytes = 1  # type: ignore[misc]  # protobuf stub: __slots__
        else:
            frames.extend(
                self._row_frames(
                    request,
                    opened.ds,
                    result,
                    (opened.text, opened.form, opened.variables, opened.offset),
                    opened.digest,
                    frame,
                    opened.deadline,
                    trailer,
                )
            )
        trailer.timing.total_ms = trailer.timing.exec_ms = (self.db.clock() - opened.started) * 1000  # type: ignore[misc]  # protobuf stub: __slots__
        trailer.timing.shard_id = "local"  # type: ignore[misc]  # protobuf stub: __slots__
        trailer.billed_cpu_ms = trailer.timing.exec_ms  # type: ignore[misc]  # protobuf stub: __slots__
        frames.append(frame(trailer=trailer))
        return frames

    async def _answer(
        self,
        request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest,
        frame: Callable[..., Any],
        budget: float,
        opening: Callable[..., _Open],
        *args: Any,
    ) -> list[Any]:
        # raised through the GraphServiceError factory
        """Resolve a query under the lock, then evaluate it without, retrying once when a write was staging.

        Args:
            request: A ``QueryRequest`` or ``RunNamedQueryRequest``.
            frame: The response message class.
            budget: Seconds the whole answer may take.
            opening: The locked step (``_query`` / ``_named``).
            *args: Its arguments.

        Returns:
            Every frame of the stream.

        Raises:
            GraphTransportError: ``UNAVAILABLE`` (retryable) when a write was staging on the dataset twice in a row.
        """
        # raised through the GraphServiceError factory
        loop = asyncio.get_running_loop()
        stop = loop.time() + budget
        for attempt in range(2):
            opened = await self._offload(opening, *args, within=stop - loop.time())
            if opened.check_only:
                return [
                    *opened.frames,
                    frame(trailer=graph_dto_pb2.QueryTrailer(truncated_by=graph_enums_pb2.NOT_TRUNCATED)),
                ]
            frames = await self._offload(
                self._query_run, request, opened, frame, within=stop - loop.time(), engine=True
            )
            if frames is not None:
                return frames
            # TODO(validate): GRAPH-QUERY-UNLOCKED a query overlapping a write staging runs again, then UNAVAILABLE
            logger.info(
                "[VALIDATE GRAPH-QUERY-UNLOCKED] a write was staging on the dataset: attempt %d discarded", attempt + 1
            )
        msg = "UNAVAILABLE"
        raise GraphTransportError(msg, "a write was staging on the graph while the query started", retryable=True)

    def _row_frames(
        self,
        request: graph_dto_pb2.QueryRequest | graph_dto_pb2.RunNamedQueryRequest,
        ds: _Dataset,
        result: ox.QuerySolutions | ox.QueryBoolean | ox.QueryTriples,
        shape: tuple[str, graph_enums_pb2.QueryForm, list[str], int],
        digest: str,
        frame: Callable[..., Any],
        deadline: float,
        trailer: graph_dto_pb2.QueryTrailer,
    ) -> list[Any]:
        """Read the rows of a SELECT / CONSTRUCT / DESCRIBE result and fill the trailer.

        Args:
            request: The request.
            ds: The dataset read.
            result: The engine result.
            shape: The guarded query text, its form, the SELECT variables and the row offset of the page.
            digest: The query digest, bound in the next page token.
            frame: The response message class.
            deadline: ``db.clock`` time after which the query is stopped.
            trailer: The trailer, filled in place.

        Returns:
            The data frames.
        """
        text, form, variables, offset = shape
        max_rows = min(request.max_rows if request.HasField("max_rows") else 10_000, self.limits.max_query_rows)
        max_bytes = min(request.max_bytes if request.HasField("max_bytes") else 4_194_304, self.limits.max_query_bytes)
        terms = form == graph_enums_pb2.SELECT and request.encoding in {
            graph_enums_pb2.SOLUTION_ENCODING_UNSPECIFIED,
            graph_enums_pb2.TERMS,
        }
        rows, used = self._collect_rows(
            result, form, offset, max_rows, max_bytes, trailer, deadline, (variables, request.encoding)
        )
        trailer.row_count = len(rows)  # type: ignore[misc]  # protobuf stub: __slots__
        trailer.truncated = trailer.truncated_by != graph_enums_pb2.NOT_TRUNCATED  # type: ignore[misc]  # protobuf stub: __slots__
        frames, sent = self._data_frames(request, rows, form, variables, frame, terms=terms)
        trailer.bytes = sent or used  # type: ignore[misc]  # protobuf stub: __slots__
        if trailer.truncated and EmbeddedSparql.ORDER_BY.search(EmbeddedSparql.stripped(text)):
            trailer.next_page_token = self._token(request, digest, ds, offset + len(rows))  # type: ignore[misc]  # protobuf stub: __slots__
        return frames

    def query(self, request: graph_dto_pb2.QueryRequest) -> AsyncIterator[graph_dto_pb2.QueryResponse]:
        """Run read-only SPARQL over a closed dataset, within ``timeout_ms``.

        Args:
            request: The request.

        Returns:
            An async iterator of frames: header, data frames, trailer; every frame is built before the first is
            yielded.
        """
        return self._query_stream(self.prepare(request))

    async def _query_stream(self, request: graph_dto_pb2.QueryRequest) -> AsyncIterator[graph_dto_pb2.QueryResponse]:
        """Compute the frames of a query in a worker thread, then yield them.

        Args:
            request: The prepared request.

        Yields:
            Header, data frames, trailer.
        """
        timeout_ms = min(
            request.timeout_ms if request.HasField("timeout_ms") else 5000, self.limits.max_query_timeout_ms
        )
        frames = await self._answer(
            request, graph_dto_pb2.QueryResponse, timeout_ms / 1000, self._query, request, timeout_ms
        )
        for item in frames:
            yield item
            await asyncio.sleep(0)

    def _query(self, request: graph_dto_pb2.QueryRequest, timeout_ms: int) -> _Open:
        """Resolve an ad-hoc query (worker thread, under the db lock).

        Args:
            request: The prepared request.
            timeout_ms: The deadline.

        Returns:
            The resolved query.
        """
        subst = {ox.Variable(b.name): GraphTerms.to_ox(b.value) for b in request.bindings}
        return self._query_open(
            request,
            request.sparql,
            subst,
            GraphDigests.query(request.sparql, request.bindings),
            graph_dto_pb2.QueryResponse,
            timeout_ms,
            check_only=request.check_only,
        )

    def run_named_query(
        self, request: graph_dto_pb2.RunNamedQueryRequest
    ) -> AsyncIterator[graph_dto_pb2.RunNamedQueryResponse]:
        """Run one registered query with bound parameters.

        Args:
            request: The request.

        Returns:
            The same frames as ``query``.
        """
        return self._named_stream(self.prepare(request))

    async def _named_stream(
        self, request: graph_dto_pb2.RunNamedQueryRequest
    ) -> AsyncIterator[graph_dto_pb2.RunNamedQueryResponse]:
        """Compute the frames of a named query in a worker thread, then yield them.

        Args:
            request: The prepared request.

        Yields:
            Header, data frames, trailer.
        """
        ceiling = self.limits.max_query_timeout_ms
        timeout = min(request.timeout_ms if request.HasField("timeout_ms") else ceiling, ceiling) / 1000
        for item in await self._answer(request, graph_dto_pb2.RunNamedQueryResponse, timeout, self._named, request):
            yield item
            await asyncio.sleep(0)

    def _named(self, request: graph_dto_pb2.RunNamedQueryRequest) -> _Open:  # ruff: ignore[complex-structure]
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Bind the parameters of a registered query and resolve it (worker thread, under the db lock).

        Args:
            request: The prepared request.

        Returns:
            The resolved query.
        """
        queries = self.db.query_sets.get((self.organization_id, request.query_set_sha256))
        query = next((q for q in queries or [] if q.query_id == request.query_id), None)
        if query is None:
            raise GraphServiceError.of(graph_enums_pb2.NAMED_QUERY_NOT_FOUND, f"unknown query {request.query_id!r}")
        declared = {p.name: p for p in query.parameters}
        for binding in request.parameters:
            if binding.name not in declared:
                raise GraphServiceError.of(
                    graph_enums_pb2.QUERY_PARAMETER_INVALID, f"{query.query_id} has no parameter {binding.name}"
                )
        given = {b.name: b.value for b in request.parameters}
        ontology = self.db.query_ontologies.get((self.organization_id, request.query_set_sha256))
        vocabulary = self.db.builtins[self.organization_id, ontology] if ontology else None
        subst: dict[ox.Variable, Any] = {}
        for param in query.parameters:
            value = given.get(param.name)
            if value is None:
                if param.required:
                    raise GraphServiceError.of(
                        graph_enums_pb2.QUERY_PARAMETER_INVALID, f"{query.query_id} needs the parameter {param.name}"
                    )
                continue
            kind = value.WhichOneof("value")
            datatype = param.datatype if param.HasField("datatype") else GraphTerms.XSD_STRING
            if param.kind == graph_enums_pb2.PARAMETER_TERM:
                fits, expected = kind != "blank_node", "an IRI or a literal"
            elif param.kind == graph_enums_pb2.PARAMETER_IRI:
                fits = kind == "iri" and (
                    vocabulary is None or value.iri in vocabulary.classes or value.iri in vocabulary.properties
                )
                expected = "an IRI the ontology declares" if vocabulary is not None else "an IRI"
            else:
                fits = kind == "literal" and (value.literal.datatype or GraphTerms.XSD_STRING) == datatype
                expected = f"a literal of {datatype}"
            if not fits:
                if kind == "blank_node":
                    # TODO(validate): GRAPH-BINDING-BLANK-NODE a binding naming a blank node is QUERY_PARAMETER_INVALID
                    logger.info("[VALIDATE GRAPH-BINDING-BLANK-NODE] parameter %s is a blank node: refused", param.name)
                raise GraphServiceError.of(
                    graph_enums_pb2.QUERY_PARAMETER_INVALID, f"{query.query_id}: {param.name} takes {expected}"
                )
            subst[ox.Variable(param.name)] = GraphTerms.to_ox(value)
        ceiling = self.limits.max_query_timeout_ms
        timeout_ms = (
            request.timeout_ms
            if request.HasField("timeout_ms")
            else (query.budget_ms if query.HasField("budget_ms") else EmbeddedLimits.named_query_budget_ms)
        )
        return self._query_open(
            request,
            query.sparql,
            subst,
            GraphDigests.named_query(request.query_set_sha256, query.query_id, request.parameters),
            graph_dto_pb2.RunNamedQueryResponse,
            min(timeout_ms, ceiling),
            check_only=False,
        )

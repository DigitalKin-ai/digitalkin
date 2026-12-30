"""DefaultGraph writes: create, map, drop, patch, CAS, idempotency, batch, gates, rules, history, ontologies."""

import itertools
import logging
from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from agentic_mesh_protocol.graph.v1.graph_enums_pb2 import ORGANIZATIONS, SETUP_VERSIONS, USERS
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from tests.services.graph.conftest import EX, Build, make

from digitalkin.services.graph import (
    BatchError,
    DefinitionInvalidError,
    GateViolationError,
    GraphAlreadyExistsError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphStrategy,
    GraphUnsupportedError,
    IdempotencyKeyReusedError,
    OntologyError,
    QueryRefusedError,
    QuotaExceededError,
    RdfDocumentError,
    VersionConflictError,
)
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.embedded.limits import EmbeddedLimits

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Seed:
    """Graph histories shared by the classes of this file."""

    RDF_TYPE: ClassVar[str] = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"

    @staticmethod
    async def three_versions(g: GraphStrategy) -> None:
        """v1 ``a p 1``, v2 adds ``a p 2``, v3 removes ``a p 1``."""
        await g.apply_patch(Build.patch("g", USERS, ("a", "p", "1"), create_if_missing=True))
        await g.apply_patch(Build.patch("g", USERS, ("a", "p", "2"), expected_version=1))
        await g.apply_patch(Build.ops("g", Build.remove("a", "p", "1"), expected_version=2))

    @staticmethod
    def limits(**kw: int) -> graph_messages_pb2.GraphLimits:
        """The default limits with ``kw`` replaced."""
        out = EmbeddedLimits().graph_limits()
        out.MergeFrom(graph_messages_pb2.GraphLimits(**kw))
        return out


@pytest.mark.contract
class TestCreateGraph:
    """CreateGraph and GetGraph: defaults, uniqueness per (context, organization, graph_id), quotas."""

    async def test_defaults_of_a_new_graph(self, alice) -> None:
        info = Build.valid(await Build.create(alice))
        assert (info.version, info.status, info.visibility, info.schema_mode, info.triple_count) == (
            1,
            graph_enums_pb2.ACTIVE,
            common_enums_pb2.PRIVATE,
            graph_enums_pb2.OPEN,
            0,
        )
        assert info.graph_iri == "urn:dk:" + info.graph_uid
        assert (info.HasField("ontology_sha256"), info.HasField("gate_set_sha256")) == (False, False)
        details = Build.valid(await Build.get(alice, include_limits=True, include_acl=True))
        assert details.graph == info
        assert details.limits == EmbeddedLimits().graph_limits()
        assert (details.acl.responsible_user_id, details.acl.acl_version, list(details.acl.entries)) == (
            "users:alice",
            1,
            [],
        )

    async def test_a_taken_name_is_refused_and_the_first_graph_kept(self, alice) -> None:
        first = await Build.create(alice)
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b")))
        with pytest.raises(GraphAlreadyExistsError) as e:
            await Build.create(alice)
        assert (e.value.reason_name, e.value.ref) == ("GRAPH_ALREADY_EXISTS", Build.ref())
        kept = (await Build.get(alice)).graph
        assert (kept.graph_uid, kept.version, kept.triple_count) == (first.graph_uid, 2, 1)

    async def test_one_graph_id_names_one_graph_per_scope(self, alice) -> None:
        mine = await Build.create(alice, "g", USERS)
        shared = await Build.create(alice, "g", ORGANIZATIONS)
        assert mine.graph_uid != shared.graph_uid
        await alice.apply_patch(Build.patch("g", ORGANIZATIONS, ("a", "p", "b")))
        assert (await Build.get(alice, "g", USERS)).graph.triple_count == 0
        assert (await Build.get(alice, "g", ORGANIZATIONS)).graph.triple_count == 1

    async def test_an_unknown_graph_is_not_found(self, alice) -> None:
        await Build.create(alice, "g")
        with pytest.raises(GraphNotFoundError) as e:
            await Build.get(alice, "nope")
        assert (e.value.reason_name, e.value.ref) == ("GRAPH_NOT_FOUND", Build.ref("nope"))

    async def test_a_strict_graph_binds_a_pinned_ontology(self, alice) -> None:
        sha = await Build.pin(alice)
        info = await Build.create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha)
        assert (info.schema_mode, info.ontology_sha256) == (graph_enums_pb2.STRICT, sha)
        details = await Build.get(alice)
        assert (details.ontology.sha256, details.ontology.triple_count) == (sha, 2)

    async def test_a_strict_graph_on_an_unpinned_ontology_is_refused(self, alice, bob) -> None:
        sha = await Build.pin(bob)
        with pytest.raises(OntologyError) as e:
            await Build.create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256="a" * 64)
        assert e.value.reason_name == "ONTOLOGY_NOT_PINNED"
        info = await Build.create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha)  # pinned per org
        assert info.ontology_sha256 == sha

    async def test_an_unregistered_gate_set_is_refused(self, alice) -> None:
        with pytest.raises(DefinitionInvalidError) as e:
            await Build.create(alice, gate_set_sha256="b" * 64)
        assert e.value.reason_name == "GATE_DEFINITION_INVALID"
        with pytest.raises(GraphNotFoundError) as missing:
            await Build.get(alice)
        assert missing.value.reason_name == "GRAPH_NOT_FOUND"

    async def test_the_graph_quota_counts_per_scope(self, db, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        g = make(db, limits=Seed.limits(max_graphs_per_scope=2))
        await Build.create(g, "a")
        await Build.create(g, "b")
        with pytest.raises(QuotaExceededError) as e:
            await Build.create(g, "c")
        assert e.value.reason_name == "QUOTA_GRAPHS"
        assert Build.logged(caplog, "GRAPH-LIMITS-TS") == [
            "[VALIDATE GRAPH-LIMITS-TS] graph quota of the scope reached: 2 graphs"
        ]
        assert (await Build.create(g, "c", ORGANIZATIONS)).version == 1
        assert (await Build.create(make(db, "bob", limits=Seed.limits(max_graphs_per_scope=2)), "c")).version == 1


@pytest.mark.validation
class TestCreateGraphRequestRules:
    """The proto rules of CreateGraphRequest and GraphRef, checked before any work."""

    @pytest.mark.parametrize(
        ("kw", "message"),
        [
            (
                {"schema_mode": graph_enums_pb2.STRICT},
                "invalid CreateGraphRequest: create_graph.strict_needs_ontology: a STRICT graph needs ontology_sha256",
            ),
            (
                {"schema_mode": graph_enums_pb2.SCHEMA_MODE_UNSPECIFIED},
                "invalid CreateGraphRequest: schema_mode: value is required",
            ),
        ],
        ids=["strict-without-ontology", "no-schema-mode"],
    )
    async def test_the_schema_mode_rules(self, alice, caplog, kw, message) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref(), **kw))
        assert str(e.value) == message
        assert Build.logged(caplog, "GRAPH-EMBEDDED-PREPARE") == [
            "[VALIDATE GRAPH-EMBEDDED-PREPARE] CreateGraphRequest refused by the proto rules"
        ]

    async def test_a_graph_id_holds_255_characters_of_any_script(self, alice) -> None:
        longest = "é" * 254 + "图"
        info = await Build.create(alice, longest)
        assert (info.ref.graph_id, (await Build.get(alice, longest)).graph.graph_uid) == (longest, info.graph_uid)
        with pytest.raises(GraphInvalidRequestError) as e:
            await Build.create(alice, longest + "x")
        assert str(e.value) == "invalid CreateGraphRequest: ref.graph_id: must be at most 255 characters"

    @pytest.mark.parametrize(
        ("graph_id", "rule"),
        [
            ("a/b", "does not match regex pattern `^[^\\x00-\\x1F/]+$`"),
            ("a\nb", "does not match regex pattern `^[^\\x00-\\x1F/]+$`"),
            ("", "value is required"),
        ],
        ids=["slash", "control", "empty"],
    )
    async def test_a_malformed_graph_id_is_refused(self, alice, graph_id, rule) -> None:
        with pytest.raises(GraphInvalidRequestError) as e:
            await Build.create(alice, graph_id)
        assert str(e.value) == f"invalid CreateGraphRequest: ref.graph_id: {rule}"
        assert (await alice.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 0

    @pytest.mark.parametrize(
        ("length", "refusal"),
        [
            (15, "invalid CreateGraphRequest: idempotency_key: must be at least 16 characters"),
            (16, ""),
            (128, ""),
            (129, "invalid CreateGraphRequest: idempotency_key: must be at most 128 characters"),
        ],
    )
    async def test_the_idempotency_key_length_bounds(self, alice, length, refusal) -> None:
        request = graph_dto_pb2.CreateGraphRequest(
            ref=Build.ref(), schema_mode=graph_enums_pb2.OPEN, idempotency_key="k" * length
        )
        if not refusal:
            assert (await alice.create_graph(request)).graph.version == 1
            return
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.create_graph(request)
        assert str(e.value) == refusal


@pytest.mark.contract
class TestGraphMap:
    """ListGraphs: the map holds metadata and statistics only, pages in a stable order."""

    async def test_the_map_carries_statistics_and_no_triple(self, alice) -> None:
        await alice.apply_patch(
            Build.patch("g", USERS, ("a", "p", "b"), ("c", "p", "d"), ("a", "q", 3), create_if_missing=True)
        )
        page = await alice.list_graphs(
            graph_dto_pb2.ListGraphsRequest(include_stats=True, pagination=pagination_pb2.PaginationRequest(limit=50))
        )
        (info,) = page.graphs
        assert (page.pagination.total_count, info.triple_count, info.version) == (1, 3, 1)
        assert [(t.iri, t.count) for t in info.stats.top_predicates] == [(EX + "p", 2), (EX + "q", 1)]
        bare = (await alice.list_graphs(graph_dto_pb2.ListGraphsRequest())).graphs[0]
        assert bare.HasField("stats") is False

    async def test_pages_by_graph_id_with_a_short_last_page(self, alice) -> None:
        for name in "dcaeb":
            await Build.create(alice, name)
        request = graph_dto_pb2.ListGraphsRequest(
            pagination=pagination_pb2.PaginationRequest(limit=2, offset=4, order="graph_id")
        )
        last = await alice.list_graphs(request)
        assert [g.ref.graph_id for g in last.graphs] == ["e"]
        assert (last.pagination.total_count, last.pagination.total_pages, last.pagination.per_page) == (5, 3, 2)
        request.pagination.offset = 2
        assert [g.ref.graph_id for g in (await alice.list_graphs(request)).graphs] == ["c", "d"]

    async def test_the_default_order_is_newest_first(self, alice) -> None:
        for name in "cab":
            await Build.create(alice, name)
        page = await alice.list_graphs(graph_dto_pb2.ListGraphsRequest())
        assert [g.ref.graph_id for g in page.graphs] == ["b", "a", "c"]

    async def test_filters_by_scope_and_prefix(self, alice) -> None:
        await Build.create(alice, "notes-1")
        await Build.create(alice, "notes-2", ORGANIZATIONS)
        await Build.create(alice, "todo")
        only = await alice.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[USERS], graph_id_prefix="notes"))
        assert [(g.ref.graph_id, g.ref.scope) for g in only.graphs] == [("notes-1", USERS)]

    @pytest.mark.parametrize("limit", [51, None], ids=["51", "no-page"])
    async def test_statistics_need_a_page_of_at_most_50(self, alice, limit) -> None:
        request = graph_dto_pb2.ListGraphsRequest(include_stats=True)
        if limit is not None:
            request.pagination.limit = limit
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.list_graphs(request)
        assert str(e.value) == (
            "invalid ListGraphsRequest: list_graphs_request.stats_page_size: "
            "with include_stats, pagination.limit must be set and at most 50"
        )
        request.pagination.limit = 50
        assert (await alice.list_graphs(request)).pagination.total_count == 0


@pytest.mark.lifecycle
class TestDropGraph:
    """DropGraph: CAS, a DROP version, PURGING until the purge, the name then free."""

    async def test_a_dropped_graph_is_purging_and_unlisted(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True))
        dropped = Build.valid(
            await alice.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1))
        )
        assert (dropped.dropped_version, dropped.purge_pending) == (2, True)
        for call in (
            Build.get(alice),
            alice.apply_patch(Build.patch("g", USERS, ("a", "p", "c"))),
            alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref())),
        ):
            with pytest.raises(GraphNotFoundError) as e:
                await call
            assert e.value.reason_name == "GRAPH_PURGING"
        assert (await alice.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 0

    async def test_the_name_of_a_dropped_graph_is_free_again(self, alice) -> None:
        old = await Build.create(alice)
        await alice.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1))
        new = await Build.create(alice)
        assert (new.graph_uid != old.graph_uid, new.version, new.triple_count) == (True, 1, 0)

    async def test_a_stale_version_refuses_the_drop(self, alice) -> None:
        await Build.create(alice)
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b")))
        with pytest.raises(VersionConflictError) as e:
            await alice.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1))
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 1, 2)
        assert (await Build.get(alice)).graph.status == graph_enums_pb2.ACTIVE

    async def test_a_retried_drop_returns_the_stored_result(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Build.create(alice)
        request = graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1, idempotency_key="d" * 16)
        first = await alice.drop_graph(request)
        assert await alice.drop_graph(request) == first
        assert Build.logged(caplog, "GRAPH-DROP-REPLAY") == [
            "[VALIDATE GRAPH-DROP-REPLAY] DropGraph of g replayed (dropped version 2)"
        ]
        with pytest.raises(GraphNotFoundError) as e:
            await alice.drop_graph(
                graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1, idempotency_key="e" * 16)
            )
        assert e.value.reason_name == "GRAPH_PURGING"


@pytest.mark.contract
class TestApplyPatch:
    """ApplyPatch: create_if_missing, CAS on expected_version, net delta, unchanged and dry-run writes."""

    async def test_create_if_missing_creates_then_patches(self, alice) -> None:
        created = await alice.apply_patch(
            Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True, expected_version=0)
        )
        assert (created.created, created.graph.version, created.triples_added, created.next_version) == (True, 1, 1, 1)
        assert (created.version.kind, created.version.version, created.version.triple_count_after) == (
            graph_enums_pb2.CREATE,
            1,
            1,
        )
        then = await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "c"), expected_version=1))
        assert (then.created, then.graph.version, then.triples_added, then.version.kind) == (
            False,
            2,
            1,
            graph_enums_pb2.PATCH,
        )
        assert (then.version.author_user_id, then.version.mission_id, then.version.setup_version_id) == (
            "users:alice",
            "missions:m1",
            "setup_versions:sv-0000000001",
        )
        assert await Build.content(alice) == [[EX + "a", EX + "p", EX + "b"], [EX + "a", EX + "p", EX + "c"]]

    async def test_a_missing_graph_without_create_is_not_found(self, alice) -> None:
        with pytest.raises(GraphNotFoundError) as e:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b")))
        assert (e.value.reason_name, e.value.ref) == ("GRAPH_NOT_FOUND", Build.ref())

    async def test_a_stale_version_conflicts_with_both_versions(self, alice) -> None:
        await Build.create(alice)
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b")))
        with pytest.raises(VersionConflictError) as e:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "c"), expected_version=1))
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 1, 2)
        assert await Build.content(alice) == [[EX + "a", EX + "p", EX + "b"]]

    async def test_expected_zero_on_an_existing_graph_conflicts(self, alice) -> None:
        await Build.create(alice)
        with pytest.raises(VersionConflictError) as e:
            await alice.apply_patch(
                Build.patch("g", USERS, ("a", "p", "b"), expected_version=0, create_if_missing=True)
            )
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 0, 1)

    async def test_an_open_graph_takes_an_absent_expected_version(self, alice) -> None:
        await Build.create(alice)
        assert (await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b")))).graph.version == 2

    async def test_a_strict_graph_requires_the_expected_version(self, alice) -> None:
        sha = await Build.pin(alice)
        await Build.create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha)
        thing = Build.triple("a", "p", "b")
        thing.predicate.iri = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
        thing.object.iri = EX + "Thing"
        with pytest.raises(VersionConflictError) as e:
            await alice.apply_patch(Build.ops("g", graph_messages_pb2.PatchOperation(add=thing)))
        assert e.value.reason_name == "EXPECTED_VERSION_REQUIRED"
        written = await alice.apply_patch(
            Build.ops("g", graph_messages_pb2.PatchOperation(add=thing), expected_version=1)
        )
        assert written.graph.version == 2

    async def test_an_unchanged_patch_mints_no_version(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True))
        same = await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), expected_version=1))
        assert (same.unchanged, same.operations_skipped, same.triples_added, same.graph.version) == (True, 1, 0, 1)
        assert same.HasField("version") is False
        versions = await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref()))
        assert [v.version for v in versions.versions] == [1]

    async def test_a_dry_run_reports_the_next_version_and_writes_nothing(self, alice) -> None:
        await Build.create(alice)
        dry = await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), ("a", "p", "c"), dry_run=True))
        assert (dry.dry_run, dry.next_version, dry.triples_added, dry.unchanged) == (True, 2, 2, False)
        assert dry.HasField("version") is False
        info = (await Build.get(alice)).graph
        assert (info.version, info.triple_count) == (1, 0)

    async def test_every_operation_kind_reports_the_net_delta(self, alice) -> None:
        await alice.apply_patch(
            Build.patch("g", USERS, ("a", "p", "1"), ("a", "p", "2"), ("a", "q", "x"), create_if_missing=True)
        )
        written = await alice.apply_patch(
            Build.ops(
                "g",
                Build.remove("a", "p", "1"),
                graph_messages_pb2.PatchOperation(
                    replace_values=graph_messages_pb2.ReplaceValues(
                        subject=Build.term("a"), predicate=Build.term("q"), values=[Build.term("y"), Build.term("z")]
                    )
                ),
                graph_messages_pb2.PatchOperation(
                    remove_matching=graph_messages_pb2.TriplePattern(subject=Build.term("a"), predicate=Build.term("p"))
                ),
                graph_messages_pb2.PatchOperation(add=Build.triple("a", "p", "2")),
            )
        )
        assert (written.triples_added, written.triples_removed, written.graph.triple_count) == (2, 2, 3)
        assert await Build.content(alice) == [
            [EX + "a", EX + "p", EX + "2"],
            [EX + "a", EX + "q", EX + "y"],
            [EX + "a", EX + "q", EX + "z"],
        ]

    async def test_a_sparql_update_applies_its_delta(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "old"), create_if_missing=True))
        update = f'DELETE {{ ?s <{EX}p> ?o }} INSERT {{ ?s <{EX}p> "ünï ✓"@fr }} WHERE {{ ?s <{EX}p> ?o }}'
        written = await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=update))
        )
        assert (written.triples_added, written.triples_removed, written.graph.version) == (1, 1, 2)
        assert await Build.content(alice) == [[EX + "a", EX + "p", "ünï ✓"]]
        assert Build.logged(caplog, "GRAPH-UPDATE-DELTA") == [
            "[VALIDATE GRAPH-UPDATE-DELTA] update applied as 1 template delta step(s)"
        ]

    @pytest.mark.parametrize(
        ("update", "keyword"),
        [
            ("CLEAR ALL", "CLEAR"),
            (f"INSERT DATA {{ GRAPH <{EX}g> {{ <{EX}a> <{EX}p> 1 }} }}", "GRAPH"),
            (f"LOAD <{EX}doc>", "LOAD"),
            (f"INSERT {{ ?s <{EX}p> 1 }} USING <{EX}other> WHERE {{ ?s ?p ?o }}", "USING"),
        ],
        ids=["clear", "graph", "load", "using"],
    )
    async def test_an_update_never_leaves_its_graph(self, alice, update, keyword) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True))
        with pytest.raises(QueryRefusedError) as e:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=update)
                )
            )
        assert (e.value.reason_name, e.value.message.split(" ")[0]) == ("QUERY_REJECTED", keyword)
        assert (await Build.get(alice)).graph.version == 1


@pytest.mark.edge_case
class TestPatchBoundaries:
    """The limits of a patch at 0, max and max+1, and literals outside ASCII."""

    async def test_the_operation_cap_admits_max_and_refuses_one_more(self, db) -> None:
        g = make(db, limits=Seed.limits(max_operations_per_patch=2))
        await Build.create(g)
        assert (await g.apply_patch(Build.patch("g", USERS, ("a", "p", "1"), ("a", "p", "2")))).triples_added == 2
        with pytest.raises(QuotaExceededError) as e:
            await g.apply_patch(Build.patch("g", USERS, ("b", "p", "1"), ("b", "p", "2"), ("b", "p", "3")))
        assert e.value.reason_name == "PATCH_TOO_LARGE"
        assert (await Build.get(g)).graph.triple_count == 2

    async def test_the_triple_quota_admits_max_and_refuses_one_more(self, db) -> None:
        g = make(db, limits=Seed.limits(max_triples_per_graph=2))
        await g.apply_patch(Build.patch("g", USERS, ("a", "p", "1"), ("a", "p", "2"), create_if_missing=True))
        with pytest.raises(QuotaExceededError) as e:
            await g.apply_patch(Build.patch("g", USERS, ("a", "p", "3")))
        assert e.value.reason_name == "QUOTA_TRIPLES"
        swapped = await g.apply_patch(
            Build.ops("g", Build.remove("a", "p", "1"), Build.add(("a", "p", "3")).operations[0])
        )
        assert (swapped.graph.triple_count, swapped.graph.version) == (2, 2)

    async def test_an_empty_patch_is_refused(self, alice) -> None:
        await Build.create(alice)
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.apply_patch(Build.ops("g"))
        assert str(e.value) == (
            "invalid ApplyPatchRequest: patch: set operations or sparql_update, not both, and not neither"
        )

    async def test_non_ascii_literals_and_language_tags_round_trip(self, alice) -> None:
        await Build.create(alice)
        await alice.apply_patch(
            Build.ops(
                "g",
                graph_messages_pb2.PatchOperation(
                    add=Build.triple("u", "name", Build.literal("Zoë 日本 🚀", language="ja"))
                ),
                graph_messages_pb2.PatchOperation(add=Build.triple("u", "note", Build.literal('a\tb\n"c"'))),
            )
        )
        fs = await Build.frames(
            alice.query(
                graph_dto_pb2.QueryRequest(
                    sparql="SELECT ?o (LANG(?o) AS ?l) WHERE { ?s ?p ?o } ORDER BY ?o", graphs=Build.named("g")
                )
            )
        )
        assert Build.rows(fs) == [["Zoë 日本 🚀", "ja"], ['a\tb\n"c"', ""]]

    async def test_a_literal_holds_65536_characters(self, alice) -> None:
        await Build.create(alice)
        longest = "é" * 65536
        written = await alice.apply_patch(
            Build.ops("g", graph_messages_pb2.PatchOperation(add=Build.triple("a", "p", Build.literal(longest))))
        )
        assert written.triples_added == 1
        assert (await Build.content(alice))[0][2] == longest
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.apply_patch(
                Build.ops(
                    "g", graph_messages_pb2.PatchOperation(add=Build.triple("b", "p", Build.literal(longest + "x")))
                )
            )
        assert str(e.value) == (
            "invalid ApplyPatchRequest: patch.operations.add.object.literal.lexical: must be at most 65536 characters"
        )


@pytest.mark.idempotency
class TestIdempotency:
    """A key per (organization, user, RPC): same request replays, another request is refused."""

    async def test_a_replay_returns_the_stored_result_and_applies_nothing(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        request = Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True, idempotency_key="k" * 20)
        first = await alice.apply_patch(request)
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "c")))
        again = await alice.apply_patch(request)
        assert (again.idempotent_replay, first.idempotent_replay) == (True, False)
        again.idempotent_replay = False
        assert again == first
        assert (await Build.get(alice)).graph.version == 2
        assert Build.logged(caplog, "GRAPH-IDEMPOTENCY-ORG") == [
            "[VALIDATE GRAPH-IDEMPOTENCY-ORG] ApplyPatch replay served under its organization"
        ]

    async def test_a_key_reused_for_another_request_is_refused(self, alice) -> None:
        await alice.apply_patch(
            Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True, idempotency_key="k" * 20)
        )
        with pytest.raises(IdempotencyKeyReusedError) as e:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "OTHER"), idempotency_key="k" * 20))
        assert e.value.reason_name == "IDEMPOTENCY_KEY_REUSED"
        assert await Build.content(alice) == [[EX + "a", EX + "p", EX + "b"]]

    async def test_a_key_belongs_to_one_user_in_one_organization(self, db, alice, bob) -> None:
        key = "k" * 16
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True, idempotency_key=key))
        theirs = await bob.apply_patch(
            Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True, idempotency_key=key)
        )
        elsewhere = await make(db, "alice", "other").apply_patch(
            Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True, idempotency_key=key)
        )
        assert (theirs.idempotent_replay, theirs.created, elsewhere.idempotent_replay, elsewhere.created) == (
            False,
            True,
            False,
            True,
        )

    async def test_a_refused_write_does_not_record_its_key(self, alice) -> None:
        await Build.create(alice)
        with pytest.raises(VersionConflictError) as e:
            await alice.apply_patch(
                Build.patch("g", USERS, ("a", "p", "b"), expected_version=9, idempotency_key="k" * 20)
            )
        assert (e.value.expected_version, e.value.actual_version) == (9, 1)
        fixed = await alice.apply_patch(
            Build.patch("g", USERS, ("a", "p", "b"), expected_version=1, idempotency_key="k" * 20)
        )
        assert (fixed.idempotent_replay, fixed.graph.version) == (False, 2)

    async def test_without_a_key_every_call_is_new_and_the_request_is_untouched(self, alice) -> None:
        request = graph_dto_pb2.CreateGraphRequest(ref=Build.ref(), schema_mode=graph_enums_pb2.OPEN)
        await alice.create_graph(request)
        assert request == graph_dto_pb2.CreateGraphRequest(ref=Build.ref(), schema_mode=graph_enums_pb2.OPEN)
        with pytest.raises(GraphAlreadyExistsError) as e:
            await alice.create_graph(request)
        assert e.value.reason_name == "GRAPH_ALREADY_EXISTS"

    async def test_a_create_replays_with_the_callers_key(self, alice) -> None:
        request = graph_dto_pb2.CreateGraphRequest(
            ref=Build.ref(), schema_mode=graph_enums_pb2.OPEN, idempotency_key="k" * 20
        )
        first = await alice.create_graph(request)
        again = await alice.create_graph(request)
        assert (again.idempotent_replay, again.graph.graph_uid, first.idempotent_replay) == (
            True,
            first.graph.graph_uid,
            False,
        )


@pytest.mark.contract
class TestApplyBatch:
    """ApplyBatch: 2 to 16 graphs committed together under one commit_id, all or nothing."""

    async def _two(self, g: GraphStrategy) -> None:
        await Build.create(g, "a")
        await Build.create(g, "b")

    def _batch(
        self, *items: tuple[str, tuple[str, str, str], int | None], **kw: Any
    ) -> graph_dto_pb2.ApplyBatchRequest:
        request = graph_dto_pb2.ApplyBatchRequest(**kw)
        for graph_id, triple, expected in items:
            item = request.items.add(ref=Build.ref(graph_id), patch=Build.add(triple))
            if expected is not None:
                item.expected_version = expected
        return request

    async def test_a_commit_shares_one_commit_id(self, alice) -> None:
        await self._two(alice)
        result = await alice.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 1)))
        assert [(r.graph.ref.graph_id, r.graph.version, r.triples_added) for r in result.results] == [
            ("a", 2, 1),
            ("b", 2, 1),
        ]
        assert [r.version.commit_id for r in result.results] == [result.commit_id, result.commit_id]
        assert result.idempotent_replay is False
        assert await Build.content(alice, "b") == [[EX + "x", EX + "p", EX + "2"]]

    async def test_a_conflict_on_one_item_writes_nothing(self, alice) -> None:
        await self._two(alice)
        with pytest.raises(VersionConflictError) as e:
            await alice.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 5)))
        assert (e.value.reason_name, e.value.batch_item_index, e.value.expected_version, e.value.actual_version) == (
            "VERSION_CONFLICT",
            1,
            5,
            1,
        )
        for name in "ab":
            assert ((await Build.get(alice, name)).graph.version, await Build.content(alice, name)) == (1, [])

    async def test_identical_refs_break_the_request_rules(self, alice) -> None:
        await self._two(alice)
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("a", ("x", "p", "2"), 1)))
        assert str(e.value) == (
            "invalid ApplyBatchRequest: apply_batch.distinct_graphs: a graph may appear only once in a batch"
        )

    async def test_two_refs_naming_one_graph_are_a_duplicate(self, alice) -> None:
        by_setup = graph_messages_pb2.GraphRef(scope=SETUP_VERSIONS, graph_id="kb", setup_id="setups:s1")
        by_version = graph_messages_pb2.GraphRef(
            scope=SETUP_VERSIONS, graph_id="kb", setup_version_id="setup_versions:sv-0000000001"
        )
        await Build.create(alice, "kb", SETUP_VERSIONS)
        items = [
            graph_dto_pb2.BatchItem(ref=ref, patch=Build.add(("x", "p", "1")), expected_version=1)
            for ref in (by_setup, by_version)
        ]
        with pytest.raises(BatchError) as e:
            await alice.apply_batch(graph_dto_pb2.ApplyBatchRequest(items=items))
        assert (e.value.reason_name, e.value.batch_item_index) == ("BATCH_DUPLICATE_GRAPH", 1)
        assert (await Build.get(alice, "kb", SETUP_VERSIONS)).graph.version == 1

    async def test_a_missing_graph_names_its_item(self, alice) -> None:
        await Build.create(alice, "a")
        with pytest.raises(GraphNotFoundError) as e:
            await alice.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("zzz", ("x", "p", "2"), 1)))
        assert (e.value.reason_name, e.value.batch_item_index, e.value.ref) == ("GRAPH_NOT_FOUND", 1, Build.ref("zzz"))
        assert (await Build.get(alice, "a")).graph.version == 1

    async def test_the_operation_cap_counts_the_whole_batch(self, db) -> None:
        g = make(db, limits=Seed.limits(max_operations_per_patch=1))
        await self._two(g)
        with pytest.raises(QuotaExceededError) as e:
            await g.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 1)))
        assert e.value.reason_name == "PATCH_TOO_LARGE"
        assert [(await Build.get(g, n)).graph.version for n in "ab"] == [1, 1]

    @pytest.mark.parametrize(
        ("count", "refusal"),
        [
            (1, "invalid ApplyBatchRequest: items: must contain at least 2 item(s)"),
            (2, ""),
            (16, ""),
            (17, "invalid ApplyBatchRequest: items: must contain no more than 16 item(s)"),
        ],
    )
    async def test_a_batch_holds_2_to_16_items(self, alice, count, refusal) -> None:
        names = [f"g{i:02}" for i in range(count)]
        for name in names:
            await Build.create(alice, name)
        request = self._batch(*[(n, ("x", "p", "1"), 1) for n in names])
        if not refusal:
            result = await alice.apply_batch(request)
            assert [(r.graph.ref.graph_id, r.graph.version) for r in result.results] == [(n, 2) for n in names]
            return
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.apply_batch(request)
        assert str(e.value) == refusal

    async def test_a_batch_replays_with_its_key(self, alice) -> None:
        await self._two(alice)
        request = self._batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 1), idempotency_key="b" * 20)
        first = await alice.apply_batch(request)
        again = await alice.apply_batch(request)
        assert (again.idempotent_replay, again.commit_id) == (True, first.commit_id)
        assert [(await Build.get(alice, n)).graph.version for n in "ab"] == [2, 2]

    async def test_a_dry_run_batch_commits_nothing(self, alice) -> None:
        await self._two(alice)
        result = await alice.apply_batch(
            self._batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 1), dry_run=True)
        )
        assert (result.commit_id, [r.dry_run for r in result.results], [r.next_version for r in result.results]) == (
            "",
            [True, True],
            [2, 2],
        )
        assert [(await Build.get(alice, n)).graph.version for n in "ab"] == [1, 1]


@pytest.mark.contract
class TestGates:
    """Call gates, registered gate sets and their verdict receipts."""

    async def test_a_failing_call_gate_blocks_and_reports_its_rows(self, alice) -> None:
        await Build.create(alice)
        with pytest.raises(GateViolationError) as e:
            await alice.apply_patch(
                Build.patch("g", USERS, ("ok", "p", "x"), ("a", "bad", "x"), call_gates=[Build.gate()])
            )
        report = e.value.gate_report
        (verdict,) = report.verdicts
        assert (e.value.reason_name, report.passed) == ("GATE_VIOLATION", False)
        assert (verdict.gate_id, verdict.status, verdict.row_count) == ("NO-BAD", graph_enums_pb2.FAIL, 1)
        assert [dict(r) for r in verdict.rows] == [{"s": f"<{EX}a>"}]
        assert (await Build.get(alice)).graph.triple_count == 0

    async def test_a_dry_run_returns_the_failing_report_and_writes_nothing(self, alice) -> None:
        await Build.create(alice)
        dry = await alice.apply_patch(
            Build.patch("g", USERS, ("a", "bad", "x"), call_gates=[Build.gate()], dry_run=True)
        )
        (verdict,) = dry.gate_report.verdicts
        assert (dry.dry_run, dry.gate_report.passed, dry.next_version, dry.HasField("version")) == (True, False, 2, False)
        assert (verdict.gate_id, verdict.status, verdict.row_count) == ("NO-BAD", graph_enums_pb2.FAIL, 1)
        assert ((await Build.get(alice)).graph.version, (await Build.get(alice)).graph.triple_count) == (1, 0)

    async def test_gate_rows_render_numbers_as_n_triples_strings(self, alice) -> None:
        xsd = "http://www.w3.org/2001/XMLSchema#"
        await alice.apply_patch(
            Build.ops(
                "g",
                *Build.add(("a", "n", 1234567890123456789), ("b", "n", -40)).operations,
                graph_messages_pb2.PatchOperation(add=Build.triple("c", "n", Build.literal("0.1", xsd + "decimal"))),
                create_if_missing=True,
                schema_mode=graph_enums_pb2.OPEN,
            )
        )
        count = Build.gate("NUMBERS", f"SELECT ?s ?n WHERE {{ GRAPH {{{{data}}}} {{ ?s <{EX}n> ?n }} }} ORDER BY ?s")
        audit = await alice.validate(
            graph_dto_pb2.ValidateRequest(ref=Build.ref(), whole_graph=True, call_gates=[count])
        )
        rows = audit.report.verdicts[0].rows
        assert [{k: v.WhichOneof("kind") for k, v in r.fields.items()} for r in rows] == [
            {"s": "string_value", "n": "string_value"}
        ] * 3
        assert [dict(r) for r in rows] == [
            {"s": f"<{EX}a>", "n": f'"1234567890123456789"^^<{xsd}integer>'},
            {"s": f"<{EX}b>", "n": f'"-40"^^<{xsd}integer>'},
            {"s": f"<{EX}c>", "n": f'"0.1"^^<{xsd}decimal>'},
        ]

    async def test_a_passing_gate_is_in_the_receipt(self, alice) -> None:
        await Build.create(alice)
        written = await alice.apply_patch(Build.patch("g", USERS, ("a", "ok", "x"), call_gates=[Build.gate()]))
        assert (written.gate_report.passed, [(v.gate_id, v.status) for v in written.gate_report.verdicts]) == (
            True,
            [("NO-BAD", graph_enums_pb2.PASS)],
        )
        receipt = (await Build.get(alice, include_gate_report=True)).last_gate_report
        assert receipt == written.gate_report

    async def test_a_warning_gate_fails_without_blocking(self, alice) -> None:
        await Build.create(alice)
        written = await alice.apply_patch(
            Build.patch("g", USERS, ("a", "bad", "x"), call_gates=[Build.gate(severity=graph_enums_pb2.WARNING)])
        )
        assert (written.gate_report.passed, written.gate_report.verdicts[0].status, written.graph.triple_count) == (
            True,
            graph_enums_pb2.FAIL,
            1,
        )

    @pytest.mark.parametrize(
        ("pass_when", "ask", "fails", "passes"),
        [
            (
                graph_enums_pb2.ASK_FALSE,
                f"ASK {{ GRAPH {{{{data}}}} {{ ?s <{EX}bad> ?o }} }}",
                ("a", "bad", "x"),
                ("a", "fine", "x"),
            ),
            (
                graph_enums_pb2.ASK_TRUE,
                f"ASK {{ GRAPH {{{{data}}}} {{ ?s <{EX}good> ?o }} }}",
                ("a", "other", "x"),
                ("a", "good", "x"),
            ),
        ],
        ids=["ask-false", "ask-true"],
    )
    async def test_the_ask_pass_rules(self, alice, pass_when, ask, fails, passes) -> None:
        await Build.create(alice)
        gate = Build.gate("ASK-G", ask, pass_when)
        with pytest.raises(GateViolationError) as e:
            await alice.apply_patch(Build.patch("g", USERS, fails, call_gates=[gate]))
        assert [(v.gate_id, v.status) for v in e.value.gate_report.verdicts] == [("ASK-G", graph_enums_pb2.FAIL)]
        assert (await alice.apply_patch(Build.patch("g", USERS, passes, call_gates=[gate]))).gate_report.passed is True

    async def test_a_local_gate_checks_the_touched_subjects_only(self, alice) -> None:
        await Build.create(alice)
        local = Build.gate("LOCAL-G", f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}bad> ?o }} }}")
        await alice.apply_patch(Build.patch("g", USERS, ("old", "bad", "x")))
        written = await alice.apply_patch(Build.patch("g", USERS, ("new", "ok", "x"), call_gates=[local]))
        (verdict,) = written.gate_report.verdicts
        assert (verdict.delta_only, verdict.status) == (True, graph_enums_pb2.PASS)
        with pytest.raises(GateViolationError) as e:
            await alice.apply_patch(Build.patch("g", USERS, ("new2", "bad", "x"), call_gates=[local]))
        assert [dict(r) for r in e.value.gate_report.verdicts[0].rows] == [{"focus": f"<{EX}new2>"}]

    async def test_a_gate_that_errors_fails_closed(self, alice, db) -> None:
        await Build.create(alice)
        ticks = itertools.count()
        db.clock = lambda: float(next(ticks))
        broken = Build.gate("BROKEN", budget_ms=1)
        with pytest.raises(GateViolationError) as e:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "x"), call_gates=[broken]))
        assert (e.value.gate_report.passed, e.value.gate_report.verdicts[0].status) == (
            False,
            graph_enums_pb2.GATE_ERROR,
        )
        assert (await Build.get(alice)).graph.triple_count == 0

    async def test_a_registered_set_binds_to_the_graph_and_is_listed(self, alice) -> None:
        focused = Build.gate(sparql=f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}bad> ?o }} }}")
        registered = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[focused]))
        await Build.create(alice, gate_set_sha256=registered.gate_set_sha256)
        assert (await Build.get(alice)).graph.gate_set_sha256 == registered.gate_set_sha256
        with pytest.raises(GateViolationError) as e:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "bad", "x")))
        (verdict,) = e.value.gate_report.verdicts
        listed = await alice.list_gates(graph_dto_pb2.ListGatesRequest(graph=Build.ref()))
        assert [(g.gate_id, g.sparql_sha256) for g in listed.gates] == [("NO-BAD", verdict.sparql_sha256)]
        by_sha = await alice.list_gates(graph_dto_pb2.ListGatesRequest(sparql_sha256s=[verdict.sparql_sha256]))
        assert [g.gate_id for g in by_sha.gates] == ["NO-BAD"]

    async def test_a_call_gate_cannot_reuse_a_bound_gate_id(self, alice) -> None:
        registered = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Build.gate()]))
        await Build.create(alice, gate_set_sha256=registered.gate_set_sha256)
        with pytest.raises(DefinitionInvalidError) as e:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "x"), call_gates=[Build.gate()]))
        assert e.value.reason_name == "GATE_DEFINITION_INVALID"
        assert (await Build.get(alice)).graph.version == 1

    @pytest.mark.parametrize(
        "bad",
        [
            Build.gate("SYNTAX", "SELEC nope"),
            Build.gate("FORM", "ASK { ?s ?p ?o }", graph_enums_pb2.EMPTY),
            Build.gate("SERVICE", "SELECT ?s WHERE { SERVICE <http://x/> { ?s ?p ?o } }"),
            Build.gate("UNFOCUSED-PATH", f"SELECT ?n WHERE {{ ?n <{EX}p>+ ?n }}", scope_class=graph_enums_pb2.PATH),
            Build.gate("UNFOCUSED-LOCAL", f"SELECT ?s WHERE {{ ?s <{EX}bad> ?o }}", scope_class=graph_enums_pb2.LOCAL),
        ],
        ids=["syntax", "form", "service", "unfocused-path", "unfocused-local"],
    )
    async def test_an_invalid_definition_is_refused_at_registration(self, alice, bad) -> None:
        with pytest.raises(DefinitionInvalidError) as e:
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Build.gate("FINE"), bad]))
        assert e.value.reason_name == "GATE_DEFINITION_INVALID"

    async def test_a_local_or_path_gate_must_bind_its_focus(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        unfocused = Build.gate("CYCLE", f"SELECT ?n WHERE {{ ?n <{EX}p>+ ?n }}", scope_class=graph_enums_pb2.PATH)
        with pytest.raises(DefinitionInvalidError) as e:
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[unfocused]))
        assert e.value.message == "CYCLE: a PATH gate binds $focus to the node it checks"
        assert Build.logged(caplog, "GRAPH-GATE-FOCUS-REQUIRED") == [
            "[VALIDATE GRAPH-GATE-FOCUS-REQUIRED] PATH gate CYCLE refused: no $focus"
        ]
        focused = Build.gate(
            "CYCLE", f"SELECT ?focus WHERE {{ ?focus <{EX}p>+ ?focus }}", scope_class=graph_enums_pb2.PATH
        )
        global_gate = Build.gate(scope_class=graph_enums_pb2.GLOBAL)
        one = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[focused]))
        two = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[global_gate]))
        assert one.gate_set_sha256 != two.gate_set_sha256


@pytest.mark.contract
class TestValidate:
    """Validate: a patch gives WOULD_PASS / WOULD_FAIL, a whole-graph audit AUDIT_PASS / AUDIT_FAIL; nothing written."""

    async def test_a_patch_is_judged_without_being_written(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "bad", "x"), create_if_missing=True))
        would_fail = await alice.validate(
            graph_dto_pb2.ValidateRequest(
                ref=Build.ref(), patch=Build.add(("b", "bad", "y")), call_gates=[Build.gate()]
            )
        )
        assert (would_fail.verdict, would_fail.graph_version, would_fail.next_version) == (
            graph_enums_pb2.WOULD_FAIL,
            1,
            2,
        )
        local = Build.gate("LOCAL-G", f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}bad> ?o }} }}")
        would_pass = await alice.validate(
            graph_dto_pb2.ValidateRequest(ref=Build.ref(), patch=Build.add(("b", "ok", "y")), call_gates=[local])
        )
        assert would_pass.verdict == graph_enums_pb2.WOULD_PASS
        assert (await Build.get(alice)).graph.version == 1
        assert await Build.content(alice) == [[EX + "a", EX + "bad", EX + "x"]]

    async def test_an_audit_judges_the_whole_graph(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "bad", "x"), create_if_missing=True))
        audit = await alice.validate(
            graph_dto_pb2.ValidateRequest(ref=Build.ref(), whole_graph=True, call_gates=[Build.gate()])
        )
        assert (audit.verdict, [dict(r) for r in audit.report.verdicts[0].rows]) == (
            graph_enums_pb2.AUDIT_FAIL,
            [{"s": f"<{EX}a>"}],
        )
        only = await alice.validate(
            graph_dto_pb2.ValidateRequest(
                ref=Build.ref(), whole_graph=True, call_gates=[Build.gate()], gate_ids=["OTHER"]
            )
        )
        assert (only.verdict, list(only.report.verdicts)) == (graph_enums_pb2.AUDIT_PASS, [])


@pytest.mark.contract
class TestGraphRules:
    """SetGraphRules: rights, CAS, an audit of the new rules (NON-EMPTY aside), then a RULES version."""

    async def test_an_audit_refuses_rules_the_content_breaks(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await alice.apply_patch(Build.patch("g", USERS, ("a", "bad", "x"), create_if_missing=True))
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Build.gate()]))).gate_set_sha256
        with pytest.raises(GateViolationError) as e:
            await alice.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), gate_set_sha256=sha, expected_version=1)
            )
        assert (
            e.value.reason_name,
            [v.gate_id for v in e.value.gate_report.verdicts if v.status == graph_enums_pb2.FAIL],
        ) == (
            "GATE_VIOLATION",
            ["NO-BAD"],
        )
        assert Build.logged(caplog, "GRAPH-RULES-NO-NON-EMPTY") == [
            "[VALIDATE GRAPH-RULES-NO-NON-EMPTY] SetGraphRules audit runs without NON-EMPTY"
        ]
        await alice.apply_patch(Build.ops("g", Build.remove("a", "bad", "x"), expected_version=1))
        bound = await alice.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), gate_set_sha256=sha, expected_version=2)
        )
        assert (bound.version.kind, bound.graph.version, bound.graph.gate_set_sha256) == (graph_enums_pb2.RULES, 3, sha)
        cleared = await alice.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), clear_gate_set=True, expected_version=3)
        )
        assert (cleared.graph.HasField("gate_set_sha256"), cleared.graph.version) == (False, 4)

    async def test_a_stale_version_refuses_the_rules(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "x"), create_if_missing=True))
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Build.gate()]))).gate_set_sha256
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "y")))
        with pytest.raises(VersionConflictError) as e:
            await alice.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), gate_set_sha256=sha, expected_version=1)
            )
        assert (e.value.expected_version, e.value.actual_version) == (1, 2)
        assert (await Build.get(alice)).graph.HasField("gate_set_sha256") is False

    async def test_the_rules_of_an_empty_strict_graph_change(self, alice) -> None:
        onto = await Build.pin(alice)
        await Build.create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=onto)
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Build.gate()]))).gate_set_sha256
        ruled = await alice.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), gate_set_sha256=sha, expected_version=1)
        )
        assert (ruled.version.kind, ruled.graph.version, ruled.gate_report.passed) == (graph_enums_pb2.RULES, 2, True)
        assert "NON-EMPTY" not in [v.gate_id for v in ruled.gate_report.verdicts]

    async def test_an_ontology_on_an_open_graph_is_a_mode_mismatch(self, alice) -> None:
        sha = await Build.pin(alice)
        await Build.create(alice)
        with pytest.raises(OntologyError) as e:
            await alice.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), ontology_sha256=sha, expected_version=1)
            )
        assert e.value.reason_name == "SCHEMA_MODE_MISMATCH"
        assert (await Build.get(alice)).graph.HasField("ontology_sha256") is False

    async def test_an_unpinned_ontology_or_unregistered_set_is_refused(self, alice) -> None:
        onto = await Build.pin(alice)
        await Build.create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=onto)
        with pytest.raises(OntologyError) as missing:
            await alice.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), ontology_sha256="c" * 64, expected_version=1)
            )
        assert missing.value.reason_name == "ONTOLOGY_NOT_PINNED"
        with pytest.raises(DefinitionInvalidError) as unknown:
            await alice.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), gate_set_sha256="d" * 64, expected_version=1)
            )
        assert unknown.value.reason_name == "GATE_DEFINITION_INVALID"
        assert (await Build.get(alice)).graph.version == 1

    async def test_a_strict_graph_lists_its_acyclic_gates_last(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        onto = await Build.pin(
            alice,
            f"<{EX}dependsOn> {Seed.RDF_TYPE} <http://www.w3.org/2002/07/owl#ObjectProperty> .\n"
            f"<{EX}dependsOn> {Seed.RDF_TYPE} <kin://kg/AcyclicProperty> .\n",
        )
        await Build.create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=onto)
        listed = await alice.list_gates(graph_dto_pb2.ListGatesRequest(graph=Build.ref()))
        assert [(g.gate_id, g.builtin) for g in listed.gates][-1] == ("ACYCLIC:dependsOn", True)
        assert [g.gate_id for g in listed.gates if g.gate_id.startswith("ACYCLIC:")] == ["ACYCLIC:dependsOn"]
        assert Build.logged(caplog, "GRAPH-LIST-ACYCLIC") == [
            "[VALIDATE GRAPH-LIST-ACYCLIC] graph g lists its ontology acyclic gates"
        ]
        generic = await alice.list_gates(
            graph_dto_pb2.ListGatesRequest(include_builtins=True, schema_mode=graph_enums_pb2.STRICT)
        )
        assert [g.gate_id for g in generic.gates] == [
            "CARDINALITY",
            "CLOSED-VOCAB",
            "FUNCTIONAL",
            "IRI-NO-SLASH",
            "NON-EMPTY",
            "RANGE",
            "SCHEMA-DOMAIN",
            "SCHEMA-FROZEN",
        ]


@pytest.mark.lifecycle
class TestHistory:
    """ListVersions, DiffVersions, RestoreVersion, Snapshot and the retention window."""

    async def test_versions_are_listed_newest_first_with_their_provenance(self, alice) -> None:
        await Seed.three_versions(alice)
        page = await alice.list_versions(
            graph_dto_pb2.ListVersionsRequest(
                ref=Build.ref(), include_receipts=True, pagination=pagination_pb2.PaginationRequest(limit=10)
            )
        )
        assert [
            (v.version, v.kind, v.triples_added, v.triples_removed, v.triple_count_after) for v in page.versions
        ] == [
            (3, graph_enums_pb2.PATCH, 0, 1, 1),
            (2, graph_enums_pb2.PATCH, 1, 0, 2),
            (1, graph_enums_pb2.CREATE, 1, 0, 1),
        ]
        assert {(v.author_user_id, v.mission_id, v.author_role) for v in page.versions} == {
            ("users:alice", "missions:m1", common_enums_pb2.ORG_MEMBER)
        }
        assert (page.oldest_restorable_version, page.pagination.total_count) == (1, 3)

    async def test_versions_page_with_a_short_last_page(self, alice) -> None:
        await Seed.three_versions(alice)
        last = await alice.list_versions(
            graph_dto_pb2.ListVersionsRequest(
                ref=Build.ref(), pagination=pagination_pb2.PaginationRequest(limit=2, offset=2)
            )
        )
        assert ([v.version for v in last.versions], last.pagination.total_pages) == ([1], 2)

    async def test_receipts_need_a_page_of_at_most_10(self, alice) -> None:
        await Seed.three_versions(alice)
        request = graph_dto_pb2.ListVersionsRequest(
            ref=Build.ref(), include_receipts=True, pagination=pagination_pb2.PaginationRequest(limit=11)
        )
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.list_versions(request)
        assert str(e.value) == (
            "invalid ListVersionsRequest: list_versions_request.receipts_page_size: "
            "with include_receipts, pagination.limit must be set and at most 10"
        )
        request.pagination.limit = 10
        assert [v.version for v in (await alice.list_versions(request)).versions] == [3, 2, 1]

    async def test_a_diff_nets_the_changes_between_two_versions(self, alice) -> None:
        await Seed.three_versions(alice)
        frames = await Build.frames(
            alice.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=1, to_version=3))
        )
        assert [f.WhichOneof("frame") for f in frames] == ["header", "page", "trailer"]
        assert ([t.object.iri for t in frames[1].page.added], [t.object.iri for t in frames[1].page.removed]) == (
            [EX + "2"],
            [EX + "1"],
        )
        trailer = frames[2].trailer
        assert (trailer.versions_merged, trailer.added_count, trailer.removed_count) == (2, 1, 1)
        from_empty = await Build.frames(
            alice.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=0, to_version=2))
        )
        assert sorted(t.object.iri for t in from_empty[1].page.added) == [EX + "1", EX + "2"]
        assert (from_empty[-1].trailer.added_count, from_empty[-1].trailer.versions_merged) == (2, 2)

    async def test_a_diff_to_an_unreached_version_conflicts(self, alice) -> None:
        await Seed.three_versions(alice)
        with pytest.raises(VersionConflictError) as e:
            await Build.frames(
                alice.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=1, to_version=4))
            )
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 4, 3)
        with pytest.raises(GraphInvalidRequestError) as invalid:
            await Build.frames(
                alice.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=3, to_version=3))
            )
        assert str(invalid.value) == (
            "invalid DiffVersionsRequest: diff_versions.order: from_version must be lower than to_version"
        )

    async def test_a_restore_mints_a_restore_version(self, alice) -> None:
        await Seed.three_versions(alice)
        restored = await alice.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=1, expected_version=3)
        )
        assert (restored.version.kind, restored.graph.version, restored.triples_added, restored.triples_removed) == (
            graph_enums_pb2.RESTORE,
            4,
            1,
            1,
        )
        assert await Build.content(alice) == [[EX + "a", EX + "p", EX + "1"]]
        with pytest.raises(VersionConflictError) as stale:
            await alice.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=1, expected_version=3)
            )
        assert (stale.value.expected_version, stale.value.actual_version) == (3, 4)

    async def test_a_restore_to_an_unreached_version_conflicts(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Seed.three_versions(alice)
        with pytest.raises(VersionConflictError) as e:
            await alice.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=4, expected_version=3)
            )
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 4, 3)
        assert Build.logged(caplog, "GRAPH-VERSION-AHEAD-CONFLICT") == [
            "[VALIDATE GRAPH-VERSION-AHEAD-CONFLICT] version 4 asked, head is 3"
        ]
        assert (await Build.get(alice)).graph.version == 3

    async def test_restoring_the_head_changes_nothing(self, alice) -> None:
        await Seed.three_versions(alice)
        same = await alice.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=3, expected_version=3)
        )
        assert (same.unchanged, same.graph.version, same.HasField("version")) == (True, 3, False)

    async def test_a_snapshot_flags_the_head_without_a_version(self, alice) -> None:
        await Seed.three_versions(alice)
        snap = await alice.snapshot(graph_dto_pb2.SnapshotRequest(ref=Build.ref(), label="étape 3"))
        assert (snap.version.version, snap.version.snapshot, snap.version.label) == (3, True, "étape 3")
        assert snap.snapshot_id.startswith("snapshot:")
        only = await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref(), snapshots_only=True))
        assert [(v.version, v.label) for v in only.versions] == [(3, "étape 3")]
        assert (await Build.get(alice)).graph.version == 3

    async def test_a_snapshot_to_the_filesystem_is_unsupported_locally(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Seed.three_versions(alice)
        with pytest.raises(GraphUnsupportedError) as e:
            await alice.snapshot(graph_dto_pb2.SnapshotRequest(ref=Build.ref(), export_to_filesystem=True))
        assert str(e.value) == "DefaultGraph has no Filesystem"
        assert Build.logged(caplog, "GRAPH-UNSUPPORTED-TYPED") == [
            "[VALIDATE GRAPH-UNSUPPORTED-TYPED] DefaultGraph has no Filesystem"
        ]
        assert [
            v.snapshot for v in (await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref()))).versions
        ] == [False] * 3

    async def test_every_version_stays_restorable_past_versions_retained(self, db, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        g = make(db, limits=Seed.limits(versions_retained=2))
        await Seed.three_versions(g)
        page = await g.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref()))
        assert page.oldest_restorable_version == 1
        restored = await g.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=1, expected_version=3)
        )
        assert (restored.graph.version, restored.graph.triple_count) == (4, 1)
        assert Build.logged(caplog, "GRAPH-VERSIONS-KEPT") == [
            f"[VALIDATE GRAPH-VERSIONS-KEPT] version 1 read, 2 versions behind the head of {next(iter(db.by_uid))}"
        ]


@pytest.mark.contract
class TestOntologies:
    """PinOntology is content-addressed per organization; GetOntology serves what was pinned."""

    async def test_a_pin_is_content_addressed(self, alice) -> None:
        sha = await Build.pin(alice)
        doc = (
            f"<{EX}Thing> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://www.w3.org/2002/07/owl#Class> .\n"
            f"<{EX}knows> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://www.w3.org/2002/07/owl#ObjectProperty> ."
        )
        again = await alice.pin_ontology(
            graph_dto_pb2.PinOntologyRequest(
                expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=doc.encode()
            )
        )
        assert (again.already_pinned, again.ontology.sha256, again.ontology.triple_count) == (True, sha, 2)
        served = await alice.get_ontology(
            graph_dto_pb2.GetOntologyRequest(sha256=sha, include_content=True, format=graph_enums_pb2.N_TRIPLES)
        )
        assert served.content.decode().strip() == doc

    async def test_a_pin_is_per_organization(self, alice, mallory) -> None:
        sha = await Build.pin(alice)
        with pytest.raises(OntologyError) as e:
            await mallory.get_ontology(graph_dto_pb2.GetOntologyRequest(sha256=sha))
        assert e.value.reason_name == "ONTOLOGY_NOT_PINNED"
        assert (await Build.pin(mallory)) == sha

    async def test_a_hash_mismatch_is_refused_with_the_real_hash(self, alice) -> None:
        content = f"<{EX}a> <{EX}b> <{EX}c> .".encode()
        with pytest.raises(OntologyError) as e:
            await alice.pin_ontology(
                graph_dto_pb2.PinOntologyRequest(
                    expected_sha256="0" * 64, format=graph_enums_pb2.N_TRIPLES, content=content
                )
            )
        assert e.value.reason_name == "ONTOLOGY_MISMATCH"

    async def test_an_unparsable_document_is_an_rdf_parse_error(self, alice) -> None:
        with pytest.raises(RdfDocumentError) as e:
            await alice.pin_ontology(
                graph_dto_pb2.PinOntologyRequest(
                    expected_sha256="0" * 64, format=graph_enums_pb2.TURTLE, content=b"not rdf ((("
                )
            )
        assert e.value.reason_name == "RDF_PARSE"

    async def test_an_ontology_without_a_class_or_a_property_is_refused(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        doc = f'<{EX}Thing> <http://www.w3.org/2000/01/rdf-schema#label> "thing" .'.encode()
        sha = GraphCanonicalizer.digest({q.triple for q in ox.parse(doc, format=ox.RdfFormat.N_TRIPLES)})
        with pytest.raises(DefinitionInvalidError) as e:
            await alice.pin_ontology(
                graph_dto_pb2.PinOntologyRequest(expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=doc)
            )
        missing = (
            "no class is declared (owl:Class); no property is declared (owl:ObjectProperty / owl:DatatypeProperty)"
        )
        assert (e.value.reason_name, e.value.message.removeprefix("ONTOLOGY_PROFILE_VIOLATION: ")) == (
            "ONTOLOGY_PROFILE_VIOLATION",
            missing,
        )
        assert Build.logged(caplog, "GRAPH-ONTOLOGY-CLASS-AND-PROPERTY") == [
            f"[VALIDATE GRAPH-ONTOLOGY-CLASS-AND-PROPERTY] ontology {sha} refused: {missing}"
        ]

    async def test_an_ontology_outside_the_strict_profile_is_refused(self, alice) -> None:
        extra = f"<{EX}Thing> <http://www.w3.org/2002/07/owl#equivalentClass> <{EX}Other> .\n"
        with pytest.raises(DefinitionInvalidError) as e:
            await Build.pin(alice, extra)
        assert e.value.reason_name == "ONTOLOGY_PROFILE_VIOLATION"
        assert e.value.message.removeprefix("ONTOLOGY_PROFILE_VIOLATION: ") == (
            "predicate <http://www.w3.org/2002/07/owl#equivalentClass> is outside the strict profile"
        )


@pytest.mark.wire
class TestWireShapes:
    """Server-minted ids follow the prefixes the proto rules require."""

    async def test_a_write_result_carries_a_graph_patch_id(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        written = await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True))
        assert written.version.patch_id.startswith("graph_patch:")
        Build.valid(written)
        assert Build.logged(caplog, "GRAPH-MINTED-ID-PREFIX") == [
            f"[VALIDATE GRAPH-MINTED-ID-PREFIX] version 1 minted as {written.version.patch_id}, commit none"
        ]

    async def test_a_commit_id_is_a_graph_commit_id(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Build.create(alice, "a")
        await Build.create(alice, "b")
        result = await alice.apply_batch(
            graph_dto_pb2.ApplyBatchRequest(
                items=[graph_dto_pb2.BatchItem(ref=Build.ref(n), patch=Build.add(("x", "p", "1"))) for n in ("a", "b")]
            )
        )
        assert result.commit_id.startswith("graph_commit:")
        Build.valid(result)
        assert Build.logged(caplog, "GRAPH-MINTED-ID-PREFIX")[-2:] == [
            f"[VALIDATE GRAPH-MINTED-ID-PREFIX] version 2 minted as {r.version.patch_id}, commit {result.commit_id}"
            for r in result.results
        ]

    async def test_an_ontology_iri_is_urn_dk_onto(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        sha = await Build.pin(alice)
        served = await alice.get_ontology(graph_dto_pb2.GetOntologyRequest(sha256=sha))
        assert served.ontology.ontology_iri == f"urn:dk:onto:{sha}"
        Build.valid(served)
        assert Build.logged(caplog, "GRAPH-ONTO-IRI") == [
            f"[VALIDATE GRAPH-ONTO-IRI] ontology pinned as urn:dk:onto:{sha}"
        ]

    async def test_metadata_responses_pass_the_proto_rules(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True))
        Build.valid(await Build.get(alice, include_acl=True, include_limits=True, include_stats=True))
        Build.valid(
            await alice.list_graphs(graph_dto_pb2.ListGraphsRequest(include_stats=True, pagination={"limit": 5}))
        )
        Build.valid(await alice.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1)))

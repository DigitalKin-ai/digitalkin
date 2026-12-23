"""DefaultGraph refuses a raw version past Number.MAX_SAFE_INTEGER on every request, as the service does."""

import logging
from collections.abc import Callable
from typing import Any

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2
from tests.services.graph.conftest import Build

from digitalkin.services.graph import GraphInvalidRequestError, GraphStrategy, VersionConflictError

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Raw:
    """Requests carrying a version one past the safe range."""

    TOO_BIG = 2**53

    @staticmethod
    def calls() -> list[tuple[str, str, str, Callable[[GraphStrategy, int], Any]]]:
        """``(id, field, holding message, call)`` per version field of the graph requests."""
        ref = Build.ref("g")
        return [
            (
                "apply_patch",
                "expected_version",
                "ApplyPatchRequest",
                lambda g, v: g.apply_patch(
                    Build.patch("g", graph_enums_pb2.USERS, ("a", "p", "1"), expected_version=v)
                ),
            ),
            (
                "drop_graph",
                "expected_version",
                "DropGraphRequest",
                lambda g, v: g.drop_graph(graph_dto_pb2.DropGraphRequest(ref=ref, expected_version=v)),
            ),
            (
                "restore_version.target",
                "target_version",
                "RestoreVersionRequest",
                lambda g, v: g.restore_version(
                    graph_dto_pb2.RestoreVersionRequest(ref=ref, target_version=v, expected_version=1)
                ),
            ),
            (
                "restore_version.expected",
                "expected_version",
                "RestoreVersionRequest",
                lambda g, v: g.restore_version(
                    graph_dto_pb2.RestoreVersionRequest(ref=ref, target_version=1, expected_version=v)
                ),
            ),
            (
                "apply_batch.item",
                "expected_version",
                "BatchItem",
                lambda g, v: g.apply_batch(
                    graph_dto_pb2.ApplyBatchRequest(
                        items=[
                            graph_dto_pb2.BatchItem(
                                ref=Build.ref(i), patch=Build.add(("a", "p", "1")), expected_version=v
                            )
                            for i in ("g", "h")
                        ]
                    )
                ),
            ),
            (
                "export_graph",
                "version",
                "ExportRequest",
                lambda g, v: Build.frames(
                    g.export_graph(graph_dto_pb2.ExportRequest(ref=ref, version=v, format=graph_enums_pb2.N_TRIPLES))
                ),
            ),
            (
                "diff.from",
                "from_version",
                "DiffVersionsRequest",
                lambda g, v: Build.frames(
                    g.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=ref, from_version=v, to_version=v + 1))
                ),
            ),
            (
                "diff.to",
                "to_version",
                "DiffVersionsRequest",
                lambda g, v: Build.frames(
                    g.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=ref, from_version=1, to_version=v))
                ),
            ),
            (
                "query.at_version",
                "at_version",
                "DatasetGraph",
                lambda g, v: Build.frames(
                    g.query(graph_dto_pb2.QueryRequest(sparql="ASK {}", graphs=Build.named("g", at=v)))
                ),
            ),
        ]


@pytest.mark.edge_case
class TestRawVersionBounds:
    """A version field above 2**53 - 1 is INVALID_ARGUMENT whichever request carries it."""

    @pytest.mark.parametrize(("name", "field", "holder", "call"), Raw.calls(), ids=[c[0] for c in Raw.calls()])
    async def test_refused_on_every_version_field(self, name, field, holder, call, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Build.create(alice)
        caplog.clear()
        with pytest.raises(GraphInvalidRequestError, match=f"{field} {Raw.TOO_BIG} is outside 0..2"):
            await call(alice, Raw.TOO_BIG)
        line = f"[VALIDATE GRAPH-VERSION-MAX-SAFE-RAW] {field} {Raw.TOO_BIG} is outside 0..2**53 - 1 (JS safe integers)"
        assert [m for m in caplog.messages if m.startswith("[VALIDATE")] == [f"{line} in {holder}"]
        assert (await Build.get(alice)).graph.version == 1

    async def test_the_max_safe_version_is_a_conflict_not_a_refusal(self, alice) -> None:
        await Build.create(alice)
        with pytest.raises(VersionConflictError) as e:
            await alice.apply_patch(
                Build.patch("g", graph_enums_pb2.USERS, ("a", "p", "1"), expected_version=2**53 - 1)
            )
        assert (e.value.expected_version, e.value.actual_version) == (2**53 - 1, 1)

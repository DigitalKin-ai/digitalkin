"""StorageDb: agno's async db over real storage strategies.

Each behaviour runs over the local ``DefaultStorage`` and over a real ``GrpcStorage`` talking protobuf
to an in-memory storage service (``agno_llm_storage_backend``), so a record is read back the way the
service returns it: through a ``Struct``, in pages of at most 100, with the service's own refusals.
"""

from __future__ import annotations

import asyncio
import copy
import logging
import re
import time
from collections.abc import AsyncIterator  # ruff: ignore[typing-only-standard-library-import]
from typing import Any

import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from agno.compaction.archive import stores_compaction_records
from agno.db.base import AsyncBaseDb, SessionType
from agno.models.message import Message
from agno.models.response import ToolExecution, UserInputField
from agno.run.agent import RunOutput
from agno.run.base import RunStatus
from agno.run.team import TeamRunOutput
from agno.session.agent import AgentSession
from agno.session.team import TeamSession
from pydantic import ValidationError

from digitalkin.community.agno.db import AGNO_STORAGE_CONFIG, AgnoCompaction, AgnoSession, StorageDb
from digitalkin.community.agno.hitl import HITL_STORAGE_CONFIG
from digitalkin.services.storage.default_storage import DefaultStorage
from digitalkin.services.storage.exceptions import StorageServiceError
from tests.community.agno.agno_llm_storage_backend import StorageBackend

pytestmark = [pytest.mark.comp_community]


class _Agno:
    """Builders for what Agno and the HITL adapter hand to the db."""

    @staticmethod
    def run(run_id: str, status: str = "COMPLETED", **fields: Any) -> dict[str, Any]:
        # ``agent_id`` is what AgentSession.from_dict keys on to rebuild a run as a RunOutput.
        return {"run_id": run_id, "agent_id": "a1", "session_id": "s1", "status": status, **fields}

    @staticmethod
    def session(runs: list[dict[str, Any]], session_id: str = "s1", **fields: Any) -> AgentSession:
        # Agno's from_dict pops keys off the run dicts it is given: build from a copy.
        data = {"session_id": session_id, "agent_id": "a1", "runs": copy.deepcopy(runs), **fields}
        session = AgentSession.from_dict(data)
        assert session is not None
        return session

    @staticmethod
    def logged(caplog: pytest.LogCaptureFixture, needle: str) -> list[str]:
        """Messages holding ``needle``; a record caught by two handlers counts once."""
        records = {id(record): record for record in caplog.records}
        return [record.getMessage() for record in records.values() if needle in record.getMessage()]

    @staticmethod
    def skeleton(session_id: str = "s1", **fields: Any) -> dict[str, Any]:
        """The session ``keep_request`` stores when none is stored yet, as ``hitl`` builds it."""
        return {"session_id": session_id, "session_type": "agent", "agent_id": "a1", "runs": [], **fields}

    @staticmethod
    def request(run_id: str = "r1", text: str = "write the poem") -> dict[str, Any]:
        # Stamped as ``hitl`` stamps it: a save keeps the runs in creation order.
        return {
            "run_id": f"{run_id}:request",
            "agent_id": "a1",
            "session_id": "s1",
            "status": "COMPLETED",
            "created_at": int(time.time()),
            "messages": [{"id": f"{run_id}-m", "role": "user", "content": text}],
        }

    @staticmethod
    def tool(index: int, content: Any) -> dict[str, Any]:
        return {"role": "tool", "tool_call_id": f"c{index}", "tool_name": "lookup", "content": content}

    @staticmethod
    async def run_ids(db: StorageDb, session_id: str = "s1") -> list[str]:
        data = await db.get_session(session_id, deserialize=False)
        assert isinstance(data, dict)
        return [run["run_id"] for run in data["runs"]]

    @staticmethod
    async def contents(db: StorageDb) -> dict[str, Any]:
        """Stored message contents of session ``s1``, keyed by tool call id (or role)."""
        data = await db.get_session("s1", deserialize=False)
        assert isinstance(data, dict)
        return {
            message.get("tool_call_id") or message["role"]: message.get("content")
            for run in data["runs"]
            for message in run.get("messages") or []
        }


@pytest.fixture
async def backend() -> AsyncIterator[StorageBackend]:
    yield StorageBackend()
    await StorageBackend.close_all()


@pytest.fixture(params=["default", "grpc"])
async def db(  # ruff: ignore[unused-async] - built in the test's event loop
    request: pytest.FixtureRequest, backend: StorageBackend, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> StorageDb:
    """A StorageDb over each storage strategy: the local one, and the gRPC one over the storage service."""
    if request.param == "grpc":
        return StorageDb(storage=backend.client(dict(AGNO_STORAGE_CONFIG)))
    monkeypatch.chdir(tmp_path)  # DefaultStorage persists to a JSON file in the working directory
    return StorageDb(storage=DefaultStorage("missions:m1", "setups:s1", "setup_versions:v1", dict(AGNO_STORAGE_CONFIG)))


@pytest.fixture
async def wire(backend: StorageBackend) -> StorageDb:  # ruff: ignore[unused-async] - built in the test's event loop
    """A StorageDb over the gRPC strategy only, for what only the storage service does."""
    return StorageDb(storage=backend.client(dict(AGNO_STORAGE_CONFIG)))


@pytest.mark.validation
class TestStorageConfig:
    def test_registers_both_collections(self) -> None:
        assert {"agno_sessions": AgnoSession, "agno_compactions": AgnoCompaction} == AGNO_STORAGE_CONFIG

    def test_shares_no_collection_with_the_hitl_config(self) -> None:
        """A module merges both configs: a shared name would have one model replace the other."""
        assert set(HITL_STORAGE_CONFIG).isdisjoint(AGNO_STORAGE_CONFIG)

    async def test_collections_follow_the_prefix(self, backend: StorageBackend) -> None:
        storage = backend.client({
            "kin_sessions": AgnoSession,
            "kin_compactions": AgnoCompaction,
            **AGNO_STORAGE_CONFIG,
        })
        db = StorageDb(storage=storage, collection_prefix="kin")
        await db.upsert_session(_Agno.session([_Agno.run("r1")]))
        assert await db.upsert_compaction_record("s1", {"summary": "S"})
        assert sorted(collection for _, collection, _ in backend.records) == ["kin_compactions", "kin_sessions"]
        default_prefix = StorageDb(storage=storage)
        assert await default_prefix.get_session("s1") is None
        assert await default_prefix.get_compaction_record("s1") is None


@pytest.mark.parity
class TestSessionRead:
    @pytest.mark.parametrize(
        ("runs_limit", "expected"),
        [
            (None, ["r0", "r1", "r2", "r3", "r4"]),
            (2, ["r3", "r4"]),
            (1, ["r4"]),
            (0, []),  # ``[-0:]`` would return every run
            (5, ["r0", "r1", "r2", "r3", "r4"]),
            (99, ["r0", "r1", "r2", "r3", "r4"]),
        ],
    )
    async def test_runs_limit_keeps_the_most_recent_runs(
        self, db: StorageDb, runs_limit: int | None, expected: list[str]
    ) -> None:
        await db.upsert_session(_Agno.session([_Agno.run(f"r{i}") for i in range(5)]))
        raw = await db.get_session("s1", deserialize=False, runs_limit=runs_limit)
        session = await db.get_session("s1", runs_limit=runs_limit)
        assert isinstance(raw, dict)
        assert [run["run_id"] for run in raw["runs"]] == expected
        assert isinstance(session, AgentSession)
        assert [run.run_id for run in session.runs or []] == expected
        assert await _Agno.run_ids(db) == [f"r{i}" for i in range(5)], "the trim is on the read, not on the record"

    async def test_a_session_never_saved_reads_as_none(self, db: StorageDb) -> None:
        await db.upsert_session(_Agno.session([_Agno.run("r1")], session_id="other"))
        assert await db.get_session("s1") is None
        assert await db.get_session("s1", deserialize=False) is None

    async def test_only_its_owner_reads_a_session_when_a_user_is_given(self, db: StorageDb) -> None:
        for session_id, owner in (("s1", "u1"), ("s2", "u2"), ("s3", None)):
            await db.upsert_session(_Agno.session([], session_id=session_id, user_id=owner))
        readable = {
            (session_id, user_id): await db.get_session(session_id, user_id=user_id) is not None
            for session_id in ("s1", "s2", "s3")
            for user_id in ("u1", "u2", None)
        }
        assert readable == {
            ("s1", "u1"): True,
            ("s1", "u2"): False,
            ("s1", None): True,
            ("s2", "u1"): False,
            ("s2", "u2"): True,
            ("s2", None): True,
            ("s3", "u1"): False,
            ("s3", "u2"): False,
            ("s3", None): True,
        }


@pytest.mark.unit
class TestSessionType:
    """The type a session is stored with decides how it is read and where it is listed."""

    @staticmethod
    def _team_session() -> TeamSession:
        run = TeamRunOutput(run_id="tr1", team_id="team1", session_id="t1")
        return TeamSession(session_id="t1", team_id="team1", runs=[run])

    async def test_a_given_type_decides_the_session_class(self, db: StorageDb) -> None:
        await db.upsert_session(self._team_session())
        session = await db.get_session("t1", SessionType.TEAM)
        assert isinstance(session, TeamSession)
        assert [(type(run), run.run_id) for run in session.runs or []] == [(TeamRunOutput, "tr1")]

    async def test_the_stored_type_decides_when_none_is_given(self, db: StorageDb) -> None:
        await db.upsert_session(self._team_session())
        assert isinstance(await db.get_session("t1"), TeamSession)

    async def test_a_saved_session_is_listed_under_its_type(self, db: StorageDb) -> None:
        await db.upsert_session(_Agno.session([_Agno.run("r1")], session_id="agent-session"))
        await db.upsert_session(self._team_session())
        agents, agent_total = await db.get_sessions(SessionType.AGENT, deserialize=False)
        teams, team_total = await db.get_sessions(SessionType.TEAM, deserialize=False)
        assert ([row["session_id"] for row in agents], agent_total) == (["agent-session"], 1)
        assert ([row["session_id"] for row in teams], team_total) == (["t1"], 1)

    async def test_the_save_of_a_run_keeps_the_type_stored_with_the_kept_request(self, db: StorageDb) -> None:
        await db.keep_request(_Agno.skeleton(), _Agno.request("r1"))
        session = await db.get_session("s1", SessionType.AGENT)
        assert isinstance(session, AgentSession)
        session.upsert_run(RunOutput(run_id="r1", agent_id="a1", session_id="s1", status=RunStatus.completed))
        await db.upsert_session(session)
        _, total = await db.get_sessions(SessionType.AGENT, deserialize=False)
        assert total == 1


@pytest.mark.regression
class TestReadFailures:
    """A session that cannot be read never reads as absent: Agno would start an empty one and overwrite it."""

    async def test_a_failed_read_raises_and_the_next_read_finds_the_session(
        self, backend: StorageBackend, wire: StorageDb
    ) -> None:
        await wire.upsert_session(_Agno.session([_Agno.run("r1")]))
        backend.fail_next("GetRecord", StorageBackend.refusal())
        with pytest.raises(StorageServiceError, match="GetRecord failed"):
            await wire.get_session("s1")
        assert await _Agno.run_ids(wire) == ["r1"]

    async def test_a_record_of_another_shape_raises(self, backend: StorageBackend, wire: StorageDb) -> None:
        backend.seed("agno_sessions", "s1", {"session_id": "s1", "runs": "written by another module"})
        with pytest.raises(StorageServiceError, match="Invalid record data"):
            await wire.get_session("s1")
        with pytest.raises(StorageServiceError, match="Invalid record data"):
            await wire.get_session("s1", deserialize=False)

    async def test_a_session_agno_cannot_rebuild_raises(self, backend: StorageBackend, wire: StorageDb) -> None:
        run = {"run_id": "r1", "agent_id": "a1", "session_id": "s1", "messages": [{"role": 5}]}
        backend.seed("agno_sessions", "s1", {"session_id": "s1", "agent_id": "a1", "runs": [run]})
        with pytest.raises(ValidationError, match="role"):
            await wire.get_session("s1")
        assert await _Agno.run_ids(wire) == ["r1"], "the stored dict itself stays readable"

    async def test_a_failed_read_during_a_save_writes_nothing(self, backend: StorageBackend, wire: StorageDb) -> None:
        """Regression: Agno rebuilt an empty session after a failed read and its save kept only that turn."""
        await wire.upsert_session(_Agno.session([_Agno.run(f"r{i}") for i in range(3)]))
        writes = backend.count("UpdateRecord") + backend.count("CreateRecord")
        backend.fail_next("GetRecord", StorageBackend.refusal())
        assert await wire.upsert_session(_Agno.session([_Agno.run("new")])) is None
        assert backend.count("UpdateRecord") + backend.count("CreateRecord") == writes
        assert await _Agno.run_ids(wire) == ["r0", "r1", "r2"]


@pytest.mark.wire
class TestNullFieldsDroppedByStorage:
    """The production database stores a payload without its null fields; Agno indexes some of them."""

    async def test_a_paused_run_waiting_for_user_input_is_rebuilt(
        self, backend: StorageBackend, wire: StorageDb
    ) -> None:
        backend.drop_nulls = True
        schema = [
            UserInputField(name="city", field_type=str),
            UserInputField(name="days", field_type=int, description="Length of the stay", value=3),
        ]
        tool = ToolExecution(tool_call_id="c1", tool_name="ask", requires_user_input=True, user_input_schema=schema)
        run = RunOutput(run_id="r1", agent_id="a1", session_id="s1", status=RunStatus.paused, tools=[tool])
        await wire.upsert_session(AgentSession(session_id="s1", agent_id="a1", runs=[run]))

        stored = backend.data("agno_sessions", "s1")
        assert stored is not None
        assert stored["runs"][0]["tools"][0]["user_input_schema"][0] == {"name": "city", "field_type": "str"}

        session = await wire.get_session("s1")
        assert isinstance(session, AgentSession)
        rebuilt = [
            (field.name, field.field_type, field.description, field.value)
            for field in session.runs[0].tools[0].user_input_schema  # type: ignore[index,union-attr]
        ]
        assert rebuilt == [("city", str, None, None), ("days", int, "Length of the stay", 3)]
        found = await wire.get_run("r1")
        assert isinstance(found, RunOutput)
        assert [field.value for field in found.tools[0].user_input_schema] == [None, 3]  # type: ignore[index,union-attr]

    def test_every_place_agno_reads_a_schema_is_patched_and_given_values_are_kept(self) -> None:
        runs = [
            {"run_id": "r0"},
            {
                "tools": [{"user_input_schema": [{"name": "a", "value": "kept"}]}, {"tool_name": "no schema"}],
                "requirements": [
                    {"user_input_schema": [{"name": "b"}], "tool_execution": {"user_input_schema": [{"name": "c"}]}},
                    {"tool_execution": None},
                ],
            },
        ]
        StorageDb._patch_null_fields(runs)
        assert runs[1]["tools"][0]["user_input_schema"] == [{"name": "a", "value": "kept", "description": None}]
        assert runs[1]["requirements"][0]["user_input_schema"] == [{"name": "b", "value": None, "description": None}]
        assert runs[1]["requirements"][0]["tool_execution"]["user_input_schema"] == [
            {"name": "c", "value": None, "description": None}
        ]
        assert runs[0] == {"run_id": "r0"}


@pytest.mark.edge_case
class TestSessionListing:
    """``ListRecords`` answers at most 100 records a call, and leaves out the ones it cannot return."""

    @staticmethod
    def _seed(backend: StorageBackend, count: int, start: int = 0) -> None:
        for index in range(start, start + count):
            session_id = f"s{index:03d}"
            run = {"run_id": f"r{index:03d}", "agent_id": "a1", "session_id": session_id}
            backend.seed(
                "agno_sessions",
                session_id,
                {"session_id": session_id, "session_type": "agent", "agent_id": "a1", "runs": [run]},
            )

    @pytest.mark.parametrize("count", [0, 99, 100, 101, 200, 250])
    async def test_lists_every_session_past_the_service_cap(
        self, backend: StorageBackend, wire: StorageDb, count: int
    ) -> None:
        self._seed(backend, count)
        rows, total = await wire.get_sessions(SessionType.AGENT, deserialize=False)
        assert total == count
        assert [row["session_id"] for row in rows] == [f"s{index:03d}" for index in range(count)]

    @pytest.mark.parametrize("dropped", ["operation_error", "foreign_shape"])
    async def test_a_record_dropped_from_a_page_does_not_end_the_listing(
        self, backend: StorageBackend, wire: StorageDb, dropped: str
    ) -> None:
        self._seed(backend, 40)
        if dropped == "foreign_shape":
            backend.seed("agno_sessions", "foreign", {"session_id": "foreign", "runs": "written by another module"})
        else:
            self._seed(backend, 1, start=900)
            backend.unreadable.add("s900")
        self._seed(backend, 110, start=40)
        rows, total = await wire.get_sessions(SessionType.AGENT, deserialize=False)
        assert [row["session_id"] for row in rows] == [f"s{index:03d}" for index in range(150)]
        assert total == 150

    async def test_a_page_of_sessions_this_client_cannot_read_does_not_end_the_listing(
        self, backend: StorageBackend, wire: StorageDb
    ) -> None:
        """The first page of 100 comes back empty: the sessions after it are still listed, and nothing past the total."""
        self._seed(backend, 100)
        backend.unreadable.update(f"s{index:03d}" for index in range(100))
        self._seed(backend, 30, start=100)
        rows, total = await wire.get_sessions(SessionType.AGENT, deserialize=False)
        assert [row["session_id"] for row in rows] == [f"s{index:03d}" for index in range(100, 130)]
        assert total == 30
        assert [name for name, _ in backend.calls if name == "ListRecords"] == ["ListRecords"] * 2

    async def test_a_run_stored_past_a_shortened_page_is_found(self, backend: StorageBackend, wire: StorageDb) -> None:
        self._seed(backend, 40)
        backend.seed("agno_sessions", "foreign", {"session_id": "foreign", "runs": "written by another module"})
        self._seed(backend, 110, start=40)
        run = await wire.get_run("r149", deserialize=False)
        assert isinstance(run, dict)
        assert run["session_id"] == "s149"

    async def test_a_failed_page_raises_instead_of_listing_part_of_the_sessions(
        self, backend: StorageBackend, wire: StorageDb
    ) -> None:
        self._seed(backend, 150)
        backend.fail_next("ListRecords", None, StorageBackend.refusal())
        with pytest.raises(StorageServiceError, match="ListRecords failed"):
            await wire.get_sessions(SessionType.AGENT)

    @staticmethod
    async def _four_sessions(db: StorageDb) -> None:
        """Three agent sessions and a team one, stored the way the HITL adapter stores a first request."""
        for session_id, agent_id, user_id, created_at in (
            ("s1", "a1", "u1", 20),
            ("s2", "a2", "u1", 10),
            ("s3", "a1", "u2", 30),
        ):
            await db.keep_request(
                _Agno.skeleton(session_id, agent_id=agent_id, user_id=user_id, created_at=created_at),
                {**_Agno.request(session_id), "agent_id": agent_id, "session_id": session_id},
            )
        await db.keep_request(
            {"session_id": "t1", "session_type": "team", "team_id": "a1", "user_id": "u1", "created_at": 5, "runs": []},
            {"run_id": "tr1:request", "team_id": "a1", "session_id": "t1", "status": "COMPLETED", "messages": []},
        )

    @pytest.mark.parity
    async def test_filters_on_type_owner_and_component(self, db: StorageDb) -> None:
        await self._four_sessions(db)
        rows, total = await db.get_sessions(SessionType.AGENT, user_id="u1", deserialize=False)
        assert ([row["session_id"] for row in rows], total) == (["s1", "s2"], 2)
        agents = await db.get_sessions(SessionType.AGENT, component_id="a1")
        assert [(type(session), session.session_id) for session in agents] == [
            (AgentSession, "s1"),
            (AgentSession, "s3"),
        ]
        teams, total = await db.get_sessions(SessionType.TEAM, component_id="a1", deserialize=False)
        assert ([row["session_id"] for row in teams], total) == (["t1"], 1), "a team is matched on team_id"
        assert await db.get_sessions(SessionType.AGENT, user_id="u2", component_id="a2", deserialize=False) == ([], 0)

    @pytest.mark.parity
    async def test_sorts_then_paginates_and_counts_before_the_page(self, db: StorageDb) -> None:
        await self._four_sessions(db)

        async def ids(**kwargs: Any) -> tuple[list[str], int]:
            rows, total = await db.get_sessions(SessionType.AGENT, deserialize=False, **kwargs)
            return [row["session_id"] for row in rows], total

        assert await ids(sort_by="created_at") == (["s2", "s1", "s3"], 3)
        assert await ids(sort_by="created_at", sort_order="desc") == (["s3", "s1", "s2"], 3)
        assert await ids(sort_by="created_at", limit=2) == (["s2", "s1"], 3)
        assert await ids(sort_by="created_at", limit=2, page=2) == (["s3"], 3)
        assert await ids(sort_by="created_at", limit=2, page=3) == ([], 3)
        assert await ids(sort_by="created_at", sort_order="desc", limit=1, page=2) == (["s1"], 3)

    @pytest.mark.parity
    async def test_runs_are_left_out_on_request(self, db: StorageDb) -> None:
        await self._four_sessions(db)
        with_runs, _ = await db.get_sessions(SessionType.AGENT, deserialize=False)
        without_runs, total = await db.get_sessions(SessionType.AGENT, deserialize=False, include_runs=False)
        assert [[run["run_id"] for run in row["runs"]] for row in with_runs] == [
            ["s1:request"],
            ["s2:request"],
            ["s3:request"],
        ]
        assert [("runs" in row, row["session_id"]) for row in without_runs] == [
            (False, "s1"),
            (False, "s2"),
            (False, "s3"),
        ]
        assert total == 3

    @pytest.mark.parity
    async def test_a_session_without_the_sort_field_does_not_break_the_listing(self, db: StorageDb) -> None:
        await self._four_sessions(db)
        await db.keep_request(_Agno.skeleton("undated"), {**_Agno.request("undated"), "session_id": "undated"})
        rows, total = await db.get_sessions(SessionType.AGENT, sort_by="created_at", deserialize=False)
        dated = [row["session_id"] for row in rows if row["session_id"] != "undated"]
        assert (dated, total, len(rows)) == (["s2", "s1", "s3"], 4, 4)


@pytest.mark.parity
class TestSessionSave:
    async def test_a_saved_session_reads_back_as_saved(self, db: StorageDb) -> None:
        call = {"id": "c1", "type": "function", "function": {"name": "lookup", "arguments": '{"q": "x"}'}}
        messages = [
            {"id": "m1", "role": "user", "content": "find x", "created_at": 1_700_000_000},
            {"id": "m2", "role": "assistant", "content": "", "tool_calls": [call], "created_at": 1_700_000_001},
            {"id": "m3", "role": "tool", "tool_call_id": "c1", "tool_name": "lookup", "content": "x is 4"},
            {"id": "m4", "role": "assistant", "content": "x is 4.", "metrics": {"input_tokens": 120_000}},
        ]
        runs = [
            _Agno.run("r0", created_at=1_700_000_000, messages=messages),
            _Agno.run("r1", status="PAUSED", created_at=1_700_000_100),
        ]
        session = _Agno.session(
            runs,
            user_id="u1",
            created_at=1_700_000_000,
            session_data={"session_name": "first", "session_state": {"count": 3, "ratio": 0.25}},
        )
        await db.upsert_session(session)
        session.session_data = {"session_name": "second", "session_state": {"count": 4, "ratio": 0.25}}
        await db.upsert_session(session)

        loaded = await db.get_session("s1", SessionType.AGENT)
        assert isinstance(loaded, AgentSession)
        assert loaded.to_dict() == session.to_dict()
        state = (loaded.session_data or {})["session_state"]
        assert (type(loaded.created_at), type(state["count"]), type(state["ratio"])) == (int, int, float)
        assert type(loaded.runs[1].created_at) is int  # type: ignore[index]
        usage = loaded.runs[0].messages[3].metrics  # type: ignore[index,union-attr]
        assert (usage.input_tokens, type(usage.input_tokens)) == (120_000, int)

    async def test_returns_the_session_or_the_saved_dict(self, db: StorageDb) -> None:
        session = _Agno.session([_Agno.run("r0"), _Agno.run("r1")])
        assert await db.upsert_session(session) is session
        data = await db.upsert_session(session, deserialize=False)
        assert isinstance(data, dict)
        assert (data["session_id"], [run["run_id"] for run in data["runs"]]) == ("s1", ["r0", "r1"])

    async def test_a_failed_write_returns_none_and_keeps_the_stored_session(
        self, backend: StorageBackend, wire: StorageDb
    ) -> None:
        await wire.upsert_session(_Agno.session([_Agno.run("r0")]))
        backend.fail_next("UpdateRecord", StorageBackend.refusal())
        assert await wire.upsert_session(_Agno.session([_Agno.run("r0"), _Agno.run("r1")])) is None
        assert await _Agno.run_ids(wire) == ["r0"]

    async def test_a_session_without_an_id_is_not_written(self, backend: StorageBackend, wire: StorageDb) -> None:
        assert await wire.upsert_session(AgentSession(session_id="", agent_id="a1")) is None
        assert backend.calls == []


@pytest.mark.regression
class TestRunMerge:
    """A save never drops a stored run: the session-loss bug of Ada ("coupures de session")."""

    async def test_a_save_with_fewer_runs_keeps_every_stored_run_in_place(
        self, db: StorageDb, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        await db.upsert_session(_Agno.session([_Agno.run("r0"), _Agno.run("r1", status="PAUSED"), _Agno.run("r2")]))
        resumed = _Agno.run("r1", content="resumed")
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            await db.upsert_session(_Agno.session([_Agno.run("new", status="RUNNING"), resumed]))

        raw = await db.get_session("s1", deserialize=False)
        assert isinstance(raw, dict)
        assert [(run["run_id"], run["status"], run.get("content")) for run in raw["runs"]] == [
            ("r0", "COMPLETED", None),
            ("r1", "COMPLETED", "resumed"),
            ("r2", "COMPLETED", None),
            ("new", "RUNNING", None),
        ]
        warnings = _Agno.logged(caplog, "stored run(s) it lacked")
        assert len(warnings) == 1
        assert "save carried 2 run(s), kept 2 stored run(s) it lacked: ['r0', 'r2']" in warnings[0]

    async def test_a_save_carrying_every_stored_run_warns_about_nothing(
        self, db: StorageDb, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        await db.upsert_session(_Agno.session([_Agno.run("r0"), _Agno.run("r1")]))
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            await db.upsert_session(_Agno.session([_Agno.run("r1"), _Agno.run("r0"), _Agno.run("r2")]))
        assert await _Agno.run_ids(db) == ["r0", "r1", "r2"], "a stored run keeps its position, whatever the order"
        assert _Agno.logged(caplog, "it lacked") == []


@pytest.mark.edge_case
class TestToolResultCut:
    """On save, a tool result older than the five most recent keeps ``tool_result_chars`` characters."""

    async def test_only_long_string_results_older_than_the_five_most_recent_are_cut(self, db: StorageDb) -> None:
        cutting = StorageDb(storage=db.storage, tool_result_chars=10)
        runs = [
            _Agno.run("r0", messages=[_Agno.tool(0, "a" * 50), _Agno.tool(1, "b" * 10), _Agno.tool(2, ["c"] * 11)]),
            _Agno.run("r1", messages=[_Agno.tool(3, "d" * 11), {"role": "assistant", "content": "e" * 50}]),
            _Agno.run("r2", messages=[_Agno.tool(index, str(index) * 50) for index in range(4, 9)]),
        ]
        await cutting.upsert_session(_Agno.session(runs))
        assert await _Agno.contents(cutting) == {
            "c0": "a" * 10 + "\n\n[... truncated, original tool result was 50 chars]",
            "c1": "b" * 10,  # exactly the cap: nothing to drop
            "c2": ["c"] * 11,  # not text, even with more parts than the cap: left alone
            "c3": "d" * 10 + "\n\n[... truncated, original tool result was 11 chars]",  # the sixth most recent
            "assistant": "e" * 50,
            **{f"c{index}": str(index) * 50 for index in range(4, 9)},
        }

    async def test_a_result_is_cut_once_it_leaves_the_five_most_recent_and_never_again(self, db: StorageDb) -> None:
        cutting = StorageDb(storage=db.storage, tool_result_chars=10)
        runs = [_Agno.run(f"r{index}", messages=[_Agno.tool(index, str(index) * 50)]) for index in range(7)]
        await cutting.upsert_session(_Agno.session(runs[:5]))
        assert await _Agno.contents(cutting) == {f"c{index}": str(index) * 50 for index in range(5)}

        await cutting.upsert_session(_Agno.session(runs))
        expected = {
            "c0": "0" * 10 + "\n\n[... truncated, original tool result was 50 chars]",
            "c1": "1" * 10 + "\n\n[... truncated, original tool result was 50 chars]",
            **{f"c{index}": str(index) * 50 for index in range(2, 7)},
        }
        assert await _Agno.contents(cutting) == expected

        reloaded = await cutting.get_session("s1")
        assert isinstance(reloaded, AgentSession)
        await cutting.upsert_session(reloaded)
        assert await _Agno.contents(cutting) == expected, "the note still tells the original length"

    async def test_a_result_quoting_the_note_elsewhere_is_still_cut(self, db: StorageDb) -> None:
        cutting = StorageDb(storage=db.storage, tool_result_chars=10)
        quoting = "\n\n[... truncated, original tool result was 9 chars]" + "x" * 40
        runs = [_Agno.run("r0", messages=[_Agno.tool(0, quoting), *(_Agno.tool(i, "kept") for i in range(1, 6))])]
        await cutting.upsert_session(_Agno.session(runs))
        cut = (await _Agno.contents(cutting))["c0"]
        assert cut == f"{quoting[:10]}\n\n[... truncated, original tool result was {len(quoting)} chars]"

    @pytest.mark.security
    async def test_a_cut_result_is_logged_by_id_and_lengths_without_its_text(
        self, db: StorageDb, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The dropped text may hold personal data: none of it reaches the logs."""
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        cutting = StorageDb(storage=db.storage, tool_result_chars=10)
        runs = [_Agno.run("r0", messages=[_Agno.tool(index, "x" * 10 + "y" * 500) for index in range(6)])]
        with caplog.at_level(logging.INFO, logger="digitalkin"):
            await cutting.upsert_session(_Agno.session(runs))
        logged = _Agno.logged(caplog, "old tool result")
        assert len(logged) == 1, "one result is older than the five most recent"
        assert "c0" in logged[0]
        assert "cut from 510 to 10 chars" in logged[0]
        assert "x" * 10 not in logged[0]
        assert "y" * 10 not in logged[0]


@pytest.mark.regression
class TestSessionCap:
    """Horizon refuses a payload over 4 MiB of JSON (``storage.config.ts:12``, ``storage.schema.ts:107-110``).

    Over the cap every later save of the session failed, so its history stopped at the last turn that fit.
    """

    @staticmethod
    def turn(run_id: str, chars: int = 1_200_000) -> dict[str, Any]:
        """A run holding a long user message, such as a pasted document."""
        return _Agno.run(run_id, messages=[{"id": f"{run_id}-m", "role": "user", "content": "x" * chars}])

    @staticmethod
    async def turns(db: StorageDb, count: int) -> None:
        """Save ``count`` turns as Agno does: the stored session read, then saved with the new run."""
        for index in range(1, count + 1):
            stored = await db.get_session("s1", deserialize=False)
            runs = stored["runs"] if isinstance(stored, dict) else []
            await db.upsert_session(_Agno.session([*runs, TestSessionCap.turn(f"r{index}")]))

    async def test_the_oldest_runs_are_dropped_and_logged_so_every_turn_is_still_saved(
        self, db: StorageDb, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            await self.turns(db, 5)

        assert await _Agno.run_ids(db) == ["r3", "r4", "r5"]
        dropped = [
            re.fullmatch(
                r"\[VALIDATE AGNO-SESSION-CAP\] Session s1 over 4194304 bytes: oldest run (\S+) \((\d+) bytes\) dropped",
                message,
            )
            for message in _Agno.logged(caplog, "AGNO-SESSION-CAP")
        ]
        assert [(match.group(1), int(match.group(2)) > 1_200_000) for match in dropped if match] == [
            ("r1", True),
            ("r2", True),
        ]

    async def test_a_kept_request_over_the_cap_drops_the_oldest_run_and_is_kept(self, db: StorageDb) -> None:
        await self.turns(db, 3)

        await db.keep_request(_Agno.skeleton(), _Agno.request("r4", "y" * 700_000))

        assert await _Agno.run_ids(db) == ["r2", "r3", "r4:request"]

    async def test_turns_run_in_hitl_order_never_bring_a_dropped_run_back(
        self, db: StorageDb, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``hitl.py`` order: Agno loads the session, ``keep_request`` stores ``<run>:request``, Agno saves.

        The kept request pushes the session over the cap and drops its oldest run; Agno's save still
        carries that run, as loaded before. The run must not come back at the end of the history.
        """
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        stored: list[list[str]] = []
        with caplog.at_level(logging.INFO, logger="digitalkin"):
            for index in range(1, 7):
                created = 1_700_000_000 + 60 * index
                user = {"id": f"u{index}", "role": "user", "content": "x" * 1_200_000, "created_at": created}
                loaded = await db.get_session("s1", deserialize=False)
                runs = loaded["runs"] if isinstance(loaded, dict) else []
                await db.keep_request(
                    _Agno.skeleton(), {**_Agno.request(f"r{index}"), "created_at": created, "messages": [user]}
                )
                answer = {"id": f"a{index}", "role": "assistant", "content": f"answer {index}"}
                await db.upsert_session(
                    _Agno.session([*runs, _Agno.run(f"r{index}", created_at=created, messages=[user, answer])])
                )
                stored.append(await _Agno.run_ids(db))

        assert stored == [
            ["r1"],
            ["r1", "r2"],
            ["r1", "r2", "r3"],
            ["r2", "r3", "r4"],
            ["r3", "r4", "r5"],
            ["r4", "r5", "r6"],
        ]
        session = await db.get_session("s1")
        assert isinstance(session, AgentSession)
        assert [message.id for message in session.get_messages() if message.role == "user"] == ["u4", "u5", "u6"]
        assert _Agno.logged(caplog, "AGNO-SESSION-RUN-ORDER") == [
            f"[VALIDATE AGNO-SESSION-RUN-ORDER] Session s1: run {run_id} is older than the last stored run,"
            " put back in creation order"
            for run_id in ("r1", "r2", "r3")
        ]

    async def test_a_newest_run_alone_over_the_cap_is_refused_and_logged_with_its_size(
        self,
        wire: StorageDb,
        backend: StorageBackend,
        caplog: pytest.LogCaptureFixture,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            assert await wire.upsert_session(_Agno.session([self.turn("r1", 5_000_000)])) is None

        (refused,) = _Agno.logged(caplog, "Writing session s1")
        size = re.fullmatch(r"Writing session s1 \((\d+) bytes\) failed", refused)
        assert size is not None
        assert int(size.group(1)) > 5_000_000
        assert backend.data("agno_sessions", "s1") is None


@pytest.mark.regression
class TestEmptyAssistantMessages:
    async def test_an_assistant_turn_with_no_text_and_no_tool_call_is_not_stored(
        self, db: StorageDb, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Five ``{'role': 'assistant', 'content': ''}`` were stored, then dropped from every request (DEV-978)."""
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        call = {"id": "c1", "type": "function", "function": {"name": "f", "arguments": "{}"}}
        messages = [
            {"id": "m0", "role": "user", "content": "   "},
            {"id": "m1", "role": "assistant", "content": ""},
            {"id": "m2", "role": "assistant", "content": "  \n\t"},
            {"id": "m3", "role": "assistant", "content": "", "tool_calls": [call]},
            {"id": "m4", "role": "tool", "tool_call_id": "c1", "content": ""},
            {"id": "m5", "role": "assistant", "content": [{"type": "text", "text": ""}]},
            {"id": "m6", "role": "assistant", "content": "Done."},
        ]
        with caplog.at_level(logging.INFO, logger="digitalkin"):
            await db.upsert_session(_Agno.session([_Agno.run("r0"), _Agno.run("r1", messages=messages)]))

        raw = await db.get_session("s1", deserialize=False)
        assert isinstance(raw, dict)
        assert [message["id"] for message in raw["runs"][1]["messages"]] == ["m0", "m3", "m4", "m5", "m6"]
        assert _Agno.logged(caplog, "empty assistant message") == [
            "Session s1: empty assistant message m1 of run r1 not stored",
            "Session s1: empty assistant message m2 of run r1 not stored",
        ]


@pytest.mark.concurrency
class TestConcurrentSaves:
    """Storage strategies are built per task: two tasks of one mission save the same session at once."""

    @staticmethod
    async def _two_turns(backend: StorageBackend, session_id: str) -> list[str]:
        dbs = [StorageDb(storage=backend.client(dict(AGNO_STORAGE_CONFIG))) for _ in range(2)]
        await dbs[0].upsert_session(_Agno.session([_Agno.run("r0")], session_id=session_id))
        turns = [_Agno.session([_Agno.run("r0"), _Agno.run(f"turn{i}")], session_id=session_id) for i in range(2)]
        await asyncio.gather(*(db.upsert_session(turn) for db, turn in zip(dbs, turns, strict=True)))
        return sorted(await _Agno.run_ids(dbs[0], session_id))

    async def test_two_tasks_saving_one_session_both_keep_their_run(
        self, backend: StorageBackend, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with monkeypatch.context() as patch:
            patch.setattr(StorageDb, "_lock", lambda _self, _session_id: asyncio.Lock())
            lost = await self._two_turns(backend, "unlocked")
        assert len(lost) == 2, "control: without the process-wide lock the two saves interleave and one turn is lost"
        assert await self._two_turns(backend, "s1") == ["r0", "turn0", "turn1"]

    async def test_the_lock_is_held_per_session_and_per_mission(self, backend: StorageBackend) -> None:
        first = StorageDb(storage=backend.client(dict(AGNO_STORAGE_CONFIG)))
        same_session = StorageDb(storage=backend.client(dict(AGNO_STORAGE_CONFIG)))
        other_backend = StorageBackend()
        other_mission = StorageDb(storage=other_backend.client(dict(AGNO_STORAGE_CONFIG), mission_id="missions:m2"))
        async with first._lock("s1"):
            blocked = asyncio.create_task(same_session.upsert_session(_Agno.session([_Agno.run("r1")])))
            other_session = _Agno.session([_Agno.run("x")], session_id="s2")
            assert await asyncio.wait_for(first.upsert_session(other_session), 2) is other_session
            assert await asyncio.wait_for(other_mission.upsert_session(_Agno.session([_Agno.run("y")])), 2) is not None
            for _ in range(20):
                await asyncio.sleep(0)
            assert not blocked.done()
            assert backend.data("agno_sessions", "s1") is None
        assert await asyncio.wait_for(blocked, 2) is not None
        assert await _Agno.run_ids(first) == ["r1"]
        assert other_backend.data("agno_sessions", "s1") is not None

    async def test_a_request_kept_while_a_run_is_saved_is_not_lost(self, backend: StorageBackend) -> None:
        dbs = [StorageDb(storage=backend.client(dict(AGNO_STORAGE_CONFIG))) for _ in range(2)]
        await dbs[0].upsert_session(_Agno.session([_Agno.run("r0")]))
        await asyncio.gather(
            dbs[0].upsert_session(_Agno.session([_Agno.run("r0"), _Agno.run("r1")])),
            dbs[1].keep_request(_Agno.skeleton(), _Agno.request("r2")),
        )
        assert sorted(await _Agno.run_ids(dbs[0])) == ["r0", "r1", "r2:request"]


@pytest.mark.lifecycle
class TestKeptRequest:
    """The user's request survives a run that never saves, or saves as an error (DEV-982)."""

    async def test_a_first_run_creates_the_session_holding_the_request(self, db: StorageDb) -> None:
        await db.keep_request(_Agno.skeleton(user_id="u1"), _Agno.request("r1", "ORNITHORYNQUE-47: write the poem"))
        session = await db.get_session("s1", SessionType.AGENT, user_id="u1")
        assert isinstance(session, AgentSession)
        assert [run.run_id for run in session.runs or []] == ["r1:request"]
        assert [(m.role, m.content) for m in session.get_messages()] == [("user", "ORNITHORYNQUE-47: write the poem")]
        _, total = await db.get_sessions(SessionType.AGENT, user_id="u1", deserialize=False)
        assert total == 1

    @pytest.mark.security
    async def test_a_request_left_out_of_a_continued_run_is_logged_without_its_text(
        self, db: StorageDb, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The request is the user's own text: the log names the run and counts its messages."""
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        await db.keep_request(_Agno.skeleton(), _Agno.request("r1", "ORNITHORYNQUE-47: write the poem"))
        db.continued_requests.add("r1:request")

        with caplog.at_level(logging.INFO, logger="digitalkin"):
            await db.get_session("s1")

        assert _Agno.logged(caplog, "CONTINUE-READS-REQUEST-ONCE") == [
            (
                "[VALIDATE CONTINUE-READS-REQUEST-ONCE] Session s1: kept request r1:request (1 messages) left out of"
                " its continued run's history"
            )
        ]

    async def test_a_later_run_appends_the_request_and_keeps_the_stored_session(self, db: StorageDb) -> None:
        stored = _Agno.session([_Agno.run("r0"), _Agno.run("r1")], user_id="u1", session_data={"title": "kept"})
        await db.upsert_session(stored)
        await db.keep_request(_Agno.skeleton(user_id="other", session_data={"title": "new"}), _Agno.request("r2"))
        raw = await db.get_session("s1", deserialize=False)
        assert isinstance(raw, dict)
        assert [run["run_id"] for run in raw["runs"]] == ["r0", "r1", "r2:request"]
        assert (raw["session_data"], raw["user_id"]) == ({"title": "kept"}, "u1"), "extended, never replaced"

    @pytest.mark.parametrize("rpc", ["GetRecord", "UpdateRecord"])
    async def test_a_storage_failure_never_fails_the_run(
        self, backend: StorageBackend, wire: StorageDb, rpc: str
    ) -> None:
        await wire.upsert_session(_Agno.session([_Agno.run("r0")]))
        backend.fail_next(rpc, StorageBackend.refusal())
        await wire.keep_request(_Agno.skeleton(), _Agno.request("r1"))
        assert await _Agno.run_ids(wire) == ["r0"]

    @pytest.mark.parametrize(
        ("status", "kept"),
        [("ERROR", True), ("CANCELLED", True), ("PAUSED", True), ("RUNNING", True), ("COMPLETED", False)],
    )
    async def test_a_request_is_kept_unless_its_run_is_already_saved_as_completed(
        self, db: StorageDb, status: str, kept: bool
    ) -> None:
        """The store runs beside the stream: when the run's own save came first, nothing is added."""
        await db.upsert_session(_Agno.session([_Agno.run("r1", status=status), _Agno.run("r10")]))
        await db.keep_request(_Agno.skeleton(), _Agno.request("r1"))
        assert await _Agno.run_ids(db) == ["r1", "r10", *(["r1:request"] if kept else [])]

    async def test_a_completed_run_whose_id_is_a_prefix_does_not_stand_for_the_request(self, db: StorageDb) -> None:
        await db.upsert_session(_Agno.session([_Agno.run("r1")]))
        await db.keep_request(_Agno.skeleton(), _Agno.request("r10"))
        assert await _Agno.run_ids(db) == ["r1", "r10:request"]

    async def test_the_save_of_a_completed_run_releases_only_its_own_request(self, db: StorageDb) -> None:
        await db.upsert_session(_Agno.session([_Agno.run("r0")]))
        for run_id in ("r1", "r10", "r2"):
            await db.keep_request(_Agno.skeleton(), _Agno.request(run_id))
        await db.upsert_session(_Agno.session([_Agno.run("r0"), _Agno.run("r2", status="ERROR"), _Agno.run("r1")]))
        assert await _Agno.run_ids(db) == ["r0", "r10:request", "r2:request", "r2", "r1"]

    async def test_the_release_goes_in_the_same_write_as_the_run(
        self, backend: StorageBackend, wire: StorageDb
    ) -> None:
        """One write instead of a save plus a release read and write per turn."""
        await wire.keep_request(_Agno.skeleton(), _Agno.request("r1"))
        writes = backend.count("UpdateRecord") + backend.count("CreateRecord")
        await wire.upsert_session(_Agno.session([_Agno.run("r1")]))
        assert backend.count("UpdateRecord") + backend.count("CreateRecord") == writes + 1
        assert await _Agno.run_ids(wire) == ["r1"]

    @pytest.mark.parametrize("status", ["ERROR", "CANCELLED", "PAUSED", "RUNNING", "PENDING"])
    async def test_the_save_of_an_unfinished_run_keeps_its_request(self, db: StorageDb, status: str) -> None:
        """Agno leaves an errored or paused run out of the history: its request is still needed."""
        await db.upsert_session(_Agno.session([_Agno.run("r0")]))
        await db.keep_request(_Agno.skeleton(), _Agno.request("r1"))
        await db.upsert_session(_Agno.session([_Agno.run("r0"), _Agno.run("r1", status=status)]))
        assert await _Agno.run_ids(db) == ["r0", "r1:request", "r1"]

    async def test_a_kept_request_is_not_reported_as_a_run_the_save_lacked(
        self, db: StorageDb, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Agno saves the session it loaded before the request was kept: expected, not a lost run."""
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        await db.upsert_session(_Agno.session([_Agno.run("r0"), _Agno.run("r1")]))
        await db.keep_request(_Agno.skeleton(), _Agno.request("r2"))
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            await db.upsert_session(_Agno.session([_Agno.run("r0"), _Agno.run("r1"), _Agno.run("r2", "RUNNING")]))
            quiet = _Agno.logged(caplog, "it lacked")
            await db.upsert_session(_Agno.session([_Agno.run("r1"), _Agno.run("r2", "RUNNING")]))
        assert quiet == []
        loud = _Agno.logged(caplog, "it lacked")
        assert len(loud) == 1
        assert loud[0].endswith("kept 1 stored run(s) it lacked: ['r0']")
        assert await _Agno.run_ids(db) == ["r0", "r1", "r2:request", "r2"]


@pytest.mark.unit
class TestRunReads:
    """Agno 3's run reads, served from the runs stored inline in each session."""

    @pytest.fixture
    async def stored(self, db: StorageDb) -> StorageDb:
        # A session holds its runs in creation order; session s2 is the older one.
        first = [
            _Agno.run("r1", created_at=30),
            _Agno.run("r2", status="PAUSED", agent_id="a2", created_at=40),
        ]
        second = [
            _Agno.run("r3", session_id="s2", created_at=10),
            {"run_id": "tr1", "team_id": "t1", "session_id": "s2", "status": "ERROR", "created_at": 20},
        ]
        await db.upsert_session(_Agno.session(first, user_id="u1"))
        await db.upsert_session(_Agno.session(second, session_id="s2", user_id="u2"))
        return db

    async def test_get_run_finds_a_run_in_any_session(self, stored: StorageDb) -> None:
        found = await stored.get_run("r3")
        team_run = await stored.get_run("tr1")
        raw = await stored.get_run("r2", deserialize=False)
        assert isinstance(found, RunOutput)
        assert (found.run_id, found.session_id, found.status) == ("r3", "s2", RunStatus.completed)
        assert isinstance(team_run, TeamRunOutput)
        assert isinstance(raw, dict)
        assert (raw["agent_id"], raw["status"]) == ("a2", "PAUSED")
        assert await stored.get_run("r") is None

    async def test_the_runs_of_one_session_are_read_without_listing_every_session(
        self, backend: StorageBackend, wire: StorageDb
    ) -> None:
        await wire.upsert_session(_Agno.session([_Agno.run("r1"), _Agno.run("r2")]))
        await wire.upsert_session(_Agno.session([_Agno.run("r3")], session_id="s2"))
        runs = await wire.get_runs(session_id="s1")
        assert [(type(run), run.run_id) for run in runs] == [(RunOutput, "r1"), (RunOutput, "r2")]
        assert backend.count("ListRecords") == 0
        assert await wire.get_runs(session_id="missing", deserialize=False) == ([], 0)

    @pytest.mark.parametrize(
        ("filters", "expected"),
        [
            ({}, ["r1", "r2", "r3", "tr1"]),
            ({"agent_id": "a1"}, ["r1", "r3"]),
            ({"user_id": "u2"}, ["r3", "tr1"]),
            ({"status": RunStatus.paused}, ["r2"]),
            ({"team_id": "t1"}, ["tr1"]),
            ({"agent_id": "a1", "user_id": "u1", "status": RunStatus.completed}, ["r1"]),
            ({"session_id": "s2", "agent_id": "a1"}, ["r3"]),
            ({"session_id": "s1", "user_id": "u2"}, []),
            ({"workflow_id": "w1"}, []),
        ],
    )
    async def test_every_given_filter_applies(
        self, stored: StorageDb, filters: dict[str, Any], expected: list[str]
    ) -> None:
        rows, total = await stored.get_runs(deserialize=False, **filters)
        assert ([row["run_id"] for row in rows], total) == (expected, len(expected))

    async def test_sorts_then_paginates_and_counts_before_the_page(self, stored: StorageDb) -> None:
        async def ids(**kwargs: Any) -> tuple[list[str], int]:
            rows, total = await stored.get_runs(deserialize=False, **kwargs)
            return [row["run_id"] for row in rows], total

        assert await ids(sort_by="created_at") == (["r3", "tr1", "r1", "r2"], 4)
        assert await ids(sort_by="created_at", sort_order="desc") == (["r2", "r1", "tr1", "r3"], 4)
        assert await ids(sort_by="created_at", limit=3, page=2) == (["r2"], 4)
        assert await ids(limit=1, page=2) == (["r2"], 4), "session order without a sort field"
        assert await ids(limit=2, page=3) == ([], 4)
        assert await ids(sort_by="created_at", agent_id="a1", limit=1) == (["r3"], 2)

    @pytest.mark.edge_case
    @pytest.mark.wire
    async def test_a_run_stored_with_a_null_sort_field_sorts_first(
        self, backend: StorageBackend, wire: StorageDb
    ) -> None:
        """Agno drops a null field from what it saves; a run another writer stored with one still sorts."""
        await wire.upsert_session(_Agno.session([_Agno.run("r1", created_at=30), _Agno.run("r2", created_at=10)]))
        backend.seed(
            "agno_sessions",
            "s3",
            {"session_id": "s3", "agent_id": "a1", "runs": [_Agno.run("r0", session_id="s3", created_at=None)]},
        )

        rows, total = await wire.get_runs(deserialize=False, sort_by="created_at")

        assert ([row["run_id"] for row in rows], total) == (["r0", "r2", "r1"], 3)

    @pytest.mark.edge_case
    async def test_a_failed_listing_reads_as_no_run(self, backend: StorageBackend, wire: StorageDb) -> None:
        await wire.upsert_session(_Agno.session([_Agno.run("r1")]))
        backend.fail_next("ListRecords", StorageBackend.refusal(), StorageBackend.refusal())

        assert (await wire.get_runs(), await wire.get_runs(deserialize=False)) == ([], ([], 0))
        assert [run.run_id for run in await wire.get_runs()] == ["r1"], "the next listing reads the run"


@pytest.mark.parity
@pytest.mark.wire
class TestCompactionRecord:
    """One record per session, overwritten by each fold."""

    async def test_each_write_replaces_the_record_in_force(self, db: StorageDb) -> None:
        assert await db.upsert_compaction_record("s1", {"summary": "", "token_samples": [[1200, 1900]]})
        fold = {
            "summary": "S2",
            "token_samples": [[1200, 1900], [5000, 7400]],
            "first_kept_message_id": "m9",
            "messages_compacted": 4,
            "tokens_before": 180_000,
            "strategy": "summary",
        }
        assert await db.upsert_compaction_record("s1", fold)
        record = await db.get_compaction_record("s1")
        assert record == {
            **fold,
            "session_id": "s1",
            "id": None,
            "run_id": None,
            "tokens_after": None,
            "created_at": None,
        }
        assert all(type(count) is int for pair in record["token_samples"] for count in pair)
        assert type(record["tokens_before"]) is int

        assert await db.upsert_compaction_record("s1", {"summary": "S3"})
        replaced = await db.get_compaction_record("s1")
        assert replaced is not None
        assert (replaced["summary"], replaced["first_kept_message_id"], replaced["token_samples"]) == ("S3", None, None)
        assert "strategy" not in replaced

    async def test_a_session_never_compacted_has_no_record(self, db: StorageDb) -> None:
        await db.upsert_compaction_record("other", {"summary": "S"})
        await db.upsert_session(_Agno.session([_Agno.run("r1")]))
        assert await db.get_compaction_record("s1") is None

    async def test_a_failed_read_raises_and_a_failed_write_is_reported(
        self, backend: StorageBackend, wire: StorageDb
    ) -> None:
        """A failed read must not look like "never compacted": the next write would drop the summary."""
        assert await wire.upsert_compaction_record("s1", {"summary": "S", "first_kept_message_id": "m9"})
        backend.fail_next("GetRecord", StorageBackend.refusal())
        with pytest.raises(StorageServiceError, match="GetRecord failed"):
            await wire.get_compaction_record("s1")
        backend.fail_next("UpdateRecord", StorageBackend.refusal())
        assert await wire.upsert_compaction_record("s1", {"summary": "lost"}) is False
        record = await wire.get_compaction_record("s1")
        assert record is not None
        assert (record["summary"], record["first_kept_message_id"]) == ("S", "m9")


@pytest.mark.contract
@pytest.mark.security
class TestAgno3Contract:
    async def test_implements_every_abstract_method(self, wire: StorageDb) -> None:
        assert not StorageDb.__abstractmethods__
        assert isinstance(wire, AsyncBaseDb)

    async def test_upsert_run_defers_to_upsert_session(self, backend: StorageBackend, wire: StorageDb) -> None:
        # Agno skips the per-run write on NotImplementedError; runs persist inline via upsert_session.
        with pytest.raises(NotImplementedError):
            await wire.upsert_run(run={"run_id": "r1"}, session_id="s1")
        assert backend.calls == []

    async def test_agnos_own_compaction_stays_off(self, wire: StorageDb) -> None:
        """Agno enables its Agent-only compaction for a db with the sync record contract."""
        assert stores_compaction_records(wire) is False

    @pytest.mark.parametrize(
        ("call", "expected"),
        [
            (lambda db: db.get_user_memories(), []),
            (lambda db: db.get_user_memories(deserialize=False), ([], 0)),
            (lambda db: db.get_eval_runs(deserialize=False), ([], 0)),
            (lambda db: db.get_user_memory("m1"), None),
            (lambda db: db.upsert_user_memory({"memory": "kept nowhere"}), None),
            (lambda db: db.get_all_memory_topics(), []),
            (lambda db: db.get_traces(), ([], 0)),
            (lambda db: db.get_metrics(), ([], 0)),
            (lambda db: db.get_learnings(), []),
            (lambda db: db.delete_learning("l1"), False),
            (lambda db: db.table_exists("agno_sessions"), True),
            (lambda db: db.get_latest_schema_version("agno_sessions"), "2.0.0"),
        ],
    )
    async def test_surfaces_without_a_collection_store_nothing(
        self, backend: StorageBackend, wire: StorageDb, call: Any, expected: Any
    ) -> None:
        assert await call(wire) == expected
        assert backend.calls == []

    @pytest.mark.parity
    async def test_delete_removes_the_named_sessions_only(self, db: StorageDb) -> None:
        for session_id in ("s1", "s2", "s3"):
            await db.upsert_session(_Agno.session([_Agno.run("r1")], session_id=session_id))
        assert await db.delete_session("s2") is True
        assert [await db.get_session(sid) is not None for sid in ("s1", "s2", "s3")] == [True, False, True]
        assert await db.delete_sessions(["s3", "never-stored"]) is None
        assert [await db.get_session(sid) is not None for sid in ("s1", "s2", "s3")] == [True, False, False]

    async def test_a_forbidden_delete_is_reported_as_not_done(self, backend: StorageBackend, wire: StorageDb) -> None:
        """A PERMISSION_DENIED outcome is the one refusal ``GrpcStorage.remove`` raises: the db reports a failed delete."""
        await wire.upsert_session(_Agno.session([_Agno.run("r1")]))
        backend.refusals.append("PERMISSION_DENIED")

        assert await wire.delete_session("s1") is False
        assert await _Agno.run_ids(wire) == ["r1"]

    async def test_a_refused_delete_is_not_reported_as_done(self, backend: StorageBackend, wire: StorageDb) -> None:
        await wire.upsert_session(_Agno.session([_Agno.run("r1")]))
        backend.fail_next("DeleteRecord", StorageBackend.refusal())
        deleted = await wire.delete_session("s1")
        assert await _Agno.run_ids(wire) == ["r1"]
        assert deleted is False

    @pytest.mark.security
    @pytest.mark.parity
    async def test_delete_spares_a_session_owned_by_another_user(self, db: StorageDb) -> None:
        await db.upsert_session(_Agno.session([_Agno.run("r1")], user_id="u1"))
        await db.delete_session("s1", user_id="u2")
        assert await db.get_session("s1", user_id="u1") is not None

    @pytest.mark.parity
    async def test_rename_keeps_the_runs_and_stamps_the_update(self, db: StorageDb) -> None:
        await db.upsert_session(_Agno.session([_Agno.run("r0"), _Agno.run("r1")], created_at=1_700_000_000))
        renamed = await db.rename_session("s1", SessionType.AGENT, "Plans")
        assert isinstance(renamed, AgentSession)
        assert [run.run_id for run in renamed.runs or []] == ["r0", "r1"]
        assert renamed.updated_at is not None
        assert renamed.updated_at > 1_700_000_000
        assert await _Agno.run_ids(db) == ["r0", "r1"]
        stored = await db.get_session("s1", deserialize=False)
        assert isinstance(stored, dict)
        assert stored["updated_at"] == renamed.updated_at, "the rename is written, not only returned"
        assert "Plans" in {stored.get("session_name"), (stored.get("session_data") or {}).get("session_name")}
        assert await db.rename_session("never-stored", SessionType.AGENT, "Plans") is None

    @pytest.mark.parity
    async def test_rename_sets_the_name_where_agno_reads_it(self, db: StorageDb) -> None:
        await db.upsert_session(_Agno.session([_Agno.run("r0")], session_data={"session_state": {"k": 1}}))
        renamed = await db.rename_session("s1", SessionType.AGENT, "Plans")
        assert isinstance(renamed, AgentSession)
        assert renamed.session_data == {"session_state": {"k": 1}, "session_name": "Plans"}
        reloaded = await db.get_session("s1", SessionType.AGENT)
        assert isinstance(reloaded, AgentSession)
        assert reloaded.session_data == {"session_state": {"k": 1}, "session_name": "Plans"}

    @pytest.mark.security
    @pytest.mark.parity
    async def test_rename_by_another_user_changes_nothing_like_agnos_in_memory_db(self, db: StorageDb) -> None:
        from agno.db.in_memory import InMemoryDb

        reference = InMemoryDb()
        reference.upsert_session(_Agno.session([_Agno.run("r0")], user_id="u1"))
        await db.upsert_session(_Agno.session([_Agno.run("r0")], user_id="u1"))
        expected = reference.rename_session("s1", SessionType.AGENT, "Hijacked", user_id="u2")

        assert expected is None
        assert await db.rename_session("s1", SessionType.AGENT, "Hijacked", user_id="u2") is None
        stored = await db.get_session("s1", user_id="u1", deserialize=False)
        assert isinstance(stored, dict)
        assert "session_name" not in (stored.get("session_data") or {})
        renamed = await db.rename_session("s1", SessionType.AGENT, "Mine", user_id="u1")
        assert isinstance(renamed, AgentSession)
        assert (renamed.session_data or {}).get("session_name") == "Mine"


@pytest.mark.smoke
class TestAgentOverStorageDb:
    """A real Agno agent keeps its history through the db, over the storage service."""

    async def test_a_second_run_reads_the_first_one_from_storage(self, backend: StorageBackend) -> None:
        from agno.agent import Agent
        from litellm.types.utils import Choices, ModelResponse, Usage
        from litellm.types.utils import Message as LiteLLMMessage

        from digitalkin.community.agno.safe_litellm import SafeLiteLLM

        class _Client:
            def __init__(self) -> None:
                self.requests: list[list[dict[str, Any]]] = []

            async def acompletion(self, **kwargs: Any) -> ModelResponse:
                self.requests.append(kwargs["messages"])
                return ModelResponse(
                    id=f"resp-{len(self.requests)}",
                    model="gpt-5",
                    choices=[
                        Choices(
                            index=0,
                            finish_reason="stop",
                            message=LiteLLMMessage(role="assistant", content=f"answer {len(self.requests)}"),
                        )
                    ],
                    usage=Usage(prompt_tokens=10, completion_tokens=2, total_tokens=12),
                )

        client = _Client()

        def agent() -> Agent:
            # Each turn is its own task: a new model, a new db over a new storage strategy.
            model = SafeLiteLLM(id="gpt-5", append_trailing_user_message=False)
            model.get_client = lambda: client  # type: ignore[method-assign]
            return Agent(
                id="a1",
                model=model,
                db=StorageDb(storage=backend.client(dict(AGNO_STORAGE_CONFIG))),
                session_id="s1",
                add_history_to_context=True,
                telemetry=False,
            )

        first = await agent().arun("first question")
        second = await agent().arun("second question")

        assert (first.content, second.content) == ("answer 1", "answer 2")
        assert [(m["role"], m["content"]) for m in client.requests[1] if m["role"] != "system"] == [
            ("user", "first question"),
            ("assistant", "answer 1"),
            ("user", "second question"),
        ]
        stored = backend.data("agno_sessions", "s1")
        assert stored is not None
        assert [(run["run_id"], run["status"]) for run in stored["runs"]] == [
            (first.run_id, "COMPLETED"),
            (second.run_id, "COMPLETED"),
        ]
        assert isinstance(Message.model_validate(stored["runs"][0]["messages"][-1]), Message)

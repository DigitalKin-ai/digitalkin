"""No conversation content in the log of the Agno layer outside the debug lines meant to show it, tracebacks included.

Each test sends a recognisable text through one failure or drop path and reads every record of the
SDK logger the way a formatter writes it: message, arguments and traceback.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterator  # ruff: ignore[typing-only-standard-library-import]
from typing import Any

import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

import litellm
from ag_ui.core import DataSource, ImagePart, UrlSource
from agno.agent import Agent
from agno.exceptions import ModelProviderError, RunCancelledException
from agno.models.message import Message
from agno.session.agent import AgentSession

from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter
from digitalkin.community.agno.compaction import DkCompaction, HistoryCompactor, TokenCalibration
from digitalkin.community.agno.db import AGNO_STORAGE_CONFIG, StorageDb
from digitalkin.community.agno.hitl import HITL_STORAGE_CONFIG, AgnoHitlRunner, HitlEvents
from digitalkin.community.agno.models import AgUiStreamInput, ToolCallMetadata
from digitalkin.community.agno.module_toolkit import ModuleToolkit
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.services.communication.exceptions import ToolCallError
from tests.community.agno import test_safe_litellm as proxy
from tests.community.agno.agno_adapter_events import Speaker, WireStorage
from tests.community.agno.toolkits.toolkit_world import ScriptedCommunication, World
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.comp_community, pytest.mark.security]

SECRET = "ORNITHORYNQUE-47"


class Written(logging.Handler):
    """Every record of the SDK logger and its children, formatted with its traceback."""

    def __init__(self) -> None:
        """Take every level, without the debug lines that show content on purpose."""
        super().__init__(level=logging.DEBUG)
        self.addFilter(WrittenLog.hides_content)
        self.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Keep the formatted record."""
        self.lines.append(self.format(record))

    def leaks(self) -> list[str]:
        """The records that quote the conversation.

        Returns:
            The formatted records.
        """
        return [line for line in self.lines if SECRET in line]

    def about(self, *words: str) -> list[str]:
        """The records holding every one of ``words``.

        Returns:
            The formatted records.
        """
        return [line for line in self.lines if all(word in line for word in words)]


@pytest.fixture
def written() -> Iterator[Written]:
    """Capture the SDK logger at debug, whatever the root's handlers."""
    handler, sdk = Written(), logging.getLogger("digitalkin")
    level = sdk.level
    sdk.addHandler(handler)
    sdk.setLevel(logging.DEBUG)
    yield handler
    sdk.removeHandler(handler)
    sdk.setLevel(level)


class TestModels:
    """``AgUiStreamInput`` and the metadata a tool module returns."""

    def test_a_dropped_attachment_is_told_without_its_file_name(self, written: Written) -> None:
        part = {"type": "binary", "mimeType": "application/pdf", "id": "files:f1", "filename": f"{SECRET}.pdf"}
        kept = {**part, "url": f"https://x.io/{SECRET}"}

        AgUiStreamInput.model_validate({
            "thread_id": "t1",
            "run_id": "r1",
            "messages": [{"id": "u1", "role": "user", "content": [part, kept]}],
        })

        assert written.leaks() == []
        assert len(written.about("WARNING", "u1", "files:f1", "application/pdf")) == 1

    def test_a_tools_metadata_stays_out_of_the_log(self, written: Written) -> None:
        ToolCallMetadata.extract_tool_metadata({"metadata": {"query": SECRET}})

        assert written.leaks() == []


class TestHitl:
    """``AgnoHitlRunner`` and the messages of a pause."""

    def test_a_message_the_front_does_not_get_is_told_by_id_and_role(self, written: Written) -> None:
        HitlEvents.agno_messages_to_agui([
            Message(id="u1", role="user", content=[{"type": "image_url", "image_url": {"url": SECRET}}, SECRET]),
            Message(id="a1", role="assistant", tool_calls=[{"id": "c0", "function": {"arguments": SECRET}}]),
            Message(id="t1", role="tool", content=SECRET),
        ])

        assert written.leaks() == []
        assert len(written.about("DEBUG", "u1", "user")) == 2
        assert len(written.about("DEBUG", "a1", "c0")) == 1
        assert len(written.about("DEBUG", "t1", f"{len(SECRET)} characters")) == 1

    def test_a_part_the_model_does_not_get_is_told_without_its_value(self, written: Written) -> None:
        parts = [
            ImagePart(id="p1", source=UrlSource(value=f"https://x.io/{SECRET}")),
            ImagePart(id="p2", source=DataSource(value=SECRET, mime_type="image/png")),
        ]

        AgnoHitlRunner._content_text("m1", parts, [])

        assert written.leaks() == []
        assert [len(written.about("m1", part)) for part in ("p1", "p2")] == [1, 1]

    def test_a_failing_tools_factory_is_told_by_its_type_and_place(self, written: Written) -> None:
        def factory(_run_context: Any) -> list[Any]:
            if broken:
                raise LookupError(SECRET)
            return []

        broken: list[bool] = []
        runner = AgnoHitlRunner(
            agent=Agent(tools=factory, telemetry=False), storage=WireStorage(dict(HITL_STORAGE_CONFIG))
        )
        broken.append(True)

        assert runner._toolkit_map() == {}
        assert written.leaks() == []
        assert len(written.about("LookupError", "in factory")) == 1


class TestDb:
    """``StorageDb``: a session is the conversation, and a storage or validation error can quote it."""

    @staticmethod
    def _db() -> StorageDb:
        return StorageDb(storage=WireStorage(dict(AGNO_STORAGE_CONFIG)))

    async def test_a_session_that_cannot_be_saved(self, written: Written) -> None:
        session = AgentSession(session_id="s1", agent_id="a1", runs=[], metadata=SECRET)  # type: ignore[arg-type]

        assert await self._db().upsert_session(session) is None

        assert written.leaks() == []
        assert len(written.about("ERROR", "Session s1 not saved", "bytes")) == 1

    async def test_a_request_that_cannot_be_kept(self, written: Written) -> None:
        await self._db().keep_request({"session_id": "s1", "metadata": SECRET}, {"run_id": "r1:request"})

        assert written.leaks() == []
        assert len(written.about("ERROR", "r1:request", "s1")) == 1

    async def test_a_compaction_record_that_cannot_be_saved(self, written: Written) -> None:
        assert await self._db().upsert_compaction_record("s1", {"summary": SECRET, "tokens_before": SECRET}) is False

        assert written.leaks() == []
        assert len(written.about("WARNING", "Compaction record of session s1")) == 1

    async def test_a_storage_error_that_quotes_what_it_was_given(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def refuse(*_args: Any) -> None:
            await asyncio.sleep(0)
            msg = "refused"
            raise ValueError(msg) from LookupError(f"cannot encode {SECRET}")

        db = self._db()
        monkeypatch.setattr(db.storage, "upsert", refuse)

        assert await db.upsert_session(AgentSession(session_id="s1", agent_id="a1", runs=[])) is None
        await db.keep_request({"session_id": "s1"}, {"run_id": "r1:request"})
        assert await db.upsert_compaction_record("s1", {}) is False
        monkeypatch.setattr(db.storage, "read", refuse)
        assert await db.upsert_session(AgentSession(session_id="s1", agent_id="a1", runs=[])) is None

        assert written.leaks() == []
        assert len(written.about("s1", "ValueError", "LookupError", "in refuse")) == 4

    async def test_a_stored_session_that_cannot_be_read_back(self, written: Written) -> None:
        db = self._db()
        run = {"run_id": "r1", "agent_id": "a1", "session_id": "s1", "messages": [{"role": {"x": SECRET}}]}
        await db.storage.upsert("agno_sessions", "s1", {"session_id": "s1", "agent_id": "a1", "runs": [run]})

        with pytest.raises(Exception, match=SECRET):
            await db.get_session("s1")
        assert await db.get_runs(session_id="s1") == []

        assert written.leaks() == []
        assert len(written.about("ERROR", "Session s1", "ValidationError")) == 1
        assert len(written.about("ERROR", "runs not listed", "ValidationError")) == 1

    async def test_a_session_name_stays_out_of_the_log(self, written: Written) -> None:
        db = self._db()
        await db.upsert_session(AgentSession(session_id="s1", agent_id="a1", runs=[]))

        await db.rename_session("s1", None, SECRET)

        assert written.leaks() == []


class TestCompaction:
    """``HistoryCompactor``: the history it folds, the record it reads back."""

    @staticmethod
    def _request() -> list[Message]:
        return [
            Message(role="user", content=SECRET, from_history=True),
            Message(role="assistant", content=SECRET, from_history=True),
            Message(role="user", content=SECRET),
        ]

    @staticmethod
    def _compactor(monkeypatch: pytest.MonkeyPatch) -> HistoryCompactor:
        async def unreadable(_session_id: str) -> None:  # ruff: ignore[unused-async] - the db's signature
            raise LookupError(SECRET)

        db = StorageDb(storage=WireStorage(dict(AGNO_STORAGE_CONFIG)))
        monkeypatch.setattr(db, "get_compaction_record", unreadable)
        return HistoryCompactor(compaction=DkCompaction(compact_at_tokens=1), db=db, session_id="s1", model_id="gpt-5")

    async def test_a_history_that_cannot_be_folded_is_told_once_a_run(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        compactor, messages = self._compactor(monkeypatch), self._request()

        assert [await compactor.view(messages) for _ in range(3)] == [messages] * 3

        assert written.leaks() == []
        assert len(written.about("ERROR", "s1", "LookupError", "in unreadable")) == 1

    async def test_a_later_different_failure_is_told_too(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        compactor, messages = self._compactor(monkeypatch), self._request()
        outcomes: list[Exception | None] = [
            LookupError(SECRET),
            LookupError(SECRET),
            KeyError(SECRET),
            None,
            KeyError(SECRET),
        ]

        async def load() -> None:
            await asyncio.sleep(0)
            if (outcome := outcomes.pop(0)) is not None:
                raise outcome

        monkeypatch.setattr(compactor, "_load", load)
        monkeypatch.setattr(compactor.compaction, "compact_at_tokens", 10**9)
        for _ in range(5):
            await compactor.view(messages)

        assert written.leaks() == []
        assert len(written.about("ERROR", "LookupError")) == 1
        assert len(written.about("ERROR", "KeyError")) == 2, "a new type, then the same one after a success"

    async def test_a_forced_fold_and_a_calibration_that_fail(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        compactor, messages = self._compactor(monkeypatch), self._request()

        assert await compactor.force_fold(messages) is None
        await compactor.observe(messages, None, 100)

        assert written.leaks() == []
        assert len(written.about("ERROR", "s1", "LookupError")) == 1
        assert len(written.about("WARNING", "s1", "LookupError")) == 1

    def test_stored_token_samples_of_another_shape(self, written: Written) -> None:
        TokenCalibration.from_stored(SECRET)
        TokenCalibration.from_stored([[1_000, 2_000], SECRET, [SECRET, 5]])

        assert written.leaks() == []
        assert len(written.about("WARNING", "2 of 3")) == 1, "one line for the whole record"


class TestModuleToolkit:
    """``ModuleToolkit``: the arguments a tool is called with, what it streams, how it fails."""

    @staticmethod
    async def _call(frames: list[dict[str, Any]], **script: Any) -> None:
        world, info = World(ScriptedCommunication(frames, **script)), World.info()
        world.context.tool_cache.add(info)
        toolkit = ModuleToolkit(world.context, info, timeout_seconds=1)
        function = toolkit.async_functions[f"{info.slug}__search_documents"]
        await function.entrypoint(kwargs={"search_documents": {"query": SECRET, SECRET: 1}})

    @pytest.fixture(autouse=True)
    def _scratch_cwd(self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
        """``DefaultStorage`` writes beside the working directory: keep it out of the repo."""
        monkeypatch.chdir(tmp_path)

    async def test_a_completed_call(self, written: Written) -> None:
        custom = {"type": "CUSTOM", "name": "desktop", "value": {"url": f"https://x.io/{SECRET}"}, "subagentRunId": "s"}

        await self._call([
            {"root": {"protocol": "agui_custom", "event": custom}},
            {"root": {"protocol": "search_documents", "hits": [SECRET]}},
        ])

        assert written.leaks() == []
        assert len(written.about("INFO", "search_documents", "done in")) == 1

    @pytest.mark.parametrize(
        ("frame", "script", "told"),
        [
            ({"code": "MODULE_FAILED", "message": SECRET}, {}, "[MODULE_FAILED]"),
            ({"root": {"protocol": "stream.error", "code": "BUSY", "message": SECRET, "fatal": True}}, {}, "[BUSY]"),
            ({"root": {"protocol": "stream.cancelled", "reason": SECRET}}, {}, "[CANCELLED]"),
            ({"error": f"[{SECRET.replace('-', '_')}"}, {}, "no error code"),
            ({"root": {"protocol": "stream.heartbeat"}}, {"raises": LookupError(SECRET)}, "LookupError"),
            ({"root": {"protocol": "stream.heartbeat"}}, {"hang": True}, "TimeoutError"),
        ],
        ids=["module", "sentinel", "cancelled", "bare", "transport", "timeout"],
    )
    async def test_a_failed_call_is_told_once_by_its_code_or_type(
        self, written: Written, frame: dict[str, Any], script: dict[str, Any], told: str
    ) -> None:
        with pytest.raises(ToolCallError):
            await self._call([frame], **script)

        assert [line for line in written.lines if SECRET.split("-", maxsplit=1)[0] in line] == []
        warnings = written.about("WARNING", "search_documents")
        assert len(warnings) == 1
        assert told in warnings[0]

    @pytest.mark.parametrize("send", ["absent", "broken"])
    @pytest.mark.parametrize("with_run", [True, False], ids=["agent", "tool"])
    async def test_events_and_sources_that_cannot_be_relayed(self, written: Written, send: str, with_run: bool) -> None:
        async def broken(_message: Any) -> None:
            await asyncio.sleep(0)
            raise LookupError(SECRET)

        world = World(callbacks={} if send == "absent" else {"send_message": broken})
        if with_run:
            world.context.agui_run = AgUiRunState()
        setup_id = "setups:rag"
        written.lines.clear()
        sources = [{"url": f"https://x.io/{SECRET}", "title": SECRET}, {"url": f"ftp://{SECRET}"}, SECRET]
        for event in (
            {"activityType": "sources", "messageId": "s1", "content": {"sources": sources}},
            {"activityType": "PLAN", "messageId": "p1", "content": {"steps": SECRET}},
        ):
            await ModuleToolkit._relay_custom_event(
                world.context, {"root": {"protocol": "agui_activity_snapshot", "event": event}}, setup_id
            )
        await ModuleToolkit._relay_custom_event(
            world.context,
            {"root": {"protocol": "agui_custom", "event": {"name": "desktop", "value": {"url": SECRET}}}},
            setup_id,
        )

        assert written.leaks() == []
        assert [line for line in written.lines if setup_id not in line] == [], "each names the called tool's setup"
        assert len(written.about("DEBUG", "PLAN", "p1")) == 1
        assert len(written.about("desktop")) == 1
        assert len(written.about("WARNING", "2 of 3 sources")) == int(with_run), "one line for the whole snapshot"


class TestSafeLiteLLM:
    """``SafeLiteLLM``: a provider's error quotes the request, and the request is the conversation."""

    @staticmethod
    async def _fail(client: Any, content: str = "hi", *, stream: bool = True) -> None:
        model = proxy._model_with(client, delay_between_retries=0)
        request = [Message(role="user", content=content)], Message(role="assistant")
        with pytest.raises(proxy.ModelCallError, match=SECRET):
            if stream:
                async for _ in model.ainvoke_stream(*request):
                    pass
            else:
                await model.ainvoke(*request)

    @pytest.mark.parametrize("stream", [False, True], ids=["completion", "stream"])
    @pytest.mark.parametrize(
        ("error", "calls", "told"),
        [
            (litellm.ServiceUnavailableError, 2, ("ServiceUnavailableError (status 503)", "MODEL_UNAVAILABLE")),
            (litellm.RateLimitError, 2, ("RateLimitError (status 429)", "MODEL_RATE_LIMITED")),
            (litellm.APIConnectionError, 2, ("APIConnectionError", "MODEL_UNAVAILABLE")),
            (litellm.Timeout, 1, ("Timeout", "MODEL_TIMEOUT")),
            (litellm.BadRequestError, 1, ("BadRequestError (status 400)", "MODEL_REQUEST_INVALID")),
        ],
    )
    async def test_a_failed_request_is_told_by_its_type_status_and_code(
        self, written: Written, error: Any, calls: int, told: tuple[str, str], stream: bool
    ) -> None:
        failures = [error(message=f"cannot read {SECRET}", model="gpt-5", llm_provider="p") for _ in range(calls)]

        await self._fail(proxy._FakeClient(*failures), SECRET, stream=stream)

        assert written.leaks() == []
        *resent, failed = written.about("WARNING")
        assert all(word in failed for word in ("gpt-5", *told)), "one line for the failure, with its code"
        assert ("first chunk never" in failed) is stream
        assert [told[0] in line and "resending" in line for line in resent] == [True] * (calls - 1)

    @pytest.mark.parametrize(
        ("code", "text", "calls", "told"),
        [
            ("504", SECRET, 1, "status 504): MODEL_STREAM_INTERRUPTED"),
            ("400", SECRET, 1, "status 400): MODEL_STREAM_INTERRUPTED"),
            ("400", f"prompt is too long: {SECRET}", 1, "status 400): MODEL_CONTEXT_LENGTH_EXCEEDED"),
            ("429", SECRET, 2, "status 429): MODEL_STREAM_INTERRUPTED"),
        ],
        ids=["timeout", "rejection", "overflow", "rate-limit"],
    )
    async def test_an_error_frame_is_told_by_its_status(
        self, written: Written, code: str, text: str, calls: int, told: str
    ) -> None:
        frame = proxy.TestErrorFrameAfterPing._error_frame(code, text)

        await self._fail(proxy._SseProxy(*[frame] * calls))

        assert written.leaks() == []
        *resent, failed = written.about("WARNING")
        assert all(word in failed for word in ("gpt-5", told, "first chunk never"))
        assert ["429" in line and "resending" in line for line in resent] == [True] * (calls - 1)

    async def test_a_stream_failing_on_an_error_of_no_code_is_left_to_its_caller(self, written: Written) -> None:
        model = proxy._model_with(proxy._FakeClient(LookupError(SECRET)))

        with pytest.raises(LookupError):
            async for _ in model.ainvoke_stream([Message(role="user", content="hi")], Message(role="assistant")):
                pass

        assert written.leaks() == []
        assert written.about("WARNING") == [], "the adapter tells it with the run, or the caller of the model"
        assert len(written.about("DEBUG", "gpt-5", "LookupError", "first chunk never")) == 1

    async def test_a_cancel_between_two_attempts_is_not_a_failure(self, written: Written) -> None:
        cancel = asyncio.Event()

        class Dropping:
            def __iter__(self) -> Any:
                cancel.set()
                raise proxy.TestStreamDropRetry._drop(pre_first_chunk=True)

        model = proxy._model_with(proxy._FakeClient(Dropping()), cancel_event=cancel)
        with pytest.raises(RunCancelledException):
            async for _ in model.ainvoke_stream([Message(role="user", content="hi")], Message(role="assistant")):
                pass

        assert len(written.about("WARNING", "cancelled")) == 1
        assert written.about("failed") == []

    async def test_an_overflow_is_told_folded_only_when_it_was(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        compactor = TestCompaction._compactor(monkeypatch)
        folded: list[list[Message]] = [[Message(role="user", content="short")]]

        async def force_fold(*_args: Any) -> list[Message] | None:
            await asyncio.sleep(0)
            return folded.pop() if folded else None

        monkeypatch.setattr(compactor, "force_fold", force_fold)
        overflow = [
            litellm.ContextWindowExceededError(message=SECRET, model="gpt-5", llm_provider="p") for _ in range(2)
        ]
        done = proxy._model_with(proxy._FakeClient(overflow[0], proxy._chunks("Done")), compactor=compactor)
        async for _ in done.ainvoke_stream([Message(role="user", content="hi")], Message(role="assistant")):
            pass
        assert len(written.about("WARNING", "context window", "folded")) == 1
        assert written.about("failed") == []

        written.lines.clear()
        model = proxy._model_with(proxy._FakeClient(overflow[1]), compactor=compactor)
        with pytest.raises(proxy.ModelCallError):
            async for _ in model.ainvoke_stream([Message(role="user", content="hi")], Message(role="assistant")):
                pass
        assert written.about("folded") == []
        assert len(written.about("WARNING", "MODEL_CONTEXT_LENGTH_EXCEEDED")) == 1

    async def test_rejected_images_are_told_without_the_providers_text(self, written: Written) -> None:
        rejection = litellm.BadRequestError(message=f"cannot fetch image {SECRET}", model="gpt-5", llm_provider="p")
        client = proxy._FakeClient(rejection, proxy._completion("Done"))

        await proxy._model_with(client).ainvoke(proxy._media_turn(), Message(role="assistant"))

        assert written.leaks() == []
        assert len(written.about("WARNING", "gpt-5", "images")) == 1

    def test_a_tool_definition_stays_out_of_the_log(self, written: Written) -> None:
        union = {"oneOf": [{"const": SECRET}], "anyOf": [{"type": "string"}], "discriminator": {"mapping": SECRET}}
        function = {"name": "search", "parameters": {"type": "object", "properties": {"q": union}}, "extra": SECRET}

        proxy._safe_model().get_request_params(tools=[{"type": "function", "function": function}])

        assert written.leaks() == []

    def test_what_every_request_loses_is_a_warning_once(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The same history is formatted for each request of a run: its losses are told once."""
        proxy.TestContextWindowTrim._count_chars(monkeypatch)
        model = proxy._safe_model()
        model.input_tokens, model.max_tool_result_chars = 400, 50
        messages = [
            Message(role="tool", tool_call_id="c0", content=SECRET, from_history=True),
            Message(role="user", content=SECRET * 30, from_history=True),
            Message(role="assistant", tool_calls=[proxy._tool_call("c1")], from_history=True),
            Message(role="tool", tool_call_id="c1", content=SECRET * 9, from_history=True),
            Message(role="user", content="hi"),
        ]

        for _ in range(3):
            model._format_messages(messages)

        assert written.leaks() == []
        assert len(written.about("WARNING", "c0")) == 1
        assert len(written.about("WARNING", "c1", "50 of")) == 1
        assert len(written.about("WARNING", "context window")) == 1

    def test_a_later_different_loss_is_told_too(self, written: Written, monkeypatch: pytest.MonkeyPatch) -> None:
        proxy.TestContextWindowTrim._count_chars(monkeypatch)
        model = proxy._safe_model()
        model.input_tokens = 400

        for turns in (2, 5):
            model._format_messages([
                Message(role="tool", tool_call_id=f"c{turns}", content="", from_history=True),
                *(Message(role="user", content="x" * 250, from_history=True) for _ in range(turns)),
                Message(role="user", content="hi"),
            ])

        assert [len(written.about("WARNING", f"('c{turns}', 0)")) for turns in (2, 5)] == [1, 1]
        assert len(written.about("WARNING", "context window")) == 2


class TestAdapter:
    """``AgnoStreamAdapter``: provider texts, tool failures and sources."""

    @staticmethod
    def _started() -> tuple[AgnoStreamAdapter, Any]:
        lead, adapter = Speaker("r1", name="Ada", ident="ada"), AgnoStreamAdapter()
        adapter.to_digitalkin_events(lead.started())
        return adapter, lead

    @pytest.mark.parametrize(
        ("raised", "told"),
        [
            (ModelProviderError(f"rate limit on the prompt {SECRET}"), "MODEL_RATE_LIMITED"),
            (ModelProviderError(f"refused: {SECRET}"), "UNKNOWN"),
            (ValueError(f"cannot read {SECRET}"), "ValueError"),
        ],
        ids=["provider", "provider-without-cause", "unmapped"],
    )
    def test_a_failed_run_is_told_by_its_code_or_type(self, written: Written, raised: Exception, told: str) -> None:
        adapter, lead = self._started()

        adapter.to_digitalkin_events(lead.failed(raised))

        assert written.leaks() == []
        assert len(written.about("ERROR", "r1", told)) == 1
        assert written.about("WARNING") == []

    @pytest.mark.parametrize(
        ("error_type", "told"),
        [
            ("input_check_error", ("input_check_error", "INPUT_REJECTED")),
            ("output_check_error", ("output_check_error", "OUTPUT_REJECTED")),
            ("model_authentication_error", ("model_authentication_error", "MODEL_AUTHENTICATION_FAILED")),
            (None, ("no error type", "UNKNOWN")),
            ("run_cancelled_error", None),
            ("RUN_CANCELLED", None),
            ("MODEL_TIMEOUT", ("MODEL_TIMEOUT",)),
        ],
    )
    def test_a_lost_run_is_told_once_at_error_whatever_the_cause(
        self, written: Written, error_type: str | None, told: tuple[str, ...] | None
    ) -> None:
        """A cancel is not an error: the runner's guard tells it."""
        adapter, lead = self._started()
        event = lead.failed(ValueError(SECRET))
        event.error_type = error_type

        adapter.to_digitalkin_events(event)

        assert written.leaks() == []
        assert written.about("WARNING") == []
        assert len(written.about("ERROR", "r1")) == int(told is not None)
        assert len(written.about("ERROR", "r1", *(told or ()))) == int(told is not None)

    def test_a_failed_subagent_is_told_by_its_name_and_code(self, written: Written) -> None:
        adapter, _ = self._started()
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")

        for event in (member.started(), member.failed(ModelProviderError(f"overloaded: {SECRET}"))):
            adapter.to_digitalkin_events(event)

        assert written.leaks() == []
        assert len(written.about("WARNING", "Bo", "m1", "model_provider_error", "MODEL_OVERLOADED")) == 1
        assert len(written.about("WARNING")) == 1
        assert written.about("ERROR") == []

    def test_a_cancelled_subagent_is_not_a_warning(self, written: Written) -> None:
        adapter, _ = self._started()
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")

        for event in (member.started(), member.failed(RunCancelledException(SECRET))):
            adapter.to_digitalkin_events(event)

        assert len(written.about("INFO", "Bo", "m1", "RUN_CANCELLED")) == 1
        assert written.about("WARNING") == written.about("ERROR") == []

    @pytest.mark.parametrize("flagged", [True, False], ids=["on-its-completion", "alone"])
    def test_a_failed_tool_is_told_by_its_name_and_call(self, written: Written, flagged: bool) -> None:
        adapter, lead = self._started()
        tool = Speaker.tool("t1", tool_args={"q": SECRET}, result=SECRET, tool_call_error=True)

        adapter.to_digitalkin_events(lead.tool_started(tool))
        adapter.to_digitalkin_events(lead.tool_completed(tool, SECRET) if flagged else lead.tool_failed(tool, SECRET))

        assert written.leaks() == []
        assert len(written.about("search", "t1", "failed")) == 1

    def test_a_module_tools_failure_is_left_to_its_toolkit(
        self, written: Written, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        world, info = World(ScriptedCommunication([])), World.info()
        world.context.tool_cache.add(info)
        toolkit = ModuleToolkit(world.context, info)
        adapter, lead = self._started()
        adapter.set_toolkits({"search": toolkit})
        tool = Speaker.tool("t1", tool_args={"q": SECRET}, result=SECRET, tool_call_error=True)

        adapter.to_digitalkin_events(lead.tool_started(tool))
        adapter.to_digitalkin_events(lead.tool_completed(tool, SECRET))

        assert written.leaks() == []
        assert len(written.about("DEBUG", "search", "t1", "failed")) == 1
        assert written.about("INFO", "search") == []

    def test_a_dropped_source_is_told_without_its_url_or_title(self, written: Written) -> None:
        adapter, lead = self._started()
        cited = Speaker.cited((f"ftp://x.io/{SECRET}", SECRET), (None, SECRET))

        for event in (
            lead.content("a", citations=cited),
            lead.content("b", citations=cited),
            lead.custom(name="source_citation", value=SECRET),
            lead.custom(name="", value=SECRET),
        ):
            adapter.to_digitalkin_events(event)

        assert written.leaks() == []
        assert len(written.about("WARNING", "without url")) == 1, "the provider repeats its citations on every delta"

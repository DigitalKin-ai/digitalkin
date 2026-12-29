"""No content in the log of the agent toolkits outside the debug lines meant to show it, tracebacks included.

Each test sends a recognisable text through one failure or drop path and reads every record of the SDK
logger the way a formatter writes it: message, arguments and traceback.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator  # ruff: ignore[typing-only-standard-library-import]
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import grpc
import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from ag_ui.core import Context as AgUiContext

from digitalkin.community.agno.toolkits import ChatHistoryTools, KinsManager, ServicesManager
from digitalkin.community.agno.toolkits.base import DkToolkit
from digitalkin.community.agno.toolkits.connection import ConnectionCatalog, ConnectionToolkit
from digitalkin.community.agno.toolkits.graph import GraphTools, TripleIn
from digitalkin.community.agno.toolkits.knowledge import KnowledgeTools
from digitalkin.community.agno.toolkits.media_viewer import MediaViewerTools
from digitalkin.community.agno.toolkits.module_toolkits import ModuleToolkits
from digitalkin.community.agno.toolkits.registry.loader.action import LoadActionCtx, LoadConnectionAction
from digitalkin.community.agno.toolkits.registry.services.action import ServiceSection
from digitalkin.community.agno.toolkits.user_profile import UserProfileTools
from digitalkin.grpc_servers.exceptions import (
    CircuitOpenError,
    OperationRefusedError,
    PermissionDeniedError,
    ServerError,
    TransientServerError,
)
from digitalkin.grpc_servers.utils.grpc_error_handler import GrpcErrorHandlerMixin
from digitalkin.models.services.knowledge import ConnectionTool, ConnectionToolOutput, ConnectionToolset
from digitalkin.models.services.registry import SetupSummary
from digitalkin.services.filesystem.default_filesystem import DefaultFilesystem
from digitalkin.services.filesystem.exceptions import FilesystemServiceError
from digitalkin.services.knowledge.exceptions import ConnectionToolError, KnowledgeServiceError
from digitalkin.services.registry.exceptions import RegistryServiceError
from digitalkin.services.setup.exceptions import SetupServiceError
from digitalkin.services.user_profile.exceptions import UserProfileServiceError
from tests.community.agno.toolkits import test_registry_managers as managers
from tests.community.agno.toolkits.graph_support import Broken, Out, Setup, Telos
from tests.community.agno.toolkits.toolkit_world import LoadRig, RefusingRegistry, World
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.comp_community, pytest.mark.security]

SECRET = "ORNITHORYNQUE-47"


class Written(logging.Handler):
    """Every record the ``community`` package writes on the SDK logger, formatted with its traceback."""

    def __init__(self) -> None:
        """Take every level, without the debug lines that show content on purpose."""
        super().__init__(level=logging.DEBUG)
        self.addFilter(WrittenLog.hides_content)
        self.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Keep the formatted record; the layers below have their own tests."""
        if "/digitalkin/community/" in record.pathname:
            self.lines.append(self.format(record))

    def leaks(self) -> list[str]:
        """The records that quote the content.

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


class TestNotices:
    """The events and sources a toolkit adds to the agent's stream."""

    @staticmethod
    def _toolkit(send: Any) -> DkToolkit:
        return DkToolkit("kit", [], World(callbacks={"send_message": send} if send else {}).context)

    async def test_an_event_not_sent_is_told_by_its_name(self, written: Written) -> None:
        kit = self._toolkit(AsyncMock(side_effect=RuntimeError(SECRET)))

        await kit._notify("knowledge_searched", {"query": SECRET})

        assert written.leaks() == []
        assert len(written.about("ERROR", "knowledge_searched", "RuntimeError")) == 1

    async def test_a_source_that_does_not_validate_is_told_without_its_text(self, written: Written) -> None:
        await self._toolkit(AsyncMock())._cite(f"not a url {SECRET}", title=SECRET, description=SECRET)

        assert written.leaks() == []
        assert len(written.about("WARNING", "url_parsing")) == 1

    @pytest.mark.parametrize("send", [None, AsyncMock(side_effect=RuntimeError(SECRET))], ids=["no-stream", "failing"])
    async def test_a_source_not_sent_is_told_by_its_site(self, written: Written, send: Any) -> None:
        await self._toolkit(send)._cite(f"https://docs.example.com/{SECRET}", title=SECRET)

        assert written.leaks() == []
        assert len(written.about("docs.example.com")) == 1


class Rpc(grpc.RpcError):
    """A failed call, as the gRPC client raises it."""

    def __init__(self, code: grpc.StatusCode) -> None:
        """Keep the status."""
        super().__init__(SECRET)
        self._code = code

    def code(self) -> grpc.StatusCode:
        """The status.

        Returns:
            The code.
        """
        return self._code


class TestReaders:
    """The toolkits that read a service for the agent."""

    async def test_a_history_that_cannot_be_read_is_told_once(self, written: Written) -> None:
        kit = ChatHistoryTools(session_id="missions:m1")
        kit.host = SimpleNamespace(  # type: ignore[assignment]
            aget_session_messages=AsyncMock(side_effect=RuntimeError(SECRET)),
            aget_session=AsyncMock(side_effect=ValueError(SECRET)),
        )

        await kit.outline_chat_history()

        assert written.leaks() == []
        assert len(written.about("WARNING", "missions:m1", "RuntimeError")) == 1
        assert len([line for line in written.lines if not line.startswith("DEBUG")]) == 1

    async def test_a_refused_search_does_not_quote_the_query(self, written: Written) -> None:
        kit = KnowledgeTools(SimpleNamespace(search=AsyncMock(side_effect=KnowledgeServiceError(SECRET))))  # type: ignore[arg-type]

        await kit.search_knowledge_base(SECRET)

        assert written.leaks() == []

    async def test_a_profile_that_cannot_be_read_does_not_quote_the_service(self, written: Written) -> None:
        profile = SimpleNamespace(get_user_profile=AsyncMock(side_effect=UserProfileServiceError(SECRET)))

        await UserProfileTools(profile).get_user_profile()  # type: ignore[arg-type]

        assert written.leaks() == []

    @pytest.mark.parametrize("content_type", ["image/png", "video/mpeg", "application/octet-stream"])
    async def test_a_media_is_told_by_its_id_type_and_size(self, written: Written, content_type: str) -> None:
        record = SimpleNamespace(
            id="files:f1", name=f"{SECRET}.png", content=b"abc", content_type=content_type, size_bytes=3
        )
        kit = MediaViewerTools(
            SimpleNamespace(get_file=AsyncMock(return_value=record)), image=True, audio=True, video=True
        )  # type: ignore[arg-type]

        result = await kit.view_image("files:f1")

        assert SECRET in str(result.content), "the agent still gets the name"
        assert written.leaks() == []
        assert len(written.about("DEBUG", "files:f1", content_type, "3 bytes")) == 1

    @pytest.mark.parametrize(
        ("error", "cause", "level"),
        [
            (TransientServerError(SECRET), CircuitOpenError(SECRET), "WARNING"),
            (ServerError(SECRET), Rpc(grpc.StatusCode.NOT_FOUND), "WARNING"),
            (ServerError(SECRET), Rpc(grpc.StatusCode.INVALID_ARGUMENT), "DEBUG"),
            (TransientServerError(SECRET), Rpc(grpc.StatusCode.UNAVAILABLE), "DEBUG"),
            (FilesystemServiceError(SECRET), OperationRefusedError("FILE_NOT_FOUND", SECRET), "DEBUG"),
            (PermissionDeniedError(SECRET), None, "DEBUG"),
            (KeyError(SECRET), None, "WARNING"),
        ],
        ids=["circuit-open", "missing", "refused", "unavailable", "in-band", "denied", "unexpected"],
    )
    async def test_a_media_that_cannot_be_read_is_told_once(
        self, written: Written, error: Exception, cause: Exception | None, level: str
    ) -> None:
        """The service raises through its error handler; what neither it nor its client told is told here."""

        class Files(GrpcErrorHandlerMixin):
            failed_call_as_service_error = True

            async def get_file(self, *_: Any, **__: Any) -> None:
                async with self.handle_grpc_errors("GetFile", FilesystemServiceError):
                    raise error from cause

        kit = MediaViewerTools(Files(), image=True, audio=False, video=False)  # type: ignore[arg-type]

        result = await kit.view_image("files:f1")

        assert str(result.content).startswith("Error: could not fetch media files:f1: ")
        assert written.leaks() == []
        assert len(written.about("files:f1")) == 1
        (line,) = written.about(level, "files:f1")
        assert ("Traceback" in line) is (level == "WARNING")

    async def test_a_media_missing_from_the_local_files_is_a_warning(self, written: Written) -> None:
        """The local strategy logs nothing itself."""
        files = DefaultFilesystem("missions:m1", "setups:s1", "setup_versions:v1")

        await MediaViewerTools(files, image=True, audio=False, video=False).view_image("files:f1")

        assert len(written.about("WARNING", "files:f1", "FilesystemServiceError")) == 1

    @pytest.mark.parametrize("error", [RuntimeError(SECRET), FilesystemServiceError(SECRET)])
    async def test_a_media_lost_outside_the_service_handler_is_a_warning(
        self, written: Written, error: Exception
    ) -> None:
        files = SimpleNamespace(get_file=AsyncMock(side_effect=error))

        await MediaViewerTools(files, image=True, audio=False, video=False).view_image("files:f1")  # type: ignore[arg-type]

        assert written.leaks() == []
        assert len(written.about("WARNING", "files:f1", type(error).__name__, "Traceback")) == 1

    def test_a_toolkit_that_cannot_be_built_is_told_by_its_ids(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def broken(**_: Any) -> None:
            raise ValueError(SECRET)

        monkeypatch.setattr("digitalkin.community.agno.module_toolkit.ModuleToolkit", broken)

        assert ModuleToolkits._toolkit(World().context, World.info(), None) is None
        assert written.leaks() == []
        assert len(written.about("WARNING", "setups:rag", "modules:rag", "ValueError")) == 1


class TestConnections:
    """The connections of the user and the tools they offer."""

    @staticmethod
    def _toolset() -> ConnectionToolset:
        tool = ConnectionTool(name="create_issue", title="", description="", input_schema={})
        return ConnectionToolset(
            connection_id="connections:c1", provider="linear", title="Linear", instructions="", tools=[tool]
        )

    def test_a_list_that_does_not_parse_is_told_without_its_value(self, written: Written) -> None:
        entry = AgUiContext(description="connection_tools", value=json.dumps([{"title": SECRET}]))

        assert ConnectionCatalog.from_context([entry]) == []
        assert written.leaks() == []
        assert len(written.about("WARNING", "connection_id", "missing")) == 1

    @pytest.mark.parametrize(
        ("error", "level", "said"),
        [
            (KnowledgeServiceError(SECRET), "DEBUG", "KnowledgeServiceError"),
            (ValueError(SECRET), "WARNING", "ValueError"),
            (ConnectionToolError("CONNECTION_DISABLED", SECRET), "WARNING", "CONNECTION_DISABLED"),
        ],
        ids=["service", "value", "refused"],
    )
    async def test_a_failed_call_is_told_by_its_tool(
        self, written: Written, error: Exception, level: str, said: str
    ) -> None:
        kit = ConnectionToolkit(
            self._toolset(),
            SimpleNamespace(call_connection_tool=AsyncMock(side_effect=error)),  # type: ignore[arg-type]
        )

        answer = await kit._entrypoint("linear__create_issue", "create_issue")(title=SECRET)

        assert SECRET in answer, "the agent still reads the reason"
        assert written.leaks() == []
        assert len(written.about(level, "connections:c1", "create_issue", said)) == 1

    async def test_an_error_answered_by_the_tool_is_told_by_its_size(self, written: Written) -> None:
        output = ConnectionToolOutput(is_error=True, text=SECRET, structured_content=None, truncated=False)
        kit = ConnectionToolkit(
            self._toolset(),
            SimpleNamespace(call_connection_tool=AsyncMock(return_value=output)),  # type: ignore[arg-type]
        )

        await kit._entrypoint("linear__create_issue", "create_issue")()

        assert written.leaks() == []
        assert len(written.about("connections:c1", "create_issue", f"{len(SECRET)} characters")) == 1


class TestLoader:
    """``load_manager``."""

    async def test_a_call_sent_as_a_json_string_stays_out_of_the_log(self, written: Written) -> None:
        rig = LoadRig()

        await rig.loader.run_paused({"action": json.dumps({"action": SECRET, "setup_id": SECRET})})

        assert written.leaks() == []

    async def test_a_tool_that_does_not_resolve_is_told_without_the_error_text(self, written: Written) -> None:
        rig = await LoadRig(schema_error=RuntimeError(SECRET)).populate()

        answer = await rig.load("setups:rag")

        assert answer["metadata"]["success"] is False
        assert written.leaks() == []
        assert len(written.about("WARNING", "setups:rag", "RuntimeError")) == 1

    @pytest.mark.parametrize(
        ("error", "level", "said"),
        [
            (ConnectionToolError("CONNECTION_DISABLED", SECRET), "WARNING", "CONNECTION_DISABLED"),
            (ValueError(SECRET), "WARNING", "ValueError"),
            (KnowledgeServiceError(SECRET), "DEBUG", "KnowledgeServiceError"),
        ],
        ids=["refused", "value", "service"],
    )
    async def test_a_connection_not_loaded_has_the_level_of_a_failed_call(
        self, written: Written, error: Exception, level: str, said: str
    ) -> None:
        context = World().context
        context.knowledge = SimpleNamespace(get_connection_tools=AsyncMock(side_effect=error))  # type: ignore[assignment]
        ctx = LoadActionCtx(context=context, base_tools=[], notify=AsyncMock())

        outcome = await LoadConnectionAction(connection_id="connections:c1").execute(ctx)

        assert outcome.ok is False
        assert written.leaks() == []
        assert len(written.about(level, "connections:c1", said)) == 1

    async def test_a_registry_that_does_not_answer_is_told_without_the_error_text(self, written: Written) -> None:
        rig = LoadRig(registry=RefusingRegistry(setup_error=RegistryServiceError(SECRET)))

        answer = await rig.load("setups:rag")

        assert "the registry failed to answer" in answer["error"]
        assert written.leaks() == []
        assert len(written.about("DEBUG", "setups:rag", "RegistryServiceError")) == 1

    async def test_an_unexpected_failure_keeps_its_type_and_place(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rig = LoadRig()
        monkeypatch.setattr(
            "digitalkin.community.agno.toolkits.registry.loader.action.LoadToolAction.execute",
            AsyncMock(side_effect=KeyError(SECRET)),
        )

        await rig.load("setups:rag")

        assert written.leaks() == []
        assert len(written.about("ERROR", "KeyError", "Traceback")) == 1


class TestRegistry:
    """The managers of tools, services and kins."""

    @staticmethod
    async def _service(content: dict[str, Any], structure: dict[str, str]) -> tuple[ServicesManager, Any, str]:
        setup, registry = managers._stores()
        created = await setup.create_setup({"name": "Shop", "content": content, "structure": structure})
        return ServicesManager(setup, registry), setup, created.id

    @pytest.mark.parametrize(
        "action",
        [
            {"action": "update", "name": "x", "content": {SECRET: 2}, "structure": {}},
            {"action": "update", "name": "x", "content": {"a": 1}, "structure": {SECRET: "x"}},
            {"action": "update_structure", "entries": {SECRET: ""}},
            {"action": "update_structure", "entries": {f"nowhere_{SECRET}": "x"}},
            {"action": "append", "path": "new", "value": [SECRET], "structure": {"new.0": SECRET}},
            {"action": "patch", "path": SECRET, "value": f"{SECRET}\\nb\\nc", "structure": {}},
            {"action": "patch", "path": SECRET, "value": 3, "structure": {}, "literal_escapes": True},
            {"action": "load", "key": SECRET},
            {"action": "load", "key": f"nowhere_{SECRET}"},
            {"action": "load", "key": "items.0"},
            {"action": "structure", "prefix": "items.0"},
            {"action": "get"},
            {"action": "search", "query": SECRET},
            {"action": SECRET},
        ],
        ids=lambda action: str(action["action"]),
    )
    async def test_an_action_stays_out_of_the_log(self, written: Written, action: dict[str, Any]) -> None:
        manager, _, setup_id = await self._service({SECRET: 1, "items": [SECRET]}, {SECRET: SECRET, "items[0]": SECRET})

        await manager.services_manager({**action, "setup_id": setup_id})

        assert written.leaks() == []

    async def test_a_large_structure_left_out_of_a_search_is_told_by_its_size(
        self, written: Written, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS", "10")
        row = SetupSummary(setup_id="setups:big", name="Big", setup_version="1.0.0", structure={SECRET: SECRET})
        registry = SimpleNamespace(search_setups=AsyncMock(return_value=[row]))

        await ServicesManager(managers._stores()[0], registry).services_manager({"action": "search"})  # type: ignore[arg-type]

        assert written.leaks() == []
        assert len(written.about("DEBUG", "setups:big", "1 entries")) == 1

    @pytest.mark.parametrize(
        ("error", "level"),
        [(SetupServiceError(SECRET), "DEBUG"), (ValueError(SECRET), "DEBUG"), (KeyError(SECRET), "ERROR")],
        ids=["service", "value", "unexpected"],
    )
    async def test_a_failed_action_is_told_by_its_type(self, written: Written, error: Exception, level: str) -> None:
        manager, setup, setup_id = await self._service({"a": 1}, {})
        setup.get_setup = AsyncMock(side_effect=error)

        answer = await manager.services_manager({"action": "get", "setup_id": setup_id})

        assert SECRET in answer, "the agent still reads the reason"
        assert written.leaks() == []
        assert len(written.about(level, "get", type(error).__name__)) == 1

    async def test_a_refused_keyed_read_is_told_by_its_type(self, written: Written) -> None:
        manager, setup, setup_id = await self._service({"a": SECRET}, {})
        read = setup.get_setup

        async def whole_only(data: dict[str, Any]) -> Any:
            if data.get("structure_key"):
                raise SetupServiceError(SECRET)
            return await read(data)

        setup.get_setup = whole_only

        answer = await manager.services_manager({"action": "load", "setup_id": setup_id, "key": "a"})

        assert SECRET in answer, "the agent still reads the value"
        assert written.leaks() == []
        assert len(written.about("DEBUG", setup_id, "SetupServiceError")) == 1

    async def test_a_schema_that_cannot_be_read_is_told_by_its_module(self, written: Written) -> None:
        context = SimpleNamespace(
            callbacks=SimpleNamespace(invalidate_setup=self._refuse),
            get_module_config_schema=AsyncMock(side_effect=ConnectionError(SECRET)),
            session=SimpleNamespace(current_ids=lambda: {"mission_id": "missions:m1"}),
        )
        manager = KinsManager(*managers._stores(), context=context)  # type: ignore[arg-type]

        await manager.kins_manager({"action": "update", "setup_id": "setups:isaac", "name": "I", "content": {"a": 1}})

        assert written.leaks() == []
        assert len(written.about("WARNING", "modules:isaac", "ConnectionError")) == 1
        assert len(written.about("ERROR", "RuntimeError")) == 1, "the cache that could not be cleared"

    @staticmethod
    def _refuse() -> None:
        raise RuntimeError(SECRET)

    async def test_a_hidden_field_kept_as_stored_is_not_named(self, written: Written) -> None:
        context = SimpleNamespace(
            callbacks=SimpleNamespace(),
            get_module_config_schema=AsyncMock(return_value={"type": "object", "properties": {}}),
            session=SimpleNamespace(current_ids=lambda: {"mission_id": "missions:m1"}),
        )
        setup, registry = managers._stores()
        setup.setups["setups:isaac"].current_setup_version.content[SECRET] = 1
        manager = KinsManager(setup, registry, context=context)  # type: ignore[arg-type]

        await manager.kins_manager({
            "action": "update",
            "setup_id": "setups:isaac",
            "name": "I",
            "content": {"agent": "x", SECRET: 1},
        })

        assert written.leaks() == []

    async def test_a_section_that_fails_is_told_by_its_rank(self, written: Written) -> None:
        manager, _, setup_id = await self._service({"title": "x"}, {})
        manager.bind_writer(
            managers._Writer({  # type: ignore[arg-type]
                "broken": [RuntimeError(SECRET)],
                "cut": [f'"{SECRET}'],
                "good": ['"Welcome"'],
            })
        )

        await manager.services_manager({
            "action": "generate",
            "setup_id": setup_id,
            "brief": SECRET,
            "sections": [
                ServiceSection(path=path, instructions=f"write {key}", summary=SECRET).model_dump()
                for path, key in ((f"a{SECRET}", "broken"), (f"b{SECRET}", "cut"), (f"c{SECRET}", "good"))
            ],
        })

        assert written.leaks() == []
        assert len(written.about("WARNING", setup_id, "Section 0 of 3", "RuntimeError")) == 1
        assert len(written.about("WARNING", setup_id, "Section 1 of 3", "ValueError")) == 1
        assert len(written.about("WARNING")) == 2


class TestGraph:
    """The knowledge-graph toolkit."""

    @pytest.fixture(autouse=True)
    def _fresh(self) -> Iterator[None]:
        Setup.reset()
        yield
        Setup.reset()

    async def test_a_refused_edit_is_told_without_its_triples(self, written: Written) -> None:
        kit = GraphTools(Setup.graph())
        change = [
            TripleIn(subject=SECRET, predicate="p", object=SECRET, datatype="xsd:integer"),
            TripleIn(subject=f"<{SECRET}>", predicate="p", object="b"),
        ]

        Out.refused(await kit.edit("notes", add_triples=change))

        assert written.leaks() == []
        assert len(written.about("INFO", "edit", "notes", "invalid_input")) == 1

    async def test_a_refused_query_is_told_without_its_text(self, written: Written) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.import_graph("notes", content=f'<urn:a> <urn:b> "{SECRET}" .'))

        await kit.search(graph_ids=["notes"], sparql=f"SELECT ?s WHERE {{ ?s <urn:{SECRET}> ")
        await kit.search(graph_ids=["notes"], sparql="SELECT ?s ?o WHERE { ?s ?p ?o }", limit=1)

        assert written.leaks() == []

    async def test_an_unexpected_failure_keeps_its_type_and_place(self, written: Written) -> None:
        kit = GraphTools(Setup.graph(engine=Broken, error=RuntimeError(SECRET)))

        Out.refused(await kit.describe(graph_id="notes"))

        assert [line for line in written.leaks() if "Graph tool" in line] == []
        assert len(written.about("ERROR", "describe", "RuntimeError", "Traceback")) == 1

    async def test_a_role_that_cannot_be_read_is_told_by_the_error_type(self, written: Written) -> None:
        context = World().context
        context.user_profile = SimpleNamespace(  # type: ignore[assignment]
            caller_role=AsyncMock(side_effect=UserProfileServiceError(SECRET))
        )

        assert await GraphTools(Setup.graph(), context)._role() == "member"
        assert written.leaks() == []
        assert len(written.about("WARNING", "member", "UserProfileServiceError")) == 1

    async def test_an_ontology_without_examples_is_told_by_its_hash(self, written: Written) -> None:
        odd = (
            f"kg:{SECRET} a owl:Class ; rdfs:subClassOf [ a owl:Restriction ; owl:onProperty kg:self ; "
            'owl:minCardinality "1"^^xsd:nonNegativeInteger ] .\n'
            f"kg:self a owl:ObjectProperty ; rdfs:domain kg:{SECRET} ; rdfs:range kg:{SECRET} .\n"
        )
        ontology = Telos.ONTOLOGY + odd
        kit = await Setup.strict(Setup.graph(), ontology=ontology)
        Out.ok(await kit.edit("main", add_entities=Telos.steps(), expected_version=0))

        Out.ok(await kit.describe("step", graph_id="main"))

        assert written.leaks() == []
        assert len(written.about("WARNING", Telos.sha(ontology))) == 1

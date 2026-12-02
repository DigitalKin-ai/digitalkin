"""A second consumer of ``context.graph``: a notes tool module that has nothing to do with the graph toolkit.

It reads and writes graphs of the caller's organization through ``context.graph`` only: no RDF library, no toolkit.
A refusal of the graph service reaches ``handle`` as the same ``KnowledgeGraphError`` any consumer gets.
"""

from typing import ClassVar, Literal

from pydantic import BaseModel, Field

from digitalkin.models.module import DataModel, DataTrigger, ModuleContext, SetupModel
from digitalkin.modules.tool_module import ToolModule
from digitalkin.modules.trigger_handler import TriggerHandler
from digitalkin.services.graph.client import IRI, Patch, SchemaMode
from digitalkin.utils.package_discover import ModuleDiscoverer


class NoteInputPayload(DataTrigger):
    """Write one note to an organization graph, or list the notes of it."""

    display_name = "Notes"
    protocol: Literal["note"] = "note"
    graph_id: str = Field(..., description="Organization graph name")
    note_id: str | None = Field(default=None, description="Note to write; none lists the notes")
    text: str = Field(default="", description="Text of the note")
    expected_version: int | None = Field(default=None, description="Head the caller saw (0: the graph is absent)")


class NoteOutputPayload(DataTrigger):
    """The notes of the graph, as ``note_id: text`` lines."""

    protocol: Literal["note"] = "note"
    notes: list[str]


class NoteInput(DataModel[NoteInputPayload]):
    """Input model."""

    root: NoteInputPayload = Field(..., discriminator="protocol")


class NoteOutput(DataModel[NoteOutputPayload]):
    """Output model."""

    root: NoteOutputPayload = Field(..., discriminator="protocol")


class NoteSetup(SetupModel):
    """No configuration."""


class NoteSecret(BaseModel):
    """No secret."""


class NotesToolModule(ToolModule[NoteInput, NoteOutput, NoteSetup, NoteSecret]):
    """Second consumer of the graph service."""

    name = "NotesToolModule"
    description = "Writes and lists notes in an organization graph through context.graph."
    input_format = NoteInput
    output_format = NoteOutput
    setup_format = NoteSetup
    secret_format = NoteSecret
    metadata: ClassVar[dict[str, str | list[str]]] = {
        "name": "NotesToolModule",
        "description": "Notes in an organization graph.",
        "version": "1.0.0",
        "tags": ["graph", "notes", "demo"],
    }
    services_config_strategies: ClassVar[dict[str, object]] = {}
    services_config_params: ClassVar[dict[str, object]] = {}

    triggers_discoverer = ModuleDiscoverer(packages=[])

    async def initialize(self, context: ModuleContext, setup_data: NoteSetup) -> None:
        """Nothing to prepare."""

    async def cleanup(self) -> None:
        """Nothing to release."""


@NotesToolModule.register
class NoteTrigger(TriggerHandler):
    """Write a note when ``note_id`` is given, then list the notes."""

    protocol: Literal["note"] = "note"
    description: ClassVar[str] = "Write a note to an organization graph and list its notes."
    input_format = NoteInputPayload
    output_format = NoteOutputPayload

    def __init__(self, context: ModuleContext) -> None:
        """Nothing to keep."""

    async def handle(  # ruff: ignore[no-self-use]
        self,
        input_data: NoteInputPayload,
        setup_data: NoteSetup,  # ruff: ignore[unused-method-argument]
        context: ModuleContext,
    ) -> None:
        """Write, read back and send the notes.

        Args:
            input_data: The request.
            setup_data: The setup.
            context: The module context; ``context.graph`` is the only graph access.

        Raises:
            KnowledgeGraphError: The graph service refused the call (version conflict, permission, gate...).
        """
        notes = context.graph.organization(input_data.graph_id)
        if input_data.note_id is not None:
            await notes.patch(
                Patch().add(IRI("kin://notes/" + input_data.note_id), IRI("kin://notes/text"), input_data.text),
                create=SchemaMode.OPEN,
                expected_version=input_data.expected_version,
            )
        lines: list[str] = []
        async with context.graph.query(
            "SELECT ?n ?t WHERE { ?n <kin://notes/text> ?t } ORDER BY ?n", over=[notes]
        ) as rows:
            lines.extend([f"{row['n'].value.removeprefix('kin://notes/')}: {row['t'].value}" async for row in rows])
        await context.callbacks.send_message(NoteOutput(root=NoteOutputPayload(notes=lines)))

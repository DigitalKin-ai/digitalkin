"""Definition of the Trigger type."""

from abc import ABC, abstractmethod
from typing import ClassVar, Generic

from digitalkin.mixins import BaseMixin
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.module.module_types import InputModelT, OutputModelT, SetupModelT


class TriggerHandler(ABC, BaseMixin, Generic[InputModelT, SetupModelT, OutputModelT]):
    """Base class for all input-trigger handlers.

    Each handler declares:
      - protocol: the Literal value this handler processes
      - handle(): logic to process the validated payload
    """

    protocol: str
    description: ClassVar[str] = ""
    input_format: type[InputModelT]
    output_format: type[OutputModelT]

    def __init__(self, context: ModuleContext) -> None:  # ruff: ignore[unused-method-argument]
        """Initialize the TriggerHandler with the given context."""
        super().__init__()

    @abstractmethod
    async def handle(
        self,
        input_data: InputModelT,
        setup_data: SetupModelT,
        context: ModuleContext,
    ) -> None:
        """Asynchronously processes the input data specific to Handler and streams results via the provided callback.

        Args:
            input_data (InputModelT): The trigger itself (the input's ``root``), not the ``DataModel``.
            setup_data (SetupModelT): The setup or configuration data required for processing.
            context (ModuleContext): The context object containing module-specific information and resources.

        Note:
            context.callbacks.send_message: callback used to stream outputs; ``self.send_message`` is the
                AG-UI event dispatcher.

            The callback must be awaited to ensure results are streamed correctly during processing.
        """

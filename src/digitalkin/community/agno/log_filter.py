"""Keep the conversation out of what agno's own loggers print.

agno writes the text of the exceptions it handles, a search query, a response body, a failed tool's arguments and an
attachment's URL at warning and error, the default level of the libraries. Its debug and info records are left as they
are, and so is every record when ``DIGITALKIN_LOG_LIBS_LEVEL`` is ``DEBUG``, or when a module writes it through agno's
helpers.
"""

import logging
import os
import re
from types import FrameType
from typing import ClassVar

from agno.exceptions import RunCancelledException
from typing_extensions import override

from digitalkin.community.library_filter import LibraryQuoteFilter
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.communication.exceptions import ToolCallError


class ReportedToolCallError(ToolCallError):
    """A failed call of a module's tool, already logged by its ``ModuleToolkit``."""


class ReportedToolFailureFilter(LibraryQuoteFilter):
    """Rewrite agno's warnings and errors that are not constants, drop those of a failure already told."""

    # Lines whose start tells more than their first constant: the name of a tool, a step or an agent, an attempt, a
    # missing file. The match is kept, or its groups when the quote is in the middle.
    HEADS: ClassVar[re.Pattern[str]] = re.compile(
        r"Could not (?:run function|parse args for|prepare confirmation for) [\w.-]+"
        r"|Error while iterating async generator for [\w.-]+"
        r"|Parallel step .+? failed|Step .+? failed \(attempt \d+\)"
        r"|Router '[^']*'(?: selector returned unknown step name|: No valid steps found for selection)"
        r"|Sandboxed agent '[^']*' failed|\S+ runs on a subscription and failed"
        r"|[\w -]+ agent '[^']*' (?:hit a non-retryable error|attempt \d+/\d+ failed)"
        r"|Attempt \d+/\d+ failed\. Retrying in [\d.]+s"
        r"|((?:Image|Audio|Video) file|The file|File) .+?( does not exist)",
        re.DOTALL,
    )

    PACKAGE = "agno"
    LOGGERS = ("agno", "agno-team", "agno-workflow", "agno.utils.http", "agno.workflow.utils.hitl")
    RELAYS = frozenset({"agno.utils.log"})

    # How agno says that a run ends on an error.
    RUN_ENDS = ("Error in Agent run", "Error in Team ", "Validation failed")
    # Where a team runs its members.
    DELEGATIONS = frozenset({"agno.team._default_tools", "agno.team._task_tools"})

    def _told_by_model(self, error: BaseException | None, text: str, frame: FrameType) -> bool:
        """Report whether ``SafeLiteLLM`` tells a model failure itself, in a warning that is shown.

        Args:
            error: The error handled by agno.
            text: What agno says of it.
            frame: The call of the agno function that says it.

        Returns:
            True for a failed stream of the model, which it logs next, whether it sends the request again or gives up.
        """
        if not isinstance(error, Exception) or self._levels.sdk_level > logging.WARNING:
            return False
        caller = frame.f_back
        if (
            not text.startswith("Error in streaming response")
            or caller is None
            or caller.f_globals.get("__name__") != "digitalkin.community.agno.safe_litellm"
        ):
            return False
        # Imported by the caller already; elsewhere it would require litellm.
        from digitalkin.community.agno.safe_litellm import SafeLiteLLM

        return SafeLiteLLM.error_code(error) is not None

    def _end_of_run(self, record: logging.LogRecord, error: BaseException | None, frame: FrameType) -> bool:
        """Give agno's line about a run that ends on an error the place it has among the SDK's.

        Only what reads the run's events tells how it matters, and the stack shows it. A member's failure, which its
        team survives, becomes a warning. A run read by ``AgnoHitlRunner`` has an error line of its adapter. In any
        other case, an adapter fed by the module's own loop included, agno's line can be the only error.

        Args:
            record: agno's line, whose level may change.
            error: The error that ends the run.
            frame: The call of the agno function that says it.

        Returns:
            False when the SDK tells both the failure, by its model, and what it ends.
        """
        reader = frame.f_back
        while (
            reader is not None
            and (module := str(reader.f_globals.get("__name__"))) not in self.DELEGATIONS
            and module.startswith("agno.")
        ):
            reader = reader.f_back
        if reader is None or module not in self.DELEGATIONS | {"digitalkin.community.agno.hitl"}:
            return True
        if module in self.DELEGATIONS:
            record.levelno, record.levelname = logging.WARNING, logging.getLevelName(logging.WARNING)
        told = error is not None and vars(error).get("told") is True
        return not told or self._levels.sdk_level > logging.WARNING

    @override
    def _rewrite(self, record: logging.LogRecord, frame: FrameType) -> bool:
        """Leave the quoted text out of a record, which is then located where agno wrote it.

        A line that is a constant of agno's code stays whole. Of any other only the fixed part stays, with the type,
        code or status, and frames of the error being handled, which are left out when another line told its cause.

        Args:
            record: The record.
            frame: The call of the agno function that wrote it.

        Returns:
            False for the report of a tool or model failure the SDK logs, or of a cancel, told by the run.
        """
        error = self._handled(record)
        text = str(record.msg)
        code = frame.f_code
        if (
            isinstance(error, ReportedToolCallError)
            and (record.levelno >= logging.ERROR or text.startswith("Could not run function"))
        ) or (
            isinstance(error, RunCancelledException)
            # agno's teams raise it with no text, which ends every line.
            and (text.endswith(str(error)) if str(error) else not text)
        ):
            return False
        if self._told_by_model(error, text, frame) or (
            text.startswith(self.RUN_ENDS) and not self._end_of_run(record, error, frame)
        ):
            return False
        if error is None and not record.args and text in code.co_consts:
            return True
        head = self.HEADS.match(text)
        said = self._fixed(record, code) if head is None else "".join(filter(None, head.groups())) or head[0]
        record.pathname, record.lineno, record.funcName = code.co_filename, frame.f_lineno, code.co_name
        record.filename = os.path.basename(record.pathname)
        record.module = os.path.splitext(record.filename)[0]
        if error is None:
            record.msg, record.args = "%s (the rest is left out: it can quote the conversation)", (said,)
            return True
        bare = ToolError.bare_exception(error)
        # The causes are in the SDK's own line; here they would repeat for each layer of agno.
        bare.__cause__ = bare.__context__ = None
        record.msg = "%s: %s (its text is left out: it can quote the conversation)"
        record.args = (said, self._name(error))
        record.exc_info, record.exc_text = (type(bare), bare, bare.__traceback__), None
        last = error.__traceback__
        while last is not None and last.tb_next is not None:
            last = last.tb_next
        if (vars(error).get("told") is True and self._levels.sdk_level <= logging.WARNING) or (
            last is not None and last.tb_frame.f_globals.get("__name__") == "agno.workflow.step"
        ):
            # The model's own warning tells the cause; a step raises again, bare, what its agent or team told.
            record.exc_info = None
        return True

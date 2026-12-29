"""Keep the conversation out of what LiteLLM's own loggers print.

LiteLLM writes the text of the exceptions it handles, a failing callback's included, the arguments of a tool call it
cannot read and, for a call with ``litellm_request_debug=True``, the whole request and answer at warning and error, the
default level of the libraries. Its debug and info records are left as they are, and so is every record when
``DIGITALKIN_LOG_LIBS_LEVEL`` is ``DEBUG``.
"""

import logging
import re
from types import CodeType, FrameType
from typing import Any, ClassVar

from typing_extensions import override

from digitalkin.community.library_filter import LibraryQuoteFilter
from digitalkin.debug_value import DebugValue
from digitalkin.modules.tool_error import ToolError


class LiteLLMQuoteFilter(LibraryQuoteFilter):
    """Replace, in LiteLLM's warnings and errors, an error's text by its type and a quoted value by its length."""

    PACKAGE = "litellm"
    LOGGERS = ("LiteLLM", "LiteLLM Router", "LiteLLM Proxy")

    # What LiteLLM says just before a value it quotes.
    QUOTES: ClassVar[re.Pattern[str]] = re.compile(
        r"(?:arguments|args|chars\)|message|content|query|buffer|block|transcript \(violation %d\))\W*$"
    )

    @classmethod
    def _texts(cls, error: BaseException | None) -> dict[str, str]:
        """Collect what an error and its causes say.

        Args:
            error: The error.

        Returns:
            The name of each error, by its text.
        """
        texts: dict[str, str] = {}
        seen: set[int] = set()
        links = [error]
        while links:
            link = links.pop()
            if link is None or id(link) in seen:
                continue
            seen.add(id(link))
            if text := str(link):
                texts.setdefault(text, cls._name(link))
            links += [link.__context__, link.__cause__]
        return texts

    @staticmethod
    def _sized(value: Any, code: CodeType) -> Any:
        """Replace a text of several lines, such as a request, by its length.

        Args:
            value: A line or a value of a line.
            code: The function of LiteLLM that logs it.

        Returns:
            The length, after the first line of the text when it is LiteLLM's own; the value itself when it fits on one
            line or is a constant of LiteLLM's.
        """
        text = str(value)
        if "\n" not in text.strip() or text in code.co_consts:
            return value
        title = text.strip().partition("\n")[0].rstrip(" :")
        said = title and any(isinstance(each, str) and each.startswith(title) for each in code.co_consts)
        return f"{title}: {len(text)} characters" if said else f"{len(text)} characters"

    @override
    def _rewrite(  # ruff: ignore[too-many-branches]
        self, record: logging.LogRecord, frame: FrameType
    ) -> bool:
        """Leave the quoted text out of a record; its other values stay, and its traceback shows types and frames.

        Args:
            record: The record.
            frame: The call of LiteLLM's function that wrote it.

        Returns:
            True: LiteLLM's lines are kept.
        """
        error = self._handled(record)
        traced = bool(record.exc_info)
        if not record.args:
            if not isinstance(record.msg, str) or (error is not None and record.msg not in frame.f_code.co_consts):
                about = record.msg if isinstance(record.msg, BaseException) else error
                said = self._fixed(record, frame.f_code)
                record.msg, record.args = "%s: %s", (said, "text left out" if about is None else self._name(about))
            else:
                record.msg = self._sized(record.msg, frame.f_code)
        else:
            texts = self._texts(error)
            # LiteLLM's messages are %-formats: each value is judged by what it holds and by the words before it.
            heads = re.split(r"(?<!%)%[-#0 +.\d]*[a-zA-Z]", str(record.msg))
            if not isinstance(record.args, tuple) or len(heads) != len(record.args) + 1:
                record.msg, record.args = "%s (the rest is left out)", (heads[0].rstrip(" :'\"([") or self.PACKAGE,)
            else:
                values: list[Any] = []
                for head, value in zip(heads, record.args, strict=False):
                    if value is None or isinstance(value, (int, float)):
                        values.append(value)
                        continue
                    text = str(value)
                    quoted = self.QUOTES.search(head) is not None
                    name = (
                        self._name(value)
                        if isinstance(value, BaseException)
                        else next((name for said, name in texts.items() if said in text), None)
                    )
                    if "Traceback (most recent call last)" in text:
                        traced = True
                        name = "an error" if error is None else self._name(error)
                    if name is not None:
                        values.append(f"{name} of {len(text)} characters" if quoted else name)
                    else:
                        values.append(f"{len(text)} characters" if quoted else self._sized(value, frame.f_code))
                record.args = tuple(values)
        if traced and error is not None:
            bare = ToolError.bare_exception(error)
            record.exc_info, record.exc_text = (type(bare), bare, bare.__traceback__), None
        elif error is not None:
            DebugValue.tell_failure(error)
        return True

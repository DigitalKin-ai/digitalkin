"""Failure a trigger raises with a message the calling agent can act on."""

import re

from digitalkin.exceptions import DigitalKinError
from digitalkin.logger import logger


class ToolError(DigitalKinError):
    """A trigger failure whose message is written for the calling agent.

    The SDK answers it as ``MODULE_FAILED`` with this message (redacted) and the retry hint, and logs it
    without a traceback. Any other exception is answered the same way with ``<Type>: <text>``.
    """

    def __init__(self, message: str, *, retryable: bool | None = None) -> None:
        """Initialize the error.

        Args:
            message: What failed and what the agent can do about it.
            retryable: True when a later call can succeed, False when the same call fails again, None when
                unknown.
        """
        super().__init__(message)
        self.message = message
        self.retryable = retryable

    @staticmethod
    def redact(text: str) -> str:
        """Mask URL query strings, URL credentials and credential values in a failure text.

        Credential keys match as the suffix of snake, kebab or camel keys (``refresh_token``, ``x-api-key``,
        ``aws_secret_access_key``, ``Ocp-Apim-Subscription-Key``, ``X-Auth``, ``API key``...) in ``key=value``,
        ``key: value``, JSON and form encodings, a ``('key', 'value')`` pair, bytes included (gRPC metadata, httpx
        header items and ``Headers.raw``) and ``key='key' value='value'``. Pydantic's ``input_value`` is masked whatever
        the field. A quoted value is masked across line breaks, a list or object value whole (past one nested level, up
        to the end of the text), an unquoted PEM block through its ``-----END …-----`` line (or to the end). Any other
        unquoted value is masked up to the next space, so the word after ``credentials:``, ``API key:`` or
        ``passphrase:`` is masked even in prose. After a bare ``auth`` key (``auth``, ``X-Auth``, ``OAuth``) it is
        masked only when it looks like a token (a digit or a symbol, an upper-case letter past the first, or 16
        characters or more), so ``auth: timeout after 30 s`` and ``auth: Bearer realm`` stay; an ``Authorization``
        value is masked whatever it holds. A bare bearer token is masked in any case when it holds a digit or a
        symbol, or 16 characters or more: a short word after ``Bearer`` is prose (``Bearer token``, ``Bearer realm``).

        Args:
            text: The failure text.

        Returns:
            The text with every URL query string, URL userinfo, bearer token and credential value masked.
        """
        redacted = re.sub(r"(?i)\b([a-z][a-z0-9+.-]*://[^\s?#'\"<>]+)\?[^\s#'\"<>]+", r"\1?<redacted>", text)
        redacted = re.sub(r"(?i)\b([a-z][a-z0-9+.-]*://)[^\s/?#'\"<>]+@", r"\1<redacted>@", redacted)
        redacted = re.sub(
            r"(?i)(?<![\w-])([\w-]*?(?:(cookie)|(auth(orization)?)|token|secret|pass(?:w(?:or)?d|phrase)|credentials?"
            r"|input_value|(?:api|access|secret|private|subscription)[ _-]?key))"
            r"(['\"]?\s*[:=]\s*|['\"](?:,?\s*value\s*=\s*|,\s*b?(?=['\"][^'\"]*['\"]\))))(['\"])?"
            r"(?(6)(?:\\.|(?!\6)[\s\S])*|(?:[\[{](?:\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*'|[^\[\]{}'\"]"
            r"|[\[{](?:\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*'|[^\[\]{}'\"])*[\]}])*[\]}]|[\[{][\s\S]*"
            r"|-----BEGIN[\s\S]*?(?:-----END[^\r\n]*?-----|\Z)"
            r"|(?(2)[^\r\n'\"}]+|(?(3)(?:[a-z][\w-]*[ \t]+)?(?(4)|(?=[^\s'\",&;}]{16}|[^\s'\",&;}]*?[^\sa-z'\",&;}]"
            r"|[^\s'\",&;}](?-i:[^\s'\",&;}]*?[A-Z]))))[^\s'\",&;}]+)))",
            r"\1\5\6<redacted>",
            redacted,
        )
        redacted = re.sub(
            r"(?i)\b(bearer)\s+(?=[\w.~+/-]*[\d_.~+/=-]|[\w.~+/-]{16})[\w.~+/-]+=*", r"\1 <redacted>", redacted
        )
        if redacted != text:
            # TODO(validate): TOOL-ERROR-REDACT agent-facing failures carry no credential (list, object and multi-line
            # values, any-case bearer, '@' in a URL password included) and prose stays intact
            # TODO(validate): TOOL-ERROR-REDACT-FORMS ('key', 'value') pairs, key=/value= reprs, AWS, Azure, X-Auth,
            # passphrase, credentials, "API key:" values and pydantic input_value are masked
            # TODO(validate): TOOL-ERROR-REDACT-PEM-BYTES httpx Headers.raw bytes pairs and an unquoted keyed PEM block
            # are masked whole; a prose word after "auth:" stays while a token-like auth value is masked
            logger.info(
                "[VALIDATE TOOL-ERROR-REDACT] [VALIDATE TOOL-ERROR-REDACT-FORMS] "
                "[VALIDATE TOOL-ERROR-REDACT-PEM-BYTES] credential material masked in a failure text"
            )
        return redacted

    @staticmethod
    def redact_exception(error: BaseException) -> Exception:
        """Copy an exception and its cause chain for a log: each link keeps its frames, with a redacted text.

        Each copy reads ``<Type>: <text>`` redacted (``<Type>`` alone for an empty text) and links to the copies of
        its ``__cause__`` and ``__context__`` as the original does, so a logged traceback shows the whole chain and
        no credential. The copies hold the original frames: a caller that binds the result to a local drops it after
        the log call, or its own frame stays alive in a cycle until the next collection.

        Args:
            error: The exception raised.

        Returns:
            The redacted copy of ``error``, to pass as ``exc_info``.
        """
        copies: dict[int, tuple[BaseException, Exception]] = {}
        pending = [error]
        while pending:
            original = pending.pop()
            if id(original) in copies:
                continue
            text = f"{type(original).__name__}: {original}" if str(original) else type(original).__name__
            copies[id(original)] = (original, Exception(ToolError.redact(text)).with_traceback(original.__traceback__))
            pending.extend(link for link in (original.__cause__, original.__context__) if link is not None)
        for original, copy in copies.values():
            copy.__cause__ = None if original.__cause__ is None else copies[id(original.__cause__)][1]
            copy.__context__ = None if original.__context__ is None else copies[id(original.__context__)][1]
            copy.__suppress_context__ = original.__suppress_context__
        return copies[id(error)][1]

"""Failure a trigger raises with a message the calling agent can act on."""

import re

from digitalkin.logger import logger


class ToolError(Exception):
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
        ``accessToken``, ``Set-Cookie``...) in ``key=value``, ``key: value``, JSON and form encodings.

        Args:
            text: The failure text.

        Returns:
            The text with every URL query string, URL userinfo, bearer token and credential value masked.
        """
        redacted = re.sub(r"(?i)\b([a-z][a-z0-9+.-]*://[^\s?#'\"<>]+)\?[^\s#'\"<>]+", r"\1?<redacted>", text)
        redacted = re.sub(r"(?i)\b([a-z][a-z0-9+.-]*://)[^\s/?#@'\"<>]+@", r"\1<redacted>@", redacted)
        redacted = re.sub(
            r"(?i)(?<![\w-])([\w-]*?(?:(cookie)|(authorization)|token|secret|passw(?:or)?d|api[_-]?key|private[_-]?key))"
            r"(['\"]?\s*[:=]\s*)(['\"])?"
            r"(?(5)(?:\\.|(?!\5).)*|(?(2)[^\r\n'\"}]+|(?(3)(?:[a-z][\w-]*[ \t]+)?)[^\s'\",&;}]+))",
            r"\1\4\5<redacted>",
            redacted,
        )
        redacted = re.sub(r"\bBearer\s+[\w.~+/-]+=*", "Bearer <redacted>", redacted)
        if redacted != text:
            # TODO(validate): TOOL-ERROR-REDACT agent-facing failures carry no credential and prose stays intact
            logger.info("[VALIDATE TOOL-ERROR-REDACT] credential material masked in a failure text")
        return redacted

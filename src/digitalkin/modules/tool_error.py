"""Failure a trigger raises with a message the calling agent can act on."""

import re

from digitalkin.debug_value import DebugValue
from digitalkin.exceptions import DigitalKinError


class ToolError(DigitalKinError):
    """A trigger failure whose message is written for the calling agent.

    The SDK answers it as ``MODULE_FAILED`` with this message (redacted) and the retry hint, and logs where it was
    raised; the message, which may quote a server's answer or a user's text, is logged at debug only. Any other
    exception is answered the same way with ``<Type>: <text>``.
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
        """Mask URL query strings, URL credentials and credential values in a failure text sent to an agent or a client.

        A log uses ``DebugValue.visible``, which masks more.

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
        # A scheme is looked for once per run of its characters: a long run with no "://" would cost its square.
        scheme = r"(?i)(?<![a-z0-9+.-])(?=[a-z0-9+.-]*+://)(?=[a-z0-9+.-]*?\b[a-z])([a-z0-9+.-]*+://"
        redacted = re.sub(scheme + r"[^\s?#'\"<>]+)\?[^\s#'\"<>]+", r"\1?<redacted>", text)
        redacted = re.sub(scheme + r")[^\s/?#'\"<>]+@", r"\1<redacted>@", redacted)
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
        return re.sub(
            r"(?i)\b(bearer)\s+(?=[\w.~+/-]*[\d_.~+/=-]|[\w.~+/-]{16})[\w.~+/-]+=*", r"\1 <redacted>", redacted
        )

    @staticmethod
    def redact_exception(error: BaseException) -> Exception:
        """Copy an exception and its cause chain for a log: each link keeps its frames, with a redacted text.

        Each copy reads ``<Type>: <text>`` redacted (``<Type>`` alone for an empty text, for one that its ``__str__``
        fails to give, and for a ``ToolError``, whose message is for the agent only; ``<Type>: [CODE]`` for a
        ``ToolCallError``, whose message is the called tool's). The words of a service's in-band refusal
        (``OperationRefusedError``) read ``[CODE]`` in every text that repeats them, and the command redis-py quotes in
        a pipeline error, which holds what was written, is dropped. A copy links to the copies of its
        ``__cause__`` and ``__context__`` as the original does, so a logged traceback shows the whole chain and no
        credential. The copies hold the original frames: a caller that binds the result to a local drops it after the
        log call, or its own frame stays alive in a cycle until the next collection. The copy of an exception group is
        a group of the copies of its members.

        At debug, one more line gives the failure in full, see ``DebugValue.tell_failure``.

        Args:
            error: The exception raised.

        Returns:
            The redacted copy of ``error``, to pass as ``exc_info``.
        """
        # Not at the top: digitalkin.services imports the models, which import this module.
        from digitalkin.grpc_servers.exceptions import OperationRefusedError
        from digitalkin.services.communication.exceptions import ToolCallError

        refused: dict[str, str] = {}
        texts: dict[int, str] = {}
        links: list[BaseException | None] = [error]
        while links:
            link = links.pop()
            if link is None or id(link) in texts:
                continue
            try:
                # A group adds the count of its members to its message by itself.
                text = link.message if isinstance(link, BaseExceptionGroup) else str(link)
            except Exception:  # its own __str__ failed: the log call must not raise in its place
                text = ""
            texts[id(link)] = text
            if text and isinstance(link, OperationRefusedError) and link.code:
                refused[text] = f"[{link.code}]"
            links += [link.__cause__, link.__context__]
            if isinstance(link, BaseExceptionGroup):
                links += link.exceptions

        def text_of(original: BaseException) -> str:
            text = texts[id(original)]
            for said, code_only in refused.items():
                text = text.replace(said, code_only)
            text = re.sub(r"(?s)Command # \d+ \(.*\) of pipeline caused error: ", "", text)
            name = type(original).__name__
            if isinstance(original, ToolCallError):
                code = re.match(r"\[[A-Z][A-Z0-9_]*\]", text)
                text = code.group() if code else ""
            return DebugValue.visible(f"{name}: {text}") if text and not isinstance(original, ToolError) else name

        DebugValue.tell_failure(error, stacklevel=2)
        return DebugValue.copy_chain(error, text_of)

    @staticmethod
    def bare_exception(error: BaseException) -> Exception:
        """Copy an exception and its cause chain for a log, without any text: types and frames only.

        For a failure whose text can quote a user, which ``redact_exception`` would keep. A group reads
        ``<Type> (<member types>)``. The advice of ``redact_exception`` on binding the result holds here too, as
        does its debug line, which gives the text.

        Args:
            error: The exception raised.

        Returns:
            The copy of ``error``, to pass as ``exc_info``.
        """
        DebugValue.tell_failure(error, stacklevel=2)
        copies: dict[int, tuple[BaseException, Exception]] = {}
        pending = [error]
        while pending:
            original = pending.pop()
            if id(original) in copies:
                continue
            name = type(original).__name__
            if isinstance(original, BaseExceptionGroup):
                name = f"{name} ({', '.join(type(member).__name__ for member in original.exceptions)})"
            copies[id(original)] = (original, Exception(name).with_traceback(original.__traceback__))
            pending.extend(link for link in (original.__cause__, original.__context__) if link is not None)
        for original, copy in copies.values():
            copy.__cause__ = None if original.__cause__ is None else copies[id(original.__cause__)][1]
            copy.__context__ = None if original.__context__ is None else copies[id(original.__context__)][1]
            copy.__suppress_context__ = original.__suppress_context__
        copies[id(error)][1].__dict__["masked_for_log"] = True
        return copies[id(error)][1]

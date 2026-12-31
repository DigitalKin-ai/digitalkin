"""What the debug log shows of a value or of a failure: its content, bounded, without its secrets."""

import dataclasses
import json
import logging
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from collections.abc import Set as AbstractSet
from enum import Enum
from functools import lru_cache
from operator import attrgetter
from types import FunctionType
from typing import Any, ClassVar, get_args, get_origin

from google.protobuf import struct_pb2
from google.protobuf.message import Message
from pydantic import AliasChoices, AliasPath, BaseModel, Secret, SecretBytes, SecretStr, ValidationError
from pydantic.fields import FieldInfo

from digitalkin.logger import SourceFilter, logger


class DebugValue:
    """A value to print in a debug line: ``logger.debug("Input received: %s", DebugValue(data))``.

    Nothing is read before a handler prints the line, so it costs one small object when debug is off. For a debug line
    only: above, no content is logged. It reads on one line, as JSON, without the model fields left at None; a text that
    holds a JSON object or list is shown as that object. Past ``LIMIT`` characters a text is cut and its length given, a
    list and its number of items; inside a structure each text is cut at a quarter of it, so that none hides the others.
    Bytes are told by their size. A value that cannot be printed gives a placeholder: printing never raises.

    Masked: a field named like a credential (``api_key``, ``token_github``, ``password``, ``authorization``...), a count
    or a description aside (``max_tokens``, ``token_type``); one whose model marks it (``SecretStr``, ``Secret[...]``,
    ``"ui:widget": "password"``, ``"format": "password"``, ``"writeOnly": true``), in a list or under an alias too; in
    any text, the same names in JSON, ``key=value`` and quoted dicts, what ``ToolError.redact`` masks, the usual forms
    of a key or a token (``sk-...``, ``ghp_...``, a JWT) and a PEM private key. A secret without a recognisable form,
    under an ordinary name or in prose, is not seen.
    """

    LIMIT: ClassVar[int] = 4000
    """Characters shown of one value."""

    DEPTH: ClassVar[int] = 20
    """Levels shown of a nested value."""

    secret_fields: ClassVar[set[str]] = set()
    """Names of the fields that the models met so far mark as secret, masked in raw contents too."""

    secret_models: ClassVar[set[type[BaseModel]]] = set()
    """Models that hold secrets only: an instance is masked whole."""

    __slots__ = ("_left", "_parts", "_value")

    def __init__(self, value: Any) -> None:
        """Hold the value.

        Args:
            value: What to show, of any type. A lambda is called when the line is printed: for a value to assemble,
                whose failure then stays out of the run.
        """
        self._value = value
        self._parts: list[str] = []
        self._left = 0

    def __repr__(self) -> str:
        """Print the value; also what ``%s`` gives.

        Returns:
            The bounded text, without secrets.
        """
        self._parts, self._left = [], self.LIMIT
        try:
            self._show(self._value() if isinstance(self._value, FunctionType) else self._value, 0)
            return "".join(self._parts)
        except Exception as error:
            return f"<{type(self._value).__name__} that cannot be shown: {type(error).__name__}>"
        finally:
            self._parts = []

    @staticmethod
    def enabled() -> bool:
        """Whether a debug line of the SDK is printed, to skip the work that only such a line needs.

        ``DIGITALKIN_LOG_MODULE_LEVEL=DEBUG`` alone opens the SDK logger, which the ``log_*`` helpers of a module share,
        but no handler takes the lines of the SDK then.

        Returns:
            True when a handler takes the debug lines of the SDK.
        """
        return logger.isEnabledFor(logging.DEBUG) and (
            logger.propagate
            or any(
                all(each.sdk_level <= logging.DEBUG for each in handler.filters if isinstance(each, SourceFilter))
                for handler in logger.handlers
            )
        )

    @classmethod
    def register(cls, model: Any, *, whole: bool = False) -> None:
        """Remember the fields a model marks as secret, its nested models included. Never raises: a server must start.

        Args:
            model: The model of a setup or of the secrets of a module; anything else is ignored.
            whole: The model holds secrets only. Its instances are masked whole; in a raw content its fields are masked
                by name, those with an ordinary name (``url``, ``name``...) only when they are marked, or they would
                blank the inputs of every run.
        """
        pending: list[Any] = [model]
        seen: list[Any] = []
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            while pending:
                kind = pending.pop()
                if not (isinstance(kind, type) and issubclass(kind, BaseModel)) or kind in seen:
                    continue
                seen.append(kind)
                cls.secret_fields.update(cls._marked(kind))
                if whole:
                    cls.secret_models.add(kind)
                    cls.secret_fields.update(
                        name
                        for name in kind.model_fields
                        if not re.fullmatch(
                            r"ur[il]|name|model|text|id|type|value|key|label|title|code|host|port|path|user(?:name)?"
                            r"|email|region|version|message|content|role|status|description|language|provider|enabled"
                            r"|mode|data|input",
                            name,
                        )
                    )
                pending += [part for field in kind.model_fields.values() for part in cls._declared(field)]
        except Exception as error:
            logger.warning(
                "The debug log may show secret fields of %s: their marks could not be read (%s)",
                model,
                type(error).__name__,
            )

    @staticmethod
    def _declared(declared: Any) -> Iterator[Any]:
        """Walk what a field declares: its annotation, the types nested in it and the metadata of each.

        Yields:
            Each part, compared by nobody: it may not be hashable.
        """
        pending = [declared]
        while pending:
            part = pending.pop()
            yield part
            if isinstance(part, FieldInfo):
                pending += [part.annotation, part.json_schema_extra, *part.metadata]
            elif isinstance(part, list | tuple):
                pending += part
            elif (origin := get_origin(part)) is not None:
                pending += [origin, *get_args(part)]

    @classmethod
    @lru_cache(maxsize=64)
    def _marked(cls, model: type[BaseModel]) -> frozenset[str]:
        """Names and aliases of the fields a model marks as secret.

        Returns:
            The names.
        """
        names: set[str] = set()
        for name, field in model.model_fields.items():
            if any(
                issubclass(part, SecretStr | SecretBytes | Secret)
                if isinstance(part, type)
                else isinstance(part, dict)
                and (part.get("ui:widget") == "password" or part.get("format") == "password" or part.get("writeOnly"))
                for part in cls._declared(field)
            ):
                alias = field.validation_alias
                choices = alias.choices if isinstance(alias, AliasChoices) else [alias]
                # A path leads to the field: its last name is the one that holds the value.
                read_as = [each.path[-1] if isinstance(each, AliasPath) else each for each in choices]
                names.update(
                    each for each in (name, field.alias, field.serialization_alias, *read_as) if isinstance(each, str)
                )
        return frozenset(names)

    @staticmethod
    @lru_cache(maxsize=512)
    def _credential(name: str) -> str:
        """What a field name says of its value.

        Returns:
            ``"secret"`` for a credential, ``"token"`` for a word that also names a count (``tokens``) or a setting
            (``auth``), nothing for any other name.
        """
        words = re.sub(r"[^a-z0-9]+", "_", re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name).lower())
        if re.search(r"(?:^|_)access_key_id$", words):
            return "secret"
        if re.search(
            r"(?:^|_)(?:page|cursor|continuation)_token$"
            r"|_(?:count|limit|budget|usage|used|details?|types?|names?|ur[il]|endpoint|method|mode|provider|policy|format"
            r"|ttl|expir\w*|expires_\w+|length|size|required|status|scopes?|id)$",
            words,
        ):
            return ""
        if re.search(
            r"(?:^|_)(?:[a-z0-9]*(?:secrets?|passw(?:or)?ds?|apikeys?)|pass(?:phrase|code)s?|pwd|t?otp|credentials?|jwt"
            r"|bearer|(?:api|access|private|subscription|signing|encryption|service|ssh|account|master|shared|session"
            r"|client|license|deploy)_?keys?)(?:_?\d+)?(?:_|$)",
            words,
        ):
            return "secret"
        return (
            "token"
            if re.search(r"(?:^|_)(?:(?:tokens?|cookies?|auth(?:orization)?)(?:_?\d+)?(?:_|$)|pass$)", words)
            else ""
        )

    @classmethod
    def _is_secret(cls, name: Any, value: Any) -> bool:
        """Whether the value held under a name must be masked. An absent value, a flag or a count is not.

        Returns:
            True when the value is masked.
        """
        if not isinstance(name, str) or value is None or isinstance(value, bool):
            return False
        if isinstance(value, str | bytes) and not value:
            return False
        said = cls._credential(name[:128])
        if name in cls.secret_fields or said == "secret":
            return True
        # The counts of a usage: {"input": 12, "output": 3}.
        counts = value.values() if isinstance(value, Mapping) else (value,)
        return said == "token" and not all(isinstance(each, int | float) for each in counts)

    @classmethod
    def visible(cls, value: Any) -> str:
        """What a line prints of a text the SDK did not write (an error, a status, a refusal), at any level.

        Every such text goes through here: the cut also bounds the work of the redaction.

        Args:
            value: A text, or an object whose text is wanted.

        Returns:
            The text without its credentials, cut past ``LIMIT``; the type alone when it cannot be read.
        """
        try:
            shown, size = cls._cut(str(value), cls.LIMIT)
        except Exception:
            return type(value).__name__
        return shown + size

    @classmethod
    def visible_traceback(cls, text: str, *, code_only: bool = False) -> str:
        """What a log prints of a traceback, at any level: the formatters of the SDK pass every one through here.

        Args:
            text: The traceback, as Python prints it.
            code_only: The texts of the errors are masked already: only the lines of code quoted are left to mask.

        Returns:
            Its frames and its errors without their credentials, the text of each error cut past ``LIMIT``.
        """
        parts: list[tuple[str, bool]] = []
        start = 0
        # Only the frames under a header of Python are frames: those that the text of an error quotes are cut with it.
        for block in re.finditer(
            r"(?:\A|^[ |]*(?:The above exception was|During handling of the above)[^\n]*\n(?:[ |]*\n)*"
            r"(?=[ |+]*(?:Exception Group )?Traceback )|^[ |]*\+-[+-]?-{16} (?:\d+|\.{3}) -{16}\n)"
            r"(?:[ |+]*(?:Exception Group )?Traceback \(most recent call last\):\n)?"
            r"(?:([ |]*)File \"[^\n]*\n(?:\1  [^\n]*\n)*|[ |]*\[Previous line repeated [^\n]*\n)*",
            text,
            re.MULTILINE,
        ):
            parts.append((text[start : block.start()], False))
            # Frame by frame: a quote or a bracket left open by the line of code of one would mask all that follows.
            parts += [
                (frame.group(), frame.group(1) is not None)
                for frame in re.finditer(
                    r"^([ |]*)File \"[^\n]*\n(?:\1  [^\n]*\n)*|^[^\n]*\n", block.group(), re.MULTILINE
                )
            ]
            start = block.end()
        parts.append((text[start:], False))
        shown: list[str] = []
        for part, is_frame in parts:
            if code_only and not is_frame:
                shown.append(part)
                continue
            kept, size = cls._cut(part, cls.LIMIT)
            shown.append(f"{kept}{size}\n" if size and part.endswith("\n") else kept + size)
        return "".join(shown)

    @classmethod
    def refusals(cls, error: ValidationError) -> str:
        """What a line prints of a validation error, at any level: the fields refused and why, never their values.

        Args:
            error: The validation error.

        Returns:
            ``<field>: <message> [<type>]`` for each, up to ``LIMIT`` characters. The message is left out for a field
            named like a credential, whose validator can quote it, unless the field is missing.
        """
        refused = error.errors(include_input=False, include_url=False, include_context=False)
        shown: list[str] = []
        left = cls.LIMIT
        for item in refused:
            said = f"[{item['type']}]"
            if item["type"] == "missing" or not any(cls._is_secret(part, "set") for part in item["loc"]):
                said = f"{cls.visible(item['msg'])} {said}"
            if item["loc"]:
                said = f"{cls.visible('.'.join(map(str, item['loc'])))}: {said}"
            shown.append(said)
            left -= len(said)
            if left <= 0:
                shown.append(f"… ({len(refused)} errors)")
                break
        return "; ".join(shown)

    @classmethod
    def redact(cls, text: str) -> str:
        """Mask the credentials of a text, for a log. Its caller bounds the text.

        Args:
            text: Any text.

        Returns:
            The text without the credentials that have a recognisable form.
        """
        # Not at the top: digitalkin.modules imports the logger's other users.
        from digitalkin.modules.tool_error import ToolError

        text = re.sub(
            r"\b(?:(?:sk|pk|rk)[-_](?=[\w-]{0,128}?[\dA-Z])[\w-]{12,}|gh[a-z]_\w{16,}|github_pat_\w+|glpat-[\w-]+"
            r"|xox[a-z]-[\w-]+|hf_\w{16,}|A(?:KI|SI)A[0-9A-Z]{8,}|AIza[\w-]{16,}|eyJ[\w-]{6,}\.[\w-]+(?:\.[\w-]*)?)",
            "<redacted>",
            text,
        )
        text = re.sub(
            r"-----BEGIN (?:[A-Z]+ )*PRIVATE KEY-----[\s\S]*?(?:-----END[^\r\n]*?-----|\Z)", "<redacted>", text
        )
        # "Basic JavaScript" changes case once: base64 without a digit nor an "=" changes more.
        text = re.sub(
            r"\b([Bb]asic|BASIC)\s+(?=[\w+/]*(?:[\d=]|[a-z][A-Z]\w*[a-z][A-Z]))[\w+/]{8,}={0,2}", r"\1 <redacted>", text
        )
        text = re.sub(r"(?i)(api[ _-]?key[^:\n]{1,20}:\s*)[^\s,;]+", r"\1<redacted>", text)
        return cls._redact_named(ToolError.redact(text))

    @staticmethod
    def _value_end(text: str, start: int) -> int | None:
        """Find the end of the value a text gives to a name.

        Args:
            text: The text.
            start: Where the value starts.

        Returns:
            The end of a quoted text, a list, an object or a word, or of the text when it is cut before; None for a
            value that says nothing (empty, ``None``, a flag).
        """
        value = re.compile(
            r"\\+([\"'])[\s\S]*?(?:(?<!\\)\\+\1|\Z)|b?([\"'])(?:\\.|(?!\2)[\s\S])*(?:\2|\Z)|[\[{]|[^\s,;&}\])\"']+"
        ).match(text, start)
        if value is None or value.group().strip("\\\"'").lower() in {"", "none", "null", "true", "false"}:
            return None
        if value.group() not in {"[", "{"}:
            return value.end()
        depth = 0
        for bracket in re.compile(r"[\[\]{}]").finditer(text, start):
            depth += 1 if bracket.group() in "[{" else -1
            if not depth:
                return bracket.end()
        return len(text)

    @classmethod
    def _redact_named(cls, text: str) -> str:
        """Mask the values a text gives to a name of a secret: in JSON, cut or escaped, a quoted dict, ``name=value``.

        Returns:
            The text without them.
        """
        parts: list[str] = []
        start = 0
        pattern = re.compile(r"(?<![\w.-])(?:(?<!\\)(\\*+[\"']))?([A-Za-z_][\w.-]{0,127})(?(1)\1)(\s{0,8}[:=]\s{0,8})")
        found = pattern.search(text)
        while found:
            end = found.end()
            quoted, name, sign = found.groups()
            said = cls._credential(name)
            marked = name in cls.secret_fields
            # In prose, "token: expired" is no credential; ToolError.redact masked what looks like one.
            if said == "secret" or ((said or marked) and (quoted or "=" in sign)):
                stop = cls._value_end(text, end)
                # "tokens": 12 is a count.
                if stop is not None and (said != "token" or marked or not re.fullmatch(r"[\d.]+", text[end:stop])):
                    parts += [text[start:end], "<redacted>"]
                    start = end = stop
            found = pattern.search(text, end)
        return "".join([*parts, text[start:]])

    def _add(self, text: str) -> None:
        """Append a text and count it."""
        self._parts.append(text)
        self._left -= len(text)

    @classmethod
    def _cut(cls, text: str, limit: int) -> tuple[str, str]:
        """Redact and cut a text, reading no more of it than needed.

        Returns:
            The text to show, and what to say of its length when it was cut.
        """
        # Masked before the cut, on twice what is shown: a secret across the cut is seen whole.
        window = text[: 2 * limit + 128]
        shown = cls.redact(window.encode("utf-8", "replace").decode())
        if len(text) > len(window):
            # A secret across the end of the window may be too short there to be recognised.
            shown = shown[:-64]
        elif len(shown) <= limit:
            return shown, ""
        return shown[:limit], f"… ({len(text)} characters)"

    def _show_text(self, text: str, depth: int) -> None:
        """Show a text, or the object it holds as JSON."""
        limit = min(self.LIMIT if depth == 0 else self.LIMIT // 4, max(self._left, 0))
        if len(text) <= 4 * self.LIMIT and text.lstrip()[:1] in {"{", "[", '"'}:
            try:
                held = json.loads(text)
            except (ValueError, RecursionError):
                held = None
            if isinstance(held, dict | list) or (isinstance(held, str) and held != text):
                self._show(held, depth + 1)
                return
        shown, size = self._cut(text, limit)
        self._add(json.dumps(shown, ensure_ascii=False) + size)

    def _show_items(self, items: Iterable[Any], total: int, depth: int) -> None:
        """Show the items of a list."""
        self._add("[")
        for rank, item in enumerate(items):
            if rank:
                self._add(", ")
            if self._left <= 0:
                self._add(f"… ({total} items)")
                break
            self._show(item, depth + 1)
        self._add("]")

    def _show_fields(
        self,
        fields: Iterable[tuple[Any, Any]],
        total: int,
        depth: int,
        names: Sequence[Any] = (),
        marked: AbstractSet[str] = frozenset(),
    ) -> None:
        """Show named values, the secret ones masked.

        Args:
            fields: The names and values.
            total: How many there are.
            depth: How deep the structure is.
            names: Names that the ``value`` field of a ``{"name": ..., "value": ...}`` pair goes by.
            marked: Fields their model marks as secret.
        """
        self._add("{")
        for rank, (name, held) in enumerate(fields):
            if rank:
                self._add(", ")
            if self._left <= 0:
                self._add(f"… ({total} fields)")
                break
            value = self._plain(held) if isinstance(held, struct_pb2.Value) else held
            try:
                label = json.dumps(self._cut(str(name), 200)[0], ensure_ascii=False)
            except Exception:
                label = f"<{type(name).__name__} that cannot be shown>"
            self._add(f"{label}: ")
            if (name in marked and value) or any(
                self._is_secret(each, value) for each in (name, *(names if name == "value" else ()))
            ):
                self._add("<redacted>")
            else:
                self._show(value, depth + 1)
        self._add("}")

    @staticmethod
    def _plain(value: struct_pb2.Value) -> Any:
        """Read what a protobuf ``Value`` holds.

        Returns:
            A text, a number, a flag, None, a ``Struct`` or a ``ListValue``.
        """
        kind = value.WhichOneof("kind")
        if kind == "number_value":
            number = value.number_value
            return int(number) if number.is_integer() else number
        return {
            "string_value": value.string_value,
            "bool_value": value.bool_value,
            "struct_value": value.struct_value,
            "list_value": value.list_value,
        }.get(kind or "")

    def _show(self, value: Any, depth: int) -> None:  # ruff: ignore[complex-structure, too-many-branches]
        """Show one value by its type."""
        if depth > self.DEPTH:
            self._add("…")
        elif isinstance(value, Enum):
            self._show(value.value, depth)
        elif value is None or isinstance(value, bool | int | float):
            self._add(json.dumps(value))
        elif isinstance(value, str):
            self._show_text(value, depth)
        elif isinstance(value, bytes | bytearray | memoryview):
            self._add(f"<{len(value)} bytes>")
        elif isinstance(value, SecretStr | SecretBytes | Secret):
            self._add("<redacted>" if value.get_secret_value() else '""')
        elif isinstance(value, BaseModel):
            if type(value) in self.secret_models:
                self._add("<redacted>")
                return
            # Past the serializers of the model, which could raise or cost.
            fields = {**value.__dict__, **(value.__pydantic_extra__ or {})}
            marked = self._marked(type(value))
            if len(self.secret_fields) < 1000:  # ruff: ignore[magic-value-comparison]
                # The same content can come back raw. Models built at run time must not add names without end.
                self.secret_fields.update(marked)
            shown = [(k, v) for k, v in fields.items() if v is not None]
            self._show_fields(shown, len(fields), depth, marked=marked)
        elif isinstance(value, struct_pb2.Struct):
            self._show(value.fields, depth)
        elif isinstance(value, struct_pb2.ListValue):
            self._show(value.values, depth)
        elif isinstance(value, struct_pb2.Value):
            self._show(self._plain(value), depth)
        elif isinstance(value, Message):
            self._show_message(value, depth)
        elif isinstance(value, Mapping):
            names = [value[each] for each in ("name", "key") if each in value] if "value" in value else []
            names = [each.string_value if isinstance(each, struct_pb2.Value) else each for each in names]
            self._show_fields(value.items(), len(value), depth, names)
        elif dataclasses.is_dataclass(value) and not isinstance(value, type):
            fields_held = [(field.name, attrgetter(field.name)(value)) for field in dataclasses.fields(value)]
            self._show_fields([(k, v) for k, v in fields_held if v is not None], len(fields_held), depth)
        elif (
            isinstance(value, Sequence)
            and len(value) == 2  # ruff: ignore[magic-value-comparison]
            and self._is_secret(value[0], value[1])
            # The names a schema requires are no pair: ["password", "email"].
            and not (isinstance(value, list) and re.fullmatch(r"[a-z_]*", str(value[1])))
        ):
            self._add(f"[{json.dumps(value[0])}, <redacted>]")
        elif isinstance(value, Sequence | AbstractSet):
            self._show_items(value, len(value), depth)
        else:
            try:
                text = f"{type(value).__name__}: {value}" if isinstance(value, BaseException) else str(value)
            except Exception:
                self._add(f"<{type(value).__name__} that cannot be shown>")
            else:
                kept, size = self._cut(text, min(self.LIMIT // 4, max(self._left, 0)))
                self._add(json.dumps(kept, ensure_ascii=False) + size)

    def _show_message(self, message: Message, depth: int) -> None:
        """Show the fields set on a protobuf message, an enum by its name."""
        fields: list[tuple[str, Any]] = []
        for field, held in message.ListFields():
            value = held
            if field.enum_type is not None:
                names = field.enum_type.values_by_number
                numbers = [held] if isinstance(held, int) else held
                shown = [names[number].name if number in names else number for number in numbers]
                value = shown[0] if isinstance(held, int) else shown
            fields.append((field.name, value))
        self._show_fields(fields, len(fields), depth, [v for k, v in fields if k in {"name", "key"}])

    @classmethod
    def _failure_text(cls, error: BaseException) -> str:
        """The whole text of an exception, with the values a validation refused.

        Returns:
            ``<Type>: <text>``, bounded, without secrets.
        """
        name = type(error).__name__
        try:
            if isinstance(error, ValidationError):
                refused = [
                    # The message of a validator can quote the value.
                    {"field": ".".join(map(str, item["loc"])), "type": item["type"], "input": SecretStr("masked")}
                    if any(cls._is_secret(part, "set") for part in item["loc"])
                    else {
                        "field": ".".join(map(str, item["loc"])),
                        "type": item["type"],
                        "message": item["msg"],
                        "input": item["input"],
                    }
                    for item in error.errors(include_url=False, include_context=False)
                ]
                return f"{name}: {len(refused)} values refused by {error.title}: {cls(refused)}"
            # A group adds the count of its members to its message by itself.
            text, size = cls._cut(error.message if isinstance(error, BaseExceptionGroup) else str(error), cls.LIMIT)
        except Exception:
            return name
        return f"{name}: {text}{size}" if text else name

    @staticmethod
    def copy_chain(error: BaseException, text_of: Callable[[BaseException], str]) -> Exception:
        """Copy an exception with its causes, its context and the members of a group, each under another text.

        The copies keep the original frames: a caller that binds the result to a local drops it after the log call, or
        its own frame stays alive in a cycle until the next collection.

        Args:
            error: The exception raised.
            text_of: Gives the text of the copy of one exception.

        Returns:
            The copy of ``error``.
        """
        copies: dict[int, tuple[BaseException, Exception]] = {}
        pending = [error]
        while pending:
            original = pending.pop()
            if id(original) in copies:
                continue
            group = original if isinstance(original, BaseExceptionGroup) else None
            # A group takes its members when it is built: their copies come first.
            if group is not None and (members := [e for e in group.exceptions if id(e) not in copies]):
                pending += [group, *members]
                continue
            text = text_of(original)
            copy = (
                Exception(text) if group is None else ExceptionGroup(text, [copies[id(e)][1] for e in group.exceptions])
            )
            copies[id(original)] = (original, copy.with_traceback(original.__traceback__))
            pending.extend(link for link in (original.__cause__, original.__context__) if link is not None)
        # Read by the formatters of the SDK, which mask any other exception.
        copies[id(error)][1].__dict__["masked_for_log"] = True
        for original, copy in copies.values():
            copy.__cause__ = None if original.__cause__ is None else copies[id(original.__cause__)][1]
            copy.__context__ = None if original.__context__ is None else copies[id(original.__context__)][1]
            copy.__suppress_context__ = original.__suppress_context__
        return copies[id(error)][1]

    @classmethod
    def tell_failure(cls, error: BaseException, stacklevel: int = 1) -> None:
        """Log at debug the whole text of a failure and its traceback, causes included, without secrets.

        ``ToolError.redact_exception`` and ``bare_exception`` call it: only a failure logged without them needs it.

        Args:
            error: The exception raised.
            stacklevel: Frame the line is located at: 1 for the caller.
        """
        if cls.enabled():
            # Not at the top: digitalkin.grpc_servers imports the logger's other users.
            from digitalkin.grpc_servers.interceptors.request_ids import RequestContext

            logger.debug(
                "Failure in full, with its causes",
                exc_info=cls.copy_chain(error, cls._failure_text),
                stacklevel=stacklevel + 1,
                extra=RequestContext.current(),
            )

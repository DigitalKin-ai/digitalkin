"""Render a ``.env`` template from the declared settings classes.

The settings models are the single declaration point for every environment
variable, so the template is generated from them instead of being maintained by
hand — a variable that no field backs cannot appear, and a field that no
template documents cannot be forgotten.

Run it over this package, plus a module's own settings package when it has one::

    python -m digitalkin.utils.env_template --package digitalkin.models.settings \
        --output .env.exemple
    python -m digitalkin.utils.env_template --package digitalkin.models.settings \
        --minimum --output .env.minimum.exemple

Mark the variables a deployment must set with
``Field(..., json_schema_extra={"env_required": True})``; ``--minimum`` keeps
only those. Add ``"env_example": "sk-xxx"`` to show a placeholder in the
template instead of the runtime default, so a secret can default to empty (and
fail the boot check) while the template still hints at the expected shape.
"""

import argparse
import importlib
import inspect
import pkgutil
import sys
from collections.abc import Sequence
from enum import Enum
from pathlib import Path
from typing import Any, get_args

from pydantic import BaseModel, SecretStr
from pydantic.fields import FieldInfo
from pydantic_core import PydanticUndefined, to_json
from pydantic_settings import BaseSettings

from digitalkin.logger import logger
from digitalkin.utils.env_manager import EnvManager


class EnvTemplate:
    """Turn ``BaseSettings`` declarations into a ``.env`` template."""

    _HEADER = (
        "# ─────────────────────────────────────────────────────────────────────\n"
        "# GENERATED FILE — do not edit by hand.\n"
        "# Regenerate with: task env-template\n"
        "# Every variable below is a field of a pydantic-settings class; add or\n"
        "# change one there and rerun the command.\n"
        "# ─────────────────────────────────────────────────────────────────────\n"
    )
    _MINIMUM_HEADER = (
        "# ─────────────────────────────────────────────────────────────────────\n"
        "# GENERATED FILE — do not edit by hand.\n"
        "# Regenerate with: task env-template\n"
        "# The minimum a deployment must define for the module to run. Every\n"
        "# other variable has a usable default; the full template lists them all.\n"
        "# ─────────────────────────────────────────────────────────────────────\n"
    )

    @classmethod
    def _settings_classes(cls, packages: Sequence[str]) -> list[type[BaseSettings]]:
        """Collect the ``BaseSettings`` subclasses declared in the given packages.

        Args:
            packages: Importable package or module names to scan.

        Returns:
            The classes, sorted by ``module.qualname``: by declaring module, then alphabetically within one
            module (not in declaration order).
        """
        found: dict[str, type[BaseSettings]] = {}
        for name in packages:
            root = importlib.import_module(name)
            modules = [name]
            # A package carries submodule search locations; a plain module carries None.
            if root.__spec__ is not None and root.__spec__.submodule_search_locations is not None:
                modules += [m.name for m in pkgutil.walk_packages(root.__spec__.submodule_search_locations, f"{name}.")]
            for module_name in modules:
                module = importlib.import_module(module_name)
                for obj in vars(module).values():
                    if (
                        inspect.isclass(obj)
                        and issubclass(obj, BaseSettings)
                        and obj is not BaseSettings
                        and obj.__module__ == module_name
                    ):
                        found[f"{obj.__module__}.{obj.__qualname__}"] = obj
        return [found[key] for key in sorted(found)]

    @classmethod
    def _render_value(cls, value: Any) -> str:
        r"""Render a field default as an env-file value.

        A list, dict, tuple, set or nested model is written as JSON, as pydantic-settings parses it.
        A value with whitespace, ``#``, ``$`` or a quote is quoted so env files read it whole
        and literally: single quotes, or double quotes (``\\`` and ``"`` escaped) when it holds
        a single quote, a backslash pair or a trailing backslash, which python-dotenv decodes
        inside single quotes. A double-quoted value holding ``$`` or a backtick is literal for
        python-dotenv only: ``sh`` expands it there, so :meth:`_entries` writes its row commented.

        Args:
            value: The default to render.

        Returns:
            The value as it appears after the ``=``.
        """
        if value is None:
            return ""
        if isinstance(value, SecretStr):
            text = value.get_secret_value()
        elif isinstance(value, Enum):
            text = str(value.value)
        elif isinstance(value, bool):
            text = "true" if value else "false"
        elif isinstance(value, list | dict | tuple | set | frozenset | BaseModel):
            # pydantic-settings reads a complex field as JSON, not as a Python repr.
            text = to_json(value).decode()
            # TODO(validate): ENV-TEMPLATE-JSON-DEFAULT a copied template builds the settings with collection defaults
            logger.debug("[VALIDATE ENV-TEMPLATE-JSON-DEFAULT] default written as JSON: %s", text)
        else:
            text = str(value)
        if not any(char.isspace() or char in "#$'\"" for char in text):
            return text
        if "'" not in text:
            if "\\\\" not in text and not text.endswith("\\"):
                return f"'{text}'"
            # TODO(validate): ENV-TEMPLATE-BACKSLASH-QUOTE python-dotenv reads a value with a backslash pair back whole
            logger.debug(
                "[VALIDATE ENV-TEMPLATE-BACKSLASH-QUOTE] value with a backslash pair or trailing one double-quoted"
            )
        return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'

    @classmethod
    def _entries(cls, model: type[BaseSettings], *, minimum: bool) -> list[tuple[str, str, str, bool]]:
        """Build the (name, value, description, commented) rows of one settings class.

        A default no quoting keeps literal under both ``sh`` and python-dotenv (a single quote or a
        backslash pair next to ``$`` or a backtick) is written commented, with a note in its description.

        Args:
            model: The settings class to render.
            minimum: Keep only the fields marked ``env_required``.

        Returns:
            One row per environment variable.
        """
        prefix = model.model_config.get("env_prefix", "")
        rows: list[tuple[str, str, str, bool]] = []

        for field_name, field in model.model_fields.items():
            annotation = field.annotation
            if inspect.isclass(annotation) and issubclass(annotation, BaseSettings):
                continue  # Composed settings: rendered under their own class.
            if not prefix and not (field.alias or field.validation_alias):
                continue  # No prefix and no alias: the class supplies its prefix at runtime.

            extra = field.json_schema_extra if isinstance(field.json_schema_extra, dict) else {}
            required = bool(extra.get("env_required"))
            if minimum and not required:
                continue

            name = EnvManager.variable_name(model, field_name)
            description = field.description or ""
            nested = cls._nested_rows(model, field, name)
            if nested:
                rows += nested
                continue
            default = extra.get("env_example", field.default)
            if default is PydanticUndefined:
                # TODO(validate): ENV-TEMPLATE-NO-DEFAULT a field without a default is rendered commented out
                logger.debug("[VALIDATE ENV-TEMPLATE-NO-DEFAULT] %s has no default: rendered empty", name)
                default = None
            value = cls._render_value(default)
            if value.startswith('"') and ("$" in value or "`" in value):
                # sh expands $ and ` inside double quotes, python-dotenv keeps a \$ escape: no quoting is literal
                # for both, so the line is never live and the field's default applies.
                # TODO(validate): ENV-TEMPLATE-NO-LITERAL-QUOTING no generated template holds such a default
                logger.info(
                    "[VALIDATE ENV-TEMPLATE-NO-LITERAL-QUOTING] %s=%s written commented: no quoting keeps it literal",
                    name,
                    value,
                )
                note = "Commented: no env-file quoting keeps this value literal under sh; the field default applies."
                rows.append((name, value, f"{description} {note}" if description else note, True))
                continue
            # Nothing to show — an absent default, or one this machine computes
            # (cpu_count) that must not be frozen into the template.
            rows.append((name, value, description, not required and not value))

        return rows

    @classmethod
    def _nested_rows(cls, model: type[BaseSettings], field: FieldInfo, name: str) -> list[tuple[str, str, str, bool]]:
        """Expand a nested model field into its ``PREFIX__SUBFIELD`` rows.

        Args:
            model: The settings class declaring the field: its ``env_nested_delimiter`` and case sensitivity.
            field: The field to expand, annotated with a model or a union holding one.
            name: The env-var name of the field itself.

        Returns:
            One commented row per sub-field, empty when the field is not a nested model.
        """
        delimiter = model.model_config.get("env_nested_delimiter")
        if delimiter is None:
            return []
        case_sensitive = model.model_config.get("case_sensitive")
        for candidate in (field.annotation, *get_args(field.annotation)):
            if inspect.isclass(candidate) and issubclass(candidate, BaseModel):
                if candidate is field.annotation:
                    # TODO(validate): ENV-TEMPLATE-BARE-NESTED a field annotated with the model itself is expanded
                    logger.debug("[VALIDATE ENV-TEMPLATE-BARE-NESTED] %s expanded into %s rows", name, candidate)
                return [
                    (f"{name}{delimiter}{sub if case_sensitive else sub.upper()}", "", info.description or "", True)
                    for sub, info in candidate.model_fields.items()
                ]
        return []

    @classmethod
    def render(cls, packages: Sequence[str], *, minimum: bool = False) -> str:
        """Render the whole template.

        Args:
            packages: Importable package or module names to scan.
            minimum: Keep only the fields marked ``env_required``.

        Returns:
            The template contents.
        """
        blocks = [cls._MINIMUM_HEADER if minimum else cls._HEADER]
        models = cls._settings_classes(packages)

        for model in models:
            # A base class's own prefix is never read: every concrete subclass
            # overrides it, so rendering it would document variables nothing uses.
            if any(other is not model and issubclass(other, model) for other in models):
                continue
            rows = cls._entries(model, minimum=minimum)
            if not rows:
                continue
            summary = model.__doc__.strip().splitlines()[0] if model.__doc__ else ""
            lines = [f"\n# ══ {model.__name__} ══════════════════════════════════════════════ #"]
            if summary:
                lines.append(f"# {summary}")
            for name, value, description, commented in rows:
                lines.append("")
                # Every line is a comment: a bare second line would be live env-file text.
                if "\n" in description.strip():
                    # TODO(validate): ENV-TEMPLATE-COMMENT-LINES no line of a multi-line description is live
                    logger.debug("[VALIDATE ENV-TEMPLATE-COMMENT-LINES] %s: every description line commented", name)
                lines += [f"# {line}".rstrip() for line in description.splitlines()]
                lines.append(f"{'#' if commented else ''}{name}={value}")
            blocks.append("\n".join(lines) + "\n")

        return "".join(blocks)

    @classmethod
    def main(cls, argv: Sequence[str] | None = None) -> int:
        """Write the template, or check that the file on disk matches it.

        Args:
            argv: Command-line arguments, defaulting to ``sys.argv``.

        Returns:
            0 on success, 1 when ``--check`` finds the file out of date.
        """
        parser = argparse.ArgumentParser(description="Render a .env template from the settings classes.")
        parser.add_argument("--package", action="append", required=True, dest="packages")
        parser.add_argument("--output", required=True, type=Path)
        parser.add_argument("--minimum", action="store_true")
        parser.add_argument("--check", action="store_true", help="Fail if the file differs instead of writing it.")
        args = parser.parse_args(argv)

        rendered = cls.render(args.packages, minimum=args.minimum)
        if args.check:
            current = args.output.read_text() if args.output.exists() else ""
            if current != rendered:
                sys.stderr.write(f"{args.output} is out of date — run `task env-template`.\n")
                return 1
            return 0

        args.output.write_text(rendered)
        return 0


if __name__ == "__main__":
    sys.exit(EnvTemplate.main())

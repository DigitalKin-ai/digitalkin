"""Static guard on the log calls of the SDK: message form, ``extra`` keys and leftover markers."""

import ast
import io
import re
import tokenize
from pathlib import Path

import pytest

pytestmark = [pytest.mark.comp_utils, pytest.mark.unit]


class LogCallAudit:
    """Find the log calls of a file that break the logging conventions, without importing it."""

    SRC = Path(__file__).parents[2] / "src" / "digitalkin"
    METHODS = frozenset({"debug", "info", "warning", "warn", "error", "exception", "critical", "fatal", "log"})
    # LoggerMixin methods: the message follows the context argument.
    HELPERS = frozenset({"log_debug", "log_info", "log_warning", "log_error"})
    IDS = frozenset({"task_id", "setup_id", "setup_version_id", "mission_id"})
    PREFIXES = ("[", "debug:", "->", "→", "←", "✓")
    PRECISE_REPR = re.compile(r"%(\([^)]*\))?[-#0 +]*(\*|\d+)?\.(\*|\d+)r")

    @classmethod
    def name(cls, file: Path) -> str:
        """Name a file of the SDK by its path under ``src/digitalkin``.

        Args:
            file: The file.

        Returns:
            Its relative path.
        """
        return file.relative_to(cls.SRC).as_posix()

    @classmethod
    def violations(cls, path: Path) -> list[str]:
        """Audit a Python file, or every Python file of a directory.

        Args:
            path: File or directory to audit.

        Returns:
            One ``<relative path>:<line>: <problem>`` string per violation.
        """
        found: list[str] = []
        root = cls.SRC if path.is_relative_to(cls.SRC) else path if path.is_dir() else path.parent
        for file in sorted(path.rglob("*.py")) if path.is_dir() else [path]:
            source = file.read_text(encoding="utf-8")
            name = file.relative_to(root).as_posix()
            problems = [
                (token.start[0], "TODO(validate) comment")
                for token in tokenize.generate_tokens(io.StringIO(source).readline)
                if token.type == tokenize.COMMENT and "TODO(validate)" in token.string
            ]
            tree = ast.parse(source)
            # The LoggerMixin helpers forward their own `message` parameter; their callers are audited instead.
            forwarding = {
                node
                for function in ast.walk(tree)
                if isinstance(function, ast.FunctionDef) and function.name in cls.HELPERS
                for node in ast.walk(function)
            }
            assigned = cls._dict_assignments(tree)
            problems += cls._raw_errors(tree)
            problems += [
                (node.lineno, problem)
                for node in ast.walk(tree)
                if isinstance(node, ast.Call) and (method := cls._log_method(node.func))
                for problem in cls._problems(node, method, assigned.get(node, {}), forwards=node in forwarding)
            ]
            found += [f"{name}:{line}: {problem}" for line, problem in sorted(problems)]
        return found

    @classmethod
    def _log_method(cls, func: ast.expr) -> str | None:
        match func:
            case ast.IfExp(body=body, orelse=orelse):
                # `(logger.warning if retryable else logger.info)(...)`
                return cls._log_method(body) or cls._log_method(orelse)
            case ast.Attribute(attr=method) if method in cls.HELPERS:
                return method
            case ast.Attribute(value=receiver, attr=method) if method in cls.METHODS:
                # `logger`, `self._logger`, `callbacks.logger`, `logging`, `logging.getLogger(...)`
                match receiver.func if isinstance(receiver, ast.Call) else receiver:
                    case ast.Attribute(attr=last) | ast.Name(id=last):
                        return method if last == "logging" or last.lower().endswith("logger") else None
        return None

    @classmethod
    def _raw_errors(cls, tree: ast.Module) -> list[tuple[int, str]]:
        """Find the visible lines that print a caught exception as it is: its text can hold a key.

        Args:
            tree: Parsed file.

        Returns:
            The line and the problem of each argument.
        """
        return [
            (call.lineno, f"text of {handler.name} printed without DebugValue.visible")
            for handler in ast.walk(tree)
            if isinstance(handler, ast.ExceptHandler) and handler.name
            for call in ast.walk(handler)
            if isinstance(call, ast.Call) and cls._log_method(call.func) not in {None, "debug", "log_debug"}
            for argument in call.args
            if re.fullmatch(
                rf"(?:(?:str|repr)\()?{handler.name}(?:\.__cause__)?(?:\.(?:details|errors|debug_error_string)\(.*\))?\)?",
                ast.unparse(argument),
            )
        ]

    @classmethod
    def _dict_assignments(cls, tree: ast.Module) -> dict[ast.AST, dict[str, list[ast.Dict]]]:
        """Collect, for each node of a function, the dict literals assigned to a name it can see.

        Args:
            tree: Parsed file.

        Returns:
            By node, the dict literals assigned to each name in the enclosing functions.
        """
        assigned: dict[ast.AST, dict[str, list[ast.Dict]]] = {}
        for function in ast.walk(tree):
            if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            names: dict[str, list[ast.Dict]] = {}
            for node in ast.walk(function):
                match node:
                    case ast.Assign(targets=targets, value=ast.Dict() as value):
                        for target in targets:
                            if isinstance(target, ast.Name):
                                names.setdefault(target.id, []).append(value)
                    case ast.AnnAssign(target=ast.Name(id=name), value=ast.Dict() as value):
                        names.setdefault(name, []).append(value)
            # Outer functions come first, so a nested function also sees their names.
            for node in ast.walk(function):
                assigned[node] = {**assigned.get(node, {}), **names}
        return assigned

    @classmethod
    def _problems(
        cls, call: ast.Call, method: str, assigned: dict[str, list[ast.Dict]], *, forwards: bool
    ) -> list[str]:
        nodes = list(ast.walk(call))
        strings = [node.value for node in nodes if isinstance(node, ast.Constant) and isinstance(node.value, str)]
        problems = []
        if any("[VALIDATE" in string for string in strings):
            problems.append("[VALIDATE marker")
        if any(isinstance(node, ast.JoinedStr) for node in nodes):
            problems.append("f-string")
        if any(isinstance(node, ast.Attribute) and node.attr == "format" for node in nodes):
            problems.append(".format")

        position = 1 if method == "log" or method in cls.HELPERS else 0
        message = next((kw.value for kw in call.keywords if kw.arg in {"msg", "message"}), None)
        if message is None and len(call.args) > position:
            message = call.args[position]
        if message is not None:
            # f-strings and `.format` have their own rules.
            match message:
                case ast.JoinedStr() | ast.Call(func=ast.Attribute(attr="format")):
                    pass
                case ast.Name(id="message") if forwards:
                    pass
                case _ if not cls._is_literal(message):
                    problems.append("message is not a string literal")
            problems += [
                f"message starts with {prefix!r}"
                for head in cls._heads(message)
                for prefix in cls.PREFIXES
                if head.lstrip().lower().startswith(prefix)
            ]
            if any(
                isinstance(node, ast.Constant) and isinstance(node.value, str) and cls.PRECISE_REPR.search(node.value)
                for node in ast.walk(message)
            ):
                problems.append("%r with a precision quotes content")

        extras = [node for kw in call.keywords if kw.arg == "extra" for node in ast.walk(kw.value)]
        extras += [value for node in extras if isinstance(node, ast.Name) for value in assigned.get(node.id, [])]
        problems += [
            f"extra key {key.value!r} is not an ID"
            for node in extras
            if isinstance(node, ast.Dict)
            for key in node.keys
            if isinstance(key, ast.Constant) and key.value not in cls.IDS
        ]
        return problems

    @classmethod
    def _is_literal(cls, message: ast.expr) -> bool:
        match message:
            case ast.Constant(value=str()):
                return True
            case ast.IfExp(body=body, orelse=orelse):
                return cls._is_literal(body) and cls._is_literal(orelse)
        return False

    @classmethod
    def _heads(cls, message: ast.expr) -> list[str]:
        """Collect the literal texts a message can start with.

        Args:
            message: Message expression of a log call.

        Returns:
            One string per literal start; none for a message that starts with a variable.
        """
        match message:
            case ast.Constant(value=str(text)):
                return [text]
            case ast.JoinedStr(values=[first, *_]):
                return cls._heads(first)
            case ast.IfExp(body=body, orelse=orelse):
                return cls._heads(body) + cls._heads(orelse)
            case ast.Call(func=ast.Attribute(value=template, attr="format")):
                return cls._heads(template)
        return []


class TestAuditRules:
    """Each rule of ``LogCallAudit`` catches its case and leaves conforming calls alone."""

    @staticmethod
    def audit(tmp_path: Path, source: str) -> list[str]:
        file = tmp_path / "sample.py"
        file.write_text(source, encoding="utf-8")
        return LogCallAudit.violations(file)

    @pytest.mark.parametrize(
        ("source", "problem"),
        [
            ('logger.info("done [VALIDATE X]")', "[VALIDATE marker"),
            ('logger.info("done %s", "[VALIDATE X]")', "[VALIDATE marker"),
            ('logger.info(f"task {task_id}")', "f-string"),
            ('logger.info("task " f"{task_id}")', "f-string"),
            ('logger.info("task %s", f"{a}:{b}")', "f-string"),
            ('logger.info("task {}".format(task_id))', ".format"),
            ('logger.info("x", extra={"job_id": job_id})', "extra key 'job_id' is not an ID"),
            ('logger.info("DEBUG: value")', "message starts with 'debug:'"),
            ('logger.info("-> sent")', "message starts with '->'"),
            ('logging.warning(f"{x}")', "f-string"),
            ('logging.log(level, "[gateway] accepted")', "message starts with '['"),
            (
                '(logger.warning if retryable else logger.info)("%s", message, extra={"n": 1})',
                "extra key 'n' is not an ID",
            ),
            ('(logger.warning if retryable else logger.info)(f"{x}")', "f-string"),
            ("(self.log_debug if quiet else self.log_info)(context, msg)", "message is not a string literal"),
            ('logger.info("x", extra=ids | {"count": 1})', "extra key 'count' is not an ID"),
            ('logger.info("x", extra={"count": 1} if n else None)', "extra key 'count' is not an ID"),
            ('logger.info("[perf] dispatch")', "message starts with '['"),
            ('logger.info("debug: value")', "message starts with 'debug:'"),
            ('logger.info("→ sent")', "message starts with '→'"),
            ('logger.info("← received")', "message starts with '←'"),
            ('logger.info("✓ done")', "message starts with '✓'"),
            ('logger.info("[gateway] " "accepted")', "message starts with '['"),
            ('logger.info("accepted" if ok else "[gateway] refused")', "message starts with '['"),
            ('logger.log(level, "[gateway] accepted")', "message starts with '['"),
            ('logger.info(msg="[gateway] accepted")', "message starts with '['"),
            ('logger.info("body %.500r", body)', "%r with a precision quotes content"),
            ('logger.info("body %-10.5r", body)', "%r with a precision quotes content"),
        ],
    )
    def test_rule_catches_its_case(self, tmp_path: Path, source: str, problem: str) -> None:
        assert self.audit(tmp_path, source) == [f"sample.py:1: {problem}"]

    @pytest.mark.parametrize(
        ("argument", "caught"),
        [
            ("e", True),
            ("str(e)", True),
            ("repr(e)", True),
            ("e.details()", True),
            ("e.errors(include_url=False)", True),
            ("DebugValue.visible(e)", False),
            ("DebugValue.visible(e.errors())", False),
            ("type(e).__name__", False),
            ("e.code()", False),
        ],
    )
    def test_the_raw_text_of_a_caught_error(self, tmp_path: Path, argument: str, caught: bool) -> None:
        source = f'try:\n    run()\nexcept OSError as e:\n    logger.warning("failed: %s", {argument})\n'

        assert self.audit(tmp_path, source) == ["sample.py:4: text of e printed without DebugValue.visible"] * caught
        assert self.audit(tmp_path, source.replace("warning", "debug")) == []

    @pytest.mark.parametrize(
        "assignment",
        [
            'log_extra = {"task_id": task_id, "count": 1}',
            'log_extra: dict[str, object] = {"task_id": task_id, "count": 1}',
        ],
    )
    @pytest.mark.parametrize(
        "template",
        [
            'def run():\n    {}\n    logger.info("x", extra=log_extra)',
            'async def run():\n    {}\n    logger.info("x", extra={{**log_extra, "task_id": t}})',
            'def run():\n    {}\n    def write():\n        logger.info("x", extra=log_extra)',
        ],
    )
    def test_extra_dict_assigned_in_the_function_is_checked(
        self, tmp_path: Path, template: str, assignment: str
    ) -> None:
        source = template.format(assignment)
        line = source.count("\n") + 1

        assert self.audit(tmp_path, source) == [f"sample.py:{line}: extra key 'count' is not an ID"]

    def test_extra_dict_of_another_function_is_not_mixed_in(self, tmp_path: Path) -> None:
        source = 'def a():\n    ids = {"count": 1}\ndef b(ids):\n    logger.info("x", extra=ids)\n'

        assert self.audit(tmp_path, source) == []

    @pytest.mark.parametrize("method", sorted(LogCallAudit.METHODS - {"log"}))
    def test_every_method_is_audited(self, tmp_path: Path, method: str) -> None:
        assert self.audit(tmp_path, f'logger.{method}(f"{{x}}")') == ["sample.py:1: f-string"]

    @pytest.mark.parametrize(
        "receiver",
        [
            "self.logger",
            "self._logger",
            "context.callbacks.logger",
            "cls._LOGGER",
            'logging.getLogger("digitalkin")',
        ],
    )
    def test_every_logger_receiver_is_audited(self, tmp_path: Path, receiver: str) -> None:
        assert self.audit(tmp_path, f'{receiver}.info(f"{{x}}")') == ["sample.py:1: f-string"]

    @pytest.mark.parametrize(
        "source",
        [
            "logger.error(msg)",
            "logger.error(self.message)",
            "logger.error(str(error))",
            'logger.info("task " + task_id)',
            'logger.info("task %s" % task_id)',
            'logger.info("accepted" if ok else reason)',
            "logger.log(logging.INFO, msg)",
            "logger.info(msg=text)",
            "self.log_info(context, msg)",
            "def relay(message):\n    logger.info(message)",
            "def log_info(context, message):\n    logger.info(other)",
        ],
    )
    def test_message_must_be_a_literal(self, tmp_path: Path, source: str) -> None:
        line = source.count("\n") + 1

        assert self.audit(tmp_path, source) == [f"sample.py:{line}: message is not a string literal"]

    @pytest.mark.parametrize("helper", sorted(LogCallAudit.HELPERS))
    def test_logger_mixin_helpers_are_audited(self, tmp_path: Path, helper: str) -> None:
        source = f'self.{helper}(context, "[VALIDATE X] loaded %s", key)'

        assert self.audit(tmp_path, source) == [
            "sample.py:1: [VALIDATE marker",
            "sample.py:1: message starts with '['",
        ]

    def test_todo_comment_is_reported_outside_calls(self, tmp_path: Path) -> None:
        source = 'x = 1  # TODO(validate): X check\ny = "TODO(validate) in a string"\n'

        assert self.audit(tmp_path, source) == ["sample.py:1: TODO(validate) comment"]

    @pytest.mark.parametrize(
        "source",
        [
            'logger.info("Task %s started", task_id, extra=self.session_ids)',
            'logger.info("Task started", extra=context.session.current_ids())',
            (
                'logger.info("Task started", extra={**ids, "task_id": a, "setup_id": b, '
                '"setup_version_id": v, "mission_id": c})'
            ),
            '(warn if retryable else fail)("x")',
            'logger.warning("Refused %r", key)',
            'logger.info("Task " "started")',
            'logger.info("Accepted" if ok else "Refused")',
            'logger.log(level, "Task started")',
            'self.log_info(context, "Task %s started", task_id)',
            "def log_info(context, message):\n    context.callbacks.logger.info(message)",
            'timer.log(f"{tag} outcome", task_id=task_id)',
            'raise ValueError(f"[VALIDATE] {x}")',
        ],
    )
    def test_conforming_code_passes(self, tmp_path: Path, source: str) -> None:
        assert self.audit(tmp_path, source) == []

    def test_directory_reports_every_violation_of_every_file(self, tmp_path: Path) -> None:
        (tmp_path / "sub").mkdir()
        (tmp_path / "a.py").write_text('logger.info(f"[x] {y}")\n', encoding="utf-8")
        (tmp_path / "sub" / "b.py").write_text('\nlogger.info("✓ done")\n', encoding="utf-8")

        assert LogCallAudit.violations(tmp_path) == [
            "a.py:1: f-string",
            "a.py:1: message starts with '['",
            "sub/b.py:2: message starts with '✓'",
        ]

    def test_missing_path_fails(self, tmp_path: Path) -> None:
        with pytest.raises(FileNotFoundError):
            LogCallAudit.violations(tmp_path / "gone.py")


class TestPackage:
    """Every file of the SDK conforms, a new one from its first line."""

    def test_the_files_are_found(self) -> None:
        """A wrong root would leave nothing to check, and the test below without a failure."""
        assert LogCallAudit.SRC / "logger.py" in LogCallAudit.SRC.rglob("*.py")

    @pytest.mark.parametrize("file", sorted(LogCallAudit.SRC.rglob("*.py")), ids=LogCallAudit.name)
    def test_has_no_violation(self, file: Path) -> None:
        found = LogCallAudit.violations(file)

        assert not found, "\n".join(found)

"""docs/gateway_protocol.md and docs/agui_events.md stay in step with the stream.* sentinel models."""

from __future__ import annotations

import ast
import re
from pathlib import Path

from digitalkin.community.agno.models import AgUiStreamInput
from digitalkin.models.module.base_types import DataModel
from digitalkin.models.module.module import ModuleCodeModel
from digitalkin.models.module.utility import StreamFrame, UtilityProtocol


class TestGatewayProtocolDocs:
    @staticmethod
    def _doc(name: str) -> str:
        return (Path(__file__).resolve().parents[1] / "docs" / name).read_text()

    @staticmethod
    def _table_rows(doc: str, header: str) -> list[list[str]]:
        lines = doc[doc.index(header) :].splitlines()[2:]
        rows = []
        for line in lines:
            if not line.startswith("|"):
                break
            rows.append([cell.strip() for cell in line.strip("|").split("|")])
        return rows

    @staticmethod
    def _emitted() -> set[str]:
        return {p for p in UtilityProtocol.protocols() if p.startswith("stream.")}

    def test_sentinel_table_matches_the_models(self) -> None:
        rows = self._table_rows(self._doc("gateway_protocol.md"), "| `protocol` | Model | Fields | Meaning |")
        assert {row[0].strip("`") for row in rows} == self._emitted()
        for protocol_cell, model_cell, fields_cell, _ in rows:
            model = next(sub for sub in UtilityProtocol.__subclasses__() if sub.__name__ == model_cell.strip("`"))
            assert model.model_fields["protocol"].default == protocol_cell.strip("`")
            documented = set() if fields_cell == "—" else {f.strip() for f in fields_cell.strip("`").split(",")}
            assert documented == set(model.model_fields) - {"protocol", "created_at"}, protocol_cell

    def test_classifier_knows_every_emitted_sentinel(self) -> None:
        for protocol in self._emitted():
            assert isinstance(StreamFrame.classify({"root": {"protocol": protocol}}), UtilityProtocol)

    def test_failure_frame_fields_are_documented(self) -> None:
        doc = self._doc("gateway_protocol.md")
        line = next(line for line in doc.splitlines() if "`ModuleCodeModel`" in line)
        fields = re.search(r"`\{([^}]*)\}`", line)
        assert fields is not None
        assert {f.strip() for f in fields.group(1).split(",")} == set(ModuleCodeModel.model_fields)

    def test_agui_sentinel_table_lists_the_emitted_protocols(self) -> None:
        rows = self._table_rows(self._doc("agui_events.md"), "| Protocol | Meaning | Front usage |")
        assert {row[0].strip("`") for row in rows} == self._emitted()

    def test_consumer_skeleton_query_is_a_valid_input(self) -> None:
        doc = self._doc("gateway_protocol.md")
        section = doc[doc.index("### Consumer-side skeleton (Python)") :]
        start = section.index("```python") + len("```python")
        code = section[start : section.index("```", start)]
        query = next(
            ast.literal_eval(node.args[0])
            for node in ast.walk(ast.parse(code))
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "update"
        )
        parsed = DataModel[AgUiStreamInput].model_validate(query)
        assert parsed.root.protocol == "agui_stream"
        assert parsed.root.messages

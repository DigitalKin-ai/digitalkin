r"""A setup field's ``pattern`` that pydantic's Rust regex engine cannot compile is still enforced.

The password rule ``^(?=.*\d).{8,}$`` (a lookahead) is the shape a module publishes for a secret-like
field. The module's own setup model enforces it with Python's ``re``; the pre-check that guards a setup
update now does the same, so a value the module would refuse is refused before it is stored.
"""

from __future__ import annotations

import pytest

from digitalkin.utils.setup_content_validator import SetupContentValidator

pytestmark = [pytest.mark.comp_utils]


@pytest.mark.validation
class TestLookaheadPattern:
    @staticmethod
    def schema() -> dict[str, object]:
        return {"type": "object", "properties": {"password": {"type": "string", "pattern": r"^(?=.*\d).{8,}$"}}}

    @pytest.mark.parametrize("value", ["short", "longenough", "1234567"])
    def test_a_value_the_pattern_refuses_is_refused(self, value: str) -> None:
        with pytest.raises(ValueError, match=r"password: String should match pattern"):
            SetupContentValidator.validate({"password": value}, self.schema())

    def test_a_value_the_pattern_matches_is_accepted(self) -> None:
        assert SetupContentValidator.validate({"password": "passw0rd!"}, self.schema()) is None

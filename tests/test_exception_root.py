"""Every exception class the SDK defines derives from ``DigitalKinError``, keeping the stdlib or library base it had.

Contract: ``digitalkin/exceptions.py`` (``DigitalKinError``: "Base exception for all DigitalKin errors"). The walk
imports every module of the package, so an exception class added anywhere is held to the single root.
"""

import importlib
import inspect
import pkgutil

import pytest
from agno.exceptions import OutputCheckError

import digitalkin
from digitalkin.community.agno.safe_litellm import ContentFilteredError, ModelCallError
from digitalkin.exceptions import DigitalKinError
from digitalkin.models.events import RunErrorCode
from digitalkin.models.module.knowledge_files import KnowledgeFileFormatError
from digitalkin.modules.tool_error import ToolError

pytestmark = [pytest.mark.comp_models, pytest.mark.timeout(60)]


@pytest.mark.contract
class TestSingleRoot:
    def test_every_exception_class_of_the_package_is_a_digitalkin_error(self) -> None:
        defined = {
            value
            for info in pkgutil.walk_packages(digitalkin.__path__, "digitalkin.")
            for value in vars(importlib.import_module(info.name)).values()
            if inspect.isclass(value)
            and issubclass(value, BaseException)
            and value.__module__.startswith("digitalkin.")
        }

        # The walk reached the leaf packages, not only the root.
        assert {ToolError, ModelCallError, KnowledgeFileFormatError} <= defined
        assert (
            sorted(f"{cls.__module__}.{cls.__qualname__}" for cls in defined if not issubclass(cls, DigitalKinError))
            == []
        )

    @pytest.mark.parametrize(
        ("error", "kept_base"),
        [
            (KnowledgeFileFormatError("not a .json"), ValueError),
            (ContentFilteredError("model m: filtered"), OutputCheckError),
        ],
    )
    def test_an_except_clause_on_the_former_base_still_catches_it(
        self, error: BaseException, kept_base: type[BaseException]
    ) -> None:
        with pytest.raises(kept_base) as caught:
            raise error

        assert isinstance(caught.value, DigitalKinError)

    def test_the_new_root_keeps_what_each_raise_site_carries(self) -> None:
        tool = ToolError("PubMed GET /search: HTTP 503", retryable=True)
        model = ModelCallError(RunErrorCode.MODEL_CONTENT_FILTERED, "model m: refused")
        filtered = ContentFilteredError("model m: filtered")

        assert (tool.message, tool.retryable, str(tool)) == ("PubMed GET /search: HTTP 503", True, tool.message)
        assert (model.code, model.type, str(model)) == (
            RunErrorCode.MODEL_CONTENT_FILTERED,
            RunErrorCode.MODEL_CONTENT_FILTERED.value,
            "model m: refused",
        )
        assert (filtered.type, str(filtered)) == (RunErrorCode.MODEL_CONTENT_FILTERED.value, "model m: filtered")

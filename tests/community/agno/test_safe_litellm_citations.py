"""SafeLiteLLM keeps the model-native URL citations agno's LiteLLM parser drops.

litellm returns OpenAI-style ``url_citation`` annotations on the message (and on streamed deltas) when
the model cites web sources. Agno's own OpenAI parser maps them to ``ModelResponse.citations``; its
LiteLLM parser does not, so they never became ``source_citation`` events. The annotations are
written by the provider from web content: every one below is a shape a provider can send.
"""

from typing import Any

import pytest
from agno.models.message import Message as AgnoMessage
from litellm.types.utils import Delta, Message, ModelResponse, ModelResponseStream, StreamingChoices, Usage

from digitalkin.community.agno.safe_litellm import SafeLiteLLM

pytestmark = [pytest.mark.comp_community]

_ANNOTATIONS = [
    {
        "type": "url_citation",
        "url_citation": {"url": "https://ec.europa.eu/ai-act", "title": "AI Act", "start_index": 0},
    },
    {"type": "url_citation", "url_citation": {"url": "https://example.org/news"}},
    {"type": "url_citation", "url_citation": {"title": "no url"}},
    {"type": "url_citation", "url_citation": {"url": "javascript:alert(1)", "title": "script"}},
    {"type": "url_citation", "url_citation": {"url": "data:text/html,hi"}},
    {"type": "url_citation", "url_citation": {"url": "https:///no-host"}},
]


def _model() -> SafeLiteLLM:
    return SafeLiteLLM(id="gpt-5", append_trailing_user_message=False)


def _completion(annotations: list | None) -> ModelResponse:
    message = Message(role="assistant", content="answer", annotations=annotations)
    return ModelResponse(
        choices=[{"index": 0, "message": message, "finish_reason": "stop"}],
        usage=Usage(prompt_tokens=1, completion_tokens=1, total_tokens=2),
    )


def _chunk(annotations: list | None) -> ModelResponseStream:
    delta = Delta(role="assistant", content="ans", annotations=annotations)
    return ModelResponseStream(choices=[StreamingChoices(index=0, delta=delta)])


class _Litellm:
    """Stands in for the litellm module: answers one scripted completion or stream."""

    def __init__(self, reply: Any) -> None:
        self.reply = reply

    async def acompletion(self, **kwargs: Any) -> Any:
        if not kwargs.get("stream"):
            return self.reply

        async def stream() -> Any:  # ruff: ignore[unused-async] - an async generator
            for chunk in self.reply:
                yield chunk

        return stream()


@pytest.mark.wire
class TestCompletionCitations:
    def test_url_citations_become_agno_citations(self) -> None:
        parsed = _model()._parse_provider_response(_completion(_ANNOTATIONS))

        assert parsed.citations is not None
        assert [(c.url, c.title) for c in parsed.citations.urls] == [
            ("https://ec.europa.eu/ai-act", "AI Act"),
            ("https://example.org/news", None),
        ]
        assert len(parsed.citations.raw) == 6, "the provider's own annotations are kept whole next to the links"
        assert parsed.content == "answer"

    @pytest.mark.parametrize("annotations", [None, []])
    def test_no_annotations_leaves_citations_unset(self, annotations: list | None) -> None:
        assert _model()._parse_provider_response(_completion(annotations)).citations is None

    async def test_citations_reach_the_caller_of_a_completion(self) -> None:
        model = _model()
        model.get_client = lambda: _Litellm(_completion(_ANNOTATIONS))  # type: ignore[method-assign]

        response = await model.ainvoke([AgnoMessage(role="user", content="hi")], AgnoMessage(role="assistant"))

        assert response.citations is not None
        assert [c.url for c in response.citations.urls] == ["https://ec.europa.eu/ai-act", "https://example.org/news"]


@pytest.mark.wire
class TestStreamCitations:
    def test_delta_annotations_become_agno_citations(self) -> None:
        parsed = _model()._parse_provider_response_delta(_chunk(_ANNOTATIONS))

        assert parsed.citations is not None
        assert [(c.url, c.title) for c in parsed.citations.urls] == [
            ("https://ec.europa.eu/ai-act", "AI Act"),
            ("https://example.org/news", None),
        ]
        assert parsed.content == "ans"

    def test_delta_without_annotations_leaves_citations_unset(self) -> None:
        assert _model()._parse_provider_response_delta(_chunk(None)).citations is None

    async def test_only_the_chunk_that_cites_carries_citations(self) -> None:
        model = _model()
        chunks = [_chunk(None), _chunk(_ANNOTATIONS[1:2]), _chunk(None)]
        model.get_client = lambda: _Litellm(chunks)  # type: ignore[method-assign]

        received = [
            c
            async for c in model.ainvoke_stream([AgnoMessage(role="user", content="hi")], AgnoMessage(role="assistant"))
        ]

        cited = [[u.url for u in c.citations.urls] if c.citations else None for c in received]
        assert cited == [None, ["https://example.org/news"], None]


@pytest.mark.security
class TestOnlyWebLinks:
    """The front renders a citation as a link, and the annotation echoes web content."""

    @pytest.mark.parametrize(
        "url",
        [
            "javascript:alert(1)",
            "JavaScript:alert(1)",
            "java\tscript:alert(1)",  # browsers drop the tab and run the script
            " javascript:alert(1)",
            "data:text/html,<script>alert(1)</script>",
            "vbscript:msgbox(1)",
            "file:///etc/passwd",
            "ftp://example.org/file",
            "https:///no-host",
            "https:example.org",  # a scheme without an authority is a relative link
            "//example.org/x",  # scheme-relative
            "/relative/path",
            "example.org",
            "",
        ],
    )
    def test_a_url_that_is_not_an_absolute_web_link_is_dropped(self, url: str) -> None:
        annotation = {"type": "url_citation", "url_citation": {"url": url, "title": "t"}}
        assert SafeLiteLLM._url_citations([annotation]) is None

    @pytest.mark.parametrize("url", ["http://example.org", "HTTPS://Example.org/a?b=1#c", "https://[::1]:8443/x"])
    def test_an_absolute_web_link_is_kept_as_sent(self, url: str) -> None:
        citations = SafeLiteLLM._url_citations([{"type": "url_citation", "url_citation": {"url": url}}])
        assert citations is not None
        assert [(c.url, c.title) for c in citations.urls] == [(url, None)]

    @pytest.mark.parametrize(
        "annotation",
        [
            {"type": "url_citation", "url_citation": {}},
            {"type": "url_citation", "url_citation": None},
            {"type": "url_citation", "url_citation": "https://example.org"},
            {"type": "url_citation", "url_citation": {"url": 42}},
            {"type": "url_citation", "url_citation": {"url": None}},
            {"type": "file_citation", "file_citation": {"file_id": "f1"}},
            "https://example.org",
            None,
        ],
    )
    def test_an_annotation_of_another_shape_is_skipped_not_raised(self, annotation: Any) -> None:
        good = {"type": "url_citation", "url_citation": {"url": "https://example.org/kept"}}
        assert SafeLiteLLM._url_citations([annotation]) is None
        citations = SafeLiteLLM._url_citations([annotation, good])
        assert citations is not None
        assert [c.url for c in citations.urls] == ["https://example.org/kept"]

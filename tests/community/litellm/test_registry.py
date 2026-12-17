"""LiteLLM proxy catalogue: the ``/model/info`` read, parsing, lazy loading, default pick and the model picker.

The proxy is served by ``ProxyCatalogue`` to the real ``LiteLLMClient`` (httpx mock transport): the
registry reads what a proxy answers, prices per token included, not rows written in its own format.
"""

import asyncio
import copy
from decimal import Decimal
from typing import Any

import httpx
import pytest

from digitalkin.community.litellm import (
    CapacityInfo,
    CostInfo,
    LiteLLMClient,
    LiteLLMConfig,
    LiteLLMRegistry,
    ModelParser,
    Provider,
)
from digitalkin.utils.dynamic_schema import DynamicField
from tests.community.litellm.litellm_proxy_catalogue import ProxyCatalogue

pytestmark = [pytest.mark.comp_community]

row = ProxyCatalogue.row


def _named(*names: Any) -> list[dict[str, Any]]:
    return [{"model_name": name} for name in names]


@pytest.mark.wire
class TestProxyRead:
    @pytest.mark.parametrize(
        ("base_url", "url"),
        [
            ("http://proxy.test", "http://proxy.test/model/info"),
            ("http://proxy.test/", "http://proxy.test/model/info"),
            ("https://proxy.test:8443/litellm/", "https://proxy.test:8443/litellm/model/info"),
        ],
    )
    async def test_get_model_info_under_the_base_url_with_the_bearer_token(
        self, monkeypatch: pytest.MonkeyPatch, base_url: str, url: str
    ) -> None:
        catalogue = ProxyCatalogue(monkeypatch, [row("gpt-5")])

        await catalogue.registry(base_url, token="sk-proxy").initialize()  # ruff: ignore[hardcoded-password-func-arg] - a test token

        (request,) = catalogue.requests
        assert (request.method, str(request.url)) == ("GET", url)
        assert (request.headers["authorization"], request.headers["accept"]) == ("Bearer sk-proxy", "application/json")

    async def test_no_token_sends_no_authorization(self, monkeypatch: pytest.MonkeyPatch) -> None:
        catalogue = ProxyCatalogue(monkeypatch, [row("gpt-5")])

        await catalogue.registry(token="").initialize()

        assert "authorization" not in catalogue.requests[0].headers

    async def test_the_form_reads_with_the_fast_timeout_and_loading_with_the_configured_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        catalogue = ProxyCatalogue(monkeypatch, [row("gpt-5")])
        registry = LiteLLMRegistry(LiteLLMConfig(base_url="http://proxy.test", bearer_token="t", timeout=17))  # ruff: ignore[hardcoded-password-func-arg] - a test token

        await registry.fetch_model_names()
        await registry.build_model_groups()
        await registry.initialize()

        assert [t.read for t in catalogue.timeouts] == [5, 5, 17]

    @pytest.mark.parametrize(
        "body",
        [
            {"data": _named("gpt-5", "zeta")},
            _named("gpt-5", "zeta"),
        ],
        ids=["data-envelope", "bare-list"],
    )
    async def test_both_body_shapes_list_the_same_models(self, monkeypatch: pytest.MonkeyPatch, body: Any) -> None:
        ProxyCatalogue(monkeypatch, body=body)

        assert await ProxyCatalogue.registry().fetch_model_names() == ["gpt-5", "zeta"]

    async def test_a_single_entry_body_is_one_model(self, monkeypatch: pytest.MonkeyPatch) -> None:
        ProxyCatalogue(monkeypatch, body=row("gpt-5"))

        assert await LiteLLMClient(LiteLLMConfig(base_url="http://proxy.test", bearer_token="t")).fetch_model(  # ruff: ignore[hardcoded-password-func-arg] - a test token
            "gpt-5"
        ) == row("gpt-5")

    async def test_fetch_model_finds_the_entry_or_says_it_is_not_served(self, monkeypatch: pytest.MonkeyPatch) -> None:
        ProxyCatalogue(monkeypatch, [row("a"), row("b"), row("c")])
        client = LiteLLMClient(LiteLLMConfig(base_url="http://proxy.test", bearer_token="t"))  # ruff: ignore[hardcoded-password-func-arg] - a test token

        assert await client.fetch_model("b") == row("b")
        with pytest.raises(ValueError, match=r"^Model 'd' not found in LiteLLM$"):
            await client.fetch_model("d")

    @pytest.mark.parametrize("status", [401, 503])
    async def test_a_refused_read_raises_and_leaves_nothing_loaded(
        self, monkeypatch: pytest.MonkeyPatch, status: int
    ) -> None:
        catalogue = ProxyCatalogue(monkeypatch, [row("a")], status=status)
        registry = catalogue.registry()

        with pytest.raises(httpx.HTTPStatusError):
            await registry.initialize()
        assert len(registry) == 0

        catalogue.status = 200
        await registry.initialize()
        assert (len(registry), len(catalogue.requests)) == (1, 2), "a failed read does not count as loaded"


@pytest.mark.wire
@pytest.mark.validation
class TestModelParser:
    @pytest.mark.parametrize(
        ("raw", "per_million"),
        [
            (3e-06, Decimal(3)),
            ("0.000003", Decimal(3)),
            (Decimal("0.00000625"), Decimal("6.25")),
            (3.75e-07, Decimal("0.375")),
            (1.5e-05, Decimal(15)),
            (3.0000000004e-06, Decimal(3)),  # float noise below 1e-9 a token is dropped
            (2.5e-09, Decimal("0.002")),  # half-even on the price as listed, not on its binary float
            (0, Decimal(0)),
            (-1e-06, None),
            ("abc", None),
            ("", None),
            (None, None),
        ],
    )
    def test_a_price_per_token_becomes_a_price_per_million(self, raw: Any, per_million: Decimal | None) -> None:
        costs = ModelParser(row("m", cache_read_input_token_cost=raw)).parse_costs()

        assert costs.cache_read_input_token_cost == per_million
        assert (costs.input_cost_per_token, costs.output_cost_per_token) == (Decimal(3), Decimal(15))

    def test_a_row_without_its_token_prices_is_refused(self) -> None:
        entry = row("m", model="vertex_ai/gemini")
        del entry["model_info"]["input_cost_per_token"]

        with pytest.raises(TypeError, match=r"^Failed to parse model spec for Google/m: "):
            ModelParser(entry).to_model_spec()

    @pytest.mark.parametrize(
        ("info", "capacity"),
        [
            ({"max_input_tokens": 1_000_000, "max_output_tokens": 64_000}, (1_000_000, 64_000)),
            # litellm's own map lists the output cap under the legacy max_tokens: the input window wins.
            ({"max_input_tokens": 200_000, "max_tokens": 64_000, "max_output_tokens": 64_000}, (200_000, 64_000)),
            ({"max_input_tokens": 0, "max_tokens": 8_192, "context_window": 4_096}, (8_192, 0)),
            ({"context_window": "200000", "max_completion_tokens": 100}, (200_000, 100)),
            ({"max_input_tokens": None, "max_output": 32_000, "max_completion_tokens": 1}, (0, 32_000)),
            ({"max_input_tokens": 1.5e5, "max_output_tokens": 8e3}, (150_000, 8_000)),
            ({"max_input_tokens": "lots", "max_output_tokens": 64_000}, (0, 0)),
            ({}, (0, 0)),
        ],
    )
    def test_the_window_falls_back_through_the_keys_proxies_use(
        self, info: dict[str, Any], capacity: tuple[int, int]
    ) -> None:
        parsed = ModelParser(row("m", **info)).parse_capacity()

        assert (parsed.context_window, parsed.max_output) == capacity

    @pytest.mark.parametrize(
        ("value", "flag"),
        [
            ("true", True),
            ("Yes", True),
            ("TRUE", True),
            ("1", True),
            ("false", False),
            ("no", False),
            ("0", False),
            ("", False),
            (True, True),
            (1, True),
            (0, False),
            (False, False),
        ],
    )
    def test_support_flags_read_strings_and_booleans(self, value: Any, flag: bool) -> None:
        support = ModelParser(row("m", supports_function_calling=value)).parse_support()

        assert (support.supports_function_calling, support.supports_vision) == (flag, None)

    def test_any_multimodal_input_makes_the_model_multimodal(self) -> None:
        spec = ModelParser(
            row("m", supports_vision="false", supports_audio_input=0, supports_pdf_input="yes")
        ).to_model_spec()

        assert (spec.multimodal, spec.support.supports_vision, spec.support.supports_pdf_input) == (True, False, True)

    @pytest.mark.parametrize(
        ("path", "provider"),
        [
            ("anthropic/claude-opus-4-5", Provider.ANTHROPIC),
            ("vertex_ai/claude-sonnet-4-5", Provider.GOOGLE),
            ("gemini/gemini-2.5-pro", Provider.GOOGLE),
            ("bedrock/anthropic.claude-3", Provider.BEDROCK),
            ("bedrock_converse/moonshot.kimi", Provider.BEDROCK),
            ("azure/gpt-5", Provider.AZURE),
            ("azure_ai/mistral-large", Provider.AZURE),
            ("OpenAI/gpt-5", Provider.OPENAI),
            ("xai/grok-4", Provider.XAI),
            ("together_ai/meta-llama/Llama-4", Provider.OTHER),
            ("", Provider.OTHER),
        ],
    )
    def test_the_provider_is_the_prefix_of_the_deployment_path(self, path: str, provider: Provider) -> None:
        spec = ModelParser(row("m", model=path)).to_model_spec()

        assert (spec.provider, spec.model_dump()["provider"]) == (provider, provider.value)

    @pytest.mark.parametrize(
        ("info", "expected"),
        [
            ({}, "none"),
            ({"supports_reasoning": False, "output_cost_per_reasoning_token": 1e-05}, "none"),
            ({"supports_reasoning": True, "output_cost_per_reasoning_token": 1e-05, "reasoning_level": "low"}, "high"),
            ({"supports_reasoning": "true", "reasoning_level": "ADVANCED"}, "high"),
            ({"supports_reasoning": True, "reasoning_level": "basic"}, "low"),
            ({"supports_reasoning": True, "reasoning_level": "medium"}, "medium"),
            ({"supports_reasoning": True, "reasoning_level": "weird"}, "none"),
            ({"supports_reasoning": True}, "medium"),
        ],
    )
    def test_thought_capacity(self, info: dict[str, Any], expected: str) -> None:
        spec = ModelParser(row("m", **info)).to_model_spec()

        assert spec.thought_capacity is not None
        assert (spec.thought_capacity.value, spec.has_native_reasoning) == (expected, expected != "none")

    def test_the_spec_keeps_the_names_as_the_proxy_wrote_them_minus_padding(self) -> None:
        entry = row(" claude-sonnet-5 ", documentation_url="https://docs.test/sonnet")
        entry["model_info"]["key"] = " vertex-claude-sonnet-5 "

        spec = ModelParser(entry).to_model_spec()

        assert (spec.name, spec.model_id, spec.documentation_url) == (
            "claude-sonnet-5",
            "vertex-claude-sonnet-5",
            "https://docs.test/sonnet",
        )

    def test_the_documentation_url_of_the_deployment_params_is_kept_when_the_info_has_none(self) -> None:
        entry = row("m")
        entry["litellm_params"]["documentation_url"] = "https://docs.test/params"

        assert ModelParser(entry).to_model_spec().documentation_url == "https://docs.test/params"

    @pytest.mark.parametrize("entry", [{"model_info": {}}, {"model_name": 7, "model_info": {}}])
    def test_a_row_without_a_name_is_refused(self, entry: dict[str, Any]) -> None:
        with pytest.raises(TypeError, match="Failed to parse model spec for other/unknown"):
            ModelParser(entry).to_model_spec()


@pytest.mark.unit
class TestLoading:
    async def test_one_model_is_loaded_on_demand_and_once(self, monkeypatch: pytest.MonkeyPatch) -> None:
        catalogue = ProxyCatalogue(
            monkeypatch, [row("a", deployment="dep-a"), row("b", deployment="dep-b1"), row("b", deployment="dep-b2")]
        )
        registry = catalogue.registry()

        await registry.initialize("b")
        await registry.initialize("b")

        assert (len(catalogue.requests), len(registry), registry.try_get("a")) == (1, 1, None)
        assert registry.get("b").model_id == "b-key"
        assert [registry.deployment_group(d) for d in ("dep-a", "dep-b1", "dep-b2", "dep-x")] == ["a", "b", "b", None]

    async def test_a_model_the_proxy_does_not_serve_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        registry = ProxyCatalogue(monkeypatch, [row("a")]).registry()

        with pytest.raises(ValueError, match=r"^Model 'gone' not found in LiteLLM$"):
            await registry.initialize("gone")
        assert len(registry) == 0

    async def test_an_unparseable_requested_model_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        broken = row("a")
        del broken["model_info"]["output_cost_per_token"]
        registry = ProxyCatalogue(monkeypatch, [broken]).registry()

        with pytest.raises(TypeError):
            await registry.initialize("a")
        with pytest.raises(TypeError):
            await registry.initialize_many(["a"])
        assert len(registry) == 0

    async def test_the_whole_catalogue_skips_what_it_cannot_parse_and_loads_once(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        unpriced = row("unpriced")
        del unpriced["model_info"]["input_cost_per_token"]
        catalogue = ProxyCatalogue(monkeypatch, [{"model_info": {}}, row("a"), unpriced, row("b")])
        registry = catalogue.registry()

        await registry.initialize()
        await registry.initialize()
        await registry.initialize_many(["a", "b"])

        assert (len(catalogue.requests), sorted(m.name for m in map(registry.get, ("a", "b")))) == (1, ["a", "b"])
        assert registry.try_get("unpriced") is None

    async def test_initialize_many_loads_in_one_round_trip(self, monkeypatch: pytest.MonkeyPatch) -> None:
        catalogue = ProxyCatalogue(monkeypatch, [row("a"), row("b"), row("c")])
        registry = catalogue.registry()

        await registry.initialize_many(["b", "a", "", "b"])
        await registry.initialize_many(["a", ""])

        assert (len(catalogue.requests), len(registry), registry.try_get("c")) == (1, 2, None)

    async def test_initialize_many_names_every_missing_model_and_keeps_the_found_ones(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        registry = ProxyCatalogue(monkeypatch, [row("z"), row("a")]).registry()

        with pytest.raises(ValueError, match=r"^Models not found in LiteLLM: \['m1', 'm2'\]$"):
            await registry.initialize_many(["m2", "a", "m1"])

        assert registry.get("a").name == "a"

    @pytest.mark.concurrency
    async def test_concurrent_loads_of_the_same_models_read_the_proxy_once(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        catalogue = ProxyCatalogue(monkeypatch, [row("a"), row("b")])
        registry = catalogue.registry()

        await asyncio.gather(
            registry.initialize_many(["a", "b"]), registry.initialize("a"), registry.initialize_many(["b"])
        )

        assert (len(catalogue.requests), len(registry)) == (1, 2)

    def test_a_model_not_loaded_is_refused_with_the_way_to_load_it(self) -> None:
        with pytest.raises(ValueError, match=r"Model 'nope' not in registry. Call 'await registry.initialize_many\("):
            ProxyCatalogue.registry().get("nope")

    def test_shared_is_one_instance_built_from_the_environment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("LITELLM_BASE_URL", "https://shared.test/")
        monkeypatch.setenv("LITELLM_API_KEY", "sk-shared")

        shared = LiteLLMRegistry.shared()

        assert shared is LiteLLMRegistry.shared()
        assert (shared.config.base_url, shared.config.bearer_token) == ("https://shared.test/", "sk-shared")


@pytest.mark.wire
class TestServedRoute:
    @pytest.mark.parametrize(
        ("headers", "route"),
        [
            ({"llm_provider-x-litellm-model-group": "b", "llm_provider-x-litellm-model-id": "dep-a"}, ("b", "dep-a")),
            ({"llm_provider-x-litellm-model-id": "dep-b2"}, ("b", "dep-b2")),
            ({"llm_provider-x-litellm-model-group": "", "llm_provider-x-litellm-model-id": "dep-a"}, ("a", "dep-a")),
            ({"llm_provider-x-litellm-model-id": "dep-new"}, (None, "dep-new")),
            ({"llm_provider-x-litellm-model-id": ""}, (None, None)),
            ({}, (None, None)),
        ],
    )
    async def test_the_group_header_else_the_group_of_the_listed_deployment(
        self, monkeypatch: pytest.MonkeyPatch, headers: dict[str, str], route: tuple[str | None, str | None]
    ) -> None:
        from litellm.types.utils import ModelResponse

        registry = ProxyCatalogue(
            monkeypatch, [row("a", deployment="dep-a"), row("b", deployment="dep-b1"), row("b", deployment="dep-b2")]
        ).registry()
        await registry.initialize("a")
        response = ModelResponse()
        response._hidden_params = {"additional_headers": headers}

        assert registry.served_route(response) == route

    async def test_a_listed_deployment_without_a_group_name_names_no_group(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from litellm.types.utils import ModelResponse

        registry = ProxyCatalogue(
            monkeypatch,
            [
                row("a", deployment="dep-a"),
                {"model_name": "", "model_info": {"id": "dep-blank"}},
                {"model_name": None, "model_info": {"id": "dep-a"}},
            ],
        ).registry()
        await registry.initialize("a")

        routes = []
        for deployment in ("dep-blank", "dep-a"):
            response = ModelResponse()
            response._hidden_params = {"additional_headers": {"llm_provider-x-litellm-model-id": deployment}}
            routes.append(registry.served_route(response))

        assert routes == [(None, "dep-blank"), ("a", "dep-a")], "a row without a group never replaces a known one"

    @pytest.mark.parametrize(
        ("served", "route"),
        [
            ({"model_group": "b", "model_id": "dep-b1"}, ("b", "dep-b1")),
            ({"model_group": None, "model_id": "dep-b2"}, ("b", "dep-b2")),
            ({"model_group": "b", "model_id": None}, ("b", None)),
            ({"model_group": None, "model_id": "dep-new"}, (None, "dep-new")),
            ({}, (None, None)),
            ("b", (None, None)),
        ],
        ids=["group-and-deployment", "listed-deployment", "group-only", "unlisted-deployment", "empty", "not-a-dict"],
    )
    async def test_without_headers_the_route_the_proxy_wrote_in_the_stream_body(
        self, monkeypatch: pytest.MonkeyPatch, served: Any, route: tuple[str | None, str | None]
    ) -> None:
        from litellm.types.utils import Choices, Delta, Message, ModelResponse, ModelResponseStream, StreamingChoices

        registry = ProxyCatalogue(
            monkeypatch, [row("a", deployment="dep-a"), row("b", deployment="dep-b1"), row("b", deployment="dep-b2")]
        ).registry()
        await registry.initialize("a")
        fields = {"thought_signature": "sig", "litellm_served_model": served}
        assembled = ModelResponse(choices=[Choices(message=Message(content="hi", provider_specific_fields=fields))])
        chunk = ModelResponseStream(
            choices=[StreamingChoices(delta=Delta(content="hi", provider_specific_fields=fields))]
        )
        chunk._hidden_params = {"additional_headers": {}}

        assert (registry.served_route(assembled), registry.served_route(chunk)) == (route, route)

    async def test_the_headers_win_over_the_stream_body(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from litellm.types.utils import Delta, ModelResponseStream, StreamingChoices

        registry = ProxyCatalogue(monkeypatch, [row("a", deployment="dep-a"), row("b", deployment="dep-b1")]).registry()
        await registry.initialize("a")
        served = {"litellm_served_model": {"model_group": "b", "model_id": "dep-b1"}}
        chunk = ModelResponseStream(
            choices=[StreamingChoices(delta=Delta(content="hi", provider_specific_fields=served))]
        )
        chunk._hidden_params = {"additional_headers": {"llm_provider-x-litellm-model-id": "dep-a"}}

        assert registry.served_route(chunk) == ("a", "dep-a")

    async def test_a_chunk_without_the_stamp_has_no_route(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from litellm.types.utils import Delta, ModelResponseStream, StreamingChoices

        registry = ProxyCatalogue(monkeypatch, [row("a", deployment="dep-a")]).registry()
        await registry.initialize("a")
        chunks = [
            ModelResponseStream(choices=[StreamingChoices(delta=Delta(content="hi"))]),
            ModelResponseStream(choices=[]),
        ]

        assert [registry.served_route(chunk) for chunk in chunks] == [(None, None), (None, None)]

    @pytest.mark.parametrize("response", [None, {"_hidden_params": {}}, "chatcmpl"], ids=["none", "dict", "str"])
    def test_an_object_that_is_not_a_litellm_response_has_no_route(self, response: Any) -> None:
        assert ProxyCatalogue.registry().served_route(response) == (None, None)


@pytest.mark.unit
class TestModelNames:
    async def test_priority_models_first_then_the_rest_each_sorted_deduplicated(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ProxyCatalogue(monkeypatch, _named("zeta", " gpt-5 ", "alpha", None, 7, "claude-sonnet-5", "", "  ", "gpt-5"))

        assert await ProxyCatalogue.registry().fetch_model_names() == ["claude-sonnet-5", "gpt-5", "alpha", "zeta"]

    @pytest.mark.parametrize(
        ("served", "default"),
        [
            (["zzz", "gpt-6.2-sol", "claude-sonnet-5", "claude-sonnet-5.5"], "claude-sonnet-5.5"),
            (["zzz", "gemini-3.8-flash", "claude-haiku-5.5"], "claude-haiku-5.5"),
            (["alpha", "zeta", "gpt-5"], "gpt-5"),
            (["some-model", "another-model"], "another-model"),
            (["claude-haiku-5.5", "gpt-6.2-sol"], "gpt-6.2-sol"),
        ],
        ids=[
            "first-candidate",
            "candidate-order-not-proxy-order",
            "priority-before-alphabet",
            "first-served",
            "candidate-order-not-alphabet",
        ],
    )
    async def test_the_default_is_the_first_served_candidate_else_the_first_listed_name(
        self, monkeypatch: pytest.MonkeyPatch, served: list[str], default: str
    ) -> None:
        ProxyCatalogue(monkeypatch, _named(*served))

        assert await ProxyCatalogue.registry().fetch_default_model_name() == default

    async def test_an_empty_catalogue_has_no_default(self, monkeypatch: pytest.MonkeyPatch) -> None:
        ProxyCatalogue(monkeypatch, [])

        with pytest.raises(LookupError, match="serves no model"):
            await ProxyCatalogue.registry().fetch_default_model_name()


@pytest.mark.unit
class TestModelPicker:
    @staticmethod
    def _by(creator: Any, *names: str) -> list[dict[str, Any]]:
        return [{"model_name": n, "model_info": {"metadata": {"model_creator": creator}}} for n in names]

    async def test_groups_by_creator_with_labels_logos_and_variant_order(self, monkeypatch: pytest.MonkeyPatch) -> None:
        rows = [
            *self._by(
                "anthropic",
                "claude-opus-4-6-thinking-xhigh",
                "claude-opus-4-6-thinking-high",
                "claude-opus-4-6-thinking-low",
            ),
            *self._by("OpenAI", "gpt-5-mini"),
            *self._by(
                "Anthropic ", "claude-opus-4-6", "claude-opus-4-5-thinking-high", "claude-opus-4-6-thinking-none"
            ),
            *self._by("Google DeepMind", "gemini-pro"),
            *self._by("Mistral AI_Labs!", "mistral-medium-2505"),
            *self._by("xai", "grok-4-fast"),
            *self._by("anthropic", "claude-opus-4-6"),
            *self._by(None, "orphan"),
            {"model_name": None, "model_info": {"metadata": {"model_creator": "openai"}}},
            {"model_name": "no-info"},
            None,
        ]
        ProxyCatalogue(monkeypatch, rows)

        groups = await ProxyCatalogue.registry().build_model_groups()

        logo = "https://dk-hub-shared.s3.eu-north-1.amazonaws.com/public/models_creators_logo/"
        assert [(g["label"], [o["value"] for o in g["options"]]) for g in groups] == [
            (
                "Anthropic",
                [
                    "claude-opus-4-5-thinking-high",
                    "claude-opus-4-6",
                    "claude-opus-4-6-thinking-none",
                    "claude-opus-4-6-thinking-low",
                    "claude-opus-4-6-thinking-high",
                    "claude-opus-4-6-thinking-xhigh",
                ],
            ),
            ("Google DeepMind", ["gemini-pro"]),
            ("Mistral AI_Labs!", ["mistral-medium-2505"]),
            ("OpenAI", ["gpt-5-mini"]),
            ("xAI", ["grok-4-fast"]),
        ]
        assert [g["options"][0]["image"].removeprefix(logo) for g in groups] == [
            "anthropic.png",
            "google-deepmind.png",
            "mistral-ai-labs.png",
            "openai.png",
            "xai.png",
        ]
        assert groups[0]["options"][1] == {
            "value": "claude-opus-4-6",
            "label": "Claude Opus 4.6",
            "image": f"{logo}anthropic.png",
        }

    async def test_each_model_lists_its_levels_in_order_after_its_unsuffixed_name(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ProxyCatalogue(
            monkeypatch,
            [
                *self._by("Google", "gemini-4-neon-high", "gemini-4-neon-eu-low", "gemini-4-neon-medium"),
                *self._by("Google", "gemini-4-neon-eu", "gemini-4-neon-low", "gemini-4-neon"),
                *self._by("Zhipu AI", "GLM-5.3-high", "GLM-5.3-low", "GLM-5.3-medium"),
                *self._by("anthropic", "claude-opus-5-xhigh", "claude-opus-5-high", "claude-opus-5.5-low"),
                *self._by("anthropic", "claude-opus-5-low", "claude-opus-5-medium"),
            ],
        )

        groups = await ProxyCatalogue.registry().build_model_groups()

        assert [(g["label"], [o["label"] for o in g["options"]]) for g in groups] == [
            (
                "Anthropic",
                [
                    "Claude Opus 5 Low",
                    "Claude Opus 5 Medium",
                    "Claude Opus 5 High",
                    "Claude Opus 5 Xhigh",
                    "Claude Opus 5.5 Low",
                ],
            ),
            (
                "Google",
                [
                    "Gemini 4 Neon",
                    "Gemini 4 Neon Low",
                    "Gemini 4 Neon Medium",
                    "Gemini 4 Neon High",
                    "Gemini 4 Neon EU",
                    "Gemini 4 Neon EU Low",
                ],
            ),
            ("Zhipu AI", ["GLM 5.3 Low", "GLM 5.3 Medium", "GLM 5.3 High"]),
        ]

    async def test_a_creator_slug_has_no_edge_dash_and_an_empty_one_is_unknown(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ProxyCatalogue(monkeypatch, [*self._by(" _Cohere_ ", "command-r"), *self._by("!!!", "mystery")])

        groups = await ProxyCatalogue.registry().build_model_groups()

        logo = "https://dk-hub-shared.s3.eu-north-1.amazonaws.com/public/models_creators_logo/"
        assert [(g["label"], g["options"][0]["image"].removeprefix(logo)) for g in groups] == [
            ("!!!", "unknown.png"),
            ("_Cohere_", "cohere.png"),
        ]

    @pytest.mark.parametrize(
        ("name", "label"),
        [
            ("gpt-5-mini", "GPT 5 Mini"),
            ("gpt-4o-api", "GPT 4o API"),
            ("gpt-4.1-mini", "GPT 4.1 Mini"),
            ("claude-opus-4-5", "Claude Opus 4.5"),
            ("claude-3-5-sonnet", "Claude 3.5 Sonnet"),
            ("claude-sonnet-4.5", "Claude Sonnet 4.5"),
            ("gemini_2_5_pro", "Gemini 2.5 PRO"),
            ("mistral-medium-2505", "Mistral Medium 2505"),
            ("Llama-4-Maverick", "Llama 4 Maverick"),
            ("grok-4-fast", "Grok 4 Fast"),
            ("GLM-5.3-low", "GLM 5.3 Low"),
            ("gemini-4-neon-eu-high", "Gemini 4 Neon EU High"),
            ("claude-opus-5.5-eu-xhigh", "Claude Opus 5.5 EU Xhigh"),
            ("gpt-6.2-sol-medium", "GPT 6.2 Sol Medium"),
            (" o3 ", "o3"),
            ("", ""),
        ],
    )
    def test_model_labels(self, name: str, label: str) -> None:
        assert LiteLLMRegistry._format_model_label(name) == label

    async def test_the_picker_fetches_enum_default_and_groups_from_the_shared_registry(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        picker = LiteLLMRegistry.model_picker()
        catalogue = ProxyCatalogue(monkeypatch, self._by("openai", "zeta", "gpt-5"))
        LiteLLMRegistry._shared = catalogue.registry()

        assert isinstance(picker, DynamicField)
        assert await picker.fetchers["enum"]() == ["gpt-5", "zeta"]
        assert await picker.fetchers["default"]() == "gpt-5"
        options = await picker.fetchers["ui:options"]()
        assert [o["value"] for o in options["groups"][0]["options"]] == ["gpt-5", "zeta"]
        assert set(picker.fetchers) == {"enum", "default", "ui:options"}

    async def test_picker_metadata_survives_deepcopy_after_the_lock_was_used(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Setup resolution deep-copies field metadata; the shared registry and its lock are never copied."""
        ProxyCatalogue(monkeypatch, _named("claude-sonnet-5"))
        registry = ProxyCatalogue.registry()
        await registry.initialize_many([])
        async with registry._lock:
            pass
        LiteLLMRegistry._shared = registry

        copied = copy.deepcopy(LiteLLMRegistry.model_picker())

        assert await copied.fetchers["enum"]() == ["claude-sonnet-5"]
        assert copy.deepcopy(registry) is registry


@pytest.mark.unit
class TestCapacityAndCost:
    @pytest.mark.parametrize(
        ("context_window", "max_output", "budget"),
        [
            (200_000, 64_000, 136_000),  # shared window (Anthropic, OpenAI): the output is reserved
            (200_000, 199_999, 1),
            (1_048_576, 1_048_576, 1_048_576),  # separate output budget (Gemini via the proxy)
            (8_192, 65_536, 8_192),
            (128_000, 0, 128_000),
            (0, 0, 0),  # unknown window
        ],
    )
    def test_input_budget_reserves_a_shared_output_only(
        self, context_window: int, max_output: int, budget: int
    ) -> None:
        capacity = CapacityInfo(context_window=context_window, max_output=max_output)

        assert (capacity.input_budget, capacity.total_capacity) == (budget, context_window + max_output)

    def test_cost_per_million_tokens_is_the_price_the_proxy_lists(self) -> None:
        costs = ModelParser(row("m", input_cost_per_token=3e-06, output_cost_per_token=1.5e-05)).parse_costs()

        assert costs.cost_per_million_tokens == {"input": Decimal(3), "output": Decimal(15)}

    @pytest.mark.parametrize(
        ("tier", "tiered"),
        [({}, False), ({"input_cost_per_token_above_200k_tokens": Decimal(6)}, True)],
    )
    def test_tiered_pricing_is_any_priced_tier(self, tier: dict[str, Decimal], tiered: bool) -> None:
        assert (
            CostInfo(input_cost_per_token=Decimal(3), output_cost_per_token=Decimal(15), **tier).has_tiered_pricing
            is tiered
        )

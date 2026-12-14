"""The LiteLLM proxy's ``/model/info`` endpoint, served to the real ``LiteLLMClient``.

The client keeps its own code (URL, headers, timeout, body shapes); only the transport is httpx's
mock transport, so a test hands the registry what a proxy answers, not what the SDK would write.
"""

from typing import Any

import httpx
import pytest

from digitalkin.community.litellm import LiteLLMConfig, LiteLLMRegistry
from digitalkin.community.litellm import registry as registry_module


class ProxyCatalogue:
    """Answers ``GET /model/info`` and records what the client sent.

    Attributes:
        rows: Entries served under ``{"data": [...]}`` when ``body`` is None.
        body: The whole JSON body to answer instead, whatever its shape.
        status: HTTP status of the answer.
        requests: Every request received.
        timeouts: The timeout each client was built with.
    """

    Timeout = httpx.Timeout  # the registry module reads ``httpx.Timeout`` off this stand-in too

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        rows: list[Any] | None = None,
        *,
        body: Any = None,
        status: int = 200,
    ) -> None:
        self.rows = rows if rows is not None else []
        self.body = body
        self.status = status
        self.requests: list[httpx.Request] = []
        self.timeouts: list[httpx.Timeout] = []
        # Only the registry module sees the stand-in: the rest of the process keeps the real httpx.
        monkeypatch.setattr(registry_module, "httpx", self)

    def AsyncClient(self, **kwargs: Any) -> httpx.AsyncClient:
        """Build the client ``LiteLLMClient`` asked for, over the mock transport.

        Args:
            **kwargs: What ``LiteLLMClient`` passes to ``httpx.AsyncClient``.

        Returns:
            A real httpx client whose requests are answered here.
        """
        self.timeouts.append(kwargs["timeout"])
        return httpx.AsyncClient(**kwargs, transport=httpx.MockTransport(self._answer))

    def _answer(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return httpx.Response(self.status, json=self.body if self.body is not None else {"data": self.rows})

    @staticmethod
    def registry(base_url: str = "http://proxy.test", token: str = "sk-test") -> LiteLLMRegistry:  # ruff: ignore[hardcoded-password-default]
        """Build a registry of its own, apart from the shared one.

        Args:
            base_url: Proxy URL.
            token: Bearer token.

        Returns:
            The registry.
        """
        return LiteLLMRegistry(LiteLLMConfig(base_url=base_url, bearer_token=token))

    @staticmethod
    def row(
        name: Any, *, model: str = "vertex_ai/claude", deployment: str | None = None, **info: Any
    ) -> dict[str, Any]:
        """Build one ``/model/info`` entry as the proxy lists a deployment.

        Args:
            name: The model group (``model_name``).
            model: The provider path of the deployment (``litellm_params.model``).
            deployment: The deployment id (``model_info.id``).
            **info: More ``model_info`` fields; prices are per token, as the proxy reports them.

        Returns:
            The entry.
        """
        model_info: dict[str, Any] = {
            "key": f"{name}-key",
            "input_cost_per_token": 3e-06,
            "output_cost_per_token": 1.5e-05,
            **info,
        }
        if deployment is not None:
            model_info["id"] = deployment
        return {"model_name": name, "litellm_params": {"model": model}, "model_info": model_info}

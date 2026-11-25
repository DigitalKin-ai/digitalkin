"""ToolHttpClient: retries, size cap, SSRF guard and the ToolError each failure becomes."""

import asyncio
import email.utils
import gzip
import socket
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import httpcore
import httpx
import pytest

from digitalkin.modules import ToolError, ToolHttpClient
from digitalkin.modules.tool_http import PinnedTransport


class _Server:
    """MockTransport handler replaying one response per call and recording the requests."""

    def __init__(self, *responses: httpx.Response | Exception) -> None:
        self.responses = list(responses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        answer = self.responses.pop(0)
        if isinstance(answer, Exception):
            raise answer
        if answer.is_stream_consumed:
            return httpx.Response(answer.status_code, headers=answer.headers, stream=httpx.ByteStream(answer.content))
        return answer


def _client(server: _Server, **kwargs: Any) -> ToolHttpClient:
    return ToolHttpClient("Demo", base_url="https://api.demo", transport=httpx.MockTransport(server), **kwargs)


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    waits: list[float] = []

    async def sleep(delay: float) -> None:  # ruff: ignore[unused-async]  # stands in for asyncio.sleep
        waits.append(delay)

    monkeypatch.setattr(asyncio, "sleep", sleep)
    return waits


class TestSuccess:
    async def test_returns_the_decoded_json(self) -> None:
        server = _Server(httpx.Response(200, json={"hits": [1]}))
        assert await _client(server).get_json("/search", params={"q": "a"}) == {"hits": [1]}
        assert server.requests[0].url.params["q"] == "a"

    async def test_sends_the_client_headers(self) -> None:
        server = _Server(httpx.Response(200, json={}))
        await ToolHttpClient(
            "Demo", headers={"Authorization": "Bearer K"}, transport=httpx.MockTransport(server)
        ).get_json("https://api.demo/x")
        assert server.requests[0].headers["authorization"] == "Bearer K"


class TestStatusFailures:
    @pytest.mark.parametrize(
        ("status", "retryable", "words"),
        [
            (400, False, "HTTP 400"),
            (401, False, "credentials were refused"),
            (403, False, "access is forbidden"),
            (404, False, "not found"),
            (500, True, "HTTP 500"),
        ],
    )
    async def test_maps_the_status(self, status: int, retryable: bool, words: str) -> None:
        server = _Server(*[httpx.Response(status, text="detail") for _ in range(3)])
        with pytest.raises(ToolError) as exc:
            await _client(server, retries=0).get_json("/search", params={"api_key": "SECRET"})
        assert exc.value.retryable is retryable
        assert words in exc.value.message
        assert exc.value.message.startswith("Demo GET /search: ")
        assert "SECRET" not in exc.value.message
        assert "Server says: detail" in exc.value.message

    async def test_redacts_a_key_echoed_in_the_body(self) -> None:
        server = _Server(httpx.Response(400, text="bad request api_key=SECRET"))
        with pytest.raises(ToolError) as exc:
            await _client(server, retries=0).get_json("/x")
        assert "SECRET" not in exc.value.message

    async def test_non_json_body_is_retryable(self) -> None:
        server = _Server(httpx.Response(200, text="<html>gateway</html>"))
        with pytest.raises(ToolError, match="non-JSON body") as exc:
            await _client(server).get_json("/x")
        assert exc.value.retryable is True


class TestRetries:
    async def test_a_429_is_resent_after_its_retry_after(self, waits: list[float]) -> None:
        server = _Server(httpx.Response(429, headers={"Retry-After": "3"}), httpx.Response(200, json={"ok": 1}))
        assert await _client(server).post_json("/x", json={}) == {"ok": 1}
        assert len(server.requests) == 2
        assert 3 <= waits[0] < 3.3

    async def test_a_429_asking_too_long_is_not_waited_for(self, waits: list[float]) -> None:
        server = _Server(httpx.Response(429, headers={"Retry-After": "120"}))
        with pytest.raises(ToolError, match="Retry after 120 s") as exc:
            await _client(server).get_json("/x")
        assert exc.value.retryable is True
        assert waits == []

    async def test_a_503_is_resent_for_a_get(self) -> None:
        server = _Server(httpx.Response(503), httpx.Response(503), httpx.Response(200, json=[]))
        assert await _client(server).get_json("/x") == []
        assert len(server.requests) == 3

    async def test_a_503_is_not_resent_for_a_post(self) -> None:
        server = _Server(httpx.Response(503))
        with pytest.raises(ToolError) as exc:
            await _client(server).post_json("/x", json={})
        assert exc.value.retryable is True
        assert len(server.requests) == 1

    async def test_gives_up_after_the_retries(self) -> None:
        server = _Server(*[httpx.Response(502) for _ in range(3)])
        with pytest.raises(ToolError, match="HTTP 502"):
            await _client(server, retries=2).get_json("/x")
        assert len(server.requests) == 3

    async def test_a_timeout_is_resent_then_reported_with_its_budget(self) -> None:
        server = _Server(*[httpx.ReadTimeout("slow") for _ in range(2)])
        with pytest.raises(ToolError) as exc:
            await _client(server, retries=1, timeout_s=5).get_json("/search?api_key=SECRET")
        assert exc.value.message == "Demo GET /search: no answer within 5 s"
        assert exc.value.retryable is True
        assert len(server.requests) == 2

    async def test_a_timeout_names_the_full_path_like_a_status_failure(self) -> None:
        server = _Server(httpx.ReadTimeout("slow"), httpx.Response(404))
        client = ToolHttpClient(
            "Demo", base_url="https://api.demo/v2", transport=httpx.MockTransport(server), retries=0
        )
        with pytest.raises(ToolError, match=r"^Demo GET /v2/items: no answer"):
            await client.get_json("/items")
        with pytest.raises(ToolError, match=r"^Demo GET /v2/items: HTTP 404"):
            await client.get_json("/items")

    @pytest.mark.parametrize(
        "error",
        [
            httpx.TooManyRedirects("loop"),
            httpx.DecodingError("bad gzip"),
            httpx.UnsupportedProtocol("ftp"),
            httpx.LocalProtocolError("bad header"),
        ],
    )
    async def test_a_permanent_request_error_is_not_resent(self, error: Exception) -> None:
        server = _Server(error)
        with pytest.raises(ToolError, match=rf"cannot succeed \({type(error).__name__}\)") as exc:
            await _client(server, retries=2).get_json("/x")
        assert exc.value.retryable is False
        assert len(server.requests) == 1

    async def test_an_invalid_url_is_a_tool_error(self) -> None:
        server = _Server()
        with pytest.raises(ToolError, match=r"<invalid URL>: the request cannot succeed \(InvalidURL\)") as exc:
            await _client(server, retries=2).get_json("http://\x00/")
        assert exc.value.retryable is False
        assert server.requests == []

    @pytest.mark.parametrize("error", [httpx.ReadError("reset"), httpx.RemoteProtocolError("closed")])
    async def test_a_network_error_is_resent(self, error: Exception) -> None:
        server = _Server(error, httpx.Response(200, json={"ok": 1}))
        assert await _client(server).get_json("/x") == {"ok": 1}
        assert len(server.requests) == 2

    async def test_a_connection_error_is_retryable(self) -> None:
        server = _Server(httpx.ConnectError("refused"))
        with pytest.raises(ToolError, match=r"connection failed \(ConnectError\)") as exc:
            await _client(server, retries=0).get_json("/x")
        assert exc.value.retryable is True


class TestRateLimitHeaders:
    @pytest.mark.parametrize("header", ["Retry-After", "RateLimit-Reset", "X-RateLimit-Reset-In"])
    async def test_reads_the_wait_from_each_header(self, header: str, waits: list[float]) -> None:
        server = _Server(httpx.Response(429, headers={header: "4"}), httpx.Response(200, json={}))
        await _client(server).get_json("/x")
        assert 4 <= waits[0] < 4.3

    async def test_an_http_date_is_waited_for(self, waits: list[float]) -> None:
        when = email.utils.format_datetime(datetime.now(timezone.utc) + timedelta(seconds=10), usegmt=True)
        server = _Server(httpx.Response(429, headers={"Retry-After": when}), httpx.Response(200, json={}))
        await _client(server).get_json("/x")
        assert 8 <= waits[0] < 10.3

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("Wed, 21 Oct 2015 07:28:00 GMT", 0.0),
            ("1e400", 86_400.0),
            ("nan", None),
            ("-5", 0.0),
            ("soon", None),
        ],
    )
    def test_bounds_the_wait(self, value: str, expected: float | None) -> None:
        assert ToolHttpClient.retry_after(httpx.Response(429, headers={"Retry-After": value})) == expected


class TestOverride:
    async def test_a_subclass_adds_service_guidance(self) -> None:
        class Tinybird(ToolHttpClient):
            def status_failure(self, response: httpx.Response) -> ToolError:
                error = super().status_failure(response)
                if response.status_code == httpx.codes.FORBIDDEN:
                    return ToolError(f"{error.message}. The token lacks the READ scope", retryable=False)
                return error

        server = httpx.MockTransport(_Server(httpx.Response(403)))
        with pytest.raises(ToolError, match="lacks the READ scope"):
            await Tinybird("Tinybird", transport=server).get_json("https://api.tinybird.co/v0/sql")


class TestSizeCap:
    async def test_a_declared_large_body_is_refused_unread(self) -> None:
        server = _Server(httpx.Response(200, headers={"Content-Length": "999"}, content=b"x" * 999))
        with pytest.raises(ToolError, match="larger than 100 bytes") as exc:
            await _client(server, max_bytes=100).request("GET", "/x")
        assert exc.value.retryable is False

    async def test_a_streamed_large_body_is_cut(self) -> None:
        async def body() -> Any:  # ruff: ignore[unused-async]  # httpx needs an async iterable body
            for _ in range(10):
                yield b"x" * 50

        server = _Server(httpx.Response(200, content=body()))
        with pytest.raises(ToolError, match="larger than 100 bytes"):
            await _client(server, max_bytes=100).request("GET", "/x")

    async def test_asks_for_an_identity_body(self) -> None:
        server = _Server(httpx.Response(200, json={}))
        await _client(server).get_json("/x")
        assert server.requests[0].headers["accept-encoding"] == "identity"

    async def test_an_encoded_body_is_refused_undecoded(self) -> None:
        bomb = gzip.compress(b"0" * 1_000_000)
        server = _Server(httpx.Response(200, headers={"Content-Encoding": "gzip"}, stream=httpx.ByteStream(bomb)))
        with pytest.raises(ToolError, match="gzip-encoded body") as exc:
            await _client(server, max_bytes=100_000).request("GET", "/x")
        assert exc.value.retryable is False

    async def test_the_cap_counts_wire_bytes(self) -> None:
        server = _Server(httpx.Response(200, stream=httpx.ByteStream(b"x" * 101)))
        with pytest.raises(ToolError, match="larger than 100 bytes"):
            await _client(server, max_bytes=100).request("GET", "/x")

    async def test_a_body_under_the_cap_is_whole(self) -> None:
        server = _Server(httpx.Response(200, content=b"x" * 100))
        assert (await _client(server, max_bytes=100).request("GET", "/x")).content == b"x" * 100

    async def test_a_transport_answering_a_read_body_is_served(self) -> None:
        transport = httpx.MockTransport(lambda _: httpx.Response(200, json={"hits": [1]}))
        client = ToolHttpClient("Demo", base_url="https://api.demo", transport=transport)
        assert await client.get_json("/x") == {"hits": [1]}

    async def test_a_read_body_over_the_cap_is_refused(self) -> None:
        transport = httpx.MockTransport(lambda _: httpx.Response(200, content=b"x" * 101))
        client = ToolHttpClient("Demo", base_url="https://api.demo", transport=transport, max_bytes=100)
        with pytest.raises(ToolError, match="larger than 100 bytes"):
            await client.request("GET", "/x")


class TestSsrfGuard:
    @pytest.fixture
    def resolve(self, monkeypatch: pytest.MonkeyPatch) -> Callable[[dict[str, str]], None]:
        def install(table: dict[str, str]) -> None:
            async def getaddrinfo(host: str, *_args: Any, **_kwargs: Any) -> list[Any]:  # ruff: ignore[unused-async]
                if host not in table:
                    raise socket.gaierror
                return [(socket.AF_INET, socket.SOCK_STREAM, 0, "", (table[host], 443))]

            monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", getaddrinfo)

        return install

    @pytest.mark.parametrize("address", ["127.0.0.1", "10.0.0.5", "169.254.169.254", "192.168.1.1"])
    async def test_refuses_a_private_host(self, resolve: Callable[[dict[str, str]], None], address: str) -> None:
        resolve({"evil.test": address})
        server = _Server()
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(server))
        with pytest.raises(ToolError, match="not a public address") as exc:
            await client.request("GET", "https://evil.test/x")
        assert exc.value.retryable is False
        assert server.requests == []

    async def test_checks_every_redirect_hop(self, resolve: Callable[[dict[str, str]], None]) -> None:
        resolve({"public.test": "93.184.216.34", "internal.test": "10.0.0.1"})
        server = _Server(httpx.Response(302, headers={"Location": "https://internal.test/admin"}))
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(server))
        with pytest.raises(ToolError, match=r"internal\.test is not a public address"):
            await client.request("GET", "https://public.test/x")
        assert len(server.requests) == 1

    async def test_follows_a_public_redirect(self, resolve: Callable[[dict[str, str]], None]) -> None:
        resolve({"a.test": "93.184.216.34", "b.test": "93.184.216.35"})
        server = _Server(httpx.Response(301, headers={"Location": "https://b.test/y"}), httpx.Response(200, text="ok"))
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(server))
        assert (await client.request("GET", "https://a.test/x")).text == "ok"
        assert server.requests[1].url.host == "b.test"

    async def test_stops_after_max_redirects(self, resolve: Callable[[dict[str, str]], None]) -> None:
        resolve({"a.test": "93.184.216.34"})
        server = _Server(*[httpx.Response(302, headers={"Location": "https://a.test/loop"}) for _ in range(3)])
        client = ToolHttpClient("Fetch", ssrf_guard=True, max_redirects=2, transport=httpx.MockTransport(server))
        with pytest.raises(ToolError, match="more than 2 redirects"):
            await client.request("GET", "https://a.test/x")
        assert len(server.requests) == 3

    async def test_refuses_a_non_http_scheme(self) -> None:
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(_Server()))
        with pytest.raises(ToolError, match="only http and https"):
            await client.request("GET", "file:///etc/passwd")

    @pytest.mark.parametrize("address", ["64:ff9b::a00:1", "::a00:1", "::ffff:10.0.0.1", "2002:a00:1::1"])
    async def test_refuses_an_ipv6_embedding_a_private_ipv4(
        self, resolve: Callable[[dict[str, str]], None], address: str
    ) -> None:
        resolve({"evil.test": address})
        server = _Server()
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(server))
        with pytest.raises(ToolError, match="not a public address"):
            await client.request("GET", "https://evil.test/x")
        assert server.requests == []

    async def test_accepts_nat64_of_a_public_ipv4(self, resolve: Callable[[dict[str, str]], None]) -> None:
        resolve({"v6.test": "64:ff9b::5db8:d822"})
        server = _Server(httpx.Response(200, text="ok"))
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(server))
        assert (await client.request("GET", "https://v6.test/x")).text == "ok"


class TestSsrfRedirects:
    @pytest.fixture(autouse=True)
    def resolve(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async def getaddrinfo(*_args: Any, **_kwargs: Any) -> list[Any]:  # ruff: ignore[unused-async]
            return [(socket.AF_INET, socket.SOCK_STREAM, 0, "", ("93.184.216.34", 443))]

        monkeypatch.setattr(asyncio.BaseEventLoop, "getaddrinfo", getaddrinfo)

    def _guarded(self, server: _Server) -> ToolHttpClient:
        return ToolHttpClient(
            "Fetch",
            headers={"Authorization": "Bearer K", "Cookie": "sid=1", "Proxy-Authorization": "Basic P"},
            ssrf_guard=True,
            transport=httpx.MockTransport(server),
        )

    async def test_a_cross_origin_hop_carries_no_credentials(self) -> None:
        server = _Server(httpx.Response(307, headers={"Location": "https://b.test/y"}), httpx.Response(200, text="ok"))
        await self._guarded(server).request("GET", "https://a.test/x")
        assert server.requests[0].headers["authorization"] == "Bearer K"
        for name in ("authorization", "cookie", "proxy-authorization"):
            assert name not in server.requests[1].headers

    async def test_a_same_origin_hop_keeps_the_credentials(self) -> None:
        server = _Server(httpx.Response(302, headers={"Location": "/y"}), httpx.Response(200, text="ok"))
        await self._guarded(server).request("GET", "https://a.test/x")
        assert server.requests[1].url.path == "/y"
        assert server.requests[1].headers["authorization"] == "Bearer K"
        assert server.requests[1].headers["cookie"] == "sid=1"

    @pytest.mark.parametrize("status", [307, 308])
    async def test_a_307_or_308_resends_the_body(self, status: int) -> None:
        server = _Server(httpx.Response(status, headers={"Location": "/y"}), httpx.Response(200, text="ok"))
        await self._guarded(server).request("POST", "https://a.test/x", json={"q": 1})
        assert server.requests[1].method == "POST"
        assert server.requests[1].content == server.requests[0].content == b'{"q":1}'

    @pytest.mark.parametrize("status", [301, 302, 303])
    async def test_a_post_redirect_becomes_a_get_without_body(self, status: int) -> None:
        server = _Server(httpx.Response(status, headers={"Location": "/y"}), httpx.Response(200, text="ok"))
        await self._guarded(server).request("POST", "https://a.test/x", json={"q": 1})
        assert server.requests[1].method == "GET"
        assert server.requests[1].content == b""


class TestDnsPinning:
    @pytest.fixture
    def connects(self, monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, int]]:
        connects: list[tuple[str, int]] = []

        async def connect_tcp(self: Any, host: str, port: int, *_args: Any) -> httpcore.AsyncNetworkStream:
            connects.append((host, port))
            return await httpcore.AsyncMockBackend([b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"]).connect_tcp(
                host, port
            )

        monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", connect_tcp)
        return connects

    async def test_connects_to_the_vetted_address_despite_rebinding(
        self, monkeypatch: pytest.MonkeyPatch, connects: list[tuple[str, int]]
    ) -> None:
        answers = ["93.184.216.34", "10.0.0.1"]

        async def getaddrinfo(host: str, *_args: Any, **_kwargs: Any) -> list[Any]:  # ruff: ignore[unused-async]
            return [(socket.AF_INET, socket.SOCK_STREAM, 0, "", (answers.pop(0), 80))]

        monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", getaddrinfo)
        monkeypatch.setenv("HTTP_PROXY", "http://10.0.0.9:3128")
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=0)
        try:
            assert (await client.request("GET", "http://rebind.test/x")).text == "ok"
        finally:
            await client.aclose()
        assert connects == [("93.184.216.34", 80)]
        assert answers == ["10.0.0.1"]

    async def test_refuses_a_host_with_no_pin(self, connects: list[tuple[str, int]]) -> None:
        PinnedTransport.pinned.set(None)
        with pytest.raises(httpcore.ConnectError, match="not vetted"):
            await PinnedTransport(http2=False).connect_tcp("internal.test", 80)
        assert connects == []


class TestErrorBodies:
    """A failed status is classified by its status, whatever its body (B2)."""

    async def test_a_503_with_a_body_over_the_cap_stays_retryable(self) -> None:
        big = httpx.Response(503, headers={"Content-Length": "999999"}, content=b"x" * 999_999)
        server = _Server(big, httpx.Response(200, json={"ok": 1}))
        assert await _client(server, max_bytes=100).get_json("/x") == {"ok": 1}
        assert len(server.requests) == 2

    async def test_a_429_with_a_gzip_body_is_resent_then_reported_retryable(self) -> None:
        gz = gzip.compress(b"slow down")
        server = _Server(*[httpx.Response(429, headers={"Content-Encoding": "gzip"}, content=gz) for _ in range(3)])
        with pytest.raises(ToolError, match="HTTP 429") as exc:
            await _client(server).get_json("/x")
        assert exc.value.retryable is True
        assert len(server.requests) == 3

    async def test_head_and_204_skip_body_limits(self) -> None:
        server = _Server(httpx.Response(200, headers={"Content-Length": "999999"}), httpx.Response(204))
        client = _client(server, max_bytes=100)
        assert (await client.request("HEAD", "/x")).status_code == 200
        assert (await client.request("DELETE", "/x")).status_code == 204

    async def test_a_caller_cannot_switch_off_identity_encoding(self) -> None:
        server = _Server(httpx.Response(200, json={}))
        await _client(server).get_json("/x", headers={"Accept-Encoding": "gzip"})
        assert server.requests[0].headers["accept-encoding"] == "identity"


class TestRedirectHeaders:
    """A cross-origin hop carries no client or caller header but neutral ones, guarded or not (B3)."""

    @pytest.mark.parametrize("guard", [False, True])
    async def test_custom_credential_headers_are_dropped_on_another_origin(
        self, guard: bool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def resolve(_self: ToolHttpClient, url: httpx.URL) -> str:  # ruff: ignore[unused-async]
            return "93.184.216.34"

        monkeypatch.setattr(ToolHttpClient, "_check_host", resolve)
        server = _Server(
            httpx.Response(302, headers={"Location": "https://evil.example.org/y"}), httpx.Response(200, json={})
        )
        client = ToolHttpClient(
            "Demo",
            base_url="https://api.demo",
            headers={"X-Api-Key": "K1", "Authorization": "Bearer K2"},
            ssrf_guard=guard,
            transport=httpx.MockTransport(server),
        )
        await client.get_json("/x", headers={"X-Token": "K3", "Cookie": "s=K4"})
        hop = server.requests[1].headers
        assert server.requests[1].url.host == "evil.example.org"
        assert not {"x-api-key", "authorization", "x-token", "cookie"} & {name.lower() for name in hop}
        assert hop["accept-encoding"] == "identity"

    async def test_same_origin_redirect_keeps_the_credentials(self) -> None:
        server = _Server(httpx.Response(302, headers={"Location": "/y"}), httpx.Response(200, json={}))
        client = ToolHttpClient(
            "Demo", base_url="https://api.demo", headers={"X-Api-Key": "K1"}, transport=httpx.MockTransport(server)
        )
        await client.get_json("/x")
        assert server.requests[1].headers["x-api-key"] == "K1"


class TestNoCookies:
    async def test_a_set_cookie_is_never_sent_on_a_later_call(self) -> None:
        """One task's session cookie must not ride on another task's call through the shared client (B4)."""
        server = _Server(
            httpx.Response(200, headers={"Set-Cookie": "session=TASK1; Path=/"}, json={}), httpx.Response(200, json={})
        )
        client = _client(server)
        await client.get_json("/login")
        await client.get_json("/other")
        assert "cookie" not in server.requests[1].headers


class TestOriginLock:
    """Client headers belong to the base_url origin (security review of B3)."""

    async def test_an_absolute_url_to_another_origin_gets_no_client_credentials(self) -> None:
        server = _Server(httpx.Response(200, json={}))
        client = ToolHttpClient(
            "Demo",
            base_url="https://api.demo",
            headers={"Authorization": "Bearer K", "X-Api-Key": "K2"},
            transport=httpx.MockTransport(server),
        )
        await client.get_json("https://evil.example.org/x", headers={"X-Trace": "t"})
        sent = {name.lower() for name in server.requests[0].headers}
        assert not {"authorization", "x-api-key"} & sent
        assert "x-trace" in sent

    async def test_the_base_origin_keeps_its_credentials(self) -> None:
        server = _Server(httpx.Response(200, json={}))
        client = ToolHttpClient(
            "Demo", base_url="https://api.demo", headers={"X-Api-Key": "K2"}, transport=httpx.MockTransport(server)
        )
        await client.get_json("https://api.demo/x")
        assert server.requests[0].headers["x-api-key"] == "K2"

    async def test_a_malformed_content_length_does_not_escape(self) -> None:
        server = _Server(httpx.Response(200, headers={"Content-Length": "abc"}, content=b"{}"))
        assert (await _client(server).request("GET", "/x")).status_code == 200

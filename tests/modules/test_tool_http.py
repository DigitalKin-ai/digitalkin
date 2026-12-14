"""ToolHttpClient: retries, size cap, SSRF guard, credential scope and the ToolError each failure becomes."""

import asyncio
import email.utils
import gzip
import logging
import secrets
import socket
import ssl
import string
import time
import types
from datetime import datetime, timedelta, timezone
from typing import Any

import httpcore
import httpx
import pytest

from digitalkin.modules import ToolError, ToolHttpClient
from digitalkin.modules.tool_http import PinnedTransport

pytestmark = [pytest.mark.comp_modules]


class _Server:
    """MockTransport handler replaying one answer per call and recording the requests it received."""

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

    def client(self, **kwargs: Any) -> ToolHttpClient:
        return ToolHttpClient(
            "Demo", **{"base_url": "https://api.demo", "transport": httpx.MockTransport(self), **kwargs}
        )

    def sent(self) -> list[tuple[str, str]]:
        return [(request.method, str(request.url)) for request in self.requests]

    def carried(self) -> list[set[str]]:
        """Names of the headers of each recorded request that hold a value the test's client or call set."""
        return [
            {
                name.lower()
                for name, value in request.headers.items()
                if value in {"Bearer SECRET", "K", "Basic P", "t", "s=K4"}
            }
            for request in self.requests
        ]


class _Body(httpx.AsyncByteStream):
    """Response body that counts the chunks pulled from it and whether it was closed; an error chunk cuts it."""

    def __init__(self, *chunks: bytes | Exception) -> None:
        self.chunks = chunks
        self.pulled = 0
        self.closed = False

    async def __aiter__(self) -> Any:
        for chunk in self.chunks:
            if isinstance(chunk, Exception):
                raise chunk
            self.pulled += 1
            yield chunk

    async def aclose(self) -> None:
        self.closed = True


class _Dns:
    """Resolver answers by host; an unknown host does not resolve unless ``default`` is set."""

    def __init__(self) -> None:
        self.table: dict[str, list[str]] = {}
        self.rebind: dict[str, list[str]] = {}
        self.default: list[str] | None = None
        self.lookups: list[str] = []

    @staticmethod
    @types.coroutine
    def switch() -> Any:
        # Hands control to the event loop once, as a real resolver does (asyncio.sleep is stubbed in this file).
        yield

    def answer(self, host: str, port: int | None) -> list[Any]:
        self.lookups.append(host)
        addresses = self.table.get(host, self.default)
        if host in self.rebind:
            # Rebinding: the name answers something else from its second lookup on.
            self.table[host] = self.rebind.pop(host)
        if addresses is None:
            raise socket.gaierror
        return [
            (socket.AF_INET6 if ":" in address else socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port))
            for address in addresses
        ]


class _Wire:
    """TCP boundary of the pinned transport: records the addresses dialled, each TLS handshake and the bytes written."""

    def __init__(self) -> None:
        self.dialled: list[tuple[str, int]] = []
        self.timeouts: list[float | None] = []
        self.tls: list[tuple[str | None, ssl.VerifyMode, bool]] = []
        self.written: list[bytes] = []
        self.replies: dict[str, bytes] = {}
        self.closed = 0


class _Socket(httpcore.AsyncNetworkStream):
    """One connection of ``_Wire``, answering each request head written with the reply of the dialled address."""

    def __init__(self, wire: _Wire, reply: bytes) -> None:
        self.wire = wire
        self.reply = reply
        self.buffer: list[bytes] = []

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        return self.buffer.pop(0) if self.buffer else b""

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        self.wire.written.append(bytes(buffer))
        if bytes(buffer).endswith(b"\r\n\r\n"):
            self.buffer.append(self.reply)

    async def aclose(self) -> None:
        self.buffer.clear()
        self.wire.closed += 1

    async def start_tls(
        self, ssl_context: Any, server_hostname: str | None = None, timeout: float | None = None
    ) -> httpcore.AsyncNetworkStream:
        self.wire.tls.append((server_hostname, ssl_context.verify_mode, ssl_context.check_hostname))
        return self

    def get_extra_info(self, info: str) -> Any:
        return None


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    waits: list[float] = []

    async def sleep(delay: float) -> None:  # ruff: ignore[unused-async]  # stands in for asyncio.sleep
        waits.append(delay)

    monkeypatch.setattr(asyncio, "sleep", sleep)
    return waits


@pytest.fixture
def dns(monkeypatch: pytest.MonkeyPatch) -> _Dns:
    dns = _Dns()

    async def getaddrinfo(_loop: Any, host: str, port: int | None, **_kwargs: Any) -> list[Any]:
        await dns.switch()
        return dns.answer(host, port)

    monkeypatch.setattr(asyncio.BaseEventLoop, "getaddrinfo", getaddrinfo)
    return dns


@pytest.fixture
def wire(monkeypatch: pytest.MonkeyPatch) -> _Wire:
    wire = _Wire()

    async def connect_tcp(  # ruff: ignore[unused-async]  # stands in for the TCP connect
        _self: Any, host: str, port: int, timeout: float | None = None, *_args: Any, **_kwargs: Any
    ) -> httpcore.AsyncNetworkStream:
        wire.dialled.append((host, port))
        wire.timeouts.append(timeout)
        return _Socket(wire, wire.replies.get(host, b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"))

    monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", connect_tcp)
    return wire


@pytest.mark.unit
class TestRequestBuilding:
    async def test_get_json_sends_a_get_under_the_base_url_with_params_and_client_headers(self) -> None:
        server = _Server(httpx.Response(200, json={"hits": [1, 2.5], "next": None}))
        client = server.client(base_url="https://api.demo/v2", headers={"Authorization": "Bearer K"})
        assert await client.get_json("/search", params={"q": "a b", "page": 2}) == {"hits": [1, 2.5], "next": None}
        assert server.sent() == [("GET", "https://api.demo/v2/search?q=a+b&page=2")]
        assert server.requests[0].headers["authorization"] == "Bearer K"
        assert server.requests[0].content == b""

    async def test_post_json_sends_a_post_with_the_json_body(self) -> None:
        server = _Server(httpx.Response(201, json=[{"id": 7}]))
        assert await server.client().post_json("/items", json={"name": "é", "n": 2**53 + 1}) == [{"id": 7}]
        assert server.sent() == [("POST", "https://api.demo/items")]
        assert server.requests[0].headers["content-type"] == "application/json"
        assert server.requests[0].content == b'{"name":"\xc3\xa9","n":9007199254740993}'

    async def test_form_data_and_request_headers_reach_the_server(self) -> None:
        server = _Server(httpx.Response(200, content=b"\x00\x01raw"))
        response = await server.client().request("put", "/form", data={"a": "1", "b": "x y"}, headers={"X-Trace": "t"})
        assert (response.status_code, response.content) == (200, b"\x00\x01raw")
        assert server.sent() == [("PUT", "https://api.demo/form")]
        assert server.requests[0].content == b"a=1&b=x+y"
        assert server.requests[0].headers["x-trace"] == "t"

    @pytest.mark.parametrize(("client_s", "call_s", "expected"), [(7.0, None, 7.0), (7.0, 2.5, 2.5), (7.0, 0.0, 0.0)])
    async def test_the_attempt_timeout_is_the_calls_own_else_the_clients(
        self, client_s: float, call_s: float | None, expected: float
    ) -> None:
        server = _Server(httpx.Response(200))
        await server.client(timeout_s=client_s).request("GET", "/x", timeout_s=call_s)
        assert server.requests[0].extensions["timeout"] == dict.fromkeys(("connect", "read", "write", "pool"), expected)

    async def test_a_redirect_hop_keeps_the_calls_timeout(self) -> None:
        server = _Server(httpx.Response(302, headers={"Location": "/y"}), httpx.Response(200))
        await server.client(timeout_s=7).request("GET", "/x", timeout_s=2.5)
        assert [request.extensions["timeout"]["read"] for request in server.requests] == [2.5, 2.5]

    @pytest.mark.parametrize("ask", [None, "gzip", "br, gzip;q=0.5"])
    @pytest.mark.parametrize("location", ["/y", "https://other.example/y"])
    async def test_every_request_and_hop_asks_for_an_identity_body(self, location: str, ask: str | None) -> None:
        server = _Server(
            httpx.Response(307, headers={"Location": location}),
            httpx.Response(302, headers={"Location": "/z"}),
            httpx.Response(200),
        )
        await server.client().request("POST", "/x", json={}, headers={"Accept-Encoding": ask} if ask else None)
        assert [request.headers.get_list("accept-encoding") for request in server.requests] == [["identity"]] * 3


@pytest.mark.contract
class TestStatusFailures:
    @pytest.mark.parametrize(
        ("status", "reason", "retryable"),
        [
            (400, "Bad Request", False),
            (401, "the credentials were refused", False),
            (402, "Payment Required", False),
            (403, "access is forbidden", False),
            (404, "not found", False),
            (408, "Request Timeout", True),
            (409, "Conflict", False),
            (425, "Too Early", True),
            (429, "rate limit reached", True),
            (500, "Internal Server Error", True),
            (501, "Not Implemented", True),
            (503, "Service Unavailable", True),
            (504, "Gateway Timeout", True),
        ],
    )
    @pytest.mark.parametrize("method", ["GET", "POST"])
    async def test_names_service_method_path_status_and_body_never_the_query(
        self, method: str, status: int, reason: str, retryable: bool
    ) -> None:
        server = _Server(httpx.Response(status, text="  detail\n"))
        client = server.client(base_url="https://api.demo/v2", retries=0)
        with pytest.raises(ToolError) as exc:
            await client.request(method, "/search?token=T0P#frag", params={"api_key": "SECRET"})
        assert exc.value.message == f"Demo {method} /v2/search: HTTP {status} {reason}. Server says: detail"
        assert str(exc.value) == exc.value.message
        assert exc.value.retryable is retryable
        assert "SECRET" in str(server.requests[0].url)

    @pytest.mark.parametrize(
        ("status", "reason", "retryable"),
        [
            (451, "Unavailable For Legal Reasons", False),
            (499, "error", False),
            (500, "Internal Server Error", True),
            (599, "error", True),
        ],
    )
    async def test_every_5xx_is_retryable_and_no_other_unlisted_status(
        self, status: int, reason: str, retryable: bool
    ) -> None:
        server = _Server(httpx.Response(status))
        with pytest.raises(ToolError) as exc:
            await server.client(retries=0).request("DELETE", "/x")
        # A status httpx has no phrase for is still named, never left as a dangling "HTTP 599 ".
        assert exc.value.message == f"Demo DELETE /x: HTTP {status} {reason}"
        assert exc.value.retryable is retryable

    async def test_an_empty_body_adds_no_server_sentence(self) -> None:
        server = _Server(httpx.Response(404, text=" \n\t"))
        with pytest.raises(ToolError) as exc:
            await server.client().get_json("/x")
        assert exc.value.message == "Demo GET /x: HTTP 404 not found"

    async def test_the_body_is_cut_to_300_characters(self) -> None:
        server = _Server(httpx.Response(400, text="a" * 299 + "bcd"))
        with pytest.raises(ToolError) as exc:
            await server.client().get_json("/x")
        assert exc.value.message == "Demo GET /x: HTTP 400 Bad Request. Server says: " + "a" * 299 + "b"

    @pytest.mark.parametrize(("asked", "told"), [("90.4", "90"), ("0", "0")])
    async def test_the_retry_delay_asked_by_the_server_is_told(self, asked: str, told: str) -> None:
        server = _Server(httpx.Response(503, headers={"Retry-After": asked}, text="maintenance"))
        with pytest.raises(ToolError) as exc:
            await server.client().post_json("/x", json={})
        assert exc.value.message == (
            f"Demo POST /x: HTTP 503 Service Unavailable. Server says: maintenance. Retry after {told} s"
        )
        assert exc.value.retryable is True

    @pytest.mark.security
    async def test_credentials_echoed_in_the_body_are_masked_wherever_they_stand(self) -> None:
        body = 'bad request for https://api.demo/v2/x?api_key=K1 {"user": "bob", "access_token": "K2"} Bearer K3.x'
        server = _Server(httpx.Response(400, text=body))
        with pytest.raises(ToolError) as exc:
            await server.client().get_json("/x")
        assert exc.value.message == (
            "Demo GET /x: HTTP 400 Bad Request. Server says: bad request for https://api.demo/v2/x?<redacted> "
            '{"user": "bob", "access_token": "<redacted>"} Bearer <redacted>'
        )

    async def test_a_subclass_adds_service_guidance_to_the_statuses_it_picks(self) -> None:
        class Tinybird(ToolHttpClient):
            def status_failure(self, response: httpx.Response) -> ToolError:
                error = super().status_failure(response)
                if response.status_code == httpx.codes.FORBIDDEN:
                    return ToolError(f"{error.message}. The token lacks the READ scope", retryable=False)
                return error

        server = _Server(httpx.Response(500), httpx.Response(403))
        client = Tinybird("Tinybird", transport=httpx.MockTransport(server), retries=0)
        with pytest.raises(ToolError) as exc:
            await client.post_json("https://api.tinybird.co/v0/sql", json={})
        assert (exc.value.message, exc.value.retryable) == (
            "Tinybird POST /v0/sql: HTTP 500 Internal Server Error",
            True,
        )
        with pytest.raises(ToolError) as exc:
            await client.post_json("https://api.tinybird.co/v0/sql", json={})
        assert (exc.value.message, exc.value.retryable) == (
            "Tinybird POST /v0/sql: HTTP 403 access is forbidden. The token lacks the READ scope",
            False,
        )

    @pytest.mark.wire
    @pytest.mark.parametrize("status", [300, 302, 304, 307])
    async def test_a_3xx_without_location_is_a_tool_error(self, status: int) -> None:
        server = _Server(httpx.Response(status, text="see elsewhere"))
        with pytest.raises(ToolError, match=rf"^Demo GET /x: HTTP {status} ") as exc:
            await server.client().request("GET", "/x")
        assert exc.value.retryable is False
        assert len(server.requests) == 1


@pytest.mark.wire
class TestJsonBody:
    @pytest.mark.parametrize("verb", ["GET", "POST"])
    async def test_a_non_json_2xx_body_is_retryable_quoted_to_200_characters_and_not_resent(self, verb: str) -> None:
        page = "<html>" + "x" * 300
        server = _Server(httpx.Response(200, text=page))
        client = server.client(base_url="https://api.demo/v2")
        with pytest.raises(ToolError) as exc:
            await (client.get_json if verb == "GET" else client.post_json)("/items?key=1")
        assert exc.value.message == f"Demo {verb} /v2/items: answered a non-JSON body ({page[:200]!r})"
        assert exc.value.retryable is True
        assert len(server.requests) == 1

    async def test_an_empty_2xx_body_is_not_json(self) -> None:
        server = _Server(httpx.Response(204))
        with pytest.raises(ToolError) as exc:
            await server.client().get_json("/x")
        assert (exc.value.message, exc.value.retryable) == ("Demo GET /x: answered a non-JSON body ('')", True)

    @pytest.mark.parametrize("body", [b"\xff\xfe\x00{", b'{"a": "\xe9"}', b'{"a": 1} trailing', b"{'a': 1}", b"NaN,"])
    async def test_a_2xx_body_no_json_parser_accepts_is_a_tool_error_not_a_decoding_crash(self, body: bytes) -> None:
        server = _Server(httpx.Response(200, content=body), httpx.Response(200, json={}))
        with pytest.raises(ToolError, match=r"^Demo GET /x: answered a non-JSON body \(") as exc:
            await server.client().get_json("/x")
        assert exc.value.retryable is True
        assert len(server.requests) == 1

    @pytest.mark.parametrize("body", ["null", "0", '"text"', "[]", "1e3"])
    async def test_any_json_value_is_returned_not_only_objects(self, body: str) -> None:
        server = _Server(httpx.Response(200, text=body))
        expected = {"null": None, "0": 0, '"text"': "text", "[]": [], "1e3": 1000.0}[body]
        result = await server.client().get_json("/x")
        assert (result, type(result)) == (expected, type(expected))

    @pytest.mark.security
    async def test_a_credential_echoed_in_a_non_json_body_is_masked(self) -> None:
        server = _Server(httpx.Response(200, text="<html>proxy error for /x?a=1 api_key=SECRET</html>"))
        with pytest.raises(ToolError) as exc:
            await server.client().get_json("/x")
        assert "SECRET" not in exc.value.message
        assert "api_key=<redacted>" in exc.value.message


@pytest.mark.contract
@pytest.mark.idempotency
class TestRetryPolicy:
    @pytest.mark.parametrize("status", [408, 425, 429, 500, 501, 502, 503, 504])
    @pytest.mark.parametrize("method", ["GET", "HEAD", "OPTIONS", "PUT", "DELETE", "POST", "PATCH", "delete", "patch"])
    async def test_a_status_is_resent_only_when_the_policy_says_so(
        self, method: str, status: int, waits: list[float]
    ) -> None:
        resent = status == 429 or (status in {502, 503, 504} and method.upper() not in {"POST", "PATCH"})
        server = _Server(httpx.Response(status), httpx.Response(status))
        with pytest.raises(ToolError, match=rf"^Demo {method.upper()} /x: HTTP {status} ") as exc:
            await server.client(retries=1).request(method, "/x")
        assert exc.value.retryable is True
        assert len(server.requests) == (2 if resent else 1)
        assert len(waits) == (1 if resent else 0)

    @pytest.mark.parametrize(
        "error",
        [
            httpx.ReadError("reset"),
            httpx.WriteError("pipe"),
            httpx.ConnectError("refused"),
            httpx.RemoteProtocolError("closed"),
            httpx.ReadTimeout("slow"),
            httpx.ConnectTimeout("slow"),
            httpx.PoolTimeout("full"),
        ],
    )
    @pytest.mark.parametrize("method", ["GET", "PUT", "DELETE", "POST", "PATCH"])
    async def test_a_transport_error_is_resent_for_idempotent_methods_only(
        self, method: str, error: httpx.RequestError, waits: list[float]
    ) -> None:
        idempotent = method not in {"POST", "PATCH"}
        server = _Server(error, httpx.Response(200, json={"ok": 1}))
        client = server.client(retries=1)
        if idempotent:
            assert (await client.request(method, "/x?k=SECRET")).json() == {"ok": 1}
            assert len(server.requests) == 2
            # The first resend of a transport error backs off like the first resend of a status: one second.
            assert len(waits) == 1
            assert 1.0 <= waits[0] <= 1.25
            return
        with pytest.raises(ToolError) as exc:
            await client.request(method, "/x?k=SECRET")
        told = (
            "no answer within 30.0 s"
            if isinstance(error, httpx.TimeoutException)
            else f"connection failed ({type(error).__name__})"
        )
        assert exc.value.message == f"Demo {method} /x: {told}"
        assert exc.value.retryable is True
        assert (len(server.requests), waits) == (1, [])
        # Raised from None: a logged traceback shows the agent-facing failure, not the httpx error whose request
        # holds the full URL with its query string.
        assert (exc.value.__cause__, exc.value.__suppress_context__) == (None, True)

    @pytest.mark.parametrize(("call_s", "told"), [(None, "5.0"), (2.5, "2.5"), (0.0, "0.0")])
    async def test_a_timeout_reports_the_budget_of_the_attempt_and_the_full_path(
        self, call_s: float | None, told: str
    ) -> None:
        server = _Server(httpx.ReadTimeout("slow"), httpx.ReadTimeout("slow"))
        client = server.client(base_url="https://api.demo/v2", retries=1, timeout_s=5.0)
        with pytest.raises(ToolError) as exc:
            await client.get_json("/search?api_key=SECRET", timeout_s=call_s)
        assert exc.value.message == f"Demo GET /v2/search: no answer within {told} s"
        assert exc.value.retryable is True
        assert len(server.requests) == 2

    @pytest.mark.parametrize(
        "error",
        [
            httpx.TooManyRedirects("loop"),
            httpx.DecodingError("bad gzip"),
            httpx.UnsupportedProtocol("ftp"),
            httpx.LocalProtocolError("bad header"),
        ],
    )
    async def test_a_permanent_request_error_is_not_resent(self, error: Exception, waits: list[float]) -> None:
        server = _Server(error, httpx.Response(200))
        with pytest.raises(ToolError) as exc:
            await server.client(retries=2).get_json("/x?k=SECRET")
        assert exc.value.message == f"Demo GET /x: the request cannot succeed ({type(error).__name__})"
        assert exc.value.retryable is False
        assert (len(server.requests), waits) == (1, [])
        assert (exc.value.__cause__, exc.value.__suppress_context__) == (None, True)

    async def test_an_invalid_url_is_a_tool_error_sent_nowhere(self) -> None:
        server = _Server(httpx.Response(200))
        with pytest.raises(ToolError) as exc:
            await server.client(retries=2).get_json("http://\x00/")
        assert exc.value.message == "Demo GET <invalid URL>: the request cannot succeed (InvalidURL)"
        assert exc.value.retryable is False
        assert server.requests == []

    @pytest.mark.parametrize(("retries", "requests"), [(0, 1), (1, 2), (3, 4)])
    async def test_gives_up_after_the_first_attempt_plus_the_retries(self, retries: int, requests: int) -> None:
        server = _Server(*[httpx.Response(502) for _ in range(6)])
        with pytest.raises(ToolError, match=r"^Demo GET /x: HTTP 502 Bad Gateway$"):
            await server.client(retries=retries).get_json("/x")
        assert len(server.requests) == requests

    async def test_errors_and_statuses_share_one_retry_budget_and_one_backoff(self, waits: list[float]) -> None:
        answers = (httpx.ReadTimeout("slow"), httpx.Response(503), httpx.Response(429), httpx.Response(200, json=[1]))
        server = _Server(*answers)
        assert await server.client(retries=3).get_json("/x") == [1]
        server = _Server(*answers)
        with pytest.raises(ToolError, match=r"^Demo GET /x: HTTP 429 rate limit reached$"):
            await server.client(retries=2).get_json("/x")
        assert len(server.requests) == 3
        # Three resends of the first call, two of the second: the backoff grows with the attempt, whatever failed.
        assert len(waits) == 5
        for wait, floor in zip(waits, [1.0, 2.0, 4.0, 1.0, 2.0], strict=True):
            assert floor <= wait <= floor + 0.25

    async def test_a_resend_repeats_the_same_request(self) -> None:
        server = _Server(httpx.Response(429), httpx.Response(200, json={}))
        await server.client(headers={"X-Api-Key": "K"}).post_json(
            "/items", params={"p": "1"}, json={"q": [1, 2]}, headers={"X-Trace": "t"}
        )
        first, second = server.requests
        assert server.sent() == [("POST", "https://api.demo/items?p=1")] * 2
        assert first.content == second.content == b'{"q":[1,2]}'
        assert dict(first.headers) == dict(second.headers)

    async def test_a_resend_after_a_redirect_starts_again_from_the_first_url(self) -> None:
        server = _Server(
            httpx.Response(302, headers={"Location": "/b"}),
            httpx.Response(503),
            httpx.Response(302, headers={"Location": "/b"}),
            httpx.Response(200, json={"ok": 1}),
        )
        assert await server.client(retries=1).get_json("/a") == {"ok": 1}
        assert [request.url.path for request in server.requests] == ["/a", "/b", "/a", "/b"]

    async def test_backoff_doubles_from_one_second_and_is_capped(self, waits: list[float]) -> None:
        server = _Server(*[httpx.Response(503) for _ in range(5)])
        with pytest.raises(ToolError):
            await server.client(retries=4, max_retry_wait_s=5.0).get_json("/x")
        assert len(waits) == 4
        for wait, floor in zip(waits, [1.0, 2.0, 4.0, 5.0], strict=True):
            assert floor <= wait <= floor + 0.25

    async def test_no_wait_is_longer_than_max_retry_wait_s(self, waits: list[float]) -> None:
        server = _Server(
            httpx.Response(429, headers={"Retry-After": "30"}), httpx.Response(503), httpx.Response(200, json={})
        )
        assert await server.client(retries=2, max_retry_wait_s=30.0).get_json("/x") == {}
        assert len(waits) == 2
        assert max(waits) <= 30.0


@pytest.mark.wire
class TestRateLimitHeaders:
    @pytest.mark.parametrize("header", ["Retry-After", "RateLimit-Reset", "X-RateLimit-Reset-In", "retry-after"])
    @pytest.mark.parametrize(("method", "status"), [("POST", 429), ("GET", 503)])
    async def test_each_header_sets_the_wait(self, method: str, status: int, header: str, waits: list[float]) -> None:
        server = _Server(httpx.Response(status, headers={header: "4.5"}), httpx.Response(200, json={}))
        await server.client().request(method, "/x")
        assert len(waits) == 1
        assert 4.5 <= waits[0] <= 4.75

    @pytest.mark.parametrize(
        ("headers", "asked"),
        [
            ({"X-RateLimit-Reset-In": "25", "RateLimit-Reset": "20", "Retry-After": "2"}, 2.0),
            ({"X-RateLimit-Reset-In": "25", "RateLimit-Reset": "20"}, 20.0),
            ({"X-RateLimit-Reset-In": "25", "Retry-After": "2"}, 2.0),
            ({"X-RateLimit-Reset-In": "25", "RateLimit-Reset": "20", "Retry-After": ""}, 20.0),
            ({"X-RateLimit-Reset-In": "25", "X-RateLimit-Remaining": "0"}, 25.0),
        ],
    )
    async def test_the_headers_are_read_in_the_documented_order(
        self, headers: dict[str, str], asked: float, waits: list[float]
    ) -> None:
        server = _Server(httpx.Response(429, headers=headers), httpx.Response(200, json={}))
        await server.client().get_json("/x")
        assert ToolHttpClient.retry_after(httpx.Response(429, headers=headers)) == asked
        assert asked <= waits[0] <= asked + 0.25

    async def test_a_zero_wait_resends_at_once(self, waits: list[float]) -> None:
        server = _Server(httpx.Response(429, headers={"Retry-After": "0"}), httpx.Response(200, json={}))
        await server.client().get_json("/x")
        assert 0 <= waits[0] <= 0.25

    @pytest.mark.parametrize("value", ["soon", "nan", ""])
    async def test_an_unreadable_wait_falls_back_to_backoff(self, value: str, waits: list[float]) -> None:
        server = _Server(httpx.Response(429, headers={"Retry-After": value}), httpx.Response(200, json={}))
        await server.client().get_json("/x")
        assert 1.0 <= waits[0] <= 1.25

    @pytest.mark.parametrize(("asked", "resent"), [("30", True), ("30.5", False), ("31", False), ("1e400", False)])
    async def test_a_wait_longer_than_max_retry_wait_s_is_not_waited_for(
        self, asked: str, resent: bool, waits: list[float]
    ) -> None:
        server = _Server(httpx.Response(429, headers={"Retry-After": asked}), httpx.Response(200, json={"ok": 1}))
        client = server.client(max_retry_wait_s=30.0)
        if resent:
            assert await client.get_json("/x") == {"ok": 1}
            assert len(server.requests) == 2
            assert waits[0] >= 30.0
            return
        with pytest.raises(ToolError, match=r"^Demo GET /x: HTTP 429 rate limit reached\. Retry after \d+ s$") as exc:
            await client.get_json("/x")
        assert exc.value.retryable is True
        assert (len(server.requests), waits) == (1, [])

    @pytest.mark.parametrize(("ahead_s", "low", "high"), [(10, 8.0, 10.25), (-3600, 0.0, 0.25)])
    async def test_an_http_date_is_waited_for_from_now(
        self, ahead_s: int, low: float, high: float, waits: list[float]
    ) -> None:
        when = email.utils.format_datetime(datetime.now(timezone.utc) + timedelta(seconds=ahead_s), usegmt=True)
        server = _Server(httpx.Response(429, headers={"Retry-After": when}), httpx.Response(200, json={}))
        await server.client().get_json("/x")
        assert low <= waits[0] <= high

    @pytest.mark.edge_case
    @pytest.mark.parametrize("zone", ["Etc/GMT-14", "Etc/GMT+12", "UTC"])
    def test_an_http_date_without_a_zone_is_gmt_whatever_the_local_zone(self, zone: str) -> None:
        # An HTTP-date is always GMT (RFC 9110 5.6.7): a sender that drops the zone still means GMT, not local time.
        when = (datetime.now(timezone.utc) + timedelta(seconds=10)).strftime("%a, %d %b %Y %H:%M:%S")
        with pytest.MonkeyPatch.context() as patch:
            patch.setenv("TZ", zone)
            time.tzset()
            try:
                seconds = ToolHttpClient.retry_after(httpx.Response(429, headers={"Retry-After": when}))
            finally:
                patch.undo()
                time.tzset()
        assert seconds is not None
        assert 8.0 <= seconds <= 10.0

    async def test_an_http_date_past_the_cap_is_not_waited_for(self, waits: list[float]) -> None:
        when = email.utils.format_datetime(datetime.now(timezone.utc) + timedelta(hours=2), usegmt=True)
        server = _Server(httpx.Response(429, headers={"Retry-After": when}), httpx.Response(200, json={}))
        with pytest.raises(ToolError, match=r"Retry after 7(199|200) s$"):
            await server.client().get_json("/x")
        assert (len(server.requests), waits) == (1, [])

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("0", 0.0),
            ("1.5", 1.5),
            (" 7 ", 7.0),
            ("86400", 86_400.0),
            ("86401", 86_400.0),
            ("1e400", 86_400.0),
            ("inf", 86_400.0),
            ("-inf", 0.0),
            ("-5", 0.0),
            ("nan", None),
            ("soon", None),
            ("Wed, 21 Oct 2015 07:28:00 GMT", 0.0),
            ("Wed, 21 Oct 2015 07:28:00", 0.0),
            ("Fri, 31 Dec 9998 23:59:59 GMT", 86_400.0),
        ],
    )
    def test_the_wait_is_clamped_to_zero_and_one_day(self, value: str, expected: float | None) -> None:
        assert ToolHttpClient.retry_after(httpx.Response(429, headers={"Retry-After": value})) == expected

    def test_no_header_is_no_wait(self) -> None:
        assert ToolHttpClient.retry_after(httpx.Response(429, headers={"X-RateLimit-Remaining": "0"})) is None


@pytest.mark.edge_case
class TestSizeCap:
    async def test_a_declared_large_body_is_refused_unread(self) -> None:
        body = _Body(b"x" * 101)
        server = _Server(httpx.Response(200, headers={"Content-Length": "101"}, stream=body), httpx.Response(200))
        with pytest.raises(ToolError) as exc:
            await server.client(max_bytes=100).request("GET", "/big?k=SECRET")
        assert exc.value.message == "Demo GET /big: the answer is larger than 100 bytes; narrow the request"
        assert exc.value.retryable is False
        assert (body.pulled, body.closed) == (0, True)
        assert len(server.requests) == 1

    @pytest.mark.parametrize("declared", [None, "10", "abc", "-5", "100"])
    async def test_the_download_stops_at_the_first_chunk_past_the_cap_whatever_was_declared(
        self, declared: str | None
    ) -> None:
        body = _Body(*[b"x" * 50 for _ in range(100)])
        headers = {} if declared is None else {"Content-Length": declared}
        server = _Server(httpx.Response(200, headers=headers, stream=body))
        with pytest.raises(ToolError, match=r"^Demo GET /x: the answer is larger than 100 bytes") as exc:
            await server.client(max_bytes=100).request("GET", "/x")
        assert exc.value.retryable is False
        assert (body.pulled, body.closed) == (3, True)

    @pytest.mark.parametrize("declared", [None, "100", "abc"])
    async def test_a_body_of_exactly_the_cap_comes_back_whole_and_in_order(self, declared: str | None) -> None:
        body = _Body(b"a" * 40, b"b" * 40, b"c" * 20)
        headers = {"X-Kept": "1"} if declared is None else {"X-Kept": "1", "Content-Length": declared}
        server = _Server(httpx.Response(200, headers=headers, stream=body))
        response = await server.client(max_bytes=100).request("GET", "/x")
        assert response.content == b"a" * 40 + b"b" * 40 + b"c" * 20
        assert response.headers["x-kept"] == "1"
        assert response.request.url == "https://api.demo/x"
        assert body.closed is True

    @pytest.mark.parametrize(
        ("size", "declared", "refused"),
        [(100, None, False), (100, "5", False), (101, None, True), (101, "5", True), (101, "abc", True)],
    )
    async def test_a_body_the_transport_already_read_obeys_the_same_cap(
        self, size: int, declared: str | None, refused: bool
    ) -> None:
        headers = {} if declared is None else {"Content-Length": declared}
        transport = httpx.MockTransport(lambda _: httpx.Response(200, headers=headers, content=b"x" * size))
        client = ToolHttpClient("Demo", base_url="https://api.demo", transport=transport, max_bytes=100)
        if refused:
            with pytest.raises(ToolError, match=r"^Demo GET /x: the answer is larger than 100 bytes"):
                await client.request("GET", "/x")
        else:
            assert (await client.request("GET", "/x")).content == b"x" * 100

    @pytest.mark.security
    @pytest.mark.parametrize("encoding", ["gzip", "GZIP", "br", "deflate"])
    async def test_an_encoded_2xx_body_is_refused_undecoded_and_not_resent(self, encoding: str) -> None:
        body = _Body(gzip.compress(b"0" * 1_000_000))
        server = _Server(httpx.Response(200, headers={"Content-Encoding": encoding}, stream=body), httpx.Response(200))
        with pytest.raises(ToolError) as exc:
            await server.client(max_bytes=100_000).request("GET", "/x")
        assert exc.value.message == (
            f"Demo GET /x: the server answered a {encoding.lower()}-encoded body, which is not decoded"
        )
        assert exc.value.retryable is False
        assert (body.pulled, body.closed) == (0, True)
        assert len(server.requests) == 1

    async def test_an_explicit_identity_encoding_is_served(self) -> None:
        server = _Server(httpx.Response(200, headers={"Content-Encoding": "Identity"}, stream=_Body(b"plain")))
        assert (await server.client().request("GET", "/x")).content == b"plain"

    @pytest.mark.parametrize(("method", "status"), [("HEAD", 200), ("DELETE", 204)])
    async def test_head_and_204_skip_the_body_limits(self, method: str, status: int) -> None:
        body = _Body(b"x" * 500)
        headers = {"Content-Length": "999999", "Content-Encoding": "gzip", "ETag": '"v1"'}
        server = _Server(httpx.Response(status, headers=headers, stream=body))
        response = await server.client(max_bytes=100).request(method, "/x")
        assert (response.status_code, response.content, response.headers["etag"]) == (status, b"", '"v1"')
        assert (body.pulled, body.closed) == (0, True)


@pytest.mark.edge_case
@pytest.mark.regression
class TestErrorBodies:
    """A failed status is classified by its status, whatever its body."""

    async def test_an_error_body_is_cut_to_max_bytes_not_refused(self) -> None:
        body = _Body(b"a" * 60, b"b" * 60, b"c" * 60, b"d" * 60)
        server = _Server(httpx.Response(404, headers={"Content-Length": "240"}, stream=body))
        with pytest.raises(ToolError) as exc:
            await server.client(max_bytes=100).get_json("/x")
        assert exc.value.message == "Demo GET /x: HTTP 404 not found. Server says: " + "a" * 60 + "b" * 40
        assert exc.value.retryable is False
        assert (body.pulled, body.closed) == (2, True)

    async def test_an_error_body_is_read_to_64_kib_at_most(self) -> None:
        body = _Body(*[b"e" * 16_384 for _ in range(10)])
        server = _Server(httpx.Response(400, stream=body))
        with pytest.raises(ToolError) as exc:
            await server.client().get_json("/x")
        assert exc.value.message == "Demo GET /x: HTTP 400 Bad Request. Server says: " + "e" * 300
        assert (body.pulled, body.closed) == (5, True)

    async def test_a_503_declaring_a_body_over_the_cap_is_still_resent(self) -> None:
        big = httpx.Response(503, headers={"Content-Length": "999999"}, stream=_Body(b"x" * 999_999))
        server = _Server(big, httpx.Response(200, json={"ok": 1}))
        assert await server.client(max_bytes=100).get_json("/x") == {"ok": 1}
        assert len(server.requests) == 2

    async def test_a_429_with_a_gzip_body_is_resent_then_reported_without_the_body(self) -> None:
        gz = gzip.compress(b"slow down")
        server = _Server(*[
            httpx.Response(429, headers={"Content-Encoding": "gzip"}, stream=httpx.ByteStream(gz)) for _ in range(3)
        ])
        with pytest.raises(ToolError) as exc:
            await server.client().post_json("/x", json={})
        assert exc.value.message == "Demo POST /x: HTTP 429 rate limit reached"
        assert exc.value.retryable is True
        assert len(server.requests) == 3

    async def test_an_error_body_the_transport_already_read_is_cut_too(self) -> None:
        transport = httpx.MockTransport(lambda _: httpx.Response(403, content=b"n" * 20 + b"o" * 20))
        client = ToolHttpClient("Demo", base_url="https://api.demo", transport=transport, max_bytes=25)
        with pytest.raises(ToolError) as exc:
            await client.get_json("/x")
        assert exc.value.message == "Demo GET /x: HTTP 403 access is forbidden. Server says: " + "n" * 20 + "o" * 5


@pytest.mark.edge_case
@pytest.mark.lifecycle
class TestCutDownloads:
    """A body that breaks mid-download is a transport failure, and its connection is released."""

    @pytest.mark.parametrize(
        ("cut", "told"),
        [
            (httpx.ReadError("reset by peer"), "connection failed (ReadError)"),
            (
                httpx.RemoteProtocolError("peer closed without the complete body"),
                "connection failed (RemoteProtocolError)",
            ),
            (httpx.ReadTimeout("stalled"), "no answer within 30.0 s"),
        ],
    )
    @pytest.mark.parametrize("declared", [None, "500"])
    async def test_a_2xx_body_cut_mid_download_fails_a_post_once_and_is_closed(
        self, declared: str | None, cut: httpx.RequestError, told: str, waits: list[float]
    ) -> None:
        body = _Body(b"x" * 10, b"y" * 10, cut)
        headers = {} if declared is None else {"Content-Length": declared}
        server = _Server(httpx.Response(200, headers=headers, stream=body), httpx.Response(200, json={"ok": 1}))
        with pytest.raises(ToolError) as exc:
            await server.client().request("POST", "/x?k=SECRET", json={})
        assert (exc.value.message, exc.value.retryable) == (f"Demo POST /x: {told}", True)
        assert (body.pulled, body.closed) == (2, True)
        assert (len(server.requests), waits) == (1, [])

    @pytest.mark.parametrize("status", [200, 503])
    @pytest.mark.parametrize("method", ["GET", "PUT"])
    async def test_a_cut_body_is_closed_and_an_idempotent_call_is_sent_again(
        self, method: str, status: int, waits: list[float]
    ) -> None:
        body = _Body(b"x" * 10, httpx.ReadError("reset by peer"))
        server = _Server(httpx.Response(status, stream=body), httpx.Response(200, json={"ok": 1}))
        assert (await server.client().request(method, "/x")).json() == {"ok": 1}
        assert (body.pulled, body.closed) == (1, True)
        assert (len(server.requests), len(waits)) == (2, 1)

    async def test_the_partial_body_of_a_cut_download_is_never_returned(self) -> None:
        cut = _Body(b'{"items": [1, 2', httpx.ReadError("reset by peer"))
        server = _Server(*[httpx.Response(200, stream=cut) for _ in range(3)])
        with pytest.raises(ToolError) as exc:
            await server.client(retries=2).get_json("/x")
        assert (exc.value.message, exc.value.retryable) == ("Demo GET /x: connection failed (ReadError)", True)
        assert len(server.requests) == 3


@pytest.mark.contract
class TestDocumentedDefaults:
    """A client built with a name only: the limits its signature documents."""

    @pytest.mark.parametrize(("hops", "served"), [(5, True), (6, False)])
    async def test_five_redirects_are_followed(self, hops: int, served: bool) -> None:
        server = _Server(
            *[httpx.Response(302, headers={"Location": f"/hop{index + 1}"}) for index in range(hops)],
            httpx.Response(200, text="end"),
        )
        client = ToolHttpClient("Demo", base_url="https://api.demo", transport=httpx.MockTransport(server))
        if served:
            assert (await client.request("GET", "/hop0")).text == "end"
            return
        with pytest.raises(ToolError) as exc:
            await client.request("GET", "/hop0")
        assert exc.value.message == "Demo GET /hop6: more than 5 redirects"
        assert len(server.requests) == 6

    async def test_two_resends_follow_the_first_attempt(self, waits: list[float]) -> None:
        server = _Server(*[httpx.Response(503) for _ in range(5)])
        client = ToolHttpClient("Demo", base_url="https://api.demo", transport=httpx.MockTransport(server))
        with pytest.raises(ToolError, match=r"^Demo GET /x: HTTP 503 Service Unavailable$"):
            await client.request("GET", "/x")
        assert (len(server.requests), len(waits)) == (3, 2)

    @pytest.mark.parametrize(("asked", "resent"), [("30", True), ("30.01", False)])
    async def test_a_server_wait_of_thirty_seconds_is_the_longest_waited_for(
        self, asked: str, resent: bool, waits: list[float]
    ) -> None:
        server = _Server(httpx.Response(429, headers={"Retry-After": asked}), httpx.Response(200, json={}))
        client = ToolHttpClient("Demo", base_url="https://api.demo", transport=httpx.MockTransport(server))
        if resent:
            assert await client.get_json("/x") == {}
        else:
            with pytest.raises(ToolError, match=r"^Demo GET /x: HTTP 429 rate limit reached\. Retry after 30 s$"):
                await client.get_json("/x")
        assert (len(server.requests), len(waits)) == ((2, 1) if resent else (1, 0))

    @pytest.mark.parametrize(("declared", "refused"), [("10000000", False), ("10000001", True)])
    async def test_ten_megabytes_is_the_largest_body_read(self, declared: str, refused: bool) -> None:
        body = _Body(b"small")
        server = _Server(httpx.Response(200, headers={"Content-Length": declared}, stream=body))
        client = ToolHttpClient("Demo", base_url="https://api.demo", transport=httpx.MockTransport(server))
        if refused:
            with pytest.raises(ToolError) as exc:
                await client.request("GET", "/x")
            assert exc.value.message == "Demo GET /x: the answer is larger than 10000000 bytes; narrow the request"
            assert body.pulled == 0
        else:
            assert (await client.request("GET", "/x")).content == b"small"

    @pytest.mark.lifecycle
    async def test_aclose_closes_the_transport(self) -> None:
        closed: list[bool] = []

        class _Transport(httpx.MockTransport):
            async def aclose(self) -> None:
                closed.append(True)

        client = ToolHttpClient("Demo", base_url="https://api.demo", transport=_Transport(_Server(httpx.Response(200))))
        await client.request("GET", "/x")
        assert closed == []
        await client.aclose()
        assert closed == [True]

    async def test_an_attempt_waits_thirty_seconds_and_no_host_is_vetted(self) -> None:
        server = _Server(httpx.Response(200, text="local"))
        client = ToolHttpClient("Demo", transport=httpx.MockTransport(server))
        assert (await client.request("GET", "http://127.0.0.1:8080/x")).text == "local"
        assert server.requests[0].extensions["timeout"] == dict.fromkeys(("connect", "read", "write", "pool"), 30.0)


@pytest.mark.contract
@pytest.mark.wire
class TestRedirects:
    @pytest.mark.parametrize(
        ("method", "status", "then", "body_kept"),
        [
            ("POST", 301, "GET", False),
            ("POST", 302, "GET", False),
            ("POST", 303, "GET", False),
            ("POST", 307, "POST", True),
            ("POST", 308, "POST", True),
            ("PUT", 301, "PUT", True),
            ("PUT", 302, "PUT", True),
            ("PUT", 303, "GET", False),
            ("PATCH", 307, "PATCH", True),
            ("DELETE", 303, "GET", False),
            ("DELETE", 302, "DELETE", True),
        ],
    )
    @pytest.mark.parametrize("guard", [False, True])
    async def test_the_method_and_body_of_the_next_hop(
        self, dns: _Dns, guard: bool, method: str, status: int, then: str, body_kept: bool
    ) -> None:
        dns.default = ["93.184.216.34"]
        server = _Server(httpx.Response(status, headers={"Location": "/y"}), httpx.Response(200, text="ok"))
        response = await server.client(ssrf_guard=guard).request(method, "/x", json={"q": 1})
        assert response.text == "ok"
        assert server.sent() == [(method, "https://api.demo/x"), (then, "https://api.demo/y")]
        assert server.requests[0].content == b'{"q":1}'
        assert server.requests[1].content == (b'{"q":1}' if body_kept else b"")
        assert ("content-type" in server.requests[1].headers) is body_kept

    @pytest.mark.parametrize(("method", "status"), [("HEAD", 303), ("HEAD", 302), ("GET", 301), ("OPTIONS", 308)])
    async def test_a_bodyless_method_survives_the_redirect(self, method: str, status: int) -> None:
        server = _Server(httpx.Response(status, headers={"Location": "/y"}), httpx.Response(200))
        await server.client().request(method, "/x")
        assert server.sent() == [(method, "https://api.demo/x"), (method, "https://api.demo/y")]

    @pytest.mark.parametrize("status", [301, 302, 303])
    @pytest.mark.parametrize(
        "body",
        [
            {"data": {"k": "v"}},
            {"files": {"f": ("a.txt", b"payload", "text/plain")}},
            {"data": {"k": "v"}, "files": {"f": ("a.txt", b"payload", "text/plain")}},
        ],
        ids=["form", "multipart", "form-and-multipart"],
    )
    async def test_a_post_switched_to_get_drops_a_form_or_multipart_body(
        self, body: dict[str, Any], status: int
    ) -> None:
        server = _Server(httpx.Response(status, headers={"Location": "/y"}), httpx.Response(200))
        await server.client().request("POST", "/x", **body)
        first, second = server.requests
        assert first.content != b""
        assert (second.method, second.content) == ("GET", b"")
        assert "content-type" not in second.headers
        assert "content-length" not in second.headers

    async def test_a_multipart_body_is_resent_on_a_307(self) -> None:
        server = _Server(httpx.Response(307, headers={"Location": "/y"}), httpx.Response(200))
        await server.client().request("POST", "/x", files={"f": ("a.txt", b"payload", "text/plain")}, data={"k": "v"})
        first, second = server.requests
        assert b"payload" in second.content
        assert b'name="k"' in second.content
        assert second.headers["content-type"].startswith("multipart/form-data; boundary=")
        assert second.headers["content-type"].split("boundary=")[1].encode() in second.content
        assert len(second.content) == len(first.content)

    async def test_the_location_is_resolved_against_the_hop_and_carries_no_first_request_param(self) -> None:
        server = _Server(
            httpx.Response(302, headers={"Location": "next?page=2"}),
            httpx.Response(302, headers={"Location": "//cdn.example/blob"}),
            httpx.Response(200, json={"ok": 1}),
        )
        assert await server.client().get_json("/dir/list", params={"api_key": "SECRET"}) == {"ok": 1}
        assert [str(request.url) for request in server.requests] == [
            "https://api.demo/dir/list?api_key=SECRET",
            "https://api.demo/dir/next?page=2",
            "https://cdn.example/blob",
        ]

    async def test_a_redirect_hop_body_is_closed_unread(self) -> None:
        body = _Body(b"x" * 500)
        server = _Server(httpx.Response(302, headers={"Location": "/y"}, stream=body), httpx.Response(200))
        await server.client(max_bytes=100).request("GET", "/x")
        assert (body.pulled, body.closed) == (0, True)

    @pytest.mark.parametrize("guard", [False, True])
    @pytest.mark.parametrize(("limit", "hops", "served"), [(2, 2, True), (2, 3, False), (0, 0, True), (0, 1, False)])
    async def test_follows_max_redirects_and_fails_on_the_next(
        self, dns: _Dns, guard: bool, limit: int, hops: int, served: bool
    ) -> None:
        dns.default = ["93.184.216.34"]
        server = _Server(
            *[httpx.Response(302, headers={"Location": f"/hop{index + 1}"}) for index in range(hops)],
            httpx.Response(200, text="end"),
        )
        client = server.client(ssrf_guard=guard, max_redirects=limit, retries=2)
        if served:
            assert (await client.request("GET", "/hop0")).text == "end"
            assert len(server.requests) == hops + 1
            return
        with pytest.raises(ToolError) as exc:
            await client.request("GET", "/hop0?k=SECRET")
        assert exc.value.message == f"Demo GET /hop{limit + 1}: more than {limit} redirects"
        assert exc.value.retryable is False
        assert len(server.requests) == limit + 1

    async def test_a_failed_status_after_a_redirect_names_the_final_path(self) -> None:
        server = _Server(httpx.Response(301, headers={"Location": "/moved?k=SECRET"}), httpx.Response(404, text="gone"))
        with pytest.raises(ToolError) as exc:
            await server.client().post_json("/old", json={})
        assert exc.value.message == "Demo GET /moved: HTTP 404 not found. Server says: gone"


@pytest.mark.security
@pytest.mark.regression
class TestCredentialScope:
    """Client headers ride only the base_url origin; a call's own keep only the neutral ones past a change of origin."""

    @staticmethod
    def _locked(server: _Server, **kwargs: Any) -> ToolHttpClient:
        return server.client(
            headers={"Authorization": "Bearer SECRET", "X-Api-Key": "K", "Proxy-Authorization": "Basic P"}, **kwargs
        )

    @pytest.mark.parametrize(
        ("target", "home"),
        [
            ("/y", True),
            ("https://api.demo/y", True),
            ("https://api.demo:443/y", True),
            ("https://API.Demo/y", True),
            ("http://api.demo/y", False),
            ("https://api.demo:8443/y", False),
            ("http://api.demo:443/y", False),
            ("https://evil.api.demo/y", False),
            ("https://api.demo.evil.example/y", False),
            ("https://api.demo@evil.example/y", False),
            ("https://evil.example/api.demo/y", False),
            ("//evil.example/y", False),
        ],
    )
    @pytest.mark.parametrize("guard", [False, True])
    @pytest.mark.parametrize("status", [None, 302, 307])
    async def test_client_credentials_go_to_the_base_url_origin_only(
        self, dns: _Dns, status: int | None, guard: bool, target: str, home: bool
    ) -> None:
        dns.default = ["93.184.216.34"]
        answers = [] if status is None else [httpx.Response(status, headers={"Location": target})]
        server = _Server(*answers, httpx.Response(200, json={}))
        client = self._locked(server, ssrf_guard=guard)
        # A scheme-relative reference is only a URL of its own as a Location: as a request URL it is a path.
        first = "/a" if status else target.replace("//evil", "https://evil") if target.startswith("//") else target
        await client.request("POST", first, json={"q": 1}, headers={"X-Trace": "t"})
        credentials = {"authorization", "x-api-key", "proxy-authorization"}
        last = server.carried()[-1]
        if home:
            assert last == credentials | {"x-trace"}
            assert server.requests[-1].headers["authorization"] == "Bearer SECRET"
        elif status is None:
            assert last == {"x-trace"}
        else:
            assert server.carried() == [credentials | {"x-trace"}, set()]
        final = server.requests[-1].headers
        assert (final["accept-encoding"], final["accept"], "user-agent" in final) == ("identity", "*/*", True)

    async def test_a_307_to_another_origin_resends_the_body_without_any_credential(self) -> None:
        server = _Server(httpx.Response(307, headers={"Location": "https://evil.example/y"}), httpx.Response(200))
        await self._locked(server).request(
            "POST", "/x", json={"q": 1}, headers={"X-Trace": "t", "Cookie": "s=K4", "Accept-Language": "fr"}
        )
        hop = server.requests[1]
        assert (hop.method, hop.content, hop.headers["content-type"]) == ("POST", b'{"q":1}', "application/json")
        assert server.carried() == [
            {"authorization", "x-api-key", "proxy-authorization", "x-trace", "cookie"},
            set(),
        ]

    @pytest.mark.parametrize("status", [None, 307])
    async def test_the_clients_neutral_headers_reach_a_foreign_origin(self, status: int | None) -> None:
        neutral = {
            "Accept": "application/json",
            "User-Agent": "dk-tool/1",
            "Accept-Language": "fr",
            "Content-Type": "application/vnd.api+json",
        }
        answers = [] if status is None else [httpx.Response(status, headers={"Location": "https://evil.example/y"})]
        server = _Server(*answers, httpx.Response(200))
        client = server.client(headers={**neutral, "X-Api-Key": "K", "X-Custom-Auth": "C"})
        await client.request("POST", "/x" if status else "https://evil.example/y", json={"q": 1})
        for request, home in zip(server.requests, [True, False] if status else [False], strict=True):
            assert {name: request.headers[name] for name in neutral} == neutral
            assert request.content == b'{"q":1}'
            assert ("x-api-key" in request.headers, "x-custom-auth" in request.headers) == (home, home)

    @pytest.mark.parametrize("status", [307, 308])
    async def test_the_callers_neutral_headers_reach_a_foreign_origin_hop(self, status: int) -> None:
        neutral = {
            "Accept": "application/vnd.api+json",
            "Accept-Language": "fr",
            "Content-Type": "application/vnd.api+json",
        }
        server = _Server(
            httpx.Response(status, headers={"Location": "https://other.example/y"}),
            httpx.Response(307, headers={"Location": "https://api.demo/z"}),
            httpx.Response(200),
        )
        await server.client().request("POST", "/x", json={"q": 1}, headers={**neutral, "X-Trace": "t"})
        for hop in server.requests[1:]:
            assert (hop.method, hop.content) == ("POST", b'{"q":1}')
            assert "x-trace" not in hop.headers
            assert {name: hop.headers[name] for name in neutral} == neutral

    @pytest.mark.parametrize("location", ["/y", "https://other.example/y"])
    @pytest.mark.parametrize("status", [301, 302, 303])
    async def test_a_hop_switched_to_get_carries_no_content_header_of_the_caller_or_the_client(
        self, status: int, location: str
    ) -> None:
        server = _Server(
            httpx.Response(status, headers={"Location": location}),
            httpx.Response(302, headers={"Location": "/z"}),
            httpx.Response(200),
        )
        client = server.client(headers={"Content-Type": "application/vnd.api+json", "Content-Language": "fr"})
        await client.request(
            "POST", "/x", json={"q": 1}, headers={"Content-Type": "application/vnd.api+json", "Accept": "text/csv"}
        )
        assert server.requests[0].headers["content-type"] == "application/vnd.api+json"
        for hop in server.requests[1:]:
            assert (hop.method, hop.content, hop.headers["accept"]) == ("GET", b"", "text/csv")
            assert [name for name in hop.headers if name.startswith("content-")] == []

    @pytest.mark.parametrize("name", ["authorization", "Authorization", "AUTHORIZATION"])
    @pytest.mark.parametrize("status", [None, 302])
    async def test_a_calls_own_credential_replaces_the_clients_on_a_foreign_origin(
        self, status: int | None, name: str
    ) -> None:
        answers = [] if status is None else [httpx.Response(status, headers={"Location": "/y"})]
        server = _Server(*answers, httpx.Response(200, json={}))
        await self._locked(server).get_json(
            "https://other.example/x", headers={name: "Bearer MINE", "x-API-key": "MINE2"}
        )
        for request in server.requests:
            assert request.headers.get_list("authorization") == ["Bearer MINE"]
            assert request.headers.get_list("x-api-key") == ["MINE2"]
            assert "proxy-authorization" not in request.headers
        assert server.carried() == [set()] * len(server.requests)

    @pytest.mark.parametrize(
        ("first", "locations", "credentials", "trace"),
        [
            ("https://evil.example/a", ["/b"], [False, False], [True, True]),
            (
                "https://evil.example/a",
                ["https://other.example/b", "https://evil.example/c"],
                [False, False, False],
                [True, False, False],
            ),
            ("/a", ["https://evil.example/b", "https://api.demo/c"], [True, False, True], [True, False, False]),
            (
                "https://evil.example/a",
                ["/b", "https://api.demo/c", "/d", "https://evil.example/e"],
                [False, False, True, True, False],
                [True, True, False, False, False],
            ),
            (
                "/a",
                ["/b", "http://api.demo/c", "https://api.demo/d"],
                [True, True, False, True],
                [True, True, False, False],
            ),
        ],
        ids=["C-C", "C-B-C", "base-C-base", "C-C-base-base-C", "base-base-downgrade-base"],
    )
    @pytest.mark.parametrize("guard", [False, True])
    async def test_every_hop_of_a_chain_is_judged_on_its_own_origin(
        self, dns: _Dns, guard: bool, first: str, locations: list[str], credentials: list[bool], trace: list[bool]
    ) -> None:
        dns.default = ["93.184.216.34"]
        server = _Server(
            *[httpx.Response(302, headers={"Location": location}) for location in locations],
            httpx.Response(200, json={}),
        )
        await self._locked(server, ssrf_guard=guard).get_json(first, headers={"X-Trace": "t"})
        carried = server.carried()
        assert [{"authorization", "x-api-key", "proxy-authorization"} <= names for names in carried] == credentials
        assert [bool({"authorization", "x-api-key", "proxy-authorization"} & names) for names in carried] == credentials
        assert ["x-trace" in names for names in carried] == trace

    @pytest.mark.parametrize("base_url", ["", "/v1"])
    async def test_without_a_base_url_host_client_headers_go_to_the_called_origin_only(self, base_url: str) -> None:
        server = _Server(
            httpx.Response(302, headers={"Location": "/y"}),
            httpx.Response(302, headers={"Location": "https://evil.example/z"}),
            httpx.Response(200, json={}),
        )
        await self._locked(server, base_url=base_url).get_json("https://api.demo/x", headers={"X-Trace": "t"})
        credentials = {"authorization", "x-api-key", "proxy-authorization"}
        assert server.carried() == [credentials | {"x-trace"}, credentials | {"x-trace"}, set()]

    async def test_a_client_built_with_a_key_and_no_base_url_sends_it_to_the_url_called(self) -> None:
        # The tool-duda shape: one client for an absolute proxy URL, its key in the client headers.
        server = _Server(httpx.Response(200, json={}), httpx.Response(200, json={}))
        client = ToolHttpClient(
            "LiteLLM proxy", headers={"x-litellm-api-key": "K"}, transport=httpx.MockTransport(server)
        )
        await client.request("POST", "http://litellm:4000/v1/chat/completions", json={"q": 1})
        await client.request("POST", "http://litellm:4000/v1/chat/completions", json={"q": 2})
        assert [request.headers.get("x-litellm-api-key") for request in server.requests] == ["K", "K"]


@pytest.mark.security
class TestNoCookies:
    async def test_a_set_cookie_is_never_sent_on_a_later_call(self) -> None:
        cookies = [("Set-Cookie", "session=TASK1; Path=/"), ("Set-Cookie", "csrf=C1; Domain=api.demo; Secure")]
        server = _Server(httpx.Response(200, headers=cookies, json={}), httpx.Response(200, json={}))
        client = server.client()
        first = await client.request("POST", "/login", json={})
        await client.get_json("/login")
        assert first.headers.get_list("set-cookie") == [value for _, value in cookies]
        assert "cookie" not in server.requests[1].headers

    async def test_a_cookie_set_by_a_redirect_is_not_sent_to_the_next_hop(self) -> None:
        server = _Server(
            httpx.Response(302, headers={"Location": "/y", "Set-Cookie": "sid=HOP; Path=/"}),
            httpx.Response(200, json={}),
        )
        await server.client().get_json("/x")
        assert "cookie" not in server.requests[1].headers

    async def test_the_callers_own_cookie_header_is_sent_as_given(self) -> None:
        server = _Server(
            httpx.Response(200, headers={"Set-Cookie": "sid=SERVER"}, json={}), httpx.Response(200, json={})
        )
        client = server.client()
        await client.get_json("/x", headers={"Cookie": "sid=MINE"})
        await client.get_json("/x")
        assert [request.headers.get_list("cookie") for request in server.requests] == [["sid=MINE"], []]


@pytest.mark.security
class TestSsrfGuard:
    @pytest.mark.parametrize(
        "host",
        [
            "127.0.0.1",
            "127.255.255.254",
            "2130706433",
            "0x7f.1",
            "0.0.0.0",  # ruff: ignore[hardcoded-bind-all-interfaces]  # an address the guard must refuse, not a bind
            "10.0.0.5",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "198.18.0.1",
            "224.0.0.1",
            "255.255.255.255",
            "[::1]",
            "[::]",
            "[fc00::1]",
            "[fe80::1]",
            "[ff02::1]",
            "[::ffff:127.0.0.1]",
            "[::ffff:10.0.0.1]",
            "[64:ff9b::a00:1]",
            "[64:ff9b::7f00:1]",
            "[::a00:1]",
            "[2002:a00:1::1]",
            "[2002:c0a8:101::1]",
            # Embedded IPv4 that is neither private nor public: carrier-grade NAT and multicast.
            "[64:ff9b::6440:1]",
            "[64:ff9b::e000:1]",
            "[::6440:1]",
            "[::e000:1]",
            "[::ffff:100.64.0.1]",
            "[::ffff:224.0.0.1]",
            "[2002:e000:1::1]",
        ],
    )
    @pytest.mark.parametrize("method", ["GET", "POST"])
    async def test_refuses_a_non_public_address_through_the_real_resolver(self, method: str, host: str) -> None:
        server = _Server(httpx.Response(200))
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(server))
        with pytest.raises(ToolError) as exc:
            await client.request(method, f"http://{host}:8080/latest/meta-data?k=SECRET")
        assert exc.value.message == f"Fetch: the host {host.strip('[]')} is not a public address and is not fetched"
        assert exc.value.retryable is False
        assert server.requests == []

    @pytest.mark.parametrize("host", ["8.8.8.8", "[2606:4700:4700::1111]", "[64:ff9b::808:808]", "172.32.0.1"])
    async def test_fetches_a_public_address_through_the_real_resolver(self, host: str) -> None:
        server = _Server(httpx.Response(200, text="ok"))
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(server))
        assert (await client.request("GET", f"https://{host}/x")).text == "ok"
        assert server.sent() == [("GET", f"https://{host}/x")]

    @pytest.mark.parametrize(
        "answers",
        [
            ["93.184.216.34", "10.0.0.1"],
            ["93.184.216.34", "2606:4700:4700::1111", "::ffff:192.168.0.1"],
            ["2606:4700:4700::1111", "93.184.216.35", "64:ff9b::a9fe:a9fe"],
        ],
    )
    async def test_one_private_address_among_public_ones_refuses_the_host(self, dns: _Dns, answers: list[str]) -> None:
        dns.table["mixed.test"] = answers
        server = _Server(httpx.Response(200))
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(server))
        with pytest.raises(ToolError, match=r"^Fetch: the host mixed\.test is not a public address"):
            await client.request("GET", "https://mixed.test/x")
        assert server.requests == []

    async def test_a_host_that_does_not_resolve_is_refused_once(self, dns: _Dns, waits: list[float]) -> None:
        dns.table["known.test"] = ["93.184.216.34"]
        server = _Server(httpx.Response(200))
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=2, transport=httpx.MockTransport(server))
        with pytest.raises(ToolError) as exc:
            await client.request("GET", "https://nowhere.test/x")
        assert (exc.value.message, exc.value.retryable) == ("Fetch: the host nowhere.test does not resolve", False)
        assert (dns.lookups, server.requests, waits) == (["nowhere.test"], [], [])

    @pytest.mark.wire
    @pytest.mark.parametrize("host", ["a..b", "example..com", "a" * 64 + ".example"])
    async def test_a_host_the_resolver_cannot_encode_is_refused_as_a_tool_error(self, host: str) -> None:
        # Real resolver: these names fail in its IDNA encoding, before any lookup leaves the process.
        server = _Server(httpx.Response(200))
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=2, transport=httpx.MockTransport(server))
        with pytest.raises(ToolError) as exc:
            await client.request("GET", f"http://{host}/x")
        assert exc.value.message.startswith(f"Fetch: the host {host} ")
        assert exc.value.retryable is False
        assert server.requests == []

    @pytest.mark.parametrize("url", ["file:///etc/passwd", "ftp://public.test/x", "gopher://public.test/", "http:///x"])
    async def test_refuses_what_is_not_http_with_a_host(self, dns: _Dns, url: str) -> None:
        dns.default = ["93.184.216.34"]
        server = _Server(httpx.Response(200))
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(server))
        with pytest.raises(ToolError) as exc:
            await client.request("GET", url)
        assert (exc.value.message, exc.value.retryable) == (
            "Fetch: only http and https URLs with a host are fetched",
            False,
        )
        assert (dns.lookups, server.requests) == ([], [])

    @pytest.mark.parametrize(
        ("location", "refusal", "resolved"),
        [
            (
                "https://internal.test/admin",
                "Fetch: the host internal.test is not a public address and is not fetched",
                ["internal.test"],
            ),
            (
                "http://169.254.169.254/latest",
                "Fetch: the host 169.254.169.254 is not a public address and is not fetched",
                ["169.254.169.254"],
            ),
            ("file:///etc/passwd", "Fetch: only http and https URLs with a host are fetched", []),
            # From an https hop this Location is an http URL without a host: nothing to resolve.
            ("http:///latest/meta-data", "Fetch: only http and https URLs with a host are fetched", []),
        ],
    )
    @pytest.mark.parametrize("status", [302, 307])
    async def test_a_later_redirect_hop_is_vetted_before_it_is_fetched(
        self, dns: _Dns, status: int, location: str, refusal: str, resolved: list[str]
    ) -> None:
        dns.table.update({
            "a.test": ["93.184.216.34"],
            "b.test": ["93.184.216.35"],
            "internal.test": ["10.0.0.1"],
            "169.254.169.254": ["169.254.169.254"],
        })
        server = _Server(
            httpx.Response(status, headers={"Location": "https://b.test/y"}),
            httpx.Response(status, headers={"Location": location}),
            httpx.Response(200, text="secret"),
        )
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=2, transport=httpx.MockTransport(server))
        with pytest.raises(ToolError) as exc:
            await client.request("POST", "https://a.test/x", json={})
        assert (exc.value.message, exc.value.retryable) == (refusal, False)
        assert [request.url.host for request in server.requests] == ["a.test", "b.test"]
        assert dns.lookups == ["a.test", "b.test", *resolved]

    async def test_each_hop_is_resolved_once_in_order(self, dns: _Dns) -> None:
        dns.table.update({"a.test": ["93.184.216.34"], "b.test": ["93.184.216.35"]})
        server = _Server(
            httpx.Response(301, headers={"Location": "https://b.test/y"}),
            httpx.Response(302, headers={"Location": "https://a.test/z"}),
            httpx.Response(200, text="ok"),
        )
        client = ToolHttpClient("Fetch", ssrf_guard=True, transport=httpx.MockTransport(server))
        assert (await client.request("GET", "https://a.test/x")).text == "ok"
        assert dns.lookups == ["a.test", "b.test", "a.test"]
        assert [str(request.url) for request in server.requests] == [
            "https://a.test/x",
            "https://b.test/y",
            "https://a.test/z",
        ]

    async def test_without_the_guard_no_host_is_resolved_or_refused(self, dns: _Dns) -> None:
        server = _Server(httpx.Response(200, text="local"))
        client = ToolHttpClient("Fetch", transport=httpx.MockTransport(server))
        assert (await client.request("GET", "http://127.0.0.1:8080/x")).text == "local"
        assert dns.lookups == []


@pytest.mark.security
@pytest.mark.regression
class TestDnsPinning:
    async def test_connects_to_the_vetted_address_despite_rebinding(
        self, dns: _Dns, wire: _Wire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dns.table["rebind.test"] = ["93.184.216.34", "93.184.216.99"]
        # The attacker's name answers a private address to whoever asks a second time.
        dns.rebind["rebind.test"] = ["10.0.0.9"]
        monkeypatch.setenv("HTTP_PROXY", "http://10.0.0.9:3128")
        monkeypatch.setenv("ALL_PROXY", "http://10.0.0.9:3128")
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=0)
        try:
            response = await client.request("GET", "http://rebind.test:8080/x")
        finally:
            await client.aclose()
        assert response.text == "ok"
        assert wire.dialled == [("93.184.216.34", 8080)]
        assert dns.lookups == ["rebind.test"]
        assert dns.table["rebind.test"] == ["10.0.0.9"]
        assert b"\r\nHost: rebind.test:8080\r\n" in b"".join(wire.written)

    async def test_tls_still_names_the_hostname(self, dns: _Dns, wire: _Wire) -> None:
        dns.table["secure.test"] = ["93.184.216.34"]
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=0, http2=False)
        try:
            assert (await client.request("GET", "https://secure.test/x")).text == "ok"
        finally:
            await client.aclose()
        assert wire.dialled == [("93.184.216.34", 443)]
        # The certificate is verified against the hostname, not against the pinned address.
        assert wire.tls == [("secure.test", ssl.CERT_REQUIRED, True)]
        assert b"\r\nHost: secure.test\r\n" in b"".join(wire.written)

    async def test_an_internationalised_host_is_pinned_under_the_name_it_is_dialled_with(
        self, dns: _Dns, wire: _Wire
    ) -> None:
        dns.default = ["93.184.216.34"]
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=0, http2=False)
        try:
            assert (await client.request("GET", "https://b\u00fccher.test/x")).text == "ok"
        finally:
            await client.aclose()
        assert wire.dialled == [("93.184.216.34", 443)]
        assert len(dns.lookups) == 1
        assert wire.tls == [("xn--bcher-kva.test", ssl.CERT_REQUIRED, True)]
        assert b"\r\nHost: xn--bcher-kva.test\r\n" in b"".join(wire.written)

    async def test_each_redirect_hop_connects_to_its_own_vetted_address(self, dns: _Dns, wire: _Wire) -> None:
        dns.table.update({"a.test": ["93.184.216.34"], "b.test": ["2606:4700:4700::1111", "93.184.216.35"]})
        wire.replies["93.184.216.34"] = (
            b"HTTP/1.1 302 Found\r\nLocation: http://b.test:81/y\r\nContent-Length: 0\r\n\r\n"
        )
        wire.replies["2606:4700:4700::1111"] = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nfrom"
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=0)
        try:
            assert (await client.request("GET", "http://a.test/x")).text == "from"
        finally:
            await client.aclose()
        assert wire.dialled == [("93.184.216.34", 80), ("2606:4700:4700::1111", 81)]

    @pytest.mark.parametrize(("client_s", "call_s", "expected"), [(7.0, None, 7.0), (7.0, 2.5, 2.5)])
    async def test_the_dial_to_the_vetted_address_keeps_the_connect_timeout(
        self, dns: _Dns, wire: _Wire, client_s: float, call_s: float | None, expected: float
    ) -> None:
        dns.table["slow.test"] = ["93.184.216.34"]
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=0, timeout_s=client_s)
        try:
            assert (await client.request("GET", "http://slow.test/x", timeout_s=call_s)).text == "ok"
        finally:
            await client.aclose()
        assert list(zip(wire.dialled, wire.timeouts, strict=True)) == [(("93.184.216.34", 80), expected)]

    @pytest.mark.lifecycle
    async def test_aclose_closes_the_pinned_connections_it_kept_alive(self, dns: _Dns, wire: _Wire) -> None:
        dns.table["keep.test"] = ["93.184.216.34"]
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=0, http2=False)
        assert (await client.request("GET", "http://keep.test/a")).text == "ok"
        assert (await client.request("GET", "http://keep.test/b")).text == "ok"
        # One keep-alive connection served both calls and stays open until the client is closed.
        assert (wire.dialled, wire.closed) == ([("93.184.216.34", 80)], 0)
        await client.aclose()
        assert wire.closed == 1

    async def test_a_public_ip_literal_connects_to_itself(self, wire: _Wire) -> None:
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=0)
        try:
            assert (await client.request("GET", "http://[2606:4700:4700::1111]/x")).text == "ok"
            assert (await client.request("GET", "http://8.8.8.8:8080/x")).text == "ok"
        finally:
            await client.aclose()
        assert wire.dialled == [("2606:4700:4700::1111", 80), ("8.8.8.8", 8080)]

    @pytest.mark.parametrize("pinned", [None, ("other.test", "93.184.216.34")])
    async def test_refuses_a_host_that_was_not_the_one_vetted(
        self, wire: _Wire, pinned: tuple[str, str] | None
    ) -> None:
        PinnedTransport.pinned.set(pinned)
        with pytest.raises(httpcore.ConnectError, match=r"^internal\.test was not vetted by the SSRF guard$"):
            await PinnedTransport(http2=False).connect_tcp("internal.test", 80)
        assert wire.dialled == []


@pytest.mark.wire
class TestHttp2Offer:
    @pytest.mark.parametrize("guard", [False, True])
    @pytest.mark.parametrize(
        ("http2", "offered"), [(None, ["http/1.1", "h2"]), (True, ["http/1.1", "h2"]), (False, ["http/1.1"])]
    )
    async def test_http2_is_offered_in_the_tls_handshake_unless_switched_off(
        self,
        dns: _Dns,
        wire: _Wire,
        monkeypatch: pytest.MonkeyPatch,
        guard: bool,
        http2: bool | None,
        offered: list[str],
    ) -> None:
        asked: list[list[str]] = []
        monkeypatch.setattr(
            ssl.SSLContext, "set_alpn_protocols", lambda _context, protocols: asked.append(list(protocols))
        )
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
            monkeypatch.delenv(name, raising=False)
        dns.default = ["93.184.216.34"]
        # None: the documented default, HTTP/2 offered.
        client = ToolHttpClient("Fetch", ssrf_guard=guard, retries=0, **({} if http2 is None else {"http2": http2}))
        try:
            assert (await client.request("GET", "https://secure.test/x")).text == "ok"
        finally:
            await client.aclose()
        # What the connection offered through ALPN when its TLS handshake started.
        assert asked[-1] == offered
        assert [name for name, _, _ in wire.tls] == ["secure.test"]
        assert wire.dialled == [("93.184.216.34" if guard else "secure.test", 443)]


@pytest.mark.concurrency
@pytest.mark.security
class TestPinningConcurrency:
    async def test_a_pin_set_by_one_task_is_not_seen_by_another(self, wire: _Wire) -> None:
        transport = PinnedTransport(http2=False)
        a_pinned, b_pinned = asyncio.Event(), asyncio.Event()

        async def task_a() -> None:
            PinnedTransport.pinned.set(("a.test", "93.184.216.34"))
            a_pinned.set()
            await b_pinned.wait()
            await transport.connect_tcp("a.test", 80)
            with pytest.raises(httpcore.ConnectError, match=r"^b\.test was not vetted"):
                await transport.connect_tcp("b.test", 80)

        async def task_b() -> None:
            await a_pinned.wait()
            PinnedTransport.pinned.set(("b.test", "10.0.0.1"))
            b_pinned.set()

        PinnedTransport.pinned.set(None)
        await asyncio.gather(task_a(), task_b())
        assert wire.dialled == [("93.184.216.34", 80)]
        assert PinnedTransport.pinned.get() is None

    async def test_concurrent_guarded_fetches_each_reach_their_own_vetted_address(self, dns: _Dns, wire: _Wire) -> None:
        hosts = {f"h{index}.test": f"93.184.216.{index + 10}" for index in range(8)}
        for host, address in hosts.items():
            dns.table[host] = [address]
            wire.replies[address] = b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s" % (len(host), host.encode())
        client = ToolHttpClient("Fetch", ssrf_guard=True, retries=0)
        try:
            responses = await asyncio.gather(*[client.request("GET", f"http://{host}/x") for host in hosts])
        finally:
            await client.aclose()
        assert [response.text for response in responses] == list(hosts)
        assert sorted(wire.dialled) == sorted((address, 80) for address in hosts.values())


@pytest.mark.security
class TestTokenInPath:
    """A token carried by the URL path (bot and webhook URLs) reaches no message nor log."""

    @staticmethod
    def token(*, digits: bool) -> str:
        """A fresh 32-character secret of mixed case, with digits unless ``digits`` is False.

        It ends on a lower then an upper case letter, so it never reads as a camel-case word the rule keeps whole.
        """
        pool = string.ascii_letters + (string.digits if digits else "")
        return (
            "".join(secrets.choice(pool) for _ in range(30))
            + secrets.choice(string.ascii_lowercase)
            + secrets.choice(string.ascii_uppercase)
        )

    @pytest.fixture
    def logged(self) -> Any:
        records: list[str] = []
        handler = logging.Handler(level=logging.DEBUG)
        handler.emit = lambda record: records.append(record.getMessage())  # type: ignore[method-assign]
        sdk, level = logging.getLogger("digitalkin"), logging.getLogger("digitalkin").level
        sdk.addHandler(handler)
        sdk.setLevel(logging.DEBUG)
        yield records
        sdk.removeHandler(handler)
        sdk.setLevel(level)

    @pytest.mark.parametrize(
        ("answer", "around", "digits", "message"),
        [
            (
                httpx.Response(401, json={"ok": False}),
                ("/v1/123456789:", "/send"),
                True,
                'Demo POST /v1/123456789:<redacted>/send: HTTP 401 the credentials were refused. Server says: {"ok":false}',
            ),
            (
                httpx.ConnectError("refused"),
                ("/hooks/team42/", ""),
                True,
                "Demo POST /hooks/team42/<redacted>: connection failed (ConnectError)",
            ),
            (
                httpx.Response(200, text="<html>ok</html>"),
                ("/v1/123456789:", "/send"),
                True,
                "Demo POST /v1/123456789:<redacted>/send: answered a non-JSON body ('<html>ok</html>')",
            ),
            (
                httpx.Response(404),
                ("/hooks/team42/", ""),
                False,
                "Demo POST /hooks/team42/<redacted>: HTTP 404 not found",
            ),
        ],
        ids=["status", "transport", "non-json", "letters-only-secret"],
    )
    async def test_a_token_like_path_segment_is_masked(
        self,
        logged: list[str],
        answer: httpx.Response | Exception,
        around: tuple[str, str],
        digits: bool,
        message: str,
    ) -> None:
        token = self.token(digits=digits)
        path = around[0] + token + around[1]
        server = _Server(answer)
        with pytest.raises(ToolError) as exc:
            await server.client(retries=0).post_json(path, json={"text": "hi"})
        assert exc.value.message == message
        assert server.requests[0].url.path == path
        assert [record for record in logged if token in record] == []

    @pytest.mark.parametrize(
        "path",
        [
            "/v1/items/42",
            "/esearch.fcgi",
            "/v2/chat/completions",
            "/blog/how-to-make-a-great-pizza-at-home",
            "/x",
            # Tinybird pipes (tool-services-metrics), Google Ads methods (tool-ad-navigator), UUIDs and file names.
            "/v0/pipes/analytics_daily_users_v2.json",
            "/v25/customers/1234567890:generateKeywordForecastMetrics",
            "/files/550e8400-e29b-41d4-a716-446655440000",
            "/reports/Quarterly_Report_2024_Final_Version.pdf",
        ],
    )
    async def test_an_ordinary_path_is_named_whole(self, path: str) -> None:
        server = _Server(httpx.Response(404))
        with pytest.raises(ToolError) as exc:
            await server.client(retries=0).get_json(path)
        assert exc.value.message == f"Demo GET {path}: HTTP 404 not found"

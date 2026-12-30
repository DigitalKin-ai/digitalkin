"""HTTP client for tool modules: every failure becomes a ToolError the calling agent can act on."""

import asyncio
import email.utils
import http.cookiejar
import ipaddress
import math
import random
import re
import socket
import time
from collections.abc import Iterable
from contextvars import ContextVar
from datetime import UTC, datetime, timezone
from http import HTTPStatus
from typing import Any, ClassVar

import httpcore
import httpx

from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.logger import logger
from digitalkin.modules.tool_error import ToolError


class PinnedTransport(httpx.AsyncHTTPTransport, httpcore.AnyIOBackend):
    """Transport whose connections go to the address the SSRF guard vetted, keeping the hostname for Host and SNI.

    A DNS answer that changes between the check and the connection (rebinding) is never used: the connection opens
    to the pinned address, and a host with no pin is refused.
    """

    pinned: ClassVar[ContextVar[tuple[str, str] | None]] = ContextVar("tool_http_pinned", default=None)

    def __init__(self, *, http2: bool) -> None:
        """Initialize the connection pool on this backend, with httpx's default limits.

        Args:
            http2: Negotiate HTTP/2 with servers that offer it.
        """
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=httpx.create_ssl_context(),
            max_connections=100,
            max_keepalive_connections=20,
            keepalive_expiry=5.0,
            http2=http2,
            network_backend=self,
        )

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # ruff: ignore[async-function-with-timeout] - httpcore's backend signature
        local_address: str | None = None,
        socket_options: Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        """Open a TCP connection to the address vetted for ``host``.

        Args:
            host: The hostname httpcore connects for.
            port: The port.
            timeout: Connect timeout.
            local_address: Local address to bind.
            socket_options: Socket options.

        Returns:
            The connected stream.

        Raises:
            httpcore.ConnectError: ``host`` was not vetted by the SSRF guard.
        """
        pinned = self.pinned.get()
        if pinned is None or pinned[0] != host:
            msg = f"{host} was not vetted by the SSRF guard"
            raise httpcore.ConnectError(msg)
        # TODO(validate): TOOL-HTTP-DNS-PIN guarded fetches connect to the vetted IP, TLS still verifies the hostname
        logger.debug("[VALIDATE TOOL-HTTP-DNS-PIN] %s:%d connects to the vetted %s", host, port, pinned[1])
        return await super().connect_tcp(pinned[1], port, timeout, local_address, socket_options)


class ToolHttpClient:
    """Pooled ``httpx.AsyncClient`` with retries, a streamed size cap, an optional SSRF guard and typed failures.

    A 429, a 502/503/504 and a transport error or timeout are resent with backoff (``Retry-After`` first); 5xx and
    transport errors only for idempotent methods. A body over ``max_bytes`` stops the download. Every failure is a
    ``ToolError`` naming the method and path, never the query string nor a token-like run of a path. Create one per
    module and ``aclose`` it in ``cleanup``.
    """

    NEUTRAL_HEADERS: ClassVar[frozenset[str]] = frozenset({
        "accept",
        "accept-encoding",
        "accept-language",
        "user-agent",
        "content-type",
        "content-length",
        "host",
    })

    def __init__(  # ruff: ignore[too-many-arguments]  # keyword-only client options
        self,
        name: str,
        *,
        base_url: str = "",
        headers: dict[str, str] | None = None,
        timeout_s: float = 30.0,
        max_bytes: int = 10_000_000,
        retries: int = 2,
        max_retry_wait_s: float = 30.0,
        ssrf_guard: bool = False,
        max_redirects: int = 5,
        http2: bool = True,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        """Initialize the client.

        Args:
            name: The service named in messages and logs (``"PubMed"``).
            base_url: Prefix of relative request URLs.
            headers: Headers sent on every request to the ``base_url`` origin, or without a ``base_url`` host to the
                origin of the URL called (credentials belong here, not in the query string); a hop to another origin
                carries only the neutral ones and its own.
            timeout_s: Default timeout of one attempt.
            max_bytes: Largest response body read, counted on the wire (``Accept-Encoding: identity`` is asked).
            retries: Resends after the first attempt.
            max_retry_wait_s: Longest wait before a resend; a longer ``Retry-After`` is not waited for.
            ssrf_guard: Refuse hosts that resolve to private, loopback, link-local or reserved addresses, on every
                redirect hop, and connect to the vetted address. Set it when the URL comes from the user or the model.
            max_redirects: Redirects followed before the request fails. Every hop is checked against the
                home origin for ``headers``; a request's own headers keep only the neutral ones from its
                first change of origin. A 307/308 hop resends the body, as HTTP requires; a hop switched to GET drops
                the body and every ``Content-*`` header.
            http2: Negotiate HTTP/2 with servers that offer it.
            transport: Transport override, for tests.
        """
        self.name = name
        self.max_bytes = max_bytes
        self.retries = retries
        self.max_retry_wait_s = max_retry_wait_s
        self.ssrf_guard = ssrf_guard
        self.max_redirects = max_redirects
        # TODO(validate): TOOL-HTTP-RAW-SIZE servers answer identity bodies; no tool sees the encoded-body refusal
        # TODO(validate): TOOL-HTTP-NO-COOKIES a shared client never sends one task's cookies on another task's call
        self._client = httpx.AsyncClient(
            base_url=base_url,
            headers={**(headers or {}), "Accept-Encoding": "identity"},
            cookies=http.cookiejar.CookieJar(policy=http.cookiejar.DefaultCookiePolicy(allowed_domains=[])),
            timeout=timeout_s,
            follow_redirects=False,
            http2=http2,
            transport=PinnedTransport(http2=http2) if transport is None and ssrf_guard else transport,
            trust_env=not ssrf_guard,
        )

    async def aclose(self) -> None:
        """Close the connection pool."""
        await self._client.aclose()

    async def get_json(self, url: str, **kwargs: Any) -> Any:
        """GET ``url`` and decode its JSON body.

        Args:
            url: Absolute URL, or a path under ``base_url``.
            **kwargs: Passed to :meth:`request`.

        Returns:
            The decoded JSON.
        """
        return self.json_of(await self.request("GET", url, **kwargs))

    async def post_json(self, url: str, **kwargs: Any) -> Any:
        """POST to ``url`` and decode its JSON body.

        Args:
            url: Absolute URL, or a path under ``base_url``.
            **kwargs: Passed to :meth:`request`.

        Returns:
            The decoded JSON.
        """
        return self.json_of(await self.request("POST", url, **kwargs))

    def json_of(self, response: httpx.Response) -> Any:
        """Decode a response body as JSON.

        Args:
            response: A response returned by :meth:`request`.

        Returns:
            The decoded JSON.

        Raises:
            ToolError: The body is not JSON (retryable: a proxy or an outage page answered).
        """
        try:
            return response.json()
        except ValueError:
            msg = f"{self._where(response.request.method, response.request.url)}: answered a non-JSON body"
            # TODO(validate): TOOL-ERROR-REDACT a quoted non-JSON body carries no credential (ToolError.redact logs it)
            msg_0 = f"{msg} ({ToolError.redact(response.text[:200])!r})"
            raise ToolError(msg_0, retryable=True) from None

    async def request(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,
        data: Any = None,
        files: Any = None,
        headers: dict[str, str] | None = None,
        timeout_s: float | None = None,
    ) -> httpx.Response:
        """Send a request with retries and return the successful response, body read.

        Args:
            method: HTTP method.
            url: Absolute URL, or a path under ``base_url``.
            params: Query parameters.
            json: JSON body.
            data: Form body.
            files: Multipart files.
            headers: Extra headers for this request.
            timeout_s: Timeout of each attempt, instead of the client's.

        Returns:
            The 2xx response, its body read (at most ``max_bytes``).

        Raises:
            ToolError: On a non-2xx answer, a timeout, a transport error, a body over ``max_bytes`` or a refused host.
        """
        method = method.upper()
        idempotent = method in {"GET", "HEAD", "OPTIONS", "PUT", "DELETE"}
        attempt = 0
        while True:
            started = time.perf_counter()
            try:
                response = await self._send(method, url, params, json, data, files, headers, timeout_s)
            except (httpx.RequestError, httpx.InvalidURL) as exc:
                failure = self._transport_failure(method, url, exc, timeout_s)
                if failure.retryable and attempt < self.retries and idempotent:
                    attempt += 1
                    await self._wait(attempt, None, failure.message)
                    continue
                raise failure from None
            elapsed_ms = (time.perf_counter() - started) * 1000
            logger.debug(
                "%s -> %d in %.0f ms (attempt %d)",
                self._where(method, response.request.url),
                response.status_code,
                elapsed_ms,
                attempt + 1,
                extra=RequestContext.current(),
            )
            if response.is_success:
                return response
            status = response.status_code
            if attempt < self.retries and (
                status == HTTPStatus.TOO_MANY_REQUESTS or (idempotent and status in {502, 503, 504})
            ):
                retry_after = self.retry_after(response)
                if retry_after is None or retry_after <= self.max_retry_wait_s:
                    attempt += 1
                    await self._wait(attempt, retry_after, f"HTTP {status}")
                    continue
            raise self.status_failure(response)

    async def _send(  # One loop per hop # ruff: ignore[complex-structure, too-many-branches, too-many-locals]
        self,
        method: str,
        url: str,
        params: dict[str, Any] | None,
        json: Any,
        data: Any,
        files: Any,
        headers: dict[str, str] | None,
        timeout_s: float | None,
    ) -> httpx.Response:
        """Send one attempt, following redirects through the SSRF guard when it is on, and read the body.

        Returns:
            The final response with its body read.

        Raises:
            ToolError: A refused host, too many redirects, or a body over ``max_bytes``.
        """
        timeout = self._client.timeout if timeout_s is None else httpx.Timeout(timeout_s)
        request = self._client.build_request(
            method, url, params=params, json=json, data=data, files=files, headers=headers, timeout=timeout
        )
        request.headers["Accept-Encoding"] = "identity"
        origin = (request.url.scheme, request.url.host, request.url.port)
        base = self._client.base_url
        # Without a base_url host, the client's headers belong to the origin the caller asked for.
        home = (base.scheme, base.host, base.port) if base.host else origin
        bodiless = False
        for _ in range(self.max_redirects + 1):
            if (request.url.scheme, request.url.host, request.url.port) != home:
                # Every hop off the home origin, a redirect back to a foreign origin included, loses the client's
                # credentials: build_request merged them in again.
                keep = self.NEUTRAL_HEADERS | {name.lower() for name in headers or {}}
                dropped = [name for name in self._client.headers if name.lower() not in keep]
                for name in dropped:
                    del request.headers[name]
                if dropped:
                    # TODO(validate): TOOL-HTTP-BASE-ORIGIN no hop off the home origin carries client credentials
                    logger.info(
                        "[VALIDATE TOOL-HTTP-BASE-ORIGIN] %s: %s is not the home origin: dropped headers %s",
                        self.name,
                        request.url.host,
                        dropped,
                        extra=RequestContext.current(),
                    )
            if bodiless:
                # A hop switched to GET sends no body, so no header describing one, the caller's or the client's.
                described = [name for name in request.headers if name.lower().startswith("content-")]
                for name in described:
                    del request.headers[name]
                if described:
                    # TODO(validate): TOOL-HTTP-REDIRECT-GET a hop switched to GET carries no Content-* header
                    logger.info(
                        "[VALIDATE TOOL-HTTP-REDIRECT-GET] %s: hop to %s switched to GET: dropped headers %s",
                        self.name,
                        request.url.host,
                        described,
                        extra=RequestContext.current(),
                    )
            if self.ssrf_guard:
                PinnedTransport.pinned.set((request.url.raw_host.decode("ascii"), await self._check_host(request.url)))
            response = await self._client.send(request, stream=True)
            if "set-cookie" in response.headers:
                logger.debug(
                    "[VALIDATE TOOL-HTTP-NO-COOKIES] %s: Set-Cookie from %s not stored",
                    self.name,
                    request.url.host,
                    extra=RequestContext.current(),
                )
            if not response.has_redirect_location:
                if response.is_redirect:
                    # TODO(validate): TOOL-HTTP-3XX-NO-LOCATION a 3xx that is no redirect is a ToolError, not a KeyError
                    logger.info(
                        "[VALIDATE TOOL-HTTP-3XX-NO-LOCATION] %s: HTTP %d from %s is no redirect to follow",
                        self.name,
                        response.status_code,
                        request.url.host,
                        extra=RequestContext.current(),
                    )
                return await self._read(response)
            await response.aclose()
            if (response.status_code == HTTPStatus.SEE_OTHER and method != "HEAD") or (
                response.status_code in {301, 302} and method == "POST"
            ):
                method, json, data, files, bodiless = "GET", None, None, None, True
            target = request.url.join(response.headers["location"])
            if headers and (target.scheme, target.host, target.port) != origin:
                # The caller's headers were meant for the first origin: from the first hop away only the neutral
                # ones stay, as for the client's.
                dropped = sorted(name for name in headers if name.lower() not in self.NEUTRAL_HEADERS)
                if dropped:
                    # TODO(validate): TOOL-HTTP-REDIRECT-STRIP cross-origin hops keep only the caller's neutral headers
                    logger.info(
                        "[VALIDATE TOOL-HTTP-REDIRECT-STRIP] %s: HTTP %d to %s, another origin: dropped headers %s",
                        self.name,
                        response.status_code,
                        target.host,
                        dropped,
                        extra=RequestContext.current(),
                    )
                    headers = {name: value for name, value in headers.items() if name.lower() in self.NEUTRAL_HEADERS}
            request = self._client.build_request(
                method, target, json=json, data=data, files=files, headers=headers, timeout=timeout
            )
            request.headers["Accept-Encoding"] = "identity"
        msg = f"{self._where(method, request.url)}: more than {self.max_redirects} redirects"
        raise ToolError(msg, retryable=False)

    async def _read(self, response: httpx.Response) -> httpx.Response:
        """Read a streamed body, stopping past ``max_bytes``.

        Returns:
            A response holding the whole body.

        Raises:
            ToolError: The body is larger than ``max_bytes``, or encoded although identity was asked (not retryable:
                the same call answers the same body).
        """
        where = self._where(response.request.method, response.request.url)
        if response.request.method == "HEAD" or response.status_code in {204, 304}:
            await response.aclose()
            return httpx.Response(response.status_code, headers=response.headers, request=response.request)
        encoding = (response.headers.get("content-encoding") or "identity").lower()
        failed = not response.is_success
        limit = min(self.max_bytes, 65_536) if failed else self.max_bytes
        try:
            length = response.headers.get("content-length", "0")
            declared = int(length) if length.isdigit() else 0
            chunks: list[bytes] = []
            size = declared if declared > limit and not failed else 0
            if not size and response.is_stream_consumed:
                chunks.append(response.content[:limit])
                size = len(response.content)
            elif not size and encoding == "identity":
                async for chunk in response.aiter_raw():
                    size += len(chunk)
                    chunks.append(chunk)
                    if size > limit:
                        break
        finally:
            await response.aclose()
        if failed:
            # The status decides a failure: a large or encoded error body is cut, never refused.
            headers = response.headers.copy()
            for name in ("content-encoding", "content-length"):
                headers.pop(name, None)
            body = b"".join(chunks)[:limit] if encoding == "identity" else b""
            return httpx.Response(response.status_code, headers=headers, content=body, request=response.request)
        if size > self.max_bytes:
            msg = f"{where}: the answer is larger than {self.max_bytes} bytes; narrow the request"
            raise ToolError(msg, retryable=False)
        if encoding != "identity":
            logger.warning(
                "[VALIDATE TOOL-HTTP-RAW-SIZE] %s answered a %s body to Accept-Encoding: identity",
                where,
                encoding,
                extra=RequestContext.current(),
            )
            msg = f"{where}: the server answered a {encoding}-encoded body, which is not decoded"
            raise ToolError(msg, retryable=False)
        return httpx.Response(
            response.status_code, headers=response.headers, content=b"".join(chunks), request=response.request
        )

    async def _check_host(self, url: httpx.URL) -> str:
        """Refuse a URL whose host resolves to a non-public address, including one embedded in an IPv6 address.

        Returns:
            The first resolved address, which the connection is pinned to.

        Raises:
            ToolError: The scheme is not http(s), the host cannot be encoded or does not resolve, or it resolves to a
            non-public address.
        """
        if url.scheme not in {"http", "https"} or not url.host:
            msg = f"{self.name}: only http and https URLs with a host are fetched"
            raise ToolError(msg, retryable=False)
        try:
            infos = await asyncio.get_running_loop().getaddrinfo(url.host, url.port, type=socket.SOCK_STREAM)
        except socket.gaierror:
            msg = f"{self.name}: the host {url.host} does not resolve"
            raise ToolError(msg, retryable=False) from None
        except UnicodeError:
            # TODO(validate): TOOL-HTTP-UNENCODABLE-HOST a host with an empty or over-long label is a ToolError
            logger.warning(
                "[VALIDATE TOOL-HTTP-UNENCODABLE-HOST] %s: refused %r, which the resolver cannot encode",
                self.name,
                url.host,
                extra=RequestContext.current(),
            )
            msg = f"{self.name}: the host {url.host} cannot be encoded for DNS and is not fetched"
            raise ToolError(msg, retryable=False) from None
        for info in infos:
            address = ipaddress.ip_address(info[4][0])
            embedded = None
            if isinstance(address, ipaddress.IPv6Address):
                embedded = address.ipv4_mapped or address.sixtofour
                if embedded is None and address.packed[:12] in {bytes(12), b"\x00d\xff\x9b" + bytes(8)}:
                    embedded = ipaddress.IPv4Address(address.packed[12:])
            if (
                not address.is_global
                or address.is_multicast
                or (embedded is not None and (not embedded.is_global or embedded.is_multicast))
            ):
                # TODO(validate): TOOL-HTTP-EMBEDDED-IPV4 NAT64 / IPv4-compatible / mapped hosts to private IPv4 refused
                logger.warning(
                    "[VALIDATE TOOL-HTTP-EMBEDDED-IPV4] %s: refused %s, which resolves to %s (embedded IPv4 %s)",
                    self.name,
                    url.host,
                    address,
                    embedded,
                    extra=RequestContext.current(),
                )
                msg = f"{self.name}: the host {url.host} is not a public address and is not fetched"
                raise ToolError(msg, retryable=False)
        return str(infos[0][4][0])

    def _where(self, method: str, url: httpx.URL) -> str:
        """Name a request in messages and logs by the service, the method and the path, never the query string.

        A token in a path (a Telegram bot, a Slack or Discord webhook) would otherwise reach the model, the caller
        and the logs. A run of 20 letters and digits or more, without separator, is masked when it mixes upper and
        lower case or letters and digits, unless it reads as a camel-case name (``generateKeywordForecastMetrics``).
        Names cut by ``_``, ``.`` or ``-`` (file names, UUIDs) stay whole.

        Args:
            method: The HTTP method.
            url: The request URL.

        Returns:
            ``<name> <METHOD> <path>``.
        """
        path = re.sub(
            r"(?<![A-Za-z0-9])(?![A-Z]?[a-z]+(?:[A-Z][a-z]+)*\d*(?![A-Za-z0-9]))(?=[A-Za-z0-9]{20})"
            r"(?:(?=[A-Za-z0-9]*?[a-z])(?=[A-Za-z0-9]*?[A-Z])|(?=[A-Za-z0-9]*?[A-Za-z])(?=[A-Za-z0-9]*?\d))[A-Za-z0-9]+",
            "<redacted>",
            url.path,
        )
        if path != url.path:
            # TODO(validate): TOOL-HTTP-PATH-TOKEN a token in a URL path reaches no message, failure or log
            # TODO(validate): TOOL-HTTP-PATH-TOKEN-SHAPE an all-letter mixed-case token is masked while file names,
            # UUIDs and camel-case method names stay whole
            logger.debug(
                "[VALIDATE TOOL-HTTP-PATH-TOKEN] [VALIDATE TOOL-HTTP-PATH-TOKEN-SHAPE] %s: token-like path run masked",
                self.name,
            )
        return f"{self.name} {method} {path}"

    async def _wait(self, attempt: int, retry_after: float | None, reason: str) -> None:
        """Sleep before a resend: ``Retry-After`` or exponential backoff plus jitter, at most ``max_retry_wait_s``."""
        delay = retry_after if retry_after is not None else 0.5 * 2**attempt
        delay = min(self.max_retry_wait_s, delay + random.uniform(0, 0.25))  # ruff: ignore[suspicious-non-cryptographic-random-usage]  # jitter only
        # TODO(validate): TOOL-HTTP-WAIT-CAP no resend waits longer than max_retry_wait_s, jitter included
        logger.warning(
            "[VALIDATE TOOL-HTTP-WAIT-CAP] %s: %s, resend %d/%d in %.2f s (max_retry_wait_s %.1f)",
            self.name,
            reason,
            attempt,
            self.retries,
            delay,
            self.max_retry_wait_s,
            extra=RequestContext.current(),
        )
        await asyncio.sleep(delay)

    @staticmethod
    def retry_after(response: httpx.Response) -> float | None:
        """Seconds the server asks to wait: ``Retry-After``, else ``RateLimit-Reset`` or ``X-RateLimit-Reset-In``.

        Args:
            response: The failed response.

        Returns:
            The delay in seconds (an HTTP-date is counted from now), at most a day, or None when no header carries a
            number or a date.
        """
        headers = response.headers
        value = headers.get("retry-after") or headers.get("ratelimit-reset") or headers.get("x-ratelimit-reset-in")
        if value is None:
            return None
        try:
            seconds = float(value)
        except ValueError:
            try:
                when = email.utils.parsedate_to_datetime(value)
            except (TypeError, ValueError):
                return None
            # TODO(validate): TOOL-HTTP-RETRY-AFTER-DATE HTTP-date Retry-After values are waited for
            seconds = (when.replace(tzinfo=when.tzinfo or UTC) - datetime.now(UTC)).total_seconds()
            logger.debug("[VALIDATE TOOL-HTTP-RETRY-AFTER-DATE] Retry-After %r is %.1f s from now", value, seconds)
        return None if math.isnan(seconds) else min(max(0.0, seconds), 86_400.0)

    def status_failure(self, response: httpx.Response) -> ToolError:
        """Turn a non-2xx answer into a ToolError; override it to add service-specific guidance.

        Args:
            response: The final non-2xx response, body read.

        Returns:
            The error: 408, 425, 429 and 5xx are retryable, every other status is not.
        """
        status = response.status_code
        where = self._where(response.request.method, response.request.url)
        reason = {
            401: "the credentials were refused",
            403: "access is forbidden",
            404: "not found",
            429: "rate limit reached",
        }.get(status, response.reason_phrase or "error")
        body = ToolError.redact(response.text[:300].strip())
        retry_after = self.retry_after(response)
        message = f"{where}: HTTP {status} {reason}"
        if body:
            message += f". Server says: {body}"
        if retry_after is not None:
            message += f". Retry after {retry_after:.0f} s"
        retryable = status in {408, 425, 429} or status >= HTTPStatus.INTERNAL_SERVER_ERROR
        (logger.warning if retryable else logger.info)("%s", message, extra=RequestContext.current())
        return ToolError(message, retryable=retryable)

    def _transport_failure(self, method: str, url: str, exc: Exception, timeout_s: float | None) -> ToolError:
        """Turn an httpx request error into a ToolError.

        Returns:
            The error, naming the path and the timeout, never the query string: retryable for a timeout or a network
            failure, not for an invalid URL, an unsupported scheme, a malformed request, an undecodable body or a
            redirect loop.
        """
        try:
            where = self._where(method, self._client.build_request(method, url).url)
        except httpx.InvalidURL:
            where = f"{self.name} {method} <invalid URL>"
        retryable = not isinstance(
            exc,
            httpx.TooManyRedirects
            | httpx.InvalidURL
            | httpx.DecodingError
            | httpx.UnsupportedProtocol
            | httpx.LocalProtocolError,
        )
        if isinstance(exc, httpx.TimeoutException):
            seconds = timeout_s if timeout_s is not None else self._client.timeout.read
            message = f"{where}: no answer within {seconds} s"
        elif retryable:
            message = f"{where}: connection failed ({type(exc).__name__})"
        else:
            message = f"{where}: the request cannot succeed ({type(exc).__name__})"
        # TODO(validate): TOOL-HTTP-REQUEST-ERROR-MAP every httpx error is a ToolError, permanent ones not resent
        logger.warning("[VALIDATE TOOL-HTTP-REQUEST-ERROR-MAP] %s", message, extra=RequestContext.current())
        return ToolError(message, retryable=retryable)

"""ToolError: the message a trigger raises for the calling agent, and its redaction."""

import asyncio
import traceback
from typing import Annotated

import httpx
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import BaseModel, StringConstraints, ValidationError
from redis.exceptions import ResponseError

from digitalkin.grpc_servers.exceptions import OperationRefusedError
from digitalkin.modules import ToolError
from digitalkin.services.communication.exceptions import ToolCallError

pytestmark = [pytest.mark.comp_modules]


@pytest.mark.security
class TestRedact:
    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            (
                "Client error '429' for url 'https://serpapi.com/search?engine=baidu&api_key=K1'",
                "Client error '429' for url 'https://serpapi.com/search?<redacted>'",
            ),
            (
                "GET https://eutils.ncbi.nlm.nih.gov/efetch.fcgi?db=pubmed&api_key=K2 failed",
                "GET https://eutils.ncbi.nlm.nih.gov/efetch.fcgi?<redacted> failed",
            ),
            ("ftp://h/x?key=1 unreachable", "ftp://h/x?<redacted> unreachable"),
            ("wss://h/x?token=1 closed", "wss://h/x?<redacted> closed"),
            ("see https://h/p?a=1#frag", "see https://h/p?<redacted>#frag"),
            (
                "url='https://h/p?token=1' and \"https://h2/q?x=2\"",
                "url='https://h/p?<redacted>' and \"https://h2/q?<redacted>\"",
            ),
            ("https://h/cb#access_token=abc", "https://h/cb#access_token=<redacted>"),
            ("timeout after 30 s on https://api.x/v1/items", "timeout after 30 s on https://api.x/v1/items"),
        ],
    )
    def test_masks_the_query_string_of_a_url_of_any_scheme(self, text: str, expected: str) -> None:
        assert ToolError.redact(text) == expected

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("https://user:pass@host/p", "https://<redacted>@host/p"),
            ("https://user@host/p", "https://<redacted>@host/p"),
            ("redis://default:s3cr3t@cache:6379/0 refused", "redis://<redacted>@cache:6379/0 refused"),
            ("postgres://u:p%40ss@db/x", "postgres://<redacted>@db/x"),
            ("https://u:p@h/x?a=1 bad", "https://<redacted>@h/x?<redacted> bad"),
            ("mailto:a@b.c rejected", "mailto:a@b.c rejected"),
            # An "@" after the host is part of the path, not the end of the userinfo.
            ("GET https://api.x/users/bob@example.com failed", "GET https://api.x/users/bob@example.com failed"),
            ("https://u:p@h/users/bob@example.com", "https://<redacted>@h/users/bob@example.com"),
            ("https://h/a/b@c?x=1 bad", "https://h/a/b@c?<redacted> bad"),
            ("https://h?next=u:p@other/x", "https://h?<redacted>"),
            ("https://h#u:p@frag", "https://h#u:p@frag"),
        ],
    )
    def test_masks_url_userinfo(self, text: str, expected: str) -> None:
        assert ToolError.redact(text) == expected

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            (
                "postgres://app:p@ssw0rd@db.internal:5432/app refused",
                "postgres://<redacted>@db.internal:5432/app refused",
            ),
            ("https://user:a@b@host/p", "https://<redacted>@host/p"),
        ],
    )
    def test_masks_the_whole_userinfo_up_to_the_last_at_sign(self, text: str, expected: str) -> None:
        assert ToolError.redact(text) == expected

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("bad credentials api_key=K3 for tenant", "bad credentials api_key=<redacted> for tenant"),
            ("password: K6", "password: <redacted>"),
            ("password = hunter2", "password = <redacted>"),
            # Aligned or pretty-printed text puts any run of blanks around the separator.
            ("api_key  =  K1 next", "api_key  =  <redacted> next"),
            ("password:\t\tK6", "password:\t\t<redacted>"),
            ('{"token" :  "K"}', '{"token" :  "<redacted>"}'),
            ("PASSWORD=K", "PASSWORD=<redacted>"),
            ("passwd=abc", "passwd=<redacted>"),
            ("apikey=abc", "apikey=<redacted>"),
            ("auth_token=abc", "auth_token=<redacted>"),
            ("accessToken=abc", "accessToken=<redacted>"),
            ("clientSecret=abc", "clientSecret=<redacted>"),
            ("x-api-key: K1", "x-api-key: <redacted>"),
            ("X-Goog-Api-Key: K", "X-Goog-Api-Key: <redacted>"),
            ("ACCESS-TOKEN: abc", "ACCESS-TOKEN: <redacted>"),
            ("x_api_key=K api-key: K2", "x_api_key=<redacted> api-key: <redacted>"),
            (
                "client_secret=xyz&grant_type=client_credentials",
                "client_secret=<redacted>&grant_type=client_credentials",
            ),
            ("token=abc, next", "token=<redacted>, next"),
            ("password=hunter2; retrying in 5 s", "password=<redacted>; retrying in 5 s"),
            ("api_key=K1;token=K2;mode=fast", "api_key=<redacted>;token=<redacted>;mode=fast"),
            (
                "user=bob api_key=K1 then token=K2 and password: K3 at step=4",
                "user=bob api_key=<redacted> then token=<redacted> and password: <redacted> at step=4",
            ),
            ('{"access_token": "K5", "n": 1}', '{"access_token": "<redacted>", "n": 1}'),
            ('{"n": 1, "access_token":"t1","x":1}', '{"n": 1, "access_token":"<redacted>","x":1}'),
            ('{"refresh_token": "abc123"}', '{"refresh_token": "<redacted>"}'),
            ('{"id_token":"eyJ"}', '{"id_token":"<redacted>"}'),
            ('{"session_token": "s1"}', '{"session_token": "<redacted>"}'),
            ('"apiKey":"K"', '"apiKey":"<redacted>"'),
            ('{"password": "two words", "user": "bob"}', '{"password": "<redacted>", "user": "bob"}'),
            ('{"private_key": "-----BEGIN\\n\\"k\\"-----"}', '{"private_key": "<redacted>"}'),
            ('{"secret": "a\\"b", "n": 1}', '{"secret": "<redacted>", "n": 1}'),
        ],
    )
    def test_masks_the_value_of_a_key_ending_with_a_credential_word(self, text: str, expected: str) -> None:
        assert ToolError.redact(text) == expected

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("{'Authorization': 'Bearer K4'}", "{'Authorization': '<redacted>'}"),
            ("{'Authorization': 'Token K7'}", "{'Authorization': '<redacted>'}"),
            ("headers={'authorization': 'bearer abc123'}", "headers={'authorization': '<redacted>'}"),
            ("401 for headers {Authorization: Basic dXNlcjpwYXNz}", "401 for headers {Authorization: <redacted>}"),
            ("authorization=negotiate K8 rejected", "authorization=<redacted> rejected"),
            ("Authorization: Bearer abc.def", "Authorization: <redacted>"),
            ("Authorization: Bearer\tabc.def", "Authorization: <redacted>"),
            ("Authorization: Digest username=bob", "Authorization: <redacted>"),
            ("Authorization: AWS4-HMAC-SHA256 Credential=K/2026", "Authorization: <redacted>"),
            ("proxy-authorization: Custom K9", "proxy-authorization: <redacted>"),
            ("Authorization: Basic abc\nX-Other: 1", "Authorization: <redacted>\nX-Other: 1"),
            ("rejected Bearer abc.def-ghi", "rejected Bearer <redacted>"),
            ("Bearer abc== next", "Bearer <redacted> next"),
            ("rejected Bearer\tabc.def", "rejected Bearer <redacted>"),
            ("rejected Bearer  abc.def next", "rejected Bearer <redacted> next"),
            ("Cookie: session=abcd; theme=dark", "Cookie: <redacted>"),
            ("Cookie: a=b; c=d\nNext: line", "Cookie: <redacted>\nNext: line"),
            ("Set-Cookie: sid=x; Path=/; Expires=Wed, 21 Oct 2026", "Set-Cookie: <redacted>"),
            ("{'Cookie': 'a=b; c=d'}", "{'Cookie': '<redacted>'}"),
        ],
    )
    def test_masks_authorization_of_any_scheme_bearer_tokens_and_whole_cookies(self, text: str, expected: str) -> None:
        assert ToolError.redact(text) == expected

    @pytest.mark.regression
    @pytest.mark.parametrize(
        ("text", "secret"),
        [
            ("Authorization: [Bearer S3CR3T.a-b]", "S3CR3T"),
            ("Authorization:[Bearer S3CR3T]", "S3CR3T"),
            ("{'Authorization': ['Basic dXNlcjpwYXNz']}", "dXNlcjpwYXNz"),
            ('{"authorization": ["Token S3CR3T"]}', "S3CR3T"),
            ('{"api_key": ["K1SECRET", "K2SECRET"]}', "K2SECRET"),
            ('{"Set-Cookie": ["sid=S1SECRET", "csrf=S2SECRET"]}', "S2SECRET"),
            ("rejected bearer eyJhbGci.eyJzdWIi.sig-1", "eyJhbGci"),
            ("rejected BEARER eyJhbGci.eyJzdWIi.sig-1", "eyJhbGci"),
        ],
    )
    def test_masks_list_valued_credentials_and_bearer_in_any_case(self, text: str, secret: str) -> None:
        assert secret not in ToolError.redact(text)

    @pytest.mark.parametrize(
        ("text", "secret"),
        [
            ('{"token": {"value": "S3CR3T", "ttl": 60}}', "S3CR3T"),
            ("{'secret': {'id': 1, 'value': 'S3CR3T'}}", "S3CR3T"),
            ('{"password": {"current": "S3CR3T"}}', "S3CR3T"),
            ('{"api_key": {"live": "S3CR3T", "test": "T3ST"}}', "T3ST"),
        ],
    )
    def test_masks_a_credential_nested_in_an_object_value(self, text: str, secret: str) -> None:
        assert secret not in ToolError.redact(text)

    @pytest.mark.parametrize(
        ("text", "secret"),
        [
            (
                "private_key='-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBg\n-----END PRIVATE KEY-----' rejected",
                "MIIEvQIBADANBg",
            ),
            ('client_secret: "line1\nS3CR3T-line2"', "S3CR3T"),
            ("password='abc\r\nS3CR3T'", "S3CR3T"),
        ],
    )
    def test_masks_a_quoted_credential_that_spans_lines(self, text: str, secret: str) -> None:
        assert secret not in ToolError.redact(text)

    @pytest.mark.regression
    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            # grpc.aio.Metadata and httpx header items print as ('name', 'value') pairs.
            (
                "Metadata((('x-api-key', 'sk-S3CR3T'), ('authorization', 'Basic dXNlcjpwYXNz')))",
                "Metadata((('x-api-key', '<redacted>'), ('authorization', '<redacted>')))",
            ),
            ("metadata (('x-api-key', 'sk-abc\\n'),) refused", "metadata (('x-api-key', '<redacted>'),) refused"),
            ("[('authorization', 'Bearer x1')]", "[('authorization', '<redacted>')]"),
            ("key='x-api-key' value='sk-abc\\n'", "key='x-api-key' value='<redacted>'"),
            ("_Metadatum(key='x-api-key', value='sk-abc')", "_Metadatum(key='x-api-key', value='<redacted>')"),
            ("aws_secret_access_key=AKIAS3CR3T", "aws_secret_access_key=<redacted>"),
            ("access_key=S3CR3T next", "access_key=<redacted> next"),
            ("{'secret_key': 'S3CR3T'}", "{'secret_key': '<redacted>'}"),
            ("Ocp-Apim-Subscription-Key: S3CR3T", "Ocp-Apim-Subscription-Key: <redacted>"),
            ("passphrase=S3CR3T", "passphrase=<redacted>"),
            ('{"credentials": "S3CR3T"}', '{"credentials": "<redacted>"}'),
            ("X-Auth: S3CR3T", "X-Auth: <redacted>"),
            ("API key: sk-S3CR3T", "API key: <redacted>"),
        ],
    )
    def test_masks_header_pairs_reprs_and_more_credential_names(self, text: str, expected: str) -> None:
        assert ToolError.redact(text) == expected

    @pytest.mark.regression
    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            (
                repr(httpx.Headers({"Authorization": "Basic dXNlcjpwYXNz", "X-Api-Key": "sk-live-S3CR3T"}).raw),
                "[(b'Authorization', b'<redacted>'), (b'X-Api-Key', b'<redacted>')]",
            ),
            (
                "private key: -----BEGIN RSA PRIVATE KEY-----\nMIIES3CR3T\n-----END RSA PRIVATE KEY----- rejected",
                "private key: <redacted> rejected",
            ),
            ("private_key=-----BEGIN PRIVATE KEY-----\nMIIES3CR3T cut at 300", "private_key=<redacted>"),
            # After a bare auth key, a token-like word is masked: a digit, an upper-case letter past the first.
            ("X-Auth: YTpiS3CR3T", "X-Auth: <redacted>"),
            ("auth: Basic dXNlcjpwYXNz", "auth: <redacted>"),
            ("Authorization: Basic abc", "Authorization: <redacted>"),
        ],
        ids=["httpx-headers-raw", "pem-block", "pem-cut", "x-auth-token", "auth-basic", "authorization-any"],
    )
    def test_masks_bytes_header_items_a_keyed_pem_block_and_token_like_auth(self, text: str, expected: str) -> None:
        assert ToolError.redact(text) == expected

    @pytest.mark.regression
    def test_masks_the_input_value_of_a_pydantic_validation_error(self) -> None:
        class Secrets(BaseModel):
            api_key: Annotated[str, StringConstraints(min_length=40)]

        with pytest.raises(ValidationError) as caught:
            Secrets(api_key="sk-live-S3CR3T")
        redacted = ToolError.redact(f"{type(caught.value).__name__}: {caught.value}")
        assert "S3CR3T" not in redacted
        assert "input_value='<redacted>'" in redacted
        assert "api_key\n  String should have at least 40 characters" in redacted

    @pytest.mark.parametrize(
        "text",
        [
            "tokenizer: failed to load vocabulary",
            "the secretary: Bob signed the passwordless form",
            "max_tokens=100 exceeded, token_type=bearer",
            "secrets manager unreachable, check the api key setup",
            "cookies=3 authorizations=2 passwords: weak",
            "HTTP 404 not found. Server says: no item 12 in /v1/items",
            "bad credentials for tenant acme",
            "Invalid API key provided, the access key expired",
            "passphrase too short; OAuth flow failed",
            "author: Bob, keyboard: us",
            "missing fields ['token', 'secret'] at loc ('body', 'api_key')",
            # A short word after Bearer is prose: the scheme named, not a token.
            "Bearer token expired, Bearer realm required",
            # A prose word after a bare auth key is no token.
            "auth: timeout after 30 s",
            "Header auth: Bearer realm",
            "OAuth: the provider is down",
            "Error during auth: connection refused",
            "",
        ],
    )
    def test_leaves_ordinary_words_intact(self, text: str) -> None:
        assert ToolError.redact(text) == text


@pytest.mark.security
class TestRedactException:
    """The copy a log gets: every link of the chain with its frames, its type and its redacted text."""

    @pytest.mark.parametrize(
        ("text", "shown"),
        [
            ("[MODULE_FAILED] no document named pr1vate", "ToolCallError: [MODULE_FAILED]"),
            ("[CANCELLED] pr1vate", "ToolCallError: [CANCELLED]"),
            ("[pr1vate] text", "ToolCallError"),
            ('{"error": "[MODULE_FAILED] pr1vate"}', "ToolCallError"),
            ("", "ToolCallError"),
        ],
    )
    def test_a_failed_tool_call_shows_its_code_not_the_text_of_the_remote_tool(self, text: str, shown: str) -> None:
        assert str(ToolError.redact_exception(ToolCallError(text))) == shown

    def test_the_words_of_an_in_band_refusal_read_as_its_code_through_every_wrapper(self) -> None:
        said = "r1: INTERNAL pr1vate is locked"
        service = ValueError(said)
        service.__cause__ = OperationRefusedError("INTERNAL", said)
        wrapper = RuntimeError(f"GetRecord failed for notes:r1: {service}")
        wrapper.__cause__ = service

        copy = ToolError.redact_exception(ExceptionGroup("two reads", [wrapper, KeyError("x")]))

        shown = "".join(traceback.format_exception(copy))
        assert "RuntimeError: GetRecord failed for notes:r1: [INTERNAL]" in shown
        assert "OperationRefusedError: [INTERNAL]" in shown
        assert "pr1vate" not in shown

    def test_the_command_redis_refused_is_dropped_from_every_text_that_quotes_it(self) -> None:
        refused = ResponseError("Command # 1 (XADD s * pb (a) pr1vate...) of pipeline caused error: OOM too big")
        wrapper = RuntimeError(f"output not sent: {refused}")
        wrapper.__cause__ = refused

        copy = ToolError.redact_exception(wrapper)

        assert (str(copy), str(copy.__cause__)) == (
            "RuntimeError: output not sent: OOM too big",
            "ResponseError: OOM too big",
        )

    def test_a_cycle_in_the_chain_is_copied_once_and_kept(self) -> None:
        first, second = ValueError("api_key=S3CR3T"), KeyError()
        first.__context__, second.__context__ = second, first

        copy = ToolError.redact_exception(first)

        assert (str(copy), str(copy.__context__)) == ("ValueError: api_key=<redacted>", "KeyError")
        assert copy.__context__ is not None
        assert copy.__context__.__context__ is copy
        assert copy.__cause__ is None

    def test_a_suppressed_context_stays_suppressed(self) -> None:
        def parse() -> None:
            msg = "token=S3CR3T"
            raise ValueError(msg)

        def load() -> None:
            msg = "boom"
            try:
                parse()
            except ValueError:
                raise RuntimeError(msg) from None

        with pytest.raises(RuntimeError) as raised:
            load()

        copy = ToolError.redact_exception(raised.value)

        assert copy.__suppress_context__ is True
        assert str(copy.__context__) == "ValueError: token=<redacted>"
        assert copy.__traceback__ is raised.value.__traceback__

    async def test_a_task_group_shows_each_of_its_errors_redacted(self) -> None:
        """The type and the frame of every sub-exception, nested groups included; no secret, no ToolError text."""

        async def leaks() -> None:
            msg = "api_key=S3CR3T"
            raise ValueError(msg)

        async def quotes() -> None:
            msg = "Server says: pr1vate"
            raise ToolError(msg)

        async def nests() -> None:
            async with asyncio.TaskGroup() as group:
                group.create_task(quotes())

        with pytest.raises(ExceptionGroup) as raised:
            async with asyncio.TaskGroup() as group:
                group.create_task(leaks())
                group.create_task(nests())

        copy = ToolError.redact_exception(raised.value)
        rendered = "".join(traceback.format_exception(copy))

        assert str(copy) == f"ExceptionGroup: {raised.value}"
        assert "ValueError: api_key=<redacted>" in rendered
        assert "ToolError\n" in rendered
        assert ", in leaks\n" in rendered
        assert ", in quotes\n" in rendered
        assert "S3CR3T" not in rendered
        assert "pr1vate" not in rendered

    def test_a_bare_copy_keeps_the_types_and_the_frames_of_the_chain_and_no_text(self) -> None:
        said = "pr1vate row"

        def read() -> None:
            try:
                raise KeyError(said)
            except KeyError as error:
                raise ValueError(said) from error

        with pytest.raises(ValueError, match="pr1vate") as raised:
            read()
        raised.value.add_note("pr1vate note")
        group = ExceptionGroup("pr1vate", [raised.value, OSError("pr1vate")])
        raised.value.__cause__.__cause__ = group  # type: ignore[union-attr]

        copy = ToolError.bare_exception(raised.value)
        shown = "".join(traceback.format_exception(copy))

        assert "pr1vate" not in shown
        assert (str(copy), str(copy.__cause__)) == ("ValueError", "KeyError")
        assert str(ToolError.bare_exception(group)) == "ExceptionGroup (ValueError, OSError)"
        assert ", in read\n" in shown
        assert copy.__cause__.__cause__.__cause__ is None  # type: ignore[union-attr]

    @pytest.mark.regression
    def test_an_error_whose_own_text_cannot_be_read_is_told_by_its_type(self) -> None:
        """A log call on a failure path must not raise the error of a broken ``__str__`` instead."""

        class Unreadable(ValueError):
            def __str__(self) -> str:
                raise RuntimeError

        class UnreadableRefusal(OperationRefusedError):
            def __str__(self) -> str:
                raise RuntimeError

        wrapper = KeyError("api_key=S3CR3T")
        wrapper.__cause__, wrapper.__context__ = Unreadable(), UnreadableRefusal("INTERNAL", "pr1vate")
        group = ExceptionGroup("two reads", [wrapper, Unreadable()])

        copy, bare = ToolError.redact_exception(group), ToolError.bare_exception(group)

        first, second = copy.exceptions  # type: ignore[attr-defined]
        assert (str(first), str(second)) == ("KeyError: 'api_key=<redacted>'", "Unreadable")
        assert (str(first.__cause__), str(first.__context__)) == ("Unreadable", "UnreadableRefusal")
        assert str(bare) == "ExceptionGroup (KeyError, Unreadable)"
        assert str(ToolError.bare_exception(wrapper).__cause__) == "Unreadable"

    def test_a_group_keeps_its_cause_and_a_member_linked_back_to_it(self) -> None:
        member, cause = ValueError("token=S3CR3T"), KeyError("k")
        group = BaseExceptionGroup("", [member, member, KeyboardInterrupt()])
        group.__cause__, member.__context__ = cause, group

        copy = ToolError.redact_exception(group)

        assert isinstance(copy, ExceptionGroup)
        assert copy.message == "BaseExceptionGroup"
        assert [str(error) for error in copy.exceptions] == [
            "ValueError: token=<redacted>",
            "ValueError: token=<redacted>",
            "KeyboardInterrupt",
        ]
        assert str(copy.__cause__) == "KeyError: 'k'"
        assert copy.exceptions[0].__context__ is copy


@pytest.mark.property
@pytest.mark.security
class TestRedactProperties:
    @settings(max_examples=300, deadline=None)
    @given(
        lead=st.sampled_from(["", "failed: ", "{", "401 for headers {", "GET /x -> ", "a=1&"]),
        prefix=st.sampled_from(["", "x-", "X-Goog-", "refresh_", "access", "client_", "Set-", "proxy-", "my"]),
        word=st.sampled_from([
            "token",
            "Token",
            "TOKEN",
            "secret",
            "Secret",
            "password",
            "passwd",
            "api_key",
            "api-key",
            "apikey",
            "ApiKey",
            "private_key",
            "privateKey",
            "cookie",
            "Cookie",
            "authorization",
            "Authorization",
        ]),
        key_quote=st.sampled_from(["", "'", '"']),
        separator=st.sampled_from(["=", ":", ": ", " = ", " : ", "=\t", "  =  ", ":\t\t", "\t: "]),
        quote=st.sampled_from(["", "'", '"']),
        secret=st.from_regex(r"[0-9]{3}[A-Za-z0-9]{6,24}", fullmatch=True),
        tail=st.sampled_from(["", "\nnext line", '", "n": 1}', "' rest", "\r\nX-Other: 1"]),
    )
    def test_no_value_of_a_credential_key_survives(
        self, lead: str, prefix: str, word: str, key_quote: str, separator: str, quote: str, secret: str, tail: str
    ) -> None:
        head = f"{lead}{key_quote}{prefix}{word}{key_quote}{separator}{quote}"
        redacted = ToolError.redact(f"{head}{secret}{quote}{tail}")
        assert secret not in redacted
        assert redacted.startswith(f"{head}<redacted>{quote}")
        assert ToolError.redact(redacted) == redacted

    @settings(max_examples=200, deadline=None)
    @given(
        scheme=st.sampled_from(["http", "https", "HTTPS", "ftp", "wss", "redis", "postgres+asyncpg", "s3"]),
        userinfo=st.one_of(st.just(""), st.from_regex(r"[0-9]{3}[A-Za-z0-9:%._~!$*+-]{3,20}@", fullmatch=True)),
        query=st.from_regex(r"[0-9]{3}[A-Za-z0-9=&%._~:/+,;@-]{3,40}", fullmatch=True),
        fragment=st.sampled_from(["", "#top"]),
        opening=st.sampled_from([" ", "'", '"', "<", "("]),
    )
    def test_no_url_query_or_userinfo_survives(
        self, scheme: str, userinfo: str, query: str, fragment: str, opening: str
    ) -> None:
        closing = {" ": " ", "'": "'", '"': '"', "<": ">", "(": " )"}[opening]
        text = f"error at{opening}{scheme}://{userinfo}db.example:5432/a/b?{query}{fragment}{closing}end"
        masked_user = "<redacted>@" if userinfo else ""
        assert ToolError.redact(text) == (
            f"error at{opening}{scheme}://{masked_user}db.example:5432/a/b?<redacted>{fragment}{closing}end"
        )

    @settings(max_examples=200, deadline=None)
    @given(text=st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789 .,;!?()_-\n", max_size=120))
    def test_text_without_a_key_value_separator_or_url_is_unchanged(self, text: str) -> None:
        assert ToolError.redact(text) == text


@pytest.mark.unit
class TestToolError:
    @pytest.mark.parametrize(
        ("kwargs", "hint"),
        [({}, None), ({"retryable": None}, None), ({"retryable": True}, True), ({"retryable": False}, False)],
    )
    def test_carries_its_message_as_given_and_its_retry_hint(
        self, kwargs: dict[str, bool | None], hint: bool | None
    ) -> None:
        message = "Demo GET /x?api_key=K: rate limit, narrow the query"
        with pytest.raises(ToolError) as exc:
            raise ToolError(message, **kwargs)
        assert (str(exc.value), exc.value.message, exc.value.args) == (message, message, (message,))
        assert exc.value.retryable is hint

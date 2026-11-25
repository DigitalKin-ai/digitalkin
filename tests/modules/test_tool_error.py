"""ToolError: the message a trigger raises for the calling agent, and its redaction."""

import pytest

from digitalkin.modules import ToolError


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
                ("GET https://eutils.ncbi.nlm.nih.gov/efetch.fcgi?<redacted> failed"),
            ),
            ("bad credentials api_key=K3 for tenant", "bad credentials api_key=<redacted> for tenant"),
            ("{'Authorization': 'Bearer K4'}", "{'Authorization': '<redacted>'}"),
            ('{"access_token": "K5", "n": 1}', '{"access_token": "<redacted>", "n": 1}'),
            ("password: K6", "password: <redacted>"),
            ("401 for headers {Authorization: Basic dXNlcjpwYXNz}", "401 for headers {Authorization: <redacted>}"),
            ("{'Authorization': 'Token K7'}", "{'Authorization': '<redacted>'}"),
            ("authorization=negotiate K8 rejected", "authorization=<redacted> rejected"),
            ("timeout after 30 s on https://api.x/v1/items", "timeout after 30 s on https://api.x/v1/items"),
        ],
    )
    def test_masks_query_strings_and_credentials(self, text: str, expected: str) -> None:
        assert ToolError.redact(text) == expected

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ('{"refresh_token": "abc123"}', '{"refresh_token": "<redacted>"}'),
            (
                "client_secret=xyz&grant_type=client_credentials",
                "client_secret=<redacted>&grant_type=client_credentials",
            ),
            ('{"id_token":"eyJ"}', '{"id_token":"<redacted>"}'),
            ("https://user:pass@host/p", "https://<redacted>@host/p"),
            ("x-api-key: K1", "x-api-key: <redacted>"),
            ("Cookie: session=abcd; theme=dark", "Cookie: <redacted>"),
            ('{"private_key": "-----BEGIN\\n\\"k\\"-----"}', '{"private_key": "<redacted>"}'),
            ("password = hunter2", "password = <redacted>"),
            ('"apiKey":"K"', '"apiKey":"<redacted>"'),
            ("Authorization: Bearer abc.def", "Authorization: <redacted>"),
            ('{"access_token":"t1","x":1}', '{"access_token":"<redacted>","x":1}'),
            ("X-Goog-Api-Key: K", "X-Goog-Api-Key: <redacted>"),
            ("ACCESS-TOKEN: abc", "ACCESS-TOKEN: <redacted>"),
            ("auth_token=abc", "auth_token=<redacted>"),
            ("accessToken=abc", "accessToken=<redacted>"),
            ("clientSecret=abc", "clientSecret=<redacted>"),
            ("passwd=abc", "passwd=<redacted>"),
            ("apikey=abc", "apikey=<redacted>"),
            ('{"session_token": "s1"}', '{"session_token": "<redacted>"}'),
            ("Set-Cookie: sid=x; Path=/; Expires=Wed, 21 Oct 2026", "Set-Cookie: <redacted>"),
            ("{'Cookie': 'a=b; c=d'}", "{'Cookie': '<redacted>'}"),
            ("Authorization: AWS4-HMAC-SHA256 Credential=K/2026", "Authorization: <redacted>"),
            ("proxy-authorization: Custom K9", "proxy-authorization: <redacted>"),
            ("ftp://h/x?key=1 unreachable", "ftp://h/x?<redacted> unreachable"),
            ("wss://h/x?token=1 closed", "wss://h/x?<redacted> closed"),
            ("redis://default:s3cr3t@cache:6379/0 refused", "redis://<redacted>@cache:6379/0 refused"),
            ("rejected Bearer abc.def-ghi", "rejected Bearer <redacted>"),
        ],
    )
    def test_masks_credential_keys_userinfo_and_any_scheme_query(self, text: str, expected: str) -> None:
        assert ToolError.redact(text) == expected

    @pytest.mark.parametrize(
        "text",
        [
            "tokenizer: failed to load vocabulary",
            "the secretary: Bob signed the passwordless form",
            "max_tokens=100 exceeded, token_type=bearer",
            "secrets manager unreachable, check the api key setup",
            "mailto:a@b.c rejected",
        ],
    )
    def test_leaves_ordinary_words_intact(self, text: str) -> None:
        assert ToolError.redact(text) == text


class TestToolError:
    def test_keeps_message_and_retry_hint(self) -> None:
        error = ToolError("rate limit", retryable=True)
        assert (str(error), error.message, error.retryable) == ("rate limit", "rate limit", True)

    def test_retry_hint_defaults_to_unknown(self) -> None:
        assert ToolError("boom").retryable is None

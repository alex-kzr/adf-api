"""Credential-like fields in plain log strings are redacted before persistence."""

import json

import pytest

from adf_api.privacy import redact


@pytest.mark.parametrize(
    "key",
    [
        "token",
        "access_token",
        "refresh_token",
        "api_key",
        "password",
        "client_secret",
        "authorization",
    ],
)
def test_json_log_string_masks_credential_values_and_remains_valid(key):
    sentinel = 'synthetic value with spaces and a "quote"'
    payload = json.dumps({key: sentinel, "input_tokens": 7})
    output = redact(payload)
    assert sentinel not in output
    assert json.loads(output) == {key: "[REDACTED]", "input_tokens": 7}


def test_nested_json_string_masks_credential_and_remains_valid():
    inner = json.dumps({"token": "synthetic nested credential 123"})
    payload = json.dumps({"message": inner, "input_tokens": 7})
    output = redact(payload)
    assert json.loads(json.loads(output)["message"]) == {"token": "[REDACTED]"}
    assert json.loads(output)["input_tokens"] == 7


def test_nested_json_without_secrets_is_unchanged():
    payload = '{ "message": "{\\"status\\": \\"ok\\"}", "input_tokens": 7 }'
    assert redact(payload) == payload

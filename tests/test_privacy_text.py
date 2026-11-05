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

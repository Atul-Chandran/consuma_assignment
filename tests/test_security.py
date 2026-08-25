from __future__ import annotations

import pytest

from app import security
from app.security import UnsafeCallbackURLError, validate_callback_url


def test_rejects_unsupported_scheme(monkeypatch):
    monkeypatch.setattr(security, "ALLOW_LOCAL_CALLBACKS", False)
    with pytest.raises(UnsafeCallbackURLError, match="scheme"):
        validate_callback_url("ftp://example.com/callback")


def test_rejects_loopback_by_default(monkeypatch):
    monkeypatch.setattr(security, "ALLOW_LOCAL_CALLBACKS", False)
    with pytest.raises(UnsafeCallbackURLError):
        validate_callback_url("http://127.0.0.1:9000/callback")


def test_rejects_private_ip_literal(monkeypatch):
    monkeypatch.setattr(security, "ALLOW_LOCAL_CALLBACKS", False)
    with pytest.raises(UnsafeCallbackURLError):
        validate_callback_url("http://10.0.0.5/callback")


def test_rejects_link_local_metadata_address(monkeypatch):
    # Classic SSRF target: cloud metadata endpoint.
    monkeypatch.setattr(security, "ALLOW_LOCAL_CALLBACKS", False)
    with pytest.raises(UnsafeCallbackURLError):
        validate_callback_url("http://169.254.169.254/latest/meta-data/")


def test_rejects_unresolvable_host(monkeypatch):
    monkeypatch.setattr(security, "ALLOW_LOCAL_CALLBACKS", False)
    with pytest.raises(UnsafeCallbackURLError, match="resolve"):
        validate_callback_url("http://this-host-does-not-exist.invalid/callback")


def test_allows_loopback_when_local_callbacks_enabled(monkeypatch):
    monkeypatch.setattr(security, "ALLOW_LOCAL_CALLBACKS", True)
    # Should not raise.
    validate_callback_url("http://127.0.0.1:9000/callback")

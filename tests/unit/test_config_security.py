"""Unit tests for configuration, input validation, path traversal, and SSRF controls."""

from pathlib import Path

import pytest

from datanexus.core.exceptions import SecurityViolationError, ValidationError
from datanexus.core.security import (
    redact_url_credentials,
    resolve_safe_path,
    sanitize_filename,
    validate_identifier,
    validate_rest_url,
)


def test_validate_identifier_accepts_valid_names() -> None:
    assert validate_identifier("orders_clean") == "orders_clean"
    assert validate_identifier("CustomerMart_v1") == "CustomerMart_v1"


def test_validate_identifier_rejects_sql_injection() -> None:
    with pytest.raises(ValidationError):
        validate_identifier("orders; DROP TABLE users;--")
    with pytest.raises(ValidationError):
        validate_identifier("123invalid")


def test_sanitize_filename_and_extension_guard() -> None:
    assert sanitize_filename("../../orders 2026.csv") == "orders_2026.csv"
    with pytest.raises(SecurityViolationError):
        sanitize_filename("payload.sh")


def test_resolve_safe_path_blocks_traversal(tmp_path: Path) -> None:
    safe = resolve_safe_path(tmp_path, "sub/data.csv")
    assert tmp_path.resolve() in safe.parents
    with pytest.raises(SecurityViolationError):
        resolve_safe_path(tmp_path, "../../etc/passwd")


def test_validate_rest_url_blocks_metadata_and_schemes() -> None:
    assert (
        validate_rest_url("https://example.com/api/data")
        == "https://example.com/api/data"
    )
    with pytest.raises(SecurityViolationError):
        validate_rest_url("http://169.254.169.254/latest/meta-data/")
    with pytest.raises(SecurityViolationError):
        validate_rest_url("file:///etc/passwd")


def test_redact_url_credentials() -> None:
    redacted = redact_url_credentials(
        "postgresql+psycopg://datanexus:secret_pass@localhost:5432/dn"
    )
    assert "secret_pass" not in redacted
    assert "***" in redacted

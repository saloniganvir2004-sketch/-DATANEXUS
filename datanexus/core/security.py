"""Security utilities: input validation, path traversal prevention, and secret redaction."""

import ipaddress
import re
from pathlib import Path
from urllib.parse import urlparse, urlunparse

from datanexus.core.exceptions import SecurityViolationError, ValidationError

ALLOWED_UPLOAD_EXTENSIONS = {".csv", ".json", ".ndjson", ".jsonl", ".parquet"}
IDENTIFIER_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9_]{1,62}$")
FILENAME_SAFE_RE = re.compile(r"[^a-zA-Z0-9._-]")

BLOCKED_METADATA_HOSTS = {
    "169.254.169.254",
    "metadata.google.internal",
    "metadata.azure.internal",
}


def validate_identifier(name: str, label: str = "identifier") -> str:
    """Ensure SQL/dataset/pipeline identifiers are strictly alphanumeric/underscore."""
    if not name or not IDENTIFIER_RE.match(name):
        raise ValidationError(
            f"Invalid {label}: '{name}'. Must match ^[a-zA-Z][a-zA-Z0-9_]{{1,62}}$.",
            details={label: name},
        )
    return name


def sanitize_filename(filename: str, allowed_extensions: set[str] | None = None) -> str:
    """Sanitize uploaded filename and validate extension against allowlist."""
    if not filename or filename.strip() == "":
        raise ValidationError("Filename cannot be empty.")

    base = Path(filename).name
    cleaned = FILENAME_SAFE_RE.sub("_", base).lstrip(".")
    if not cleaned:
        raise ValidationError("Filename contains no valid characters.")

    ext = Path(cleaned).suffix.lower()
    allowed = allowed_extensions or ALLOWED_UPLOAD_EXTENSIONS
    if ext not in allowed:
        raise SecurityViolationError(
            f"Unsupported file extension '{ext}'. Allowed: {sorted(allowed)}",
            details={"filename": cleaned, "extension": ext},
        )
    return cleaned


def resolve_safe_path(base_dir: Path, target: str | Path) -> Path:
    """Resolve target path and verify it stays strictly within base_dir."""
    base_resolved = base_dir.resolve()
    candidate = Path(target)
    resolved = (
        candidate.resolve()
        if candidate.is_absolute()
        else (base_resolved / candidate).resolve()
    )
    if resolved != base_resolved and base_resolved not in resolved.parents:
        raise SecurityViolationError(
            "Path traversal attempt blocked.",
            details={"base_dir": str(base_resolved), "attempted_path": str(target)},
        )
    return resolved


def validate_rest_url(url: str, *, allow_private_networks: bool = True) -> str:
    """Validate REST ingestion URL scheme and protect against cloud metadata SSRF."""
    parsed = urlparse(url.strip())
    if parsed.scheme not in {"http", "https"}:
        raise SecurityViolationError(
            f"Unsupported URL scheme '{parsed.scheme}'. Only http/https allowed."
        )
    if not parsed.hostname:
        raise ValidationError("URL must include a valid hostname.")

    host = parsed.hostname.lower()
    if host in BLOCKED_METADATA_HOSTS:
        raise SecurityViolationError(f"Access to metadata host '{host}' is forbidden.")

    try:
        ip_obj = ipaddress.ip_address(host)
        if ip_obj.is_link_local or ip_obj.is_multicast:
            raise SecurityViolationError(f"Access to IP '{host}' is forbidden.")
        if not allow_private_networks and (ip_obj.is_private or ip_obj.is_loopback):
            raise SecurityViolationError(
                f"Private network IP '{host}' is disabled by policy."
            )
    except ValueError:
        pass

    return url.strip()


def redact_url_credentials(url: str) -> str:
    """Mask password component in connection strings before logging or returning."""
    try:
        parsed = urlparse(url)
        if parsed.password is None:
            return url
        netloc = parsed.hostname or ""
        if parsed.username:
            netloc = f"{parsed.username}:***@{netloc}"
        if parsed.port:
            netloc = f"{netloc}:{parsed.port}"
        return urlunparse(parsed._replace(netloc=netloc))
    except (ValueError, TypeError):
        return "***redacted***"

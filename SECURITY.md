# DATANEXUS Security Documentation

## 1. Credential & Environment Hygiene
- No credentials, API tokens, or database passwords are hardcoded in source files.
- `.env` and `.pgdata/` are excluded via `.gitignore`; `.env.example` provides non-sensitive defaults for local development.
- `redact_url_credentials()` in `datanexus/core/security.py` masks password segments in database connection URLs before structured logging.

## 2. Input & Identifier Validation
- `validate_identifier()` enforces `^[a-zA-Z][a-zA-Z0-9_]{1,62}$` on all table names, dataset names, watermark columns, and topic identifiers to prevent SQL injection.
- `PostgresSourceConnector` binds filter values via SQLAlchemy parameterized queries (`:since_wm`, `:row_limit`).
- FastAPI request bodies are strictly validated via Pydantic v2 schemas.

## 3. Safe File Upload & Path Containment
- `sanitize_filename()` strips directory components and restricts uploads to `{.csv, .json, .ndjson, .jsonl, .parquet}`.
- Upload size is bounded by `DATANEXUS_MAX_UPLOAD_MB` (default 50 MB).
- `resolve_safe_path()` verifies canonical path containment under the configured upload or lakehouse root to prevent path traversal.

## 4. SSRF Protection on REST Ingestion
- `validate_rest_url()` restricts schemes to `http`/`https`, blocks cloud metadata endpoints (`169.254.169.254`, `metadata.google.internal`, `metadata.azure.internal`), blocks link-local/multicast IPs, and optionally restricts private networks via `DATANEXUS_ALLOW_PRIVATE_REST_INGESTION`.

## 5. Audit Logging & Local Network Binding
- Ingestion, DAG execution, and recovery operations emit immutable audit records to `dn_audit_logs`.
- Local services bind to `127.0.0.1` by default rather than exposing ports on `0.0.0.0`.

"""Centralized domain exceptions for DATANEXUS."""

from typing import Any


class DataNexusError(Exception):
    """Base exception for all DATANEXUS domain and platform errors."""

    code: str = "DATANEXUS_ERROR"
    status_code: int = 500

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        status_code: int | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        if status_code is not None:
            self.status_code = status_code
        self.details = details or {}


class ValidationError(DataNexusError):
    code = "VALIDATION_ERROR"
    status_code = 422


class SecurityViolationError(DataNexusError):
    code = "SECURITY_VIOLATION"
    status_code = 403


class ResourceNotFoundError(DataNexusError):
    code = "RESOURCE_NOT_FOUND"
    status_code = 404


class IngestionError(DataNexusError):
    code = "INGESTION_ERROR"
    status_code = 400


class SchemaDriftError(DataNexusError):
    code = "SCHEMA_DRIFT_ERROR"
    status_code = 409


class StorageError(DataNexusError):
    code = "STORAGE_ERROR"
    status_code = 500


class ProcessingError(DataNexusError):
    code = "PROCESSING_ERROR"
    status_code = 500


class OrchestrationError(DataNexusError):
    code = "ORCHESTRATION_ERROR"
    status_code = 500


class RecoveryError(DataNexusError):
    code = "RECOVERY_ERROR"
    status_code = 500

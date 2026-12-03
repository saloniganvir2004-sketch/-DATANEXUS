"""Optional MinIO S3-compatible object storage adapter (Version 2.0 Docker profile)."""

from typing import Any

from datanexus.core.config import get_settings


class MinIOAdapter:
    """Reports MinIO integration status without fabricating unavailable services."""

    def __init__(self) -> None:
        self.settings = get_settings()

    def status(self) -> dict[str, Any]:
        return {
            "enabled": self.settings.datanexus_minio_enabled,
            "endpoint": self.settings.minio_endpoint,
            "bucket": self.settings.minio_bucket,
            "mode": "v2_docker_profile"
            if self.settings.datanexus_minio_enabled
            else "local_filesystem_lakehouse",
            "roadmap_note": "MinIO distributed S3 backend is provisioned via Docker Compose v2.0 profile.",
        }

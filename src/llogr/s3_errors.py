"""Classification of S3 errors that should not surface as 500s with tracebacks."""
from __future__ import annotations

from botocore.exceptions import ClientError

# Error codes S3-compatible stores return when a write is refused for lack of space.
# Huawei OBS: QuotaExceeded (seen in production 2026-12-01). The others are AWS/MinIO/Ceph equivalents.
QUOTA_ERROR_CODES = frozenset({
    "QuotaExceeded",
    "InsufficientStorageSpace",
    "XMinioStorageFull",
    "StorageFull",
})

# Entry that ingest() puts in its failed list when the S3 write was refused for quota.
S3_QUOTA_FAILURE = "s3:quota_exceeded"


def s3_error_code(exc: BaseException) -> str:
    if isinstance(exc, ClientError):
        return str(exc.response.get("Error", {}).get("Code", ""))
    return ""


def is_quota_exceeded(exc: BaseException) -> bool:
    """True if *exc* is an S3 write refused because the storage quota is exhausted."""
    if not isinstance(exc, ClientError):
        return False
    status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return s3_error_code(exc) in QUOTA_ERROR_CODES or status == 507

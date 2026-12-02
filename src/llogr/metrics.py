from __future__ import annotations

from prometheus_client import Counter, Histogram

EVENTS_INGESTED = Counter(
    "llogr_events_ingested_total",
    "Total events ingested",
    ["project_id"],
)

S3_SAVE_SECONDS = Histogram(
    "llogr_s3_save_seconds",
    "S3 save latency in seconds",
)

S3_SAVE_ERRORS = Counter(
    "llogr_s3_save_errors_total",
    "S3 save failures",
)

S3_QUOTA_EXCEEDED = Counter(
    "llogr_s3_quota_exceeded_total",
    "S3 writes rejected because the bucket or account storage quota is exceeded",
    ["operation"],
)

CLICKSTREAM_FORWARD_SECONDS = Histogram(
    "llogr_clickstream_forward_seconds",
    "Clickstream forward latency in seconds",
)

CLICKSTREAM_FORWARD_ERRORS = Counter(
    "llogr_clickstream_forward_errors_total",
    "Clickstream forward failures",
)

TEMPO_FORWARD_SECONDS = Histogram(
    "llogr_tempo_forward_seconds",
    "Tempo forward latency in seconds",
)

TEMPO_FORWARD_ERRORS = Counter(
    "llogr_tempo_forward_errors_total",
    "Tempo forward failures",
)

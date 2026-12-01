from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import structlog
import yaml

logger = structlog.get_logger(__name__)


def _find_config() -> Path:
    if env := os.environ.get("LLOGR_CONFIG"):
        return Path(env)
    src_relative = Path(__file__).resolve().parents[2] / "config.yaml"
    if src_relative.exists():
        return src_relative
    return Path("config.yaml")


CONFIG_PATH = _find_config()
VAULT_SECRETS_PATH = os.environ.get("VAULT_SECRETS_PATH", "/vault/secrets/env")


def _load_vault_secrets(path: str | Path) -> dict[str, str]:
    """Load secrets from a vault sidecar file.

    Supported formats (auto-detected):
        KEY=value
        export KEY=value
        KEY: value
    """
    p = Path(path)
    if not p.exists():
        return {}
    secrets = {}
    for line in p.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:]
        if ": " in line:
            key, _, value = line.partition(": ")
        elif "=" in line:
            key, _, value = line.partition("=")
        else:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        secrets[key.strip()] = value
    return secrets


def _resolve_vault_refs(text: str, secrets: dict[str, str]) -> str:
    """Replace vault:KEY references with values from the vault secrets file."""
    for key, value in secrets.items():
        text = text.replace(f"vault:{key}", value)
    return text


@dataclass(frozen=True)
class S3Config:
    bucket: str
    region: str
    endpoint: str | None
    access_key_id: str
    secret_access_key: str
    public_endpoint: str | None = None
    key_prefix: str = ""
    addressing_style: str = "virtual"
    presign_expiry: int = 3600
    cors_origins: tuple[str, ...] = ()


@dataclass(frozen=True)
class ClickstreamConfig:
    api_url: str = ""       # POST /2/httpapi (Amplitude format)
    api_key: str = ""
    verify_ssl: bool = True
    ca_bundle: str = ""     # path to CA bundle file
    name: str = ""          # optional label, used in logs when fanning out to several endpoints
    agents: tuple[str, ...] = ()  # if non-empty, only forward batches whose agent name (X-Agent-Name) matches one of these


@dataclass(frozen=True)
class TempoConfig:
    endpoint: str = ""       # OTLP/HTTP traces endpoint, e.g. http://tempo:4318/v1/traces
    service_name: str = "llogr"


@dataclass(frozen=True)
class ClickHouseConfig:
    url: str = ""
    database: str = "default"
    table: str = "llogr_events"
    user: str = "default"
    password: str = ""


@dataclass(frozen=True)
class ForwardTargetConfig:
    url: str
    pass_auth: bool = True  # forward original Authorization header unchanged
    timeout: int = 10
    public_key: str = ""    # target-specific credentials (e.g. Langfuse pk-*)
    secret_key: str = ""    # takes precedence over pass_auth when set


@dataclass(frozen=True)
class FeaturesConfig:
    # Store backends — where to send events on ingestion
    # Any combination of: "s3", "clickhouse", "clickstream", "tempo"
    store_backends: tuple[str, ...] = ("s3",)
    # Search
    search_enabled: bool = False
    search_backend: str = "duckdb"  # "duckdb" or "clickhouse"
    duckdb_temp_dir: str = "/tmp/duckdb_temp"
    # Fan-out: forward batches to additional targets after storing
    forward: tuple[ForwardTargetConfig, ...] = ()
    # Optional URL shown as a "Langfuse" tab in the log browser (gateway-relative, e.g. "/langfuse/")
    langfuse_ui_url: str = ""
    # Agent names whose traces a super-admin can query across all users
    agent_whitelist: tuple[str, ...] = ()
    # When true, SUPER_ADMIN role can read logs across all tenants.
    # Enable via env: LLOGR_SUPERADMIN_ACCESS=true  or  features.superadmin_access: true in config.yaml
    superadmin_access: bool = False
    # Public keys of services (e.g. yallmp) that send one OTEL batch for many
    # groups. Their spans are stored under the span's metadata.group_id instead
    # of the caller's key. Env: LLOGR_TRUSTED_INGESTERS=key1,key2
    trusted_ingesters: tuple[str, ...] = ()


@dataclass(frozen=True)
class ServerConfig:
    root_path: str = ""
    host: str = "0.0.0.0"
    port: int = 5000
    workers: int = 1
    timeout_keep_alive: int = 65
    timeout_worker_healthcheck: int = 30
    debug: bool = False
    silence_probes: bool = True
    hide_auth_inputs: bool = False


@dataclass(frozen=True)
class Settings:
    s3: S3Config
    # One or more Amplitude-compatible endpoints, fanned out to on every ingest
    clickstream: tuple[ClickstreamConfig, ...] = ()
    server: ServerConfig = ServerConfig()
    features: FeaturesConfig = FeaturesConfig()
    clickhouse: ClickHouseConfig = ClickHouseConfig()
    tempo: TempoConfig = TempoConfig()


def _parse_clickstream_configs(raw: dict) -> tuple[ClickstreamConfig, ...]:
    """Accept either a single endpoint (legacy `clickstream: {...}`) or a list of endpoints."""
    raw_clickstream = raw.get("clickstream") or []
    if isinstance(raw_clickstream, dict):
        raw_clickstream = [raw_clickstream]
    return tuple(
        ClickstreamConfig(
            api_url=c["api_url"],
            api_key=c.get("api_key", ""),
            verify_ssl=c.get("verify_ssl", True),
            ca_bundle=c.get("ca_bundle", ""),
            name=c.get("name", ""),
            agents=tuple(c.get("agents", ())),
        )
        for c in raw_clickstream
    )


def load_config(path: str | Path) -> Settings:
    text = Path(path).read_text()
    text = _resolve_vault_refs(text, _load_vault_secrets(VAULT_SECRETS_PATH))
    text = os.path.expandvars(text)
    raw = yaml.safe_load(text)
    return Settings(
        s3=S3Config(**{
            **raw["s3"],
            "cors_origins": tuple(raw["s3"].get("cors_origins", ())),
        }),
        clickstream=_parse_clickstream_configs(raw),
        server=ServerConfig(**raw.get("server", {})),
        features=FeaturesConfig(**{
            **{k: v for k, v in raw.get("features", {}).items() if k not in ("store_backends", "forward", "superadmin_access", "trusted_ingesters")},
            "trusted_ingesters": tuple(
                k.strip()
                for k in (
                    os.environ["LLOGR_TRUSTED_INGESTERS"].split(",")
                    if os.environ.get("LLOGR_TRUSTED_INGESTERS")
                    else raw.get("features", {}).get("trusted_ingesters", ())
                )
                if k.strip()
            ),
            "store_backends": tuple(raw.get("features", {}).get("store_backends", ("s3",))),
            "agent_whitelist": tuple(raw.get("features", {}).get("agent_whitelist", ())),
            "superadmin_access": (
                os.getenv("LLOGR_SUPERADMIN_ACCESS", "").lower() in ("1", "true", "yes")
                or bool(raw.get("features", {}).get("superadmin_access", False))
            ),
            "forward": tuple(
                ForwardTargetConfig(
                    url=t["url"],
                    pass_auth=t.get("pass_auth", True),
                    timeout=t.get("timeout", 10),
                    public_key=t.get("public_key", ""),
                    secret_key=t.get("secret_key", ""),
                )
                for t in raw.get("features", {}).get("forward", [])
            ),
        }),
        clickhouse=ClickHouseConfig(**raw.get("clickhouse", {})),
        tempo=TempoConfig(**raw.get("tempo", {})),
    )


@lru_cache
def get_settings() -> Settings:
    return load_config(CONFIG_PATH)

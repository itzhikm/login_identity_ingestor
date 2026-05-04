import os
from dataclasses import dataclass
from datetime import date

TRUTHY = {"1", "true", "yes", "y", "t"}


@dataclass(frozen=True)
class Config:
    kafka_bootstrap_servers: str
    topic_name: str
    incremental_group_id: str
    backfill: bool
    backfill_date: date | None
    workers: int
    poll_timeout_seconds: float
    max_empty_polls: int
    batch_size: int
    ingestion_batch_size: int
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_schema:str
    postgres_table:str
    postgres_user: str
    postgres_password: str


def _require(name: str) -> str:
    v = os.environ.get(name)
    if v is None or v == "":
        raise RuntimeError(f"Required env var missing: {name}")
    return v


def _parse_bool(v: str | None) -> bool:
    return (v or "").strip().lower() in TRUTHY


def load() -> Config:
    backfill = _parse_bool(os.environ.get("BACKFILL"))
    backfill_date = date.fromisoformat(_require("BACKFILL_DATE")) if backfill else None

    workers = int(os.environ.get("WORKERS", "1"))
    if workers < 1:
        raise ValueError("WORKERS must be >= 1")

    ingestion_batch_size = int(os.environ.get("INGESTION_BATCH_SIZE", "500"))
    if ingestion_batch_size < 1:
        raise ValueError("INGESTION_BATCH_SIZE must be >= 1")

    return Config(
        kafka_bootstrap_servers=_require("KAFKA_BOOTSTRAP_SERVERS"),
        topic_name=_require("TOPIC_NAME"),
        incremental_group_id=os.environ.get("INCREMENTAL_GROUP_ID", "identity_pipeline"),
        backfill=backfill,
        backfill_date=backfill_date,
        workers=workers,
        poll_timeout_seconds=float(os.environ.get("KAFKA_POLL_TIMEOUT_SECONDS", "1")),
        max_empty_polls=int(os.environ.get("KAFKA_MAX_EMPTY_POLLS", "3")),
        batch_size=int(os.environ.get("KAFKA_BATCH_SIZE", "500")),
        ingestion_batch_size=ingestion_batch_size,
        postgres_host=_require("POSTGRES_HOST"),
        postgres_port=int(_require("POSTGRES_PORT")),
        postgres_db=_require("POSTGRES_DB"),
        postgres_schema=_require("POSTGRES_SCHEMA"),
        postgres_table=_require("POSTGRES_TABLE"),
        postgres_user=_require("POSTGRES_USER"),
        postgres_password=_require("POSTGRES_PASSWORD"),
    )

import logging

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from .config import Config

log = logging.getLogger("ingestor.db")


def get_insert_sql(cfg: Config):
    return f"""
    INSERT INTO {cfg.postgres_schema}.{cfg.postgres_table}
        (event_json, email, source_topic, ts, ip)
    VALUES %s
"""


def get_connection(cfg: Config):
    return psycopg2.connect(
        host=cfg.postgres_host,
        port=cfg.postgres_port,
        dbname=cfg.postgres_db,
        user=cfg.postgres_user,
        password=cfg.postgres_password,
    )


def insert_events(cfg: Config, df: pd.DataFrame, source_topic: str) -> int:
    if df.empty:
        return 0

    conn = get_connection(cfg)
    try:
        total = 0
        with conn.cursor() as cur:
            for start in range(0, len(df), cfg.ingestion_batch_size):
                chunk = df.iloc[start:start + cfg.ingestion_batch_size]
                rows = [
                    (
                        r.event_json,
                        r.email,
                        source_topic,
                        r.ts.to_pydatetime() if hasattr(r.ts, "to_pydatetime") else r.ts,
                        r.ip,
                    )
                    for r in chunk.itertuples(index=False)
                ]
                execute_values(cur, get_insert_sql(cfg), rows, template="(%s,%s,%s,%s,%s)")
                total += len(rows)
                log.info("ingest batch flushed rows=%d total=%d", len(rows), total)
        conn.commit()
        return total
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

import json
import logging
from datetime import date, datetime, time, timedelta

import pandas as pd

log = logging.getLogger("ingestor.parser")


def parse(msg) -> dict:
    raw = msg.value()
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    payload = json.loads(raw)
    return {
        "event_json": raw,
        "email": payload["email"],
        "ts": datetime.fromisoformat(payload["ts"]),
        "ip": payload["ip"],
    }


def filter_window(rows: list[dict], target_date: date) -> list[dict]:
    day_start = datetime.combine(target_date, time.min)
    day_end = day_start + timedelta(days=1)
    return [r for r in rows if day_start <= r["ts"] < day_end]


def to_dataframe(rows: list[dict]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame(columns=["event_json", "email", "ts", "ip"])
    return pd.DataFrame(rows)

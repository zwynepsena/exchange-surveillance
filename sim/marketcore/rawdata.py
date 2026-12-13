"""
Layout of the raw data files (README, "Regenerating the dataset"). The simulator writes them; the detector reads them.

  <root>/raw/events/day=001/part-0.parquet          engine-events of one day, in engine order
  <root>/raw/manifest.json                          per-day symbol, split, config, counts
  <root>/sim/labels/{accounts,episodes,orders_labels}/<symbol>.parquet   ground truth (never in Kafka)
"""
from __future__ import annotations

from pathlib import Path

import pyarrow as pa

EVENT_SCHEMA = pa.schema([
    ("v", pa.int32()), ("type", pa.string()), ("symbol", pa.string()), ("timestamp", pa.int64()),
    ("orderId", pa.int64()), ("accountId", pa.int64()), ("clientOrderId", pa.string()),
    ("side", pa.string()), ("orderType", pa.string()), ("price", pa.int64()), ("quantity", pa.int64()),
    ("sequence", pa.int64()), ("reason", pa.string()),
    ("tradeId", pa.int64()), ("makerOrderId", pa.int64()), ("takerOrderId", pa.int64()),
    ("makerAccountId", pa.int64()), ("takerAccountId", pa.int64()), ("takerSide", pa.string()),
    ("remainingQuantity", pa.int64()), ("cancelledQuantity", pa.int64()),
    ("kafka_partition", pa.int32()), ("kafka_offset", pa.int64()),
])

LABEL_TABLES = ("accounts", "episodes", "orders_labels")


def day_dir(raw: Path, day: int) -> Path:
    return raw / "events" / f"day={day:03d}"


def events_path(raw: Path, day: int) -> Path:
    return day_dir(raw, day) / "part-0.parquet"


def label_path(root: Path, table: str, symbol: str) -> Path:
    return root / "sim" / "labels" / table / f"{symbol}.parquet"

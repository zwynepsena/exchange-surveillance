"""
Etiketler: Parquet, Kafka'ya GİTMEZ (SIMULATION.md §5). Gün başına bir dosya; her klasör tek tablo olarak okunur:
    pyarrow.dataset.dataset("data/sim/labels/orders_labels").to_table()
"""
from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ACCOUNTS = pa.schema([
    ("symbol", pa.string()), ("account_id", pa.int64()), ("trader_type", pa.string()),
    ("is_manipulator", pa.bool_()), ("group_id", pa.string()), ("params", pa.string()),
])
EPISODES = pa.schema([
    ("symbol", pa.string()), ("episode_id", pa.string()), ("type", pa.string()),
    ("account_ids", pa.list_(pa.int64())), ("start_ts", pa.int64()), ("end_ts", pa.int64()),
    ("variant", pa.string()), ("params", pa.string()),
])
ORDERS = pa.schema([
    ("symbol", pa.string()), ("account_id", pa.int64()), ("client_order_id", pa.string()),
    ("tick", pa.int64()), ("ts", pa.int64()), ("trader_type", pa.string()), ("is_manipulative", pa.bool_()),
    ("role", pa.string()), ("episode_id", pa.string()),
])


def _with_json_params(rows: list[dict]) -> list[dict]:
    return [{**r, "params": json.dumps(r["params"], sort_keys=True)} for r in rows]


def write_day(result, labels_dir: Path) -> None:
    symbol = result.config["symbol"]
    tables = {
        "accounts": pa.Table.from_pylist(_with_json_params(result.accounts), schema=ACCOUNTS),
        "episodes": pa.Table.from_pylist(_with_json_params(result.episodes), schema=EPISODES),
        "orders_labels": pa.Table.from_pylist(result.order_labels, schema=ORDERS),
    }
    for name, table in tables.items():
        d = labels_dir / name
        d.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, d / f"{symbol}.parquet")

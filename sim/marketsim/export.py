"""
Raw data export: B3 reads ONLY these files, never Kafka.

  data/raw/events/day=001/part-0.parquet   # the day's engine-events, in the order the engine wrote them
  data/raw/manifest.json                   # git commit, per-day seed + config, counts, generation time

The event table is "wide": each event type's fields are separate columns, null where a type lacks them. Column
names are the same as in the JSON. kafka_partition / kafka_offset give the event's position in engine-events
(null with the local engine).

verify(), from the files only: (1) do the manifest counts match the Parquet files, (2) does every labelled order have
exactly one OrderAccepted/OrderRejected (and vice versa), (3) can the command count be rebuilt from the events.
"""
from __future__ import annotations

import datetime as dt
import json
import subprocess
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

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


def day_dir(raw: Path, day: int) -> Path:
    return raw / "events" / f"day={day:03d}"


def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def git_state(repo: Path) -> dict:
    def git(*args):
        return subprocess.run(["git", *args], cwd=repo, capture_output=True, text=True, check=True).stdout.strip()
    try:
        return {"commit": git("rev-parse", "HEAD"), "dirty": bool(git("status", "--porcelain"))}
    except (subprocess.CalledProcessError, FileNotFoundError):
        return {"commit": None, "dirty": None}


def command_count_from_events(types: Counter, cancels_user: int) -> int:
    """Every command has EXACTLY one result event: NewOrder → Accepted|Rejected, Cancel → Cancelled(USER)|CancelRejected."""
    return types["OrderAccepted"] + types["OrderRejected"] + cancels_user + types["CancelRejected"]


def write_day_events(raw: Path, day: int, events: list[dict], offsets: list[tuple[int, int]] | None) -> Path:
    if offsets is not None and len(offsets) != len(events):
        raise ValueError(f"{len(events)} events but {len(offsets)} offsets")
    cols = {f.name: [] for f in EVENT_SCHEMA}
    for i, e in enumerate(events):
        for name in cols:
            cols[name].append(e.get(name))
        if offsets is not None:
            cols["kafka_partition"][-1], cols["kafka_offset"][-1] = offsets[i]
    d = day_dir(raw, day)
    d.mkdir(parents=True, exist_ok=True)
    path = d / "part-0.parquet"
    pq.write_table(pa.table(cols, schema=EVENT_SCHEMA), path)
    return path


class Manifest:
    def __init__(self, raw: Path, repo: Path, engine: str, seed: int | None):
        self.path = raw / "manifest.json"
        self.data = json.loads(self.path.read_text()) if self.path.exists() else {"days": {}}
        self.data.update({"engine": engine, "seed": seed, "git": git_state(repo), "updated_at": _now()})
        self.data.setdefault("created_at", _now())

    def add_day(self, cfg: dict, commands: int, events: list[dict], order_labels: int, files: dict) -> None:
        types = Counter(e["type"] for e in events)
        self.data["days"][f"{cfg['day']:03d}"] = {
            "symbol": cfg["symbol"], "split": cfg["split"], "seed": cfg["seed"], "config": cfg,
            "commands": commands, "events": len(events), "events_by_type": dict(sorted(types.items())),
            "order_labels": order_labels, "files": files, "generated_at": _now(),
            "git": self.data["git"],
        }
        self.save()

    def set(self, key: str, value) -> None:
        self.data[key] = value
        self.save()

    def save(self) -> None:
        self.data["updated_at"] = _now()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=2, sort_keys=False, ensure_ascii=False))
        tmp.replace(self.path)


def verify(root: Path) -> list[str]:
    """Verifies every day from the files only. Returns a list of problems (empty = everything consistent)."""
    raw = root / "raw"
    manifest = json.loads((raw / "manifest.json").read_text())
    problems: list[str] = []
    for key, m in sorted(manifest["days"].items()):
        day = int(key)
        sym = m["symbol"]
        ev = pq.read_table(day_dir(raw, day) / "part-0.parquet").to_pydict()
        n = len(ev["type"])
        types = Counter(ev["type"])
        user_cancels = sum(1 for t, r in zip(ev["type"], ev["reason"])
                           if t == "OrderCancelled" and r == "USER_REQUESTED")

        if n != m["events"]:
            problems.append(f"{sym}: manifest says {m['events']} events, Parquet has {n}")
        if dict(sorted(types.items())) != m["events_by_type"]:
            problems.append(f"{sym}: event counts by type do not match the manifest")
        if command_count_from_events(types, user_cancels) != m["commands"]:
            problems.append(f"{sym}: the events imply {command_count_from_events(types, user_cancels)} commands, "
                            f"the manifest says {m['commands']}")
        if set(ev["symbol"]) != {sym}:
            problems.append(f"{sym}: events from another symbol: {set(ev['symbol']) - {sym}}")
        offs = [o for o in ev["kafka_offset"] if o is not None]
        if offs and offs != sorted(offs):
            problems.append(f"{sym}: Kafka offsets are not in order")

        labels = pq.read_table(root / "sim" / "labels" / "orders_labels" / f"{sym}.parquet").to_pydict()
        if len(labels["client_order_id"]) != m["order_labels"]:
            problems.append(f"{sym}: manifest says {m['order_labels']} labels, Parquet has {len(labels['client_order_id'])}")
        results = Counter((s, a, c) for t, s, a, c in zip(ev["type"], ev["symbol"], ev["accountId"], ev["clientOrderId"])
                          if t in ("OrderAccepted", "OrderRejected"))
        label_keys = Counter(zip(labels["symbol"], labels["account_id"], labels["client_order_id"]))
        not_one = [k for k in label_keys if results[k] != 1 or label_keys[k] != 1]
        orphans = results.keys() - label_keys.keys()
        if not_one or orphans:
            problems.append(f"{sym}: label↔event join is not 1:1 ({len(not_one)} labels, {len(orphans)} results without a label)")
    return problems

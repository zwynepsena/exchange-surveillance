"""
Ham veri dışa aktarımı: B3 YALNIZCA bu dosyaları okur, Kafka'yı asla.

  data/raw/events/day=001/part-0.parquet   # günün engine-events'i, motorun yazdığı sırayla
  data/raw/manifest.json                   # git commit, gün başına seed + config, sayılar, üretim zamanı

Olay tablosu "geniş"tir: her olay türünün alanları ayrı sütun, türde olmayanlar null. Sütun adları JSON'dakiyle
aynıdır. kafka_partition / kafka_offset olayın engine-events'teki yeridir (yerel motorda null).

verify(): yalnızca dosyalardan, (1) manifest sayıları Parquet ile tutuyor mu, (2) her etiketli emir için tam
olarak bir OrderAccepted/OrderRejected var mı (ve tersi), (3) komut sayısı olaylardan yeniden çıkıyor mu.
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
    """Her komutun TAM OLARAK bir sonuç olayı vardır: NewOrder → Accepted|Rejected, Cancel → Cancelled(USER)|CancelRejected."""
    return types["OrderAccepted"] + types["OrderRejected"] + cancels_user + types["CancelRejected"]


def write_day_events(raw: Path, day: int, events: list[dict], offsets: list[tuple[int, int]] | None) -> Path:
    if offsets is not None and len(offsets) != len(events):
        raise ValueError(f"{len(events)} olay ama {len(offsets)} offset")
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
    """Bütün günleri yalnızca dosyalardan doğrular. Sorun listesi döner (boş = her şey tutarlı)."""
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
            problems.append(f"{sym}: manifest {m['events']} olay, Parquet {n}")
        if dict(sorted(types.items())) != m["events_by_type"]:
            problems.append(f"{sym}: olay türü sayıları manifest ile tutmuyor")
        if command_count_from_events(types, user_cancels) != m["commands"]:
            problems.append(f"{sym}: olaylardan {command_count_from_events(types, user_cancels)} komut çıkıyor, "
                            f"manifest {m['commands']}")
        if set(ev["symbol"]) != {sym}:
            problems.append(f"{sym}: başka sembolden olay var: {set(ev['symbol']) - {sym}}")
        offs = [o for o in ev["kafka_offset"] if o is not None]
        if offs and offs != sorted(offs):
            problems.append(f"{sym}: Kafka offset'leri sıralı değil")

        labels = pq.read_table(root / "sim" / "labels" / "orders_labels" / f"{sym}.parquet").to_pydict()
        if len(labels["client_order_id"]) != m["order_labels"]:
            problems.append(f"{sym}: manifest {m['order_labels']} etiket, Parquet {len(labels['client_order_id'])}")
        results = Counter((s, a, c) for t, s, a, c in zip(ev["type"], ev["symbol"], ev["accountId"], ev["clientOrderId"])
                          if t in ("OrderAccepted", "OrderRejected"))
        label_keys = Counter(zip(labels["symbol"], labels["account_id"], labels["client_order_id"]))
        not_one = [k for k in label_keys if results[k] != 1 or label_keys[k] != 1]
        orphans = results.keys() - label_keys.keys()
        if not_one or orphans:
            problems.append(f"{sym}: etiket↔olay birleşimi 1:1 değil ({len(not_one)} etiket, {len(orphans)} etiketsiz sonuç)")
    return problems

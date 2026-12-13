"""
Command line. The output root defaults to data/ in the repo (data/local/ with the local engine):

  data/sim/days/SIM-D001/{config.yaml, report.yaml}
  data/sim/labels/{accounts,episodes,orders_labels}/SIM-D001.parquet
  data/raw/events/day=001/part-0.parquet       ← B3 reads only data/raw and the labels, never Kafka
  data/raw/manifest.json

  # Real data: Kafka + the Java engine (first: docker compose up -d; mvn -q compile exec:exec)
  uv run marketsim generate --seed 42 --days 1-30

  # Quick experiments / parameter tuning: Python reference engine, no Kafka. The data is NOT used for B3.
  uv run marketsim generate --seed 42 --days 1-5 --engine local

  # Regenerate a single day from its own config.yaml
  uv run marketsim run ../data/sim/days/SIM-D001/config.yaml

  # Verify the files (manifest ↔ Parquet, label ↔ event 1:1)
  uv run marketsim verify
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import yaml

from . import config as cfgmod
from . import export, labels, report
from .gateway import KafkaGateway, LocalGateway
from .simulator import run_day

REPO_ROOT = Path(__file__).resolve().parents[2]


def _days(spec: str) -> list[int]:
    days = []
    for part in spec.split(","):
        a, _, b = part.partition("-")
        days.extend(range(int(a), int(b or a) + 1))
    return days


def _gateway(args, symbol):
    if args.engine == "local":
        return LocalGateway(symbol)
    return KafkaGateway(args.bootstrap, symbol)


def _run_one(cfg: dict, args, root: Path, manifest: export.Manifest) -> dict:
    sim_dir = root / "sim"
    day_dir = sim_dir / "days" / cfg["symbol"]
    cfgmod.write_config(cfg, day_dir / "config.yaml")
    cfg = cfgmod.read_config(day_dir / "config.yaml")     # single source of truth: the config as written to disk

    started = time.monotonic()
    gw = _gateway(args, cfg["symbol"])
    try:
        result = run_day(cfg, gw, progress=lambda t, n: print(f"\r  {cfg['symbol']} tick {t}/{cfg['ticks']}, "
                                                              f"{n} commands", end="", file=sys.stderr))
    finally:
        gw.close()
    print("\r", end="", file=sys.stderr)

    # Raw data + labels + manifest
    events_path = export.write_day_events(root / "raw", cfg["day"], result.events, getattr(gw, "offsets", None))
    labels.write_day(result, sim_dir / "labels")
    rel = lambda p: str(p.relative_to(root))
    manifest.add_day(cfg, len(result.commands), result.events, len(result.order_labels), files={
        "events": rel(events_path),
        **{name: rel(sim_dir / "labels" / name / f"{cfg['symbol']}.parquet")
           for name in ("accounts", "episodes", "orders_labels")},
        "config": rel(day_dir / "config.yaml"), "report": rel(day_dir / "report.yaml"),
    })

    rep = report.day_report(result)
    rep["engine"] = args.engine
    rep["seconds"] = round(time.monotonic() - started, 1)
    (day_dir / "report.yaml").write_text(yaml.safe_dump(rep, sort_keys=False, allow_unicode=True), encoding="utf-8")
    auc = rep["single_feature_auc"]
    print(f"{rep['symbol']} [{rep['split']}] {rep['commands']} commands, {rep['trades']} trades, "
          f"spread {rep['avg_spread_ticks']}, "
          f"manip accounts {rep['manipulator_account_ratio']:.1%}, manip orders {rep['manipulative_order_ratio']:.2%}, "
          f"max AUC {max(auc.values()):.3f}{' (day warning > 0.95)' if rep['auc_warning'] else ''}, "
          f"integrity {'OK' if rep['label_integrity_problems'] == 0 else 'ERROR'} ({rep['seconds']} s)", flush=True)

    # Keep only a small summary for the pooled AUC (so 30 days of events don't stay in memory)
    feats = report.account_features(result.events, cfg["day_start_ms"] + cfg["ticks"] * 1000)
    manip = {a["account_id"] for a in result.accounts if a["is_manipulator"]}
    return {"report": rep, "split": cfg["split"], "features": feats, "manipulators": manip}


def _acceptance(runs: list[dict]) -> dict:
    """Formal acceptance: per split, with the days pooled, single-feature AUC ≤ 0.95."""
    out = {}
    for split in ("train", "val", "test"):
        rs = [r for r in runs if r["split"] == split]
        if not rs:
            continue
        sep = report.pooled_separability([(r["features"], r["manipulators"]) for r in rs])
        out[split] = {"days": len(rs), "single_feature_auc": sep,
                      "pass": all(v <= report.AUC_LIMIT for v in sep.values()),
                      "day_warnings": [r["report"]["symbol"] for r in rs if r["report"]["auc_warning"]]}
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="marketsim")
    sub = ap.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="sample and generate days")
    g.add_argument("--seed", type=int, required=True)
    g.add_argument("--days", default="1-30", help="e.g. 1-30 or 1,5,26-30")
    g.add_argument("--ticks", type=int, default=cfgmod.DEFAULT_TICKS)

    r = sub.add_parser("run", help="regenerate a single day from its config.yaml")
    r.add_argument("config", type=Path)

    v = sub.add_parser("verify", help="manifest ↔ Parquet and label ↔ event consistency (from files only)")

    for p in (g, r, v):
        p.add_argument("--engine", choices=("kafka", "local"), default="kafka")
        p.add_argument("--root", type=Path, default=None, help="default: data/ (kafka) or data/local/ (local)")
    for p in (g, r):
        p.add_argument("--bootstrap", default="localhost:9092")
    args = ap.parse_args(argv)
    root = args.root or (REPO_ROOT / "data" if args.engine == "kafka" else REPO_ROOT / "data" / "local")

    if args.cmd == "verify":
        problems = export.verify(root)
        for msg in problems:
            print(msg, file=sys.stderr)
        print("verify: OK" if not problems else f"verify: {len(problems)} problems")
        return 1 if problems else 0

    if args.cmd == "run":
        cfgs = [cfgmod.read_config(args.config)]
        seed = cfgs[0]["seed"]
    else:
        cfgs = [cfgmod.sample_day_config(args.seed, d, args.ticks) for d in _days(args.days)]
        seed = args.seed

    manifest = export.Manifest(root / "raw", REPO_ROOT, args.engine, seed)
    if manifest.data["git"]["dirty"]:
        print("WARNING: the working tree has uncommitted changes; the commit in the manifest does not fully identify the data.",
              file=sys.stderr)
    runs = [_run_one(c, args, root, manifest) for c in cfgs]

    acceptance = _acceptance(runs)
    for split, a in acceptance.items():
        print(f"Acceptance ({split}, {a['days']} days pooled): {a['single_feature_auc']} → "
              f"{'PASS' if a['pass'] else 'FAIL'}; day warnings: {a['day_warnings'] or 'none'}")
    if len(cfgs) > 1:
        manifest.set("acceptance", acceptance)

    bad = [x["report"]["symbol"] for x in runs if x["report"]["label_integrity_problems"]]
    if bad:
        print(f"Label integrity FAILED: {bad}", file=sys.stderr)
    return 1 if bad or not all(a["pass"] for a in acceptance.values()) else 0


if __name__ == "__main__":
    raise SystemExit(main())

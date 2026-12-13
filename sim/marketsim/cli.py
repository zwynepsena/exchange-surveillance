"""
Komut satırı.

  # Gerçek veri: Kafka + Java motoru (önce: docker compose up -d; mvn -q compile exec:exec)
  uv run marketsim generate --seed 42 --days 1-30

  # Hızlı deneme / parametre ayarı: Python referans motoru, Kafka yok. Veri B3 için KULLANILMAZ.
  uv run marketsim generate --seed 42 --days 1-5 --engine local

  # Tek bir günü kendi config.yaml'ından yeniden üret
  uv run marketsim run ../data/sim/days/SIM-D001/config.yaml
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import yaml

from . import config as cfgmod
from . import labels, report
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


def _run_one(cfg: dict, args, out: Path) -> dict:
    day_dir = out / "days" / cfg["symbol"]
    cfgmod.write_config(cfg, day_dir / "config.yaml")
    cfg = cfgmod.read_config(day_dir / "config.yaml")     # tek kaynak: diske yazılan yapılandırma

    started = time.monotonic()
    gw = _gateway(args, cfg["symbol"])
    try:
        result = run_day(cfg, gw, progress=lambda t, n: print(f"\r  {cfg['symbol']} tick {t}/{cfg['ticks']}, "
                                                              f"{n} komut", end="", file=sys.stderr))
    finally:
        gw.close()
    print("\r", end="", file=sys.stderr)

    labels.write_day(result, out / "labels")
    rep = report.day_report(result)
    rep["engine"] = args.engine
    rep["seconds"] = round(time.monotonic() - started, 1)
    (day_dir / "report.yaml").write_text(yaml.safe_dump(rep, sort_keys=False, allow_unicode=True), encoding="utf-8")
    auc = rep["single_feature_auc"]
    print(f"{rep['symbol']} [{rep['split']}] {rep['commands']} komut, {rep['trades']} işlem, "
          f"spread {rep['avg_spread_ticks']}, "
          f"manip hesap {rep['manipulator_account_ratio']:.1%}, manip emir {rep['manipulative_order_ratio']:.2%}, "
          f"max AUC {max(auc.values()):.3f}{' FAZLA KOLAY' if rep['too_easy'] else ''}, "
          f"bütünlük {'OK' if rep['label_integrity_problems'] == 0 else 'HATA'} ({rep['seconds']} sn)")
    return {"report": rep, "result": result}


def _pooled_auc(results: list) -> dict:
    """Bütün günlerin hesaplarını birleştirip tekil özellik AUC'si."""
    pos = {f: [] for f in report.FEATURES}
    neg = {f: [] for f in report.FEATURES}
    for r in results:
        cfg = r.config
        feats = report.account_features(r.events, cfg["day_start_ms"] + cfg["ticks"] * 1000)
        manip = {a["account_id"] for a in r.accounts if a["is_manipulator"]}
        for acc, f in feats.items():
            for name in report.FEATURES:
                (pos if acc in manip else neg)[name].append(f[name])
    out = {}
    for name in report.FEATURES:
        a = report.auc(pos[name], neg[name])
        out[name] = round(max(a, 1 - a), 4)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="marketsim")
    sub = ap.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="günleri örnekle ve üret")
    g.add_argument("--seed", type=int, required=True)
    g.add_argument("--days", default="1-30", help="ör. 1-30 ya da 1,5,26-30")
    g.add_argument("--ticks", type=int, default=cfgmod.DEFAULT_TICKS)

    r = sub.add_parser("run", help="tek günü config.yaml'dan yeniden üret")
    r.add_argument("config", type=Path)

    for p in (g, r):
        p.add_argument("--engine", choices=("kafka", "local"), default="kafka")
        p.add_argument("--bootstrap", default="localhost:9092")
        p.add_argument("--out", type=Path, default=None,
                       help="varsayılan: data/sim (kafka) ya da data/sim-local (local)")
    args = ap.parse_args(argv)
    out = args.out or REPO_ROOT / "data" / ("sim" if args.engine == "kafka" else "sim-local")

    if args.cmd == "run":
        cfgs = [cfgmod.read_config(args.config)]
    else:
        cfgs = [cfgmod.sample_day_config(args.seed, d, args.ticks) for d in _days(args.days)]

    runs = [_run_one(c, args, out) for c in cfgs]
    if len(runs) > 1:
        for split in ("train", "val", "test"):
            rs = [x["result"] for x in runs if x["report"]["split"] == split]
            if rs:
                print(f"Birleşik tekil özellik AUC ({split}, {len(rs)} gün): {_pooled_auc(rs)}")
    bad = [x["report"]["symbol"] for x in runs if x["report"]["label_integrity_problems"]]
    if bad:
        print(f"Etiket bütünlüğü HATALI: {bad}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

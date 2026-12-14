"""
Command line for the detector (B3-B5). Reads only data/raw and the label files, never the simulator.

  uv run surveillance build                 # features + window labels → data/features/w300.parquet (also w60, w1800)
  uv run surveillance eda                   # B3: reports/b3-eda/
  uv run surveillance select                # B4: fit on train, choose on val, freeze → data/models/, reports/b4/SELECTION.md
  uv run surveillance evaluate              # B4: the frozen model on val (debugging; never touches test)
  uv run surveillance evaluate --evaluate-test   # B4: the test evaluation, logged to reports/b4/test_runs.jsonl
  uv run surveillance live                  # B5: engine-events → alerts (Kafka)
  uv run surveillance panel                 # B5: Streamlit panel
"""
from __future__ import annotations

import argparse
import logging
import subprocess
import sys
from pathlib import Path


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="surveillance")
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build", help="build feature tables from data/raw")
    b.add_argument("--windows", default="60,300,1800", help="window sizes in seconds")
    sub.add_parser("eda", help="B3 exploratory analysis (train/val only)")
    sub.add_parser("select", help="B4 model selection on val; freezes the chosen model")
    sub.add_parser("ablation", help="B4: val PR-AUC without the top features (train/val only)")
    ev = sub.add_parser("evaluate", help="B4: the frozen model on val; on test only with --evaluate-test")
    ev.add_argument("--evaluate-test", action="store_true",
                    help="score the TEST split with the frozen selection and append the run to the test log")
    lv = sub.add_parser("live", help="B5 real-time detector")
    lv.add_argument("--bootstrap", default="localhost:9092")
    lv.add_argument("--group", default="surveillance")
    lv.add_argument("--symbol-prefix", default="", help="only symbols starting with this, e.g. LIVE-")
    lv.add_argument("--from-beginning", action="store_true")
    sub.add_parser("panel", help="B5 Streamlit panel")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")

    if args.cmd == "build":
        from . import dataset
        for w in (int(x) for x in args.windows.split(",")):
            print(dataset.build(window_ms=w * 1000))
    elif args.cmd == "eda":
        from . import eda
        print(eda.run())
    elif args.cmd == "select":
        from . import b4
        print(b4.select())
    elif args.cmd == "ablation":
        from . import b4
        print(b4.ablation())
    elif args.cmd == "evaluate":
        from . import b4, models
        try:
            print(b4.evaluate_test() if args.evaluate_test else b4.evaluate_val().to_string(index=False))
        except models.NotFrozen as e:
            print(f"refused: {e}", file=sys.stderr)
            return 2
    elif args.cmd == "live":
        from . import live
        live.run(args.bootstrap, args.group, args.symbol_prefix, args.from_beginning)
    elif args.cmd == "panel":
        panel = Path(__file__).with_name("panel.py")
        return subprocess.call([sys.executable, "-m", "streamlit", "run", str(panel)])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

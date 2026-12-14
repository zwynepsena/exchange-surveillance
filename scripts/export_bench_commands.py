"""
Rebuilds the exact command stream of some simulated days from their engine events, for the JMH benchmark (part D).

    cd sim && uv run python ../scripts/export_bench_commands.py            # days 1-5 → data/bench/replay.txt

Reads data/raw only; writes data/bench/ (git-ignored). The dataset is not changed.

Engine events determine the commands exactly: every NewOrder produces one OrderAccepted or OrderRejected (with the
engine-assigned orderId, in order), every Cancel produces one OrderCancelled(USER_REQUESTED) or CancelRejected.
Rejected orders are re-created so that the engine rejects them again for the same reason (and so orderIds, which
cancels refer to, stay aligned). Each day's header carries the event counts; the benchmark replays the day once at
startup and refuses to run if they differ.

Format, one command per line:
    # day=<n> symbol=<s> events=<n> trades=<n>
    N,<ts>,<accountId>,<clientOrderId>,<BUY|SELL>,<LIMIT|MARKET>,<price>,<qty>
    C,<ts>,<orderId>
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
REJECT_AS = {"INVALID_QUANTITY": ("LIMIT", 1, 0), "INVALID_PRICE": ("LIMIT", 0, 1),
             "DUPLICATE_CLIENT_ORDER_ID": ("LIMIT", 1, 1)}      # (type, price, qty) that reproduce the reason


def export_day(raw: Path, day: int, out) -> int:
    t = pq.read_table(raw / "events" / f"day={day:03d}" / "part-0.parquet").to_pylist()
    trades = sum(e["type"] == "TradeExecuted" for e in t)
    out.write(f"# day={day} symbol={t[0]['symbol']} events={len(t)} trades={trades}\n")
    n = 0
    for e in t:
        ty = e["type"]
        if ty == "OrderAccepted":
            price = e["price"] if e["orderType"] == "LIMIT" else 0
            out.write(f"N,{e['timestamp']},{e['accountId']},{e['clientOrderId']},{e['side']},{e['orderType']},"
                      f"{price},{e['quantity']}\n")
        elif ty == "OrderRejected":
            otype, price, qty = REJECT_AS[e["reason"]]
            out.write(f"N,{e['timestamp']},{e['accountId']},{e['clientOrderId']},BUY,{otype},{price},{qty}\n")
        elif ty == "CancelRejected" or (ty == "OrderCancelled" and e["reason"] == "USER_REQUESTED"):
            out.write(f"C,{e['timestamp']},{e['orderId']}\n")
        else:
            continue
        n += 1
    return n


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", default="1-5", help="e.g. 1-5 or 1,2,3")
    ap.add_argument("--data", type=Path, default=ROOT / "data")
    args = ap.parse_args()
    a, _, b = args.days.partition("-")
    days = list(range(int(a), int(b) + 1)) if b else [int(x) for x in args.days.split(",")]
    out_path = args.data / "bench" / "replay.txt"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    total = 0
    with open(out_path, "w") as out:
        for d in days:
            total += export_day(args.data / "raw", d, out)
    (out_path.parent / "replay.json").write_text(json.dumps({"days": days, "commands": total}) + "\n")
    print(f"{total} commands from days {days} → {out_path}")


if __name__ == "__main__":
    main()

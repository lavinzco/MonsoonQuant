"""Offline diagnostics for BULK ledgers. No submission, cancellation or network calls.

The tests select historical fills, holding subsequent observations fixed. They
cannot estimate replacement fills, missed exits or counterfactual account PnL.
"""
import argparse
from collections import defaultdict
import json
import math
from pathlib import Path


def review(rows, age_ms=30000, adverse_bps=0.35, min_position=50):
    marks = {}
    fills = {}
    pos = None
    mismatches = 0
    for row in rows:
        event = row.get("event")
        if event == "AccountSnapshot":
            reported = float(row["net_size"])
            if pos is not None and abs(pos - reported) > 1e-8:
                mismatches += 1
            pos = reported
        elif event == "Fill":
            key = row["trade_id"]
            if key in fills:
                raise ValueError(f"duplicate fill {key}")
            if pos is None:
                raise ValueError("need an initial account snapshot before fills")
            sign = 1 if row["is_buy"] else -1
            size = abs(float(row["size"]))
            price = float(row["price"])
            if not all(math.isfinite(x) for x in (price, size, pos)) or min(size, price) <= 0:
                raise ValueError(f"invalid fill {key}")
            close = min(size, max(-sign * pos, 0))
            add = sign * pos * price >= min_position
            age = row.get("order_age_ms")
            residual = row.get("ref_residual_bps")
            adverse = (age is not None and age >= age_ms and residual is not None
                       and sign * residual <= -adverse_bps)
            fills[key] = (size * price, close * price, add, adverse)
            pos += sign * size
        elif event == "Markout" and row["horizon_secs"] == 30:
            key = row["trade_id"]
            if key in marks:
                raise ValueError(f"duplicate 30s markout {key}")
            marks[key] = float(row["markout_bps"])
    if not fills or mismatches:
        raise ValueError(f"cannot verify fill path: {len(fills)} fills, {mismatches} snapshot conflicts")
    groups = defaultdict(lambda: dict(n=0, usd=0.0, markout_usd=0.0))
    for key, (total, closing, add, adverse) in fills.items():
        opening = total - closing
        for name, usd in [
            ("all", total), ("closing", closing), ("opening", opening),
            ("same_side_add", opening if add else 0),
            ("aged_adverse_entry", opening if adverse else 0),
            ("either_entry_filter", opening if add or adverse else 0),
        ]:
            g = groups[name]
            if usd > 1e-8:
                g["n"] += 1
                g["usd"] += usd
                g["markout_usd"] += usd * marks[key] / 10000
    return groups


def self_test():
    rows = [
        dict(event="AccountSnapshot", net_size=1),
        dict(event="Fill", trade_id="a", price=100, size=1, is_buy=True,
             order_age_ms=30000, ref_residual_bps=-0.4),
        dict(event="Fill", trade_id="b", price=100, size=3, is_buy=False,
             order_age_ms=30000, ref_residual_bps=0.4),
        dict(event="AccountSnapshot", net_size=-1),
        *[dict(event="Markout", trade_id=k, horizon_secs=30, markout_bps=-1) for k in "ab"],
    ]
    result = review(rows)
    assert result["same_side_add"]["usd"] == 100
    assert result["aged_adverse_entry"]["usd"] == 200
    assert result["either_entry_filter"]["usd"] == 200
    assert result["closing"]["usd"] == 200
    assert result["all"]["markout_usd"] == -0.04
    print("bulk_shadow_review self-test passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ledger", type=Path, nargs="?")
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--age-ms", type=int, default=30000)
    parser.add_argument("--adverse-bps", type=float, default=0.35)
    parser.add_argument("--min-position", type=float, default=50)
    args = parser.parse_args()
    if args.self_test:
        self_test()
    elif args.ledger:
        with args.ledger.open(encoding="utf-8-sig") as source:
            summary = review((json.loads(line) for line in source if line.strip()),
                             args.age_ms, args.adverse_bps, args.min_position)
        print("Observed fills only. Rows overlap. Values are 30s markouts, not simulated PnL.")
        for label, data in summary.items():
            print(f"{label:22s} {data['n']:4d} {data['usd']:10.2f} USD {data['markout_usd']:+.6f} USD")
    else:
        parser.error("provide a complete ledger or --self-test")

"""Compare private BULK fills with non-overlapping paper_bulk logs, without order identifiers."""
import argparse
import csv
import json
import sys
from bisect import bisect_right
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path


def utc_ns(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError("UTC offset required")
    # datetime only preserves microseconds. Keep the remaining RFC3339 digits.
    fraction = value.partition(".")[2].split("+")[0].split("-")[0].rstrip("Z")
    seconds = int(dt.astimezone(timezone.utc).replace(microsecond=0).timestamp())
    return seconds * 10**9 + int((fraction + "000000000")[:9])


def trace_cutoff(fill, receipt):
    raw = fill.get("exchange_timestamp_raw") or 0
    if raw <= 0:
        return receipt, "receipt"
    source = raw * (10**6 if raw < 10**13 else 1000 if raw < 10**16 else 1)
    # Never allow an ahead-of-wall-clock exchange timestamp to include later quotes.
    return min(source, receipt), "exchange" if source <= receipt else "clock_skew"


def live_quotes(paths):
    traces = defaultdict(list)
    for path in paths:
        with path.open(encoding="utf-8-sig") as stream:
            for line in stream:
                if "quote_trace_before_budget" not in line:
                    continue
                record = json.loads(line)
                fields = record["fields"]
                if fields.get("message") == "quote_trace_before_budget":
                    if "ts_ns" not in fields:
                        fields["ts_ns"] = utc_ns(record["timestamp"])
                    traces[fields["symbol"]].append(fields)
    for rows in traces.values():
        rows.sort(key=lambda x: x["ts_ns"])
    if not traces:
        raise ValueError("no live quote traces found, check BULK_TRACE_QUOTES=1 and INFO logging")
    return traces


def compare_quotes(live, replay, fill, receipt, start, max_age_ms):
    cutoff, clock = trace_cutoff(fill, receipt)
    side = "bid" if fill["is_buy"] else "ask"
    result = dict(trace_clock=clock, trace_status="", differences="")
    snapshots = {}
    for label, rows in (("live", live), ("replay", replay)):
        i = bisect_right(rows, cutoff - 1, key=lambda x: x["ts_ns"])
        x = rows[i - 1] if i and rows[i - 1]["ts_ns"] >= start else None
        age = (cutoff - x["ts_ns"]) / 1e6 if x else None
        result[label + "_age_ms"] = age
        if not x or age > max_age_ms:
            result["trace_status"] += label + ("_missing " if not x else "_stale ")
            x = {}
        data = dict(bid=x.get("bid"), ask=x.get("ask"), net=x.get("net_size"),
                    reason=x.get("reason"), action=x.get(side + "_action"),
                    resting=x.get("resting_" + side))
        result.update({label + "_" + key: value for key, value in data.items()})
        snapshots[label] = data
        if label == "replay":
            result["replay_allowed"] = x["allowed"][int(side == "ask")] if x else None
    result["trace_status"] = result["trace_status"].strip() or "paired"
    if result["trace_status"] == "paired":
        different = []
        for key, value in snapshots["live"].items():
            other = snapshots["replay"][key]
            if isinstance(value, (int, float)) and isinstance(other, (int, float)):
                if abs(value - other) <= 1e-8:
                    continue
            if value != other:
                different.append(key)
        result["differences"] = "|".join(different) or "none"
    return result

def reconcile(ledger, logs, window_ms=200, live_logs=(), max_age_ms=500):
    if max_age_ms <= 0:
        raise ValueError("max_age_ms must be positive")
    live = live_quotes(live_logs) if live_logs else {}
    replay = defaultdict(list)
    intervals, simulated, orders = [], [], []
    for path in logs:
        with path.open(encoding="utf-8") as stream:
            run = json.loads(next(stream))
            if run["ev"] != "run" or run["approximate"]:
                raise ValueError(f"{path}: expected strict replay")
            active, sizes = {}, {}
            for row in map(json.loads, stream):
                event = row["ev"]
                if event == "quote_trace" and live:
                    replay[run["start"]].append(row)
                elif event == "accepted":
                    row["size"] = sizes[row["id"]]
                    active[row["id"]] = row
                    orders.append(row)
                elif event == "canceled":
                    if row["id"] in active:
                        active.pop(row["id"])["end"] = row["ts_ns"]
                elif event == "fill":
                    row["segment"] = run["start"]
                    simulated.append(row)
                    order = active[row["id"]]
                    order["filled"] = order.get("filled", 0.) + row["sz"]
                    if row.get("done", order["filled"] >= order["size"] - 1e-12):
                        active.pop(row["id"])["end"] = row["ts_ns"]
                elif event == "submit":
                    sizes[row["id"]] = row["sz"]
            if row["ev"] != "summary" or not row["complete"]:
                raise ValueError(f"{path}: incomplete replay")
            start = run["start"]
            end = start + round(row["duration_s"] * 1e9)
            if any(start <= b and end >= a for a, b, _ in intervals):
                raise ValueError("overlapping replay logs")
            if live:
                if row.get("probe") != "Shadow" or not replay[start]:
                    raise ValueError(f"{path}: live comparison requires a --probe shadow replay")
                if run["symbol"] not in live:
                    raise ValueError(f"{path}: no live traces for replay symbol")
                replay[start].sort(key=lambda x: x["ts_ns"])
            intervals.append((start, end, run["symbol"]))
            for order in active.values():
                order["end"] = end
    actual = []
    with ledger.open(encoding="utf-8-sig") as stream:
        for f in map(json.loads, stream):
            if f["event"] != "Fill" or not f["maker"]:
                continue
            ts = utc_ns(f["ts_utc"])
            for a, b, symbol in intervals:
                if a <= ts <= b and f["symbol"] == symbol:
                    actual.append((ts, f, a))
    used = set()
    for ts, f, segment in sorted(actual, key=lambda v: v[0]):
        side = "buy" if f["is_buy"] else "sell"
        def same(x):
            return x["side"] == side and abs(x["px"] - f["price"]) < 1e-8
        candidates = [(abs(x["ts_ns"] - ts), i) for i, x in enumerate(simulated)
                      if x["segment"] == segment and i not in used and same(x) and abs(x["ts_ns"] - ts) <= window_ms * 1e6]
        match = None
        if candidates:
            _, idx = min(candidates)
            used.add(idx)
            match = simulated[idx]
            status = "matched"
        else:
            resting = [x for x in orders if x["ts_ns"] <= ts <= x["end"] and x["side"] == side]
            if any(same(x) for x in resting):
                status = "same_price_unfilled"
            elif resting:
                status = "different_price"
            else:
                status = "no_same_side_order"
        extra = compare_quotes(live[f["symbol"]], replay[segment], f, ts, segment, max_age_ms) if live else {}
        yield dict(time=f["ts_utc"], side=side, price=f["price"], actual_size=f["size"],
                   status=status, simulated_size=match["sz"] if match else None,
                   lag_ms=(match["ts_ns"] - ts) / 1e6 if match else None,
                   matched_usd=min(f["size"], match["sz"]) * f["price"] if match else 0., **extra)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("ledger", type=Path)
    cli.add_argument("logs", nargs="+", type=Path)
    cli.add_argument("--live-trace", type=Path, action="append", default=[],
                     help="BULK JSON log with quote_trace_before_budget events, repeat for restarts")
    cli.add_argument("--max-age-ms", type=int, default=500)
    args = cli.parse_args()
    try:
        rows = list(reconcile(args.ledger, args.logs, live_logs=args.live_trace, max_age_ms=args.max_age_ms))
    except (ValueError, KeyError, OSError, StopIteration) as error:
        cli.error(str(error))
    if not rows:
        cli.error("no maker fills within the replay intervals")
    writer = csv.DictWriter(sys.stdout, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)

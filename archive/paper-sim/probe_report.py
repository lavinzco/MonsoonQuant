"""Summarize one or more complete paper_bulk replay logs as CSV on stdout."""
import csv
import json
import sys
from pathlib import Path


def summarize(path):
    accepted, observed, fills = set(), set(), {}
    alerts = {name: {} for name in ("basis", "gap", "aged")}
    cancels = 0
    net = peak = held = reversals = exposure = dust = 0
    last = None
    with path.open(encoding="utf8") as stream:
        run = json.loads(next(stream))
        if run["ev"] != "run":
            raise ValueError(f"{path}: missing run")
        for line in stream:
            row = json.loads(line)
            ev, oid = row["ev"], row.get("id")
            if ev == "accepted":
                accepted.add(oid)
            elif ev == "cancel_req":
                cancels += 1
            elif ev == "fill":
                if exposure >= 1:
                    elapsed = (row["ts_ns"] - last) / 1e9
                    held += elapsed
                    if exposure < run["min_notional"]:
                        dust += elapsed
                    if net * row["net_size"] < 0 and abs(row["net_size"] * row["px"]) >= 1:
                        reversals += 1
                last, net = row["ts_ns"], row["net_size"]
                exposure = abs(net * row["px"])
                peak = max(peak, exposure)
                fills[oid] = last
            elif ev == "probe":
                observed.add(oid)
                if not row["opens"]:
                    continue
                for key, value, limit in (
                    ("basis", row["basis_bps"], 0.5),
                    ("gap", row["gap_bps"], 0.5),
                    ("aged", row["age_ms"], 5000),
                ):
                    if value is not None and value >= limit:
                        alerts[key].setdefault(oid, row)
    if row["ev"] != "summary" or not row["complete"] or row["total"] is None:
        raise ValueError(f"{path}: incomplete or unvalued replay")
    if exposure >= 1:
        elapsed = row["duration_s"] - (last - run["start"]) / 1e9
        held += elapsed
        if exposure < run["min_notional"]:
            dust += elapsed
    result = dict(log=path.name, mode=row.get("probe", "baseline"),
                  submit_ms=run["submit_ms"], cancel_ms=run["cancel_ms"],
                  accepted=len(accepted), sampled=len(observed), cancels=cancels,
                  fills=row["fills"], turnover=row["turnover"], total=row["total"],
                  realized=row["realized"], unrealized=row["unrealized"],
                  end_usd=net * row["valuation_mid"], peak_fill_usd=peak,
                  held_seconds=held, dust_seconds=dust, reversals=reversals)
    for key, hits in alerts.items():
        result[key + "_orders"] = len(hits)
        result[key + "_never_filled"] = len(hits.keys() - fills.keys())
        result[key + "_later_fill"] = sum(
            fills.get(oid, 0) > a["ts_ns"] + run["cancel_ms"] * 1_000_000
            for oid, a in hits.items())
        result[key + "_queue_progress"] = sum(
            a["initial_ahead"] > a["ahead"] + 1e-10 for a in hits.values())
    return result


if __name__ == "__main__":
    if not sys.argv[1:]:
        sys.exit("Usage: python probe_report.py LOG [LOG ...]")
    writer = None
    for name in sys.argv[1:]:
        result = summarize(Path(name))
        if writer is None:
            writer = csv.DictWriter(sys.stdout, fieldnames=result, lineterminator="\n")
            writer.writeheader()
        writer.writerow(result)

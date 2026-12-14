"""Split raw paper_bulk tapes or convert carry-mm 5/7-column captures.
Only complete, independently replayable segments receive a .jsonl suffix.
"""
import argparse
import gzip
import json
from pathlib import Path


class Writer:
    def __init__(self, directory):
        self.directory = directory
        self.index = 0
        self.file = None

    def start(self, mono, wall, header):
        self.index += 1
        self.base = mono
        self.last = 0
        self.seq = 0
        self.books = 0
        self.path = self.directory / f"segment-{self.index:04}.partial"
        self.file = self.path.open("x", encoding="utf8")
        self.emit(mono, wall, "control", "start", header)

    def emit(self, mono, wall, venue, kind, data):
        elapsed = mono - self.base
        if elapsed < self.last:
            raise ValueError("monotonic clock reversed")
        self.last = elapsed
        self.wall = wall
        self.seq += 1
        row = dict(seq=self.seq, mono_ns=elapsed, recv_ns=wall,
                   venue=venue, kind=kind, data=data)
        print(json.dumps(row, separators=(",", ":"), allow_nan=False), file=self.file)
        if venue == "bulk" and data.get("type") == "l2Snapshot":
            self.books += 1

    def end(self, reason):
        if self.file is None:
            return
        self.emit(self.base + self.last, self.wall, "control", "end", {"reason": reason})
        self.file.close()
        self.file = None
        if self.books:
            final = self.path.with_suffix(".jsonl")
            if final.exists():
                raise FileExistsError(final)
            self.path.rename(final)
            print(final, "snapshots", self.books, "end", reason)
        else:
            print("no BULK snapshot, incomplete", self.path)


def convert(source, directory, symbol="US500"):
    directory.mkdir(parents=True, exist_ok=False)
    out = Writer(directory)
    header = None
    ended = False
    previous = 0
    synced_ref = False
    fmt = None
    try:
        with (gzip.open if source.suffix == ".gz" else open)(source, "rt", encoding="utf8") as f:
            for line_no, line in enumerate(f, 1):
                row = json.loads(line)
                if ended:
                    raise ValueError("unexpected data after end")
                kind_format = "raw" if isinstance(row, dict) else len(row)
                if fmt is None:
                    fmt = kind_format
                if fmt != kind_format:
                    raise ValueError("mixed recording formats")
                if fmt == "raw":
                    if row["seq"] != line_no or row["mono_ns"] < previous:
                        raise ValueError(f"invalid sequence or clock on line {line_no}")
                    mono, wall = row["mono_ns"], row["recv_ns"]
                    previous = mono
                    venue, kind, data = row["venue"], row["kind"], row["data"]
                    if line_no == 1:
                        if kind != "start" or data["symbol"] != symbol + "-USD":
                            raise ValueError("wrong raw file or symbol")
                        header = data
                        out.start(mono, wall, header)
                        continue
                    if kind == "gap":
                        out.end("gap")
                        synced_ref = False
                        continue
                    if kind == "end":
                        if isinstance(data, dict) and data.get("bulk_trades_ack") is False:
                            raise ValueError("missing BULK trades acknowledgement")
                        if out.file:
                            out.emit(mono, wall, "control", "clock", None)
                        out.end("end")
                        ended = True
                        continue
                    if out.file is None:
                        # Start flat and wait for a fresh snapshot on both feeds.
                        out.start(mono, wall, header)
                    if venue == "lighter" and kind == "frame":
                        if data.get("type") == "subscribed/order_book":
                            synced_ref = True
                        if data.get("type") == "update/order_book" and not synced_ref:
                            continue
                    out.emit(mono, wall, venue, kind, data)
                    continue
                if fmt == 5:
                    seconds, recv, venue, kind, data = row
                    ts = None
                elif fmt == 7:
                    seconds, recv, asset, venue, kind, ts, data = row
                    if asset not in (None, symbol):
                        continue
                else:
                    raise ValueError("unsupported capture format")
                mono, wall = round(seconds * 1e9), round(recv * 1e9)
                if kind == "spec":
                    spec = data if fmt == 5 else data[symbol]
                    if header or spec["bulk"]["symbol"] != symbol + "-USD":
                        raise ValueError("invalid spec")
                    header = dict(version=1, snapshot_only=True, symbol=symbol + "-USD",
                                  lighter_id=spec.get("lighter", {}).get("market_id"))
                    out.start(mono, wall, header)
                    continue
                if not header:
                    raise ValueError("missing spec")
                if kind in ("gap", "end"):
                    out.end(kind)
                    ended = kind == "end" or fmt == 5
                    continue
                if venue not in ("bulk", "lighter") or kind not in ("book", "trade", "rate"):
                    continue
                if out.file is None:
                    out.start(mono, wall, header)
                if venue == "lighter":
                    if kind != "book":
                        continue
                    book = dict(nonce=line_no)
                    for side, levels in zip(("bids", "asks"), data):
                        book[side] = [dict(price=p, size=q) for p, q in levels]
                    payload = dict(type="subscribed/order_book", channel=f"order_book:{header['lighter_id']}",
                                   order_book=book)
                elif kind == "book":
                    if fmt == 5:
                        ts, data = data
                    payload = dict(type="l2Snapshot", data=dict(book=dict(
                        symbol=header["symbol"], timestamp=round(ts * 1e9), levels=data)))
                elif kind == "trade":
                    if fmt == 7:
                        data = dict(time=round(ts * 1000), px=data[0], sz=data[1], side=data[2])
                    payload = dict(type="trades", data=dict(trades=[data]))
                else:
                    payload = dict(type="ticker")
                out.emit(mono, wall, venue, "frame", payload)
        if fmt == 7:
            # Old multi_record has no end marker; never certify completeness.
            out.end("legacy_eof")
        elif not ended:
            raise ValueError("missing end or gap marker")
        if not any(directory.glob("*.jsonl")):
            raise ValueError("no complete segment")
    finally:
        if out.file:
            out.file.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--symbol", default="US500")
    args = parser.parse_args()
    convert(args.source, args.directory, args.symbol)

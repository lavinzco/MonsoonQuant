#!/usr/bin/env python3
"""
QFEX + Lighter 2.84ms Fast-Anchor Candidate RTH Recorder & Markout Auditor.
100% read-only public market data (zero private keys, zero order endpoints).

Usage (Tokyo-2):
  # Record 7h US RTH (default 10 symbols: Tier-1/2 candidates + MSTR/NBIS controls)
  python3 scripts/qfex_candidates_audit.py record \
      --out logs/qfex_candidates_rth_$(date +%Y-%m-%d).jsonl.gz --duration 25200

  # Analyze recorded data (optionally --rth-only for 14:30-21:00 UTC)
  python3 scripts/qfex_candidates_audit.py analyze \
      --input logs/qfex_candidates_rth_*.jsonl.gz --rth-only

  # Local deterministic self-test (no network required)
  python3 scripts/qfex_candidates_audit.py --self-test
"""
from __future__ import annotations

import argparse
import asyncio
import bisect
from collections import defaultdict
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import signal
import sys
import tempfile
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.request

try:
    import resource
except ImportError:
    resource = None  # Windows fallback

QFEX_REFDATA_URL = "https://api.qfex.com/refdata"
QFEX_WS_URL = "wss://mds.qfex.com"
LIGHTER_DETAILS_URL = "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails"
LIGHTER_WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"

# Verified QFEX symbol -> Lighter market_id (perp)
DEFAULT_TARGETS: List[Tuple[str, int]] = [
    ("AMD-USD", 138),
    ("SOXL-USD", 197),
    ("SNDK-USD", 11649),
    ("ORCL-USD", 165),
    ("COIN-USD", 109),
    ("CBRS-USD", 175),
    ("SILVER-USD", 93),
    ("CRCL-USD", 121),
    ("MSTR-USD", 122),
    ("NBIS-USD", 189),
]

LIGHTER_ALIAS: Dict[str, str] = {
    "SILVER-USD": "XAG",
    "GOLD-USD": "XAU",
    "CL-USD": "WTI",
    "BRENT-USD": "BRENTOIL",
    "US500-USD": "US500",
    "US100-USD": "US100",
}


def now_ns() -> int:
    return time.time_ns()


def rss_mb() -> float:
    if resource is None:
        return 0.0
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def http_get_json(url: str, timeout: float = 15.0) -> Any:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "qfex-candidates-audit/1.0",
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        if resp.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
        return json.loads(raw.decode("utf-8"))


def normalize_ts_ns(raw_ts: Any) -> Optional[int]:
    if raw_ts is None or raw_ts == "":
        return None
    if isinstance(raw_ts, str):
        s = raw_ts.strip()
        if not s:
            return None
        try:
            raw_ts = float(s)
        except ValueError:
            try:
                dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
                return int(dt.timestamp() * 1_000_000_000)
            except ValueError:
                return None
    try:
        v = float(raw_ts)
    except (TypeError, ValueError):
        return None
    if v <= 0:
        return None
    if v < 10_000_000_000:
        return int(v * 1_000_000_000)
    if v < 10_000_000_000_000:
        return int(v * 1_000_000)
    if v < 10_000_000_000_000_000:
        return int(v * 1_000)
    return int(v)


def parse_qfex_levels(side_raw: Any) -> List[Tuple[float, float]]:
    out: List[Tuple[float, float]] = []
    if not isinstance(side_raw, list):
        return out
    for lvl in side_raw:
        try:
            if isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
                px, sz = float(lvl[0]), float(lvl[1])
            elif isinstance(lvl, dict):
                px = float(lvl.get("price") or lvl.get("px") or lvl.get("p") or 0.0)
                sz = float(lvl.get("quantity") or lvl.get("size") or lvl.get("sz") or lvl.get("q") or 0.0)
            else:
                continue
            if px > 0.0 and sz > 0.0:
                out.append((px, sz))
        except (TypeError, ValueError):
            continue
    return out


class LighterLocalBook:
    """Self-healing Lighter L2 order book with nonce-gap detection."""

    def __init__(self, market_id: int) -> None:
        self.market_id = market_id
        self.bids: Dict[float, float] = {}
        self.asks: Dict[float, float] = {}
        self.initialized = False
        self.last_nonce: Optional[int] = None

    def reset(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.initialized = False
        self.last_nonce = None

    def apply(self, msg_type: str, ob: Dict[str, Any]) -> Tuple[bool, bool]:
        """Returns (updated_ok, need_resubscribe)."""
        is_snap = "subscribed" in msg_type
        nonce = ob.get("nonce")
        begin_nonce = ob.get("begin_nonce")
        if is_snap:
            self.bids.clear()
            self.asks.clear()
            self.initialized = True
            self.last_nonce = int(nonce) if nonce is not None else None
        else:
            if not self.initialized:
                return False, False
            if self.last_nonce is not None and begin_nonce is not None:
                if int(begin_nonce) != self.last_nonce:
                    self.reset()
                    return False, True
            if nonce is not None:
                self.last_nonce = int(nonce)

        for lv in ob.get("bids") or []:
            try:
                p, q = float(lv["price"]), float(lv["size"])
                if q <= 0.0:
                    self.bids.pop(p, None)
                elif p > 0.0:
                    self.bids[p] = q
            except (KeyError, TypeError, ValueError):
                continue
        for lv in ob.get("asks") or []:
            try:
                p, q = float(lv["price"]), float(lv["size"])
                if q <= 0.0:
                    self.asks.pop(p, None)
                elif p > 0.0:
                    self.asks[p] = q
            except (KeyError, TypeError, ValueError):
                continue
        return True, False

    def bbo(self) -> Optional[Tuple[float, float, float, float]]:
        if not self.bids or not self.asks:
            return None
        bb = max(self.bids.keys())
        ba = min(self.asks.keys())
        if ba <= bb or bb <= 0.0:
            return None
        return (bb, self.bids[bb], ba, self.asks[ba])


class CompactWriter:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        use_gzip = str(path).endswith(".gz")
        self._f = (
            gzip.open(self.path, "at", encoding="utf-8", compresslevel=3)
            if use_gzip
            else self.path.open("a", encoding="utf-8", buffering=1)
        )
        self.counts: Dict[str, int] = defaultdict(int)
        self._last_flush = time.monotonic()

    def write(self, rec: Dict[str, Any]) -> None:
        self._f.write(json.dumps(rec, separators=(",", ":")) + "\n")
        self.counts[f"{rec.get('v')}:{rec.get('k')}"] += 1
        now = time.monotonic()
        if now - self._last_flush >= 10.0:
            self._f.flush()
            self._last_flush = now

    def close(self) -> None:
        self._f.flush()
        self._f.close()


def resolve_targets(symbols_arg: Optional[str]) -> Tuple[List[Tuple[str, int]], Dict[str, Dict[str, Any]]]:
    default_map = dict(DEFAULT_TARGETS)
    if symbols_arg:
        raw_list = [s.strip().upper() for s in symbols_arg.split(",") if s.strip()]
        wanted = [s if "-" in s else f"{s}-USD" for s in raw_list]
    else:
        wanted = [s for s, _ in DEFAULT_TARGETS]

    ref_meta: Dict[str, Dict[str, Any]] = {}
    try:
        ref = http_get_json(QFEX_REFDATA_URL)
        items = ref.get("data") if isinstance(ref, dict) else ref
        for it in items or []:
            sym = str(it.get("symbol") or "").upper()
            if sym in wanted:
                ref_meta[sym] = {
                    "tick_size": float(it.get("tick_size") or 0.0),
                    "lot_size": float(it.get("lot_size") or 0.0),
                    "min_quantity": float(it.get("min_quantity") or it.get("lot_size") or 0.0),
                    "status": it.get("status"),
                    "category": it.get("product_category"),
                    "has_alo": "ALO" in (it.get("order_types") or []),
                }
    except Exception as e:
        print(f"[WARN] QFEX /refdata fetch failed: {e}", file=sys.stderr)

    lighter_by_sym: Dict[str, int] = {}
    need_lookup = any(s not in default_map for s in wanted)
    if need_lookup:
        try:
            raw_l = http_get_json(LIGHTER_DETAILS_URL)
            for b in raw_l.get("order_book_details") or []:
                if str(b.get("status", "")).lower() == "active":
                    lighter_by_sym[str(b.get("symbol", "")).upper()] = int(b["market_id"])
        except Exception as e:
            print(f"[WARN] Lighter orderBookDetails fetch failed: {e}", file=sys.stderr)

    resolved: List[Tuple[str, int]] = []
    for sym in wanted:
        if sym in default_map:
            resolved.append((sym, default_map[sym]))
            continue
        alias = LIGHTER_ALIAS.get(sym, sym.replace("-USD", ""))
        lid = lighter_by_sym.get(alias)
        if lid is not None:
            resolved.append((sym, lid))
        else:
            print(f"[WARN] No Lighter market_id found for {sym}; recording QFEX only", file=sys.stderr)
            resolved.append((sym, -1))
    return resolved, ref_meta


async def collect_qfex(
    symbols: List[str],
    writer: CompactWriter,
    stop_event: asyncio.Event,
) -> None:
    import websockets

    last_second: Dict[str, int] = {}
    last_bbo: Dict[str, Tuple[float, float, float, float]] = {}
    while not stop_event.is_set():
        last_bbo.clear()
        try:
            async with websockets.connect(
                QFEX_WS_URL, ping_interval=20, ping_timeout=10, max_size=4 * 1024 * 1024
            ) as ws:
                await ws.send(
                    json.dumps({"type": "subscribe", "channels": ["level2", "trade"], "symbols": symbols})
                )
                writer.write({"v": "qfex", "k": "meta", "ev": "connected", "t": now_ns(), "syms": symbols})
                while not stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    t_ns = now_ns()
                    try:
                        msg = json.loads(raw)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(msg, dict):
                        continue
                    mtype = str(msg.get("type") or msg.get("channel") or "").lower()
                    obj = msg.get("data") if isinstance(msg.get("data"), dict) else msg
                    if mtype == "level2":
                        sym = str(obj.get("symbol") or msg.get("symbol") or "").upper()
                        if sym not in symbols:
                            continue
                        bids = parse_qfex_levels(obj.get("bids") or obj.get("bid"))
                        asks = parse_qfex_levels(obj.get("asks") or obj.get("ask"))
                        if not bids or not asks:
                            continue
                        bids.sort(key=lambda x: x[0], reverse=True)
                        asks.sort(key=lambda x: x[0])
                        b1p, b1q = bids[0]
                        a1p, a1q = asks[0]
                        if a1p <= b1p:
                            continue
                        bbo = (b1p, b1q, a1p, a1q)
                        if bbo == last_bbo.get(sym) and last_second.get(sym) == t_ns // 10**9:
                            continue
                        last_second[sym] = t_ns // 10**9
                        last_bbo[sym] = bbo
                        rec: Dict[str, Any] = {
                            "v": "qfex", "k": "bbo", "s": sym, "t": t_ns,
                            "b": b1p, "bq": b1q, "a": a1p, "aq": a1q,
                            "b5": round(sum(p * q for p, q in bids[:5]), 1),
                            "a5": round(sum(p * q for p, q in asks[:5]), 1),
                        }
                        ex = normalize_ts_ns(obj.get("timestamp") or msg.get("timestamp") or obj.get("time"))
                        if ex:
                            rec["ex"] = ex
                        writer.write(rec)
                    elif "trade" in mtype:
                        items = msg.get("trades") or msg.get("data") or [msg]
                        if isinstance(items, dict):
                            items = [items]
                        for tr in items:
                            if not isinstance(tr, dict):
                                continue
                            sym = str(tr.get("symbol") or msg.get("symbol") or "").upper()
                            if sym not in symbols:
                                continue
                            try:
                                px = float(tr.get("price") or tr.get("px") or tr.get("p") or 0.0)
                                sz = float(tr.get("quantity") or tr.get("size") or tr.get("sz") or tr.get("q") or 0.0)
                            except (TypeError, ValueError):
                                continue
                            if px <= 0.0 or sz <= 0.0:
                                continue
                            rec = {
                                "v": "qfex", "k": "trd", "s": sym, "t": t_ns,
                                "p": px, "q": sz,
                                "sd": tr.get("side") or tr.get("aggressor_side") or tr.get("taker_side"),
                            }
                            ex = normalize_ts_ns(tr.get("timestamp") or tr.get("time") or msg.get("timestamp"))
                            if ex:
                                rec["ex"] = ex
                            writer.write(rec)
        except Exception as e:
            writer.write({"v": "qfex", "k": "meta", "ev": "reconnect", "t": now_ns(), "err": str(e)[:180]})
            await asyncio.sleep(1.0)


async def collect_lighter(
    id_to_sym: Dict[int, str],
    writer: CompactWriter,
    stop_event: asyncio.Event,
) -> None:
    import websockets

    if not id_to_sym:
        return
    books = {mid_id: LighterLocalBook(mid_id) for mid_id in id_to_sym}
    last_second: Dict[str, int] = {}
    last_bbo: Dict[str, Tuple[float, float, float, float]] = {}

    while not stop_event.is_set():
        for b in books.values():
            b.reset()
        last_bbo.clear()
        try:
            async with websockets.connect(
                LIGHTER_WS_URL, ping_interval=10, ping_timeout=10, max_size=4 * 1024 * 1024
            ) as ws:
                for mid_id in id_to_sym:
                    await ws.send(json.dumps({"type": "subscribe", "channel": f"order_book/{mid_id}"}))
                writer.write({"v": "lighter", "k": "meta", "ev": "connected", "t": now_ns(), "ids": list(id_to_sym.keys())})
                while not stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    t_ns = now_ns()
                    try:
                        msg = json.loads(raw)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(msg, dict):
                        continue
                    mtype = str(msg.get("type") or "")
                    if mtype == "ping":
                        await ws.send(json.dumps({"type": "pong"}))
                        continue
                    ch = str(msg.get("channel") or "")
                    if not ch.startswith("order_book:"):
                        continue
                    try:
                        mid_id = int(ch.split(":", 1)[1])
                    except ValueError:
                        continue
                    sym = id_to_sym.get(mid_id)
                    if not sym:
                        continue
                    ob = msg.get("order_book")
                    if not isinstance(ob, dict):
                        continue
                    ok, need_resub = books[mid_id].apply(mtype, ob)
                    if need_resub:
                        writer.write({"v": "lighter", "k": "meta", "ev": "nonce_gap_resub", "s": sym, "t": t_ns})
                        await ws.send(json.dumps({"type": "unsubscribe", "channel": f"order_book/{mid_id}"}))
                        await ws.send(json.dumps({"type": "subscribe", "channel": f"order_book/{mid_id}"}))
                        continue
                    if not ok:
                        continue
                    bbo = books[mid_id].bbo()
                    if not bbo or (bbo == last_bbo.get(sym) and last_second.get(sym) == t_ns // 10**9):
                        continue
                    last_second[sym] = t_ns // 10**9
                    last_bbo[sym] = bbo
                    rec: Dict[str, Any] = {
                        "v": "lighter", "k": "bbo", "s": sym, "t": t_ns,
                        "b": bbo[0], "bq": bbo[1], "a": bbo[2], "aq": bbo[3],
                    }
                    ex = normalize_ts_ns(msg.get("timestamp"))
                    if ex:
                        rec["ex"] = ex
                    writer.write(rec)
        except Exception as e:
            writer.write({"v": "lighter", "k": "meta", "ev": "reconnect", "t": now_ns(), "err": str(e)[:180]})
            await asyncio.sleep(1.0)


async def run_record(args: argparse.Namespace) -> int:
    targets, ref_meta = resolve_targets(args.symbols)
    symbols = [s for s, _ in targets]
    id_to_sym = {lid: s for s, lid in targets if lid >= 0}
    writer = CompactWriter(Path(args.out))
    writer.write({
        "v": "audit", "k": "meta", "ev": "start", "t": now_ns(),
        "targets": targets, "refdata": ref_meta,
    })
    print(f"[START] Recording {len(symbols)} symbols for {args.duration}s -> {args.out}", flush=True)
    for sym, lid in targets:
        rm = ref_meta.get(sym, {})
        print(f"  {sym:12s} lighter_id={lid:<5d} tick={rm.get('tick_size')} min_q={rm.get('min_quantity')} alo={rm.get('has_alo')}", flush=True)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    t0 = time.monotonic()
    tasks = [
        asyncio.create_task(collect_qfex(symbols, writer, stop_event)),
        asyncio.create_task(collect_lighter(id_to_sym, writer, stop_event)),
    ]
    try:
        while not stop_event.is_set():
            elapsed = time.monotonic() - t0
            if args.duration > 0 and elapsed >= args.duration:
                stop_event.set()
                break
            await asyncio.sleep(min(60.0, max(1.0, args.duration - elapsed) if args.duration > 0 else 60.0))
            elapsed = time.monotonic() - t0
            print(
                f"[HEARTBEAT] elapsed={elapsed/60:.1f}m rss={rss_mb():.1f}MB "
                f"qfex_bbo={writer.counts['qfex:bbo']} qfex_trd={writer.counts['qfex:trd']} "
                f"lighter_bbo={writer.counts['lighter:bbo']}",
                flush=True,
            )
    finally:
        stop_event.set()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        writer.write({"v": "audit", "k": "meta", "ev": "stop", "t": now_ns(), "counts": dict(writer.counts)})
        writer.close()
        print(f"[DONE] Saved {args.out} counts={dict(writer.counts)}", flush=True)
    return 0


def percentile(sorted_vals: List[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(len(sorted_vals) * p)))
    return sorted_vals[idx]


def is_us_rth_ns(ts_ns: int) -> bool:
    """US RTH (EST winter 14:30-21:00 UTC, Mon-Fri). Note: Dec is EST (UTC-5)."""
    dt = datetime.fromtimestamp(ts_ns / 1e9, tz=timezone.utc)
    if dt.weekday() >= 5:
        return False
    mins = dt.hour * 60 + dt.minute
    return (14 * 60 + 30) <= mins < (21 * 60)


def open_jsonl(path: Path):
    if str(path).endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8")
    return path.open("r", encoding="utf-8")


def analyze_files(
    paths: List[Path],
    rth_only: bool = False,
    jump_bps: float = 1.5,
    max_lighter_spd_bps: float = 10.0,
) -> Dict[str, Dict[str, Any]]:
    refdata: Dict[str, Dict[str, Any]] = {}
    q_bbo: Dict[str, List[Tuple[int, float, float, float, float]]] = defaultdict(list)
    q_trd: Dict[str, List[Tuple[int, float, float, Optional[str]]]] = defaultdict(list)
    l_bbo: Dict[str, List[Tuple[int, float, float, float]]] = defaultdict(list)  # (t, mid, spd_bps, bbo_valid)
    for p in paths:
        with open_jsonl(p) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                v = rec.get("v")
                k = rec.get("k")
                if v == "audit" and k == "meta" and isinstance(rec.get("refdata"), dict):
                    refdata.update(rec["refdata"])
                    continue
                t = rec.get("t")
                if not isinstance(t, int):
                    continue
                if rth_only and not is_us_rth_ns(t):
                    continue
                s = rec.get("s")
                if not s:
                    continue
                if v == "qfex" and k == "bbo":
                    bid, ask = float(rec["b"]), float(rec["a"])
                    bq, aq = float(rec["bq"]), float(rec["aq"])
                    if 0 < bid < ask and bq > 0 and aq > 0:
                        q_bbo[s].append((t, bid, bq, ask, aq))
                elif v == "qfex" and k == "trd":
                    q_trd[s].append((t, float(rec["p"]), float(rec["q"]), rec.get("sd")))
                elif v == "lighter" and k == "bbo":
                    b, a = float(rec["b"]), float(rec["a"])
                    mid = 0.5 * (b + a)
                    spd = (a - b) / mid * 1e4 if mid > 0 else 0.0
                    l_bbo[s].append((t, mid, spd, 1.0))

    all_syms = sorted(set(q_bbo.keys()) | set(q_trd.keys()) | set(l_bbo.keys()))
    results: Dict[str, Dict[str, Any]] = {}

    for sym in all_syms:
        qb = sorted(q_bbo.get(sym, []), key=lambda x: x[0])
        qt = sorted(q_trd.get(sym, []), key=lambda x: x[0])
        lb = sorted(l_bbo.get(sym, []), key=lambda x: x[0])

        # Count observed seconds per symbol, excluding overnight gaps and outages.
        span_hrs = len({x[0] // 1_000_000_000 for x in qb}) / 3600
        qb_ts = [x[0] for x in qb]
        qb_mids = [0.5 * (x[1] + x[3]) for x in qb]
        qb_spds = sorted((x[3] - x[1]) / (0.5 * (x[1] + x[3])) * 1e4 for x in qb if (x[1] + x[3]) > 0)
        qb_t1 = sorted(0.5 * (x[1] * x[2] + x[3] * x[4]) for x in qb)

        lb_ts = [x[0] for x in lb]
        lb_mids = [x[1] for x in lb]
        lb_spds = sorted(x[2] for x in lb)

        mid_p50 = percentile(sorted(qb_mids), 0.5) if qb_mids else 0.0
        rm = refdata.get(sym, {})
        tick = float(rm.get("tick_size") or 0.0)
        min_q = float(rm.get("min_quantity") or 0.0)
        min_usd = min_q * mid_p50 if (min_q and mid_p50) else 0.0
        spd_p50 = percentile(qb_spds, 0.5)
        spd_p95 = percentile(qb_spds, 0.95)
        tick_bps = (tick / mid_p50 * 1e4) if (tick > 0 and mid_p50 > 0) else 0.0
        spd_ticks = (spd_p50 / tick_bps) if tick_bps > 0 else 0.0
        t1_p50 = percentile(qb_t1, 0.5)

        # Basis samples at each QFEX BBO where Lighter is within 2s
        basis_list: List[float] = []
        if lb_ts:
            for t, b, _, a, _ in qb:
                i = bisect.bisect_right(lb_ts, t) - 1
                if i >= 0 and (t - lb_ts[i]) <= 2_000_000_000 and lb_mids[i] > 0:
                    qm = 0.5 * (b + a)
                    basis_list.append((qm - lb_mids[i]) / lb_mids[i] * 1e4)
        basis_list.sort()

        # Simulate 0 bps ALO blind vs Lighter-filtered markout
        horizons = (1, 5, 30, 60)
        blind_mk: Dict[int, List[float]] = {h: [] for h in horizons}
        filt_mk: Dict[int, List[float]] = {h: [] for h in horizons}
        total_trd_usd = 0.0
        blocked_cnt = 0
        eval_cnt = 0
        missing_lighter = 0
        missing_qfex = 0

        for t, px, q, sd in qt:
            if not (px > 0 and q > 0):
                continue
            qi = bisect.bisect_right(qb_ts, t) - 1
            if qi < 0 or t - qb_ts[qi] > 2_000_000_000:
                missing_qfex += 1
                continue
            total_trd_usd += px * q
            pre_mid = qb_mids[qi]
            sd_up = str(sd or "").upper()
            if sd_up in ("BUY", "B", "BID"):
                maker_sign = -1.0  # taker bought -> passive maker SOLD
            elif sd_up in ("SELL", "S", "ASK"):
                maker_sign = +1.0  # taker sold -> passive maker BOUGHT
            else:
                maker_sign = -1.0 if px >= pre_mid else +1.0

            eval_cnt += 1
            # Check Lighter fast-anchor filter at trade time t (150ms ret + spread)
            li = bisect.bisect_right(lb_ts, t) - 1
            prev = bisect.bisect_right(lb_ts, t - 150_000_000) - 1
            covered = (prev >= 0 and t - lb_ts[li] <= 5_000_000_000
                       and t - lb_ts[prev] <= 5_150_000_000
                       and lb_mids[prev] > 0 and lb_mids[li] > 0
                       and lb[li][2] > 0 and lb[prev][2] > 0)
            blocked = False
            if covered:
                ret_150 = (lb_mids[li] - lb_mids[prev]) / lb_mids[prev] * 1e4
                blocked = lb[li][2] >= max_lighter_spd_bps or abs(ret_150) >= jump_bps
            else:
                missing_lighter += 1
            if blocked:
                blocked_cnt += 1

            for h in horizons:
                hi = bisect.bisect_left(qb_ts, t + h * 1_000_000_000)
                if hi < len(qb_ts) and (qb_ts[hi] - t) <= (h + 5) * 1_000_000_000:
                    ref_mid = qb_mids[hi]
                    mk_bps = maker_sign * (ref_mid - px) / px * 1e4
                    blind_mk[h].append(mk_bps)
                    if covered and not blocked:
                        filt_mk[h].append(mk_bps)

        def stats(vals: List[float]) -> Dict[str, Any]:
            if not vals:
                return {"n": 0, "mean": None, "med": None, "win": None}
            sv = sorted(vals)
            return {
                "n": len(vals),
                "mean": round(sum(vals) / len(vals), 2),
                "med": round(percentile(sv, 0.5), 2),
                "win": round(sum(1 for x in vals if x > 0) / len(vals) * 100.0, 1),
            }

        f30 = stats(filt_mk[30])
        b30 = stats(blind_mk[30])
        l_spd_p50 = percentile(lb_spds, 0.5) if lb_spds else None
        coverage = (eval_cnt - missing_lighter) / eval_cnt if eval_cnt else 0.0
        gaps = []
        if span_hrs < 4:
            gaps.append("duration")
        if f30["n"] < 100:
            gaps.append("filtered_30s_samples")
        if coverage < 0.95:
            gaps.append("lighter_coverage")
        if not (tick > 0 and min_q > 0 and float(rm.get("lot_size") or 0) > 0 and rm.get("has_alo") is True):
            gaps.append("contract_or_alo")
        if gaps:
            verdict = "INSUFFICIENT_DATA"
        elif (
            total_trd_usd >= 50_000
            and spd_p50 >= 2.2
            and t1_p50 <= 4_000
            and min_usd <= 12.0
            and (f30["mean"] is not None and f30["mean"] > 0.3)
        ):
            verdict = "PROMOTE"
        elif total_trd_usd >= 15_000 and spd_p50 >= 2.0 and (f30["mean"] is None or f30["mean"] > -0.5):
            verdict = "WATCH"
        else:
            verdict = "DROP"

        results[sym] = {
            "gaps": gaps,
            "missing_qfex": missing_qfex,
            "missing_lighter": missing_lighter,
            "blocked": blocked_cnt,
            "passed": eval_cnt - missing_lighter - blocked_cnt,
            "lighter_coverage_pct": round(coverage * 100, 2),
            "span_hrs": round(span_hrs, 2),
            "trades": len(qt),
            "trd_usd": round(total_trd_usd, 0),
            "trd_per_hr": round(len(qt) / span_hrs, 1) if span_hrs > 0 else 0.0,
            "mid_p50": round(mid_p50, 4),
            "min_usd": round(min_usd, 2),
            "spd_p50": round(spd_p50, 2),
            "spd_p95": round(spd_p95, 2),
            "spd_ticks": round(spd_ticks, 1),
            "t1_p50_usd": round(t1_p50, 0),
            "l_spd_p50": round(l_spd_p50, 2) if l_spd_p50 is not None else None,
            "l_upd_hz": round(len(lb) / (span_hrs * 3600.0), 2) if span_hrs > 0 else 0.0,
            "basis_p50": round(percentile(basis_list, 0.5), 2) if basis_list else None,
            "blocked_pct": round(blocked_cnt / (eval_cnt - missing_lighter) * 100.0, 1)
            if eval_cnt > missing_lighter else None,
            "blind_1s": stats(blind_mk[1]),
            "blind_30s": b30,
            "blind_60s": stats(blind_mk[60]),
            "filt_1s": stats(filt_mk[1]),
            "filt_30s": f30,
            "filt_60s": stats(filt_mk[60]),
            "verdict": verdict,
        }
    return results


def print_report(results: Dict[str, Dict[str, Any]], rth_only: bool, jump_bps: float) -> None:
    print("=" * 112)
    print(f"QFEX + Lighter 候选标的 RTH 审计报告 (rth_only={rth_only}, jump_filter={jump_bps} bps)")
    print("=" * 112)
    header = (
        f"{'SYMBOL':11s} {'TRD':5s} {'VOL($k)':8s} {'SPD50':6s} {'TKS':4s} {'T1($)':6s} "
        f"{'L_SPD':6s} {'BASIS':6s} {'BLK%':5s} {'B_1s':7s} {'B_30s':7s} {'F_30s(med)':13s} {'VERDICT':8s}"
    )
    print(header)
    print("-" * 112)
    order = {"PROMOTE": 0, "WATCH": 1, "DROP": 2}
    rows = sorted(results.items(), key=lambda kv: (order.get(kv[1]["verdict"], 9), -(kv[1]["filt_30s"]["mean"] or -999)))
    for sym, r in rows:
        def fmt_bp(v: Optional[float]) -> str:
            return f"{v:+6.2f}" if v is not None else "   n/a"
        f30_str = (
            f"{r['filt_30s']['mean']:+5.2f}({r['filt_30s']['med']:+5.2f})"
            if r["filt_30s"]["mean"] is not None
            else "     n/a     "
        )
        print(
            f"{sym:11s} {r['trades']:5d} {r['trd_usd']/1000.0:8.1f} "
            f"{r['spd_p50']:6.2f} {r['spd_ticks']:4.1f} {r['t1_p50_usd']:6.0f} "
            f"{str(r['l_spd_p50']):>6s} {str(r['basis_p50']):>6s} {str(r['blocked_pct']):>5s} "
            f"{fmt_bp(r['blind_1s']['mean']):>7s} {fmt_bp(r['blind_30s']['mean']):>7s} "
            f"{f30_str:>13s} {r['verdict']:8s}"
        )
        print(f"  valid_hours={r['span_hrs']} lighter_coverage={r['lighter_coverage_pct']}% "
              f"missing_qfex={r['missing_qfex']} missing_lighter={r['missing_lighter']} "
              f"blocked={r['blocked']} passed={r['passed']} n30={r['filt_30s']['n']} gaps={r['gaps']}")
    print("=" * 112)


def run_self_test() -> int:
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "synthetic.jsonl.gz"
        w = CompactWriter(p)
        t0 = 1_797_350_000_000_000_000  # 2026-12-15 15:53:20 UTC (inside US RTH)
        w.write({
            "v": "audit", "k": "meta", "ev": "start", "t": t0,
            "refdata": {
                "AMD-USD": {"tick_size": 0.01, "lot_size": 0.01, "min_quantity": 0.01, "has_alo": True},
            },
        })
        # Benign trade at t0 + 10s (Lighter calm -> NOT blocked; maker buys at 100.00, mid reverts to 100.05 => +5 bps)
        # Toxic trade at t0 + 100s (Lighter jumps -10 bps in 100ms -> BLOCKED; maker buys at 100.00, mid crashes to 99.80 => -20 bps)
        for sec in range(0, 200):
            ts = t0 + sec * 1_000_000_000
            if sec < 100:
                mid = 100.05 if sec >= 11 else 100.02
            else:
                mid = 99.80 if sec >= 101 else 100.02
            w.write({"v": "qfex", "k": "bbo", "s": "AMD-USD", "t": ts, "b": mid - 0.02, "bq": 5.0, "a": mid + 0.02, "aq": 5.0})
            w.write({"v": "lighter", "k": "bbo", "s": "AMD-USD", "t": ts, "b": mid - 0.01, "bq": 10.0, "a": mid + 0.01, "aq": 10.0})

        # Benign taker sell at t0 + 10.2s (maker BUY @ 100.00, Lighter flat)
        w.write({"v": "qfex", "k": "trd", "s": "AMD-USD", "t": t0 + 10_200_000_000, "p": 100.00, "q": 300.0, "sd": "SELL"})

        # Toxic Lighter jump -10 bps just 50ms before toxic taker sell at t0 + 100.2s
        w.write({"v": "lighter", "k": "bbo", "s": "AMD-USD", "t": t0 + 100_150_000_000, "b": 99.91, "bq": 10.0, "a": 99.93, "aq": 10.0})
        w.write({"v": "qfex", "k": "trd", "s": "AMD-USD", "t": t0 + 100_200_000_000, "p": 100.00, "q": 300.0, "sd": "SELL"})
        w.close()

        res = analyze_files([p], rth_only=True, jump_bps=1.5, max_lighter_spd_bps=10.0)
        amd = res["AMD-USD"]
        assert amd["trades"] == 2, f"expected 2 trades, got {amd['trades']}"
        assert amd["blocked_pct"] == 50.0, f"expected 50% blocked, got {amd['blocked_pct']}"
        assert amd["blind_30s"]["mean"] == -7.5, f"expected blind 30s -7.5bp, got {amd['blind_30s']}"
        assert amd["filt_30s"]["mean"] == 5.0, f"expected filtered 30s +5.0bp, got {amd['filt_30s']}"
        assert amd["verdict"] == "INSUFFICIENT_DATA"
        assert amd["gaps"] == ["duration", "filtered_30s_samples"]
        assert amd["passed"] == amd["blocked"] == 1
        # Independent checks for absent Lighter, missing metadata and a full valid session.
        synthetic = Path(td) / "coverage.jsonl"
        spec = {"tick_size": 0.01, "lot_size": 0.01, "min_quantity": 0.01, "has_alo": True}
        with synthetic.open("w", encoding="utf-8") as out:
            def emit(**row):
                print(json.dumps(row), file=out)
            emit(v="audit", k="meta", refdata={"GOOD": spec, "NO_LIGHTER": spec})
            for i in range(14400):
                t = t0 + i * 10**9
                for sym in ("GOOD", "NO_LIGHTER", "NO_META"):
                    emit(v="qfex", k="bbo", s=sym, t=t, b=99.98, a=100.02, bq=5, aq=5)
                    if i % 120 == 1:
                        if sym != "NO_LIGHTER":
                            emit(v="lighter", k="bbo", s=sym, t=t-200_000_000, b=99.99, a=100.01)
                        emit(v="qfex", k="trd", s=sym, t=t, p=99.98, q=5, sd="SELL")
        samples = analyze_files([synthetic])
        assert samples["GOOD"]["verdict"] == "PROMOTE"
        assert samples["NO_META"]["gaps"] == ["contract_or_alo"]
        assert samples["NO_LIGHTER"]["verdict"] == "INSUFFICIENT_DATA"
        assert samples["NO_LIGHTER"]["missing_lighter"] == 120
        assert samples["NO_LIGHTER"]["filt_30s"]["n"] == 0
        print_report(res, rth_only=True, jump_bps=1.5)
        print("[SELF-TEST] PASSED: QFEX + Lighter candidate recorder & markout auditor verified.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="QFEX + Lighter Candidate RTH Audit Tool (Read-Only)")
    parser.add_argument("--self-test", action="store_true", help="Run deterministic offline self-test")
    sub = parser.add_subparsers(dest="cmd")

    p_rec = sub.add_parser("record", help="Record read-only QFEX + Lighter public WS feeds")
    p_rec.add_argument("--out", required=True, help="Output .jsonl or .jsonl.gz file")
    p_rec.add_argument("--duration", type=int, default=25200, help="Duration in seconds (default 25200 = 7h)")
    p_rec.add_argument("--symbols", type=str, default=None, help="Comma-separated symbols (default: 10 candidates+controls)")

    p_ana = sub.add_parser("analyze", help="Analyze recorded .jsonl/.jsonl.gz files")
    p_ana.add_argument("--input", nargs="+", required=True, help="Input .jsonl / .jsonl.gz files")
    p_ana.add_argument("--rth-only", action="store_true", help="Filter strictly to US RTH (14:30-21:00 UTC)")
    p_ana.add_argument("--jump-bps", type=float, default=1.5, help="Lighter 150ms jump filter threshold (bps)")
    p_ana.add_argument("--max-lighter-spread-bps", type=float, default=10.0, help="Lighter spread gate (bps)")

    args = parser.parse_args()
    if args.self_test:
        return run_self_test()
    if args.cmd == "record":
        return asyncio.run(run_record(args))
    if args.cmd == "analyze":
        res = analyze_files(
            [Path(x) for x in args.input],
            rth_only=args.rth_only,
            jump_bps=args.jump_bps,
            max_lighter_spd_bps=args.max_lighter_spread_bps,
        )
        print_report(res, rth_only=args.rth_only, jump_bps=args.jump_bps)
        return 0
    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

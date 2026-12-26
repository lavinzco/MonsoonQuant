#!/usr/bin/env python3
"""
Aftermath Finance (Sui) BTC-USD 0->1 小额实盘做市原型（200 USDT 实验）
领先价格源：Binance Futures BTCUSDT bookTicker

安全红线（遵循 MonsoonQuant Playbook）：
1. 默认 Dry-Run（纯模拟），必须同时设置 AFTERMATH_LIVE_MAINNET=true 与 AFTERMATH_CONFIRM_LIVE=YES 才允许广播主网交易。
2. 私钥仅从环境变量 SUI_PRIVATE_KEY 读取，严禁写死或打印。
3. 硬止损（hourly/daily）状态持久化落盘（hard_stop_file），触发后重启拒绝自动恢复。
4. 上游 Binance 或 Aftermath 盘口断流超时，立即发送 cancel-orders 熔断。
5. 使用 Aftermath 原子接口 /api/perpetuals/account/transactions/cancel-and-place-orders + Post-Only (-0.5 bps Maker 返佣)。
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
import signal
import sys
import time
import urllib.request
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional


# ------------------------- Bech32 (Sui suiprivkey1...) -------------------------

_BECH32_CHARSET = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"


def _bech32_decode_bytes(bech: str) -> bytes:
    bech = bech.strip().lower()
    pos = bech.rfind("1")
    if pos < 1 or pos + 7 > len(bech):
        raise ValueError("invalid bech32 string")
    data = [_BECH32_CHARSET.index(c) for c in bech[pos + 1 : -6]]
    acc, bits, out = 0, 0, bytearray()
    for v in data:
        acc = (acc << 5) | v
        bits += 5
        while bits >= 8:
            bits -= 8
            out.append((acc >> bits) & 0xFF)
    return bytes(out)


class SuiEd25519Signer:
    """Signs Sui TransactionData bytes using Ed25519 (scheme flag 0x00)."""

    def __init__(self, raw_secret: str) -> None:
        try:
            from nacl.signing import SigningKey  # type: ignore
        except ImportError as exc:
            raise RuntimeError(
                "Live mode requires PyNaCl: pip install PyNaCl"
            ) from exc

        s = raw_secret.strip()
        if s.startswith("suiprivkey1"):
            decoded = _bech32_decode_bytes(s)
            if len(decoded) < 33 or decoded[0] != 0x00:
                raise ValueError("only Sui Ed25519 suiprivkey1 keys (scheme 0x00) are supported")
            seed = decoded[1:33]
        else:
            raw = bytes.fromhex(s.removeprefix("0x"))
            seed = raw[:32]
        if len(seed) != 32:
            raise ValueError("Ed25519 private key seed must be 32 bytes")
        self._sk = SigningKey(seed)
        self._pk = bytes(self._sk.verify_key)

    def sign_tx_bytes_b64(self, tx_bytes_b64: str) -> str:
        tx_bytes = base64.b64decode(tx_bytes_b64)
        # Sui IntentMessage: [IntentScope::TransactionData=0, IntentVersion::V0=0, AppId::Sui=0]
        intent_msg = b"\x00\x00\x00" + tx_bytes
        digest = hashlib.blake2b(intent_msg, digest_size=32).digest()
        sig = self._sk.sign(digest).signature  # 64 bytes
        # Serialized Sui signature: [0x00 || 64-byte sig || 32-byte pubkey]
        return base64.b64encode(b"\x00" + sig + self._pk).decode("ascii")


# ------------------------- HTTP & Exchange Clients -------------------------


def http_json(url: str, payload: Optional[dict] = None, timeout: float = 8.0) -> Any:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"User-Agent": "monsoonquant-aftermath-mm/0.1", "Content-Type": "application/json"}
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


@dataclass
class MarketMeta:
    market_id: str
    symbol: str
    tick_size_raw: int
    lot_size_raw: int
    scaling_factor: float
    maker_fee: float
    taker_fee: float
    min_order_usd: float

    @property
    def price_step(self) -> float:
        # Aftermath price scaling: tickSize * 1e-9 (e.g. 1_000_000 * 1e-9 = $0.001)
        return self.tick_size_raw * 1e-9

    def price_to_raw(self, px: float, round_up: bool = False) -> str:
        raw_f = px * 1e9
        ticks = math.ceil(raw_f / self.tick_size_raw) if round_up else math.floor(raw_f / self.tick_size_raw)
        return f"{max(1, ticks) * self.tick_size_raw}n"

    def size_to_raw(self, base_sz: float) -> str:
        raw_f = base_sz * 1e9
        lots = max(1, math.floor(raw_f / self.lot_size_raw))
        return f"{lots * self.lot_size_raw}n"


def _parse_bigint(v: Any) -> int:
    if isinstance(v, int):
        return v
    return int(str(v).rstrip("n"))


class AftermathClient:
    def __init__(self, api_base: str, sui_rpc_url: str) -> None:
        self.api_base = api_base.rstrip("/")
        self.sui_rpc_url = sui_rpc_url

    def fetch_market(self, collateral_coin_type: str, target_symbol: str) -> MarketMeta:
        res = http_json(
            f"{self.api_base}/api/perpetuals/all-markets",
            {"collateralCoinType": collateral_coin_type},
        )
        for m in res.get("markets", []):
            mp = m.get("marketParams", {})
            sym = str(mp.get("baseAssetSymbol", ""))
            if sym.upper() == target_symbol.upper():
                return MarketMeta(
                    market_id=m["objectId"],
                    symbol=sym,
                    tick_size_raw=_parse_bigint(mp["tickSize"]),
                    lot_size_raw=_parse_bigint(mp["lotSize"]),
                    scaling_factor=float(mp.get("scalingFactor", 1e-6)),
                    maker_fee=float(mp.get("makerFee", -5e-5)),
                    taker_fee=float(mp.get("takerFee", 4.5e-4)),
                    min_order_usd=float(mp.get("minOrderUsdValue", 1.0)),
                )
        raise RuntimeError(f"Aftermath market '{target_symbol}' not found")

    def fetch_bbo(self, market_id: str) -> tuple[float, float, float, float]:
        res = http_json(
            f"{self.api_base}/api/perpetuals/markets/orderbooks",
            {"marketIds": [market_id]},
        )
        obs = res.get("orderbooks", [])
        if not obs:
            raise RuntimeError("empty orderbooks response")
        ob = obs[0].get("orderbook", {})
        bids = ob.get("bids", [])
        asks = ob.get("asks", [])
        if not bids or not asks:
            raise RuntimeError("empty bid/ask levels")
        best_bid = float(bids[0]["price"])
        best_bid_sz = float(bids[0]["size"])
        best_ask = float(asks[0]["price"])
        best_ask_sz = float(asks[0]["size"])
        return best_bid, best_ask, best_bid_sz, best_ask_sz

    def fetch_position_base(self, account_id: str, market_id: str) -> tuple[float, float]:
        """Returns (net_base_size, unrealized_pnl_usd)."""
        res = http_json(
            f"{self.api_base}/api/perpetuals/accounts/positions",
            {"accountIds": [account_id], "marketIds": [market_id]},
        )
        for acct in res.get("accounts", []):
            for pos in acct.get("positions", []):
                if pos.get("marketId") == market_id:
                    base = float(pos.get("baseAssetAmount", 0.0))
                    upnl = float(pos.get("unrealizedPnl", 0.0))
                    return base, upnl
        return 0.0, 0.0

    def build_cancel_and_place(
        self,
        wallet_address: str,
        account_id: str,
        market_id: str,
        order_type: int,
        reduce_only: bool,
        has_position: bool,
        leverage: float,
        cancel_client_ids: list[str],
        orders_to_place: list[dict[str, Any]],
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "accountId": account_id,
            "walletAddress": wallet_address,
            "marketId": market_id,
            "orderType": order_type,
            "reduceOnly": reduce_only,
            "hasPosition": has_position,
            "leverage": leverage,
            "shouldAbortOnMissingId": False,
            "ordersToPlace": orders_to_place,
        }
        if cancel_client_ids:
            payload["clientOrderIdsToCancel"] = cancel_client_ids
        return http_json(
            f"{self.api_base}/api/perpetuals/account/transactions/cancel-and-place-orders",
            payload,
        )

    def build_cancel_all(
        self,
        wallet_address: str,
        account_id: str,
        market_id: str,
        cancel_client_ids: list[str],
    ) -> dict[str, Any]:
        payload = {
            "accountId": account_id,
            "walletAddress": wallet_address,
            "shouldAbortOnMissingId": False,
            "marketIdsToData": {
                market_id: {"clientOrderIds": cancel_client_ids}
            },
        }
        return http_json(
            f"{self.api_base}/api/perpetuals/account/transactions/cancel-orders",
            payload,
        )

    def execute_sui_tx(
        self, tx_kind_b64: str, user_sig_b64: str, sponsor_sig_b64: Optional[str] = None
    ) -> dict[str, Any]:
        sigs = [user_sig_b64]
        if sponsor_sig_b64:
            sigs.append(sponsor_sig_b64)
        rpc_body = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "sui_executeTransactionBlock",
            "params": [
                tx_kind_b64,
                sigs,
                {"showEffects": True, "showEvents": False},
                "WaitForLocalExecution",
            ],
        }
        return http_json(self.sui_rpc_url, rpc_body, timeout=10.0)


# ------------------------- Strategy & Safety State -------------------------


@dataclass
class QuoteState:
    ema_basis: Optional[float] = None
    last_basis_ts: float = 0.0
    start_ts: float = field(default_factory=time.time)
    bn_window: deque = field(default_factory=lambda: deque(maxlen=512))
    resting_bid_px: Optional[float] = None
    resting_ask_px: Optional[float] = None
    resting_client_ids: list[str] = field(default_factory=list)
    next_cid: int = field(default_factory=lambda: int(time.time() * 1000))
    net_base: float = 0.0
    sim_fills: int = 0

    def update_binance(self, now: float, bn_mid: float) -> float:
        self.bn_window.append((now, bn_mid))
        cutoff = now - 1.0
        while len(self.bn_window) > 1 and self.bn_window[0][0] < cutoff:
            self.bn_window.popleft()
        oldest = self.bn_window[0][1]
        return abs(bn_mid - oldest) / oldest * 10_000.0 if oldest > 0 else 0.0

    def update_basis(self, now: float, bn_mid: float, am_mid: float, ema_secs: float) -> float:
        raw = (am_mid - bn_mid) / bn_mid
        if self.ema_basis is None:
            self.ema_basis = raw
            self.last_basis_ts = now
        else:
            dt = max(0.0, now - self.last_basis_ts)
            self.last_basis_ts = now
            alpha = 1.0 - math.exp(-dt * math.log(2.0) / max(1.0, ema_secs))
            self.ema_basis += alpha * (raw - self.ema_basis)
        return (raw - self.ema_basis) * 10_000.0


def compute_target_quotes(
    cfg: dict[str, Any],
    meta: MarketMeta,
    bn_mid: float,
    am_bid: float,
    am_ask: float,
    state: QuoteState,
    move_1s_bps: float,
) -> tuple[Optional[float], Optional[float], float, str]:
    """Compute Post-Only bid/ask anchored on Binance fair price + EMA basis."""
    qcfg = cfg["quote"]
    icfg = cfg["inventory"]
    am_mid = 0.5 * (am_bid + am_ask)
    spread_bps = (am_ask - am_bid) / am_mid * 10_000.0
    if spread_bps < qcfg["min_spread_bps"]:
        return None, None, 0.0, "spread_below_min"

    if state.ema_basis is None:
        return None, None, 0.0, "basis_uninitialized"

    fair_am = bn_mid * (1.0 + state.ema_basis)
    net_usd = state.net_base * am_mid
    inv_ratio = max(-1.0, min(1.0, net_usd / icfg["hard_cap_usd"]))

    toxic = move_1s_bps > qcfg["vol_gate_1s_bps"]
    delta_bps = qcfg["delta0_bps"] * (2.5 if toxic else 1.0)
    r = fair_am * (1.0 - icfg["gamma_bps_at_full"] * inv_ratio * 1e-4)

    step = meta.price_step
    raw_bid = r * (1.0 - delta_bps * 1e-4)
    raw_ask = r * (1.0 + delta_bps * 1e-4)

    # Strict Post-Only clamp against Aftermath BBO
    alo_bid = min(raw_bid, am_ask - step)
    alo_ask = max(raw_ask, am_bid + step)

    # Soft/Hard cap inventory gates (reducing side never blocked)
    allow_bid = net_usd + qcfg["level_notional_usd"] <= icfg["soft_cap_usd"] or net_usd < 0
    allow_ask = net_usd - qcfg["level_notional_usd"] >= -icfg["soft_cap_usd"] or net_usd > 0
    if abs(net_usd) >= icfg["hard_cap_usd"]:
        allow_bid = net_usd < 0
        allow_ask = net_usd > 0

    base_sz = qcfg["level_notional_usd"] / am_mid
    return (
        alo_bid if allow_bid else None,
        alo_ask if allow_ask else None,
        base_sz,
        "toxic_widened" if toxic else "normal",
    )


def check_hard_stop(path: Path) -> Optional[dict]:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return None


def trigger_hard_stop(path: Path, reason: str, detail: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"ts": time.time(), "reason": reason, "detail": detail}
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def append_ledger(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


# ------------------------- Main Loop -------------------------


def main() -> int:
    parser = argparse.ArgumentParser(description="Aftermath BTC-USD Binance-led 200u MM")
    parser.add_argument("--config", type=Path, default=Path("config.btc.200u.json"))
    parser.add_argument("--duration-secs", type=int, default=0, help="0 = run until Ctrl-C")
    parser.add_argument("--self-test", action="store_true", help="Verify live public API + quoting math and exit")
    args = parser.parse_args()

    cfg = json.loads(args.config.read_text(encoding="utf-8"))
    hard_stop_path = Path(cfg["telemetry"]["hard_stop_file"])
    ledger_path = Path(cfg["telemetry"]["ledger_path"])

    # 1. Persistent hard-stop check (Playbook Section 5)
    existing_stop = check_hard_stop(hard_stop_path)
    if existing_stop and not args.self_test:
        print(f"[HALT] Persistent hard-stop lock active ({hard_stop_path}): {existing_stop}")
        print("Manually reconcile positions/orders and remove the lock file before restarting.")
        return 2

    # 2. Dual-switch mainnet live gate (Playbook Section 5)
    live_flag = os.getenv("AFTERMATH_LIVE_MAINNET", "false").lower() == "true"
    confirm_flag = os.getenv("AFTERMATH_CONFIRM_LIVE", "NO") == "YES"
    is_live = live_flag and confirm_flag and not args.self_test

    signer: Optional[SuiEd25519Signer] = None
    wallet_addr = os.getenv("SUI_WALLET_ADDRESS", "").strip()
    account_id = os.getenv("AFTERMATH_ACCOUNT_ID", "").strip()
    if is_live:
        priv = os.getenv("SUI_PRIVATE_KEY", "").strip()
        if not (priv and wallet_addr and account_id):
            print("[ERROR] Live mode requires SUI_PRIVATE_KEY, SUI_WALLET_ADDRESS, and AFTERMATH_ACCOUNT_ID")
            return 2
        signer = SuiEd25519Signer(priv)
        print(f"[MODE] LIVE MAINNET ENABLED | wallet={wallet_addr[:10]}... | account_id={account_id}")
    else:
        print("[MODE] DRY-RUN / SHADOW MODE (no orders will be signed or broadcast)")

    client = AftermathClient(cfg["aftermath_api_base"], cfg["sui_rpc_url"])
    meta = client.fetch_market(cfg["collateral_coin_type"], cfg["symbol"])
    print(
        f"[MARKET] Aftermath {meta.symbol} id={meta.market_id[:12]}... "
        f"price_step=${meta.price_step} maker_fee={meta.maker_fee*1e4:+.2f}bps "
        f"taker_fee={meta.taker_fee*1e4:+.2f}bps min_usd=${meta.min_order_usd}"
    )

    if args.self_test:
        am_bid, am_ask, bid_sz, ask_sz = client.fetch_bbo(meta.market_id)
        am_mid = 0.5 * (am_bid + am_ask)
        bn_res = http_json(cfg["binance_rest_ticker_url"])
        bn_mid = 0.5 * (float(bn_res["bidPrice"]) + float(bn_res["askPrice"]))
        st = QuoteState()
        st.update_binance(time.time(), bn_mid)
        st.update_basis(time.time(), bn_mid, am_mid, cfg["risk"]["basis_ema_secs"])
        bid, ask, sz, reason = compute_target_quotes(cfg, meta, bn_mid, am_bid, am_ask, st, 0.0)
        spread_bps = (am_ask - am_bid) / am_mid * 10_000.0
        basis_bps = (am_mid - bn_mid) / bn_mid * 10_000.0
        print(
            f"[SELF-TEST OK] bn_mid={bn_mid:.2f} am_bbo={am_bid:.3f}/{am_ask:.3f} "
            f"(spread={spread_bps:.2f}bps, top1=${min(am_bid*bid_sz, am_ask*ask_sz):.0f}, basis={basis_bps:+.2f}bps) "
            f"-> target_bid={bid:.3f} target_ask={ask:.3f} sz={sz:.6f} BTC ({reason})"
        )
        return 0

    stop_requested = False

    def _handle_sig(_sig, _frame):
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_sig)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_sig)

    state = QuoteState()
    t0 = time.time()
    req_interval = cfg["quote"]["requote_interval_ms"] / 1000.0
    last_bn_ts = 0.0
    last_am_ts = 0.0
    last_bn_mid = 0.0

    print(f"[RUN] Starting Binance-led Aftermath {meta.symbol} loop (interval={req_interval:.2f}s)...")
    while not stop_requested:
        now = time.time()
        if args.duration_secs > 0 and now - t0 >= args.duration_secs:
            break

        # Fetch Binance leading BBO + Aftermath BBO
        try:
            bn_res = http_json(cfg["binance_rest_ticker_url"], timeout=2.0)
            last_bn_mid = 0.5 * (float(bn_res["bidPrice"]) + float(bn_res["askPrice"]))
            last_bn_ts = time.time()
        except Exception as e:
            print(f"[WARN] Binance fetch failed: {e}")

        try:
            am_bid, am_ask, _, _ = client.fetch_bbo(meta.market_id)
            am_mid = 0.5 * (am_bid + am_ask)
            last_am_ts = time.time()
        except Exception as e:
            print(f"[WARN] Aftermath book fetch failed: {e}")
            time.sleep(req_interval)
            continue

        # Feed-stale circuit breaker
        bn_age_ms = (time.time() - last_bn_ts) * 1000.0 if last_bn_ts else 1e9
        am_age_ms = (time.time() - last_am_ts) * 1000.0 if last_am_ts else 1e9
        if bn_age_ms > cfg["risk"]["binance_stale_ms"] or am_age_ms > cfg["risk"]["aftermath_stale_ms"]:
            print(f"[CIRCUIT-BREAKER] Stale feed (bn={bn_age_ms:.0f}ms am={am_age_ms:.0f}ms) -> cancel all")
            if is_live and signer and state.resting_client_ids:
                try:
                    tx = client.build_cancel_all(wallet_addr, account_id, meta.market_id, state.resting_client_ids)
                    sig = signer.sign_tx_bytes_b64(tx["txKind"])
                    client.execute_sui_tx(tx["txKind"], sig, tx.get("sponsorSignature"))
                    state.resting_client_ids.clear()
                except Exception as ce:
                    print(f"[ERROR] emergency cancel failed: {ce}")
            state.resting_bid_px = None
            state.resting_ask_px = None
            time.sleep(req_interval)
            continue

        # Sync live position & check hard loss limits
        if is_live:
            try:
                net_base, upnl = client.fetch_position_base(account_id, meta.market_id)
                state.net_base = net_base
                if upnl <= -cfg["risk"]["daily_loss_limit_usd"]:
                    trigger_hard_stop(hard_stop_path, "daily_loss_limit", {"upnl": upnl, "net_base": net_base})
                    if signer and state.resting_client_ids:
                        tx = client.build_cancel_all(wallet_addr, account_id, meta.market_id, state.resting_client_ids)
                        sig = signer.sign_tx_bytes_b64(tx["txKind"])
                        client.execute_sui_tx(tx["txKind"], sig, tx.get("sponsorSignature"))
                    print(f"[HARD-STOP] Daily loss limit breached (upnl=${upnl:.2f}); cancelled all & locked.")
                    return 3
            except Exception as pe:
                print(f"[WARN] position sync failed: {pe}")

        move_1s = state.update_binance(now, last_bn_mid)
        resid_bps = state.update_basis(now, last_bn_mid, am_mid, cfg["risk"]["basis_ema_secs"])
        if abs(resid_bps) > cfg["risk"]["basis_dev_halt_bps"]:
            print(f"[HALT-TICK] Basis residual {resid_bps:+.2f}bps > limit; skipping quote")
            time.sleep(req_interval)
            continue

        t_bid, t_ask, base_sz, reason = compute_target_quotes(cfg, meta, last_bn_mid, am_bid, am_ask, state, move_1s)
        hyst = cfg["quote"]["hysteresis_bps"]
        need_replace = False
        if t_bid is not None and (
            state.resting_bid_px is None
            or abs(t_bid - state.resting_bid_px) / state.resting_bid_px * 10_000.0 >= hyst
        ):
            need_replace = True
        if t_ask is not None and (
            state.resting_ask_px is None
            or abs(t_ask - state.resting_ask_px) / state.resting_ask_px * 10_000.0 >= hyst
        ):
            need_replace = True

        if need_replace and (t_bid is not None or t_ask is not None):
            orders_to_place = []
            new_cids = []
            if t_bid is not None:
                cid = f"{state.next_cid}n"
                state.next_cid += 1
                new_cids.append(cid)
                orders_to_place.append({
                    "side": 0,  # Bid
                    "price": meta.price_to_raw(t_bid, round_up=False),
                    "size": meta.size_to_raw(base_sz),
                    "clientOrderId": cid,
                })
            if t_ask is not None:
                cid = f"{state.next_cid}n"
                state.next_cid += 1
                new_cids.append(cid)
                orders_to_place.append({
                    "side": 1,  # Ask
                    "price": meta.price_to_raw(t_ask, round_up=True),
                    "size": meta.size_to_raw(base_sz),
                    "clientOrderId": cid,
                })

            tx_digest = "DRY_RUN"
            if is_live and signer:
                try:
                    tx = client.build_cancel_and_place(
                        wallet_address=wallet_addr,
                        account_id=account_id,
                        market_id=meta.market_id,
                        order_type=cfg["quote"]["post_only_order_type"],
                        reduce_only=False,
                        has_position=abs(state.net_base) > 1e-9,
                        leverage=cfg["quote"]["leverage"],
                        cancel_client_ids=state.resting_client_ids,
                        orders_to_place=orders_to_place,
                    )
                    sig = signer.sign_tx_bytes_b64(tx["txKind"])
                    res = client.execute_sui_tx(tx["txKind"], sig, tx.get("sponsorSignature"))
                    tx_digest = res.get("result", {}).get("digest", "UNKNOWN")
                    state.resting_client_ids = new_cids
                except Exception as ex:
                    print(f"[ERROR] cancel-and-place failed: {ex}")
                    time.sleep(req_interval)
                    continue
            else:
                state.resting_client_ids = new_cids

            state.resting_bid_px = t_bid
            state.resting_ask_px = t_ask
            rec = {
                "ts": round(now, 3),
                "mode": "LIVE" if is_live else "DRY_RUN",
                "bn_mid": round(last_bn_mid, 2),
                "am_bid": am_bid,
                "am_ask": am_ask,
                "basis_bps": round((am_mid - last_bn_mid) / last_bn_mid * 10_000.0, 2),
                "quote_bid": round(t_bid, 3) if t_bid else None,
                "quote_ask": round(t_ask, 3) if t_ask else None,
                "sz_btc": round(base_sz, 6),
                "net_base": round(state.net_base, 6),
                "reason": reason,
                "tx": tx_digest,
            }
            append_ledger(ledger_path, rec)
            print(
                f"[QUOTE {rec['mode']}] bn={rec['bn_mid']} am={am_bid:.3f}/{am_ask:.3f} "
                f"basis={rec['basis_bps']:+.2f}bp -> bid={rec['quote_bid']} ask={rec['quote_ask']} tx={tx_digest[:12]}"
            )

        time.sleep(req_interval)

    # Clean shutdown: cancel all resting orders in live mode
    if is_live and signer and state.resting_client_ids:
        print("[SHUTDOWN] Cancelling resting orders on Aftermath...")
        try:
            tx = client.build_cancel_all(wallet_addr, account_id, meta.market_id, state.resting_client_ids)
            sig = signer.sign_tx_bytes_b64(tx["txKind"])
            client.execute_sui_tx(tx["txKind"], sig, tx.get("sponsorSignature"))
            print("[SHUTDOWN] Cancel-all broadcasted.")
        except Exception as ce:
            print(f"[ERROR] shutdown cancel-all failed: {ce}")

    return 0


if __name__ == "__main__":
    sys.exit(main())

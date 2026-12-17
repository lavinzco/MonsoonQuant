"""
Async dual-channel Discord Webhook notifier with:
- Dual webhook routing (trades vs alerts, auto-fallback when only one is configured)
- Per-alert-key dedup cooldown (prevents spam on flapping feeds)
- Rate-limiting token spacing (~2 msgs/s) + 429 retry_after handling
- In-memory delivery audit log for the React console
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import asdict, dataclass
from typing import Any

import httpx

log = logging.getLogger("discord_notifier")

COLOR_GREEN = 0x10B981   # Profit / Buy / OK
COLOR_BLUE = 0x3B82F6    # Trade / Fill / Info
COLOR_AMBER = 0xF59E0B   # Warning / Partial / Retry
COLOR_RED = 0xEF4444     # Critical / Stop-Loss / Residual / Loss


@dataclass
class DeliveryRecord:
    ts_utc: str
    channel: str        # "trades" | "alerts"
    title: str
    severity: str       # "INFO" | "WARN" | "CRITICAL"
    ok: bool
    status_code: int
    error: str = ""


class DiscordNotifier:
    def __init__(
        self,
        trades_webhook_url: str = "",
        alerts_webhook_url: str = "",
        alert_mention: str = "",
        alert_cooldown_s: float = 60.0,
        min_interval_s: float = 0.55,
    ) -> None:
        self.trades_webhook_url = trades_webhook_url.strip()
        self.alerts_webhook_url = alerts_webhook_url.strip()
        self.alert_mention = alert_mention.strip()
        self.alert_cooldown_s = alert_cooldown_s
        self.min_interval_s = min_interval_s

        self._client = httpx.AsyncClient(timeout=10.0)
        self._lock = asyncio.Lock()
        self._last_sent_mono = 0.0
        self._alert_last_sent: dict[str, float] = {}
        self.deliveries: deque[DeliveryRecord] = deque(maxlen=200)

    def resolve_url(self, channel: str) -> str:
        if channel == "alerts":
            return self.alerts_webhook_url or self.trades_webhook_url
        return self.trades_webhook_url or self.alerts_webhook_url

    async def close(self) -> None:
        await self._client.aclose()

    def recent_deliveries(self, limit: int = 50) -> list[dict[str, Any]]:
        items = list(self.deliveries)[-limit:]
        return [asdict(x) for x in reversed(items)]

    def _should_suppress_alert(self, dedup_key: str) -> bool:
        if not dedup_key:
            return False
        now = time.monotonic()
        last = self._alert_last_sent.get(dedup_key)
        if last is not None and (now - last) < self.alert_cooldown_s:
            return True
        self._alert_last_sent[dedup_key] = now
        return False

    async def send_embed(
        self,
        channel: str,
        title: str,
        description: str = "",
        fields: list[dict[str, Any]] | None = None,
        color: int = COLOR_BLUE,
        severity: str = "INFO",
        dedup_key: str = "",
        mention: bool = False,
    ) -> DeliveryRecord:
        if dedup_key and self._should_suppress_alert(dedup_key):
            return DeliveryRecord(
                ts_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                channel=channel,
                title=title,
                severity=severity,
                ok=True,
                status_code=204,
                error="dedup_suppressed",
            )

        url = self.resolve_url(channel)
        ts_utc = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        if not url:
            rec = DeliveryRecord(ts_utc, channel, title, severity, False, 0, "webhook_not_configured")
            self.deliveries.append(rec)
            return rec

        embed: dict[str, Any] = {
            "title": title[:256],
            "color": color,
            "timestamp": ts_utc,
            "footer": {"text": "MonsoonQuant Console"},
        }
        if description:
            embed["description"] = description[:2000]
        if fields:
            embed["fields"] = [
                {"name": str(f["name"])[:256], "value": str(f["value"])[:1024], "inline": bool(f.get("inline", True))}
                for f in fields[:25]
            ]

        payload: dict[str, Any] = {"embeds": [embed]}
        if mention and self.alert_mention:
            payload["content"] = self.alert_mention

        async with self._lock:
            wait = self.min_interval_s - (time.monotonic() - self._last_sent_mono)
            if wait > 0:
                await asyncio.sleep(wait)
            try:
                resp = await self._client.post(url, json=payload)
                if resp.status_code == 429:
                    retry_after = float(resp.json().get("retry_after", 1.5))
                    await asyncio.sleep(min(retry_after, 5.0))
                    resp = await self._client.post(url, json=payload)
                self._last_sent_mono = time.monotonic()
                ok = 200 <= resp.status_code < 300
                err = "" if ok else resp.text[:200]
                rec = DeliveryRecord(ts_utc, channel, title, severity, ok, resp.status_code, err)
            except Exception as exc:
                self._last_sent_mono = time.monotonic()
                rec = DeliveryRecord(ts_utc, channel, title, severity, False, 0, str(exc)[:200])

        self.deliveries.append(rec)
        if not rec.ok:
            log.warning("Discord webhook failed (%s): status=%s err=%s", title, rec.status_code, rec.error)
        return rec

    # ---------------- Convenience formatters ----------------

    async def notify_risex_closed_trade(self, trade: dict[str, Any]) -> DeliveryRecord:
        net = float(trade.get("net_usd", 0.0))
        color = COLOR_GREEN if net >= 0 else COLOR_RED
        sym = trade.get("symbol", "?")
        direction = "LONG rx / SHORT ax" if int(trade.get("direction", 0)) > 0 else "SHORT rx / LONG ax"
        dry = " [DRY_RUN]" if trade.get("dry_run") else ""
        return await self.send_embed(
            channel="trades",
            title=f"Pair Closed: {sym}{dry} ({net:+.4f} USD)",
            color=color,
            severity="INFO",
            fields=[
                {"name": "Direction", "value": direction},
                {"name": "Qty", "value": str(trade.get("qty", "-"))},
                {"name": "Hold", "value": f"{trade.get('hold_s', 0)}s ({trade.get('reason', '-')})"},
                {"name": "Gross / Fee", "value": f"${float(trade.get('gross_usd', 0)):+.4f} / ${float(trade.get('fee_usd', 0)):.4f}"},
                {"name": "Entry -> Exit Dev", "value": f"{trade.get('ent_dev_bps', 0):+.1f}bp -> {trade.get('ex_dev_bps', 0):+.1f}bp"},
                {"name": "Ack RTT (rx / ax)", "value": f"{trade.get('rx_ack_ms', 0)}ms / {trade.get('ax_ack_ms', 0)}ms"},
            ],
        )

    async def notify_risex_fill(self, ev: dict[str, Any], event_type: str) -> DeliveryRecord:
        venue = ev.get("venue", "?")
        sym = ev.get("symbol", "?")
        side = ev.get("side", "?")
        status = ev.get("status", "?")
        is_warn = status in ("UNKNOWN", "REJECTED", "ERROR", "UNFILLED") or event_type == "orphan_unwind"
        return await self.send_embed(
            channel="alerts" if status == "UNKNOWN" else "trades",
            title=f"{event_type.upper()}: {venue} {side} {sym} [{status}]",
            color=COLOR_AMBER if is_warn else COLOR_BLUE,
            severity="WARN" if is_warn else "INFO",
            mention=(status == "UNKNOWN"),
            fields=[
                {"name": "Filled / Req", "value": f"{ev.get('filled_qty', 0)} / {ev.get('requested_qty', 0)}"},
                {"name": "Avg Price", "value": str(ev.get("avg_price", "-"))},
                {"name": "Slippage", "value": f"{float(ev.get('slippage_bps', 0)):+.2f} bps"},
                {"name": "Ack / Fill RTT", "value": f"{float(ev.get('ack_rtt_ms', 0)):.0f}ms / {float(ev.get('fill_rtt_ms', 0)):.0f}ms"},
                {"name": "Fee", "value": f"${ev.get('fee_usd', 0)}"},
                {"name": "Error", "value": str(ev.get("error") or "-")},
            ],
        )

    async def notify_qfex_fill(self, fill: dict[str, Any]) -> DeliveryRecord:
        side = fill.get("side", "?")
        sym = fill.get("symbol", "?")
        effect = "REDUCE" if fill.get("reduce_only") else "OPEN"
        return await self.send_embed(
            channel="trades",
            title=f"QFEX Fill: {side} {sym} ({effect})",
            color=COLOR_GREEN if side == "BUY" else COLOR_BLUE,
            severity="INFO",
            fields=[
                {"name": "Price x Qty", "value": f"{fill.get('price')} x {fill.get('qty')}"},
                {"name": "Notional", "value": f"${float(fill.get('notional_usd', 0)):.2f}"},
                {"name": "Role / Fee", "value": f"{fill.get('role', 'MAKER')} / ${float(fill.get('fee_usd', 0)):.4f}"},
            ],
        )

    async def notify_alert(
        self,
        source: str,
        title: str,
        reason: str,
        severity: str = "CRITICAL",
        symbol: str | None = None,
        dedup_key: str = "",
    ) -> DeliveryRecord:
        sev = severity.upper()
        is_crit = sev in ("CRITICAL", "ERROR", "FATAL")
        return await self.send_embed(
            channel="alerts",
            title=f"[{sev}] {source}: {title}",
            description=reason,
            color=COLOR_RED if is_crit else COLOR_AMBER,
            severity=sev,
            dedup_key=dedup_key or f"{source}:{title}:{symbol or ''}",
            mention=is_crit,
            fields=[{"name": "Symbol", "value": symbol or "ALL", "inline": True}],
        )

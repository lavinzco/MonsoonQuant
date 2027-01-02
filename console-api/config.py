"""Configuration loader for MonsoonQuant Console API & Discord Webhook Notifier."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class ConsoleConfig:
    host: str
    port: int
    trades_webhook_url: str
    alerts_webhook_url: str
    alert_mention: str
    alert_cooldown_s: float
    push_qfex_fills: bool
    qfex_db_path: Path
    qfex_stop_loss_path: Path
    risex_runs_dir: Path
    cursor_file: Path
    web_dist_dir: Path
    poll_interval_s: float
    trading_core_db_path: Path = Path("../data/trading_core.db")
    control_bridge_url: str = ""
    control_bridge_token: str = ""
    control_timeout_s: float = 5.0
    operator_policy_json: str = ""
    operator_tokens_json: str = ""

    @property
    def effective_trades_webhook(self) -> str:
        return self.trades_webhook_url or self.alerts_webhook_url

    @property
    def effective_alerts_webhook(self) -> str:
        return self.alerts_webhook_url or self.trades_webhook_url

    @classmethod
    def from_env(cls, base_dir: Path | None = None) -> "ConsoleConfig":
        root = base_dir or Path(__file__).resolve().parent

        def _resolve(env_key: str, default_rel: str) -> Path:
            raw = os.environ.get(env_key, default_rel).strip()
            p = Path(raw)
            return p if p.is_absolute() else (root / p).resolve()

        return cls(
            host=os.environ.get("CONSOLE_HOST", "127.0.0.1").strip(),
            port=int(os.environ.get("CONSOLE_PORT", "8787").strip()),
            trades_webhook_url=os.environ.get("DISCORD_TRADES_WEBHOOK_URL", "").strip(),
            alerts_webhook_url=os.environ.get("DISCORD_ALERTS_WEBHOOK_URL", "").strip(),
            alert_mention=os.environ.get("DISCORD_ALERT_MENTION", "").strip(),
            alert_cooldown_s=float(os.environ.get("DISCORD_ALERT_COOLDOWN_S", "60").strip()),
            push_qfex_fills=os.environ.get("DISCORD_PUSH_QFEX_FILLS", "true").strip().lower() in ("1", "true", "yes"),
            qfex_db_path=_resolve("QFEX_DB_PATH", "../data/qfex/qfex_trading_mainnet.db"),
            qfex_stop_loss_path=_resolve("QFEX_STOP_LOSS_PATH", "../data/qfex/stop_loss_mainnet.json"),
            risex_runs_dir=_resolve("RISEX_RUNS_DIR", "../risex-arcus-open/runs"),
            cursor_file=_resolve("CURSOR_FILE", "./console_cursor.json"),
            web_dist_dir=_resolve("WEB_DIST_DIR", "../web-console/dist"),
            poll_interval_s=max(0.5, float(os.environ.get("POLL_INTERVAL_S", "1.5").strip())),
            trading_core_db_path=_resolve("TRADING_CORE_DB_PATH", "../data/trading_core.db"),
            control_bridge_url=os.environ.get("CONTROL_BRIDGE_URL", "").strip(),
            control_bridge_token=os.environ.get("CONTROL_BRIDGE_TOKEN", "").strip(),
            control_timeout_s=max(0.5, float(os.environ.get("CONTROL_TIMEOUT_S", "5.0").strip())),
            operator_policy_json=os.environ.get("OPERATOR_POLICY_JSON", "").strip(),
            operator_tokens_json=os.environ.get("OPERATOR_TOKENS_JSON", "").strip(),
        )

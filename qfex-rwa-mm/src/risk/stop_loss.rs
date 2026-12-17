use anyhow::{bail, Context, Result};
use rust_decimal::Decimal;
use std::path::Path;
use tracing::info;

/// 原子持久化硬止损风控器：
/// - 维护 1 小时与 24 小时滚动权益基线；
/// - 触发硬止损后持久化锁死（重启不会自动解除）；
/// - 检查点文件损坏、时钟回退至基线之前或存在未完成 `.pending` 文件时拒绝启动。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StopLossGuard {
    pub start_equity: Option<Decimal>,
    pub hour_start_equity: Option<Decimal>,
    pub hour_start_ms: u64,
    pub day_start_ms: u64,
    pub tripped_reason: Option<String>,
}

impl StopLossGuard {
    pub fn new(now: u64) -> Self {
        Self {
            start_equity: None,
            hour_start_equity: None,
            hour_start_ms: now,
            day_start_ms: now,
            tripped_reason: None,
        }
    }

    pub fn restore(path: &Path, now: u64) -> Result<Self> {
        if path.with_extension("pending").try_exists()? {
            bail!("interrupted stop-loss checkpoint; reconcile before restarting");
        }
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::new(now));
            }
            Err(e) => return Err(e.into()),
        };
        let state: Self = serde_json::from_slice(&bytes).context("invalid stop-loss checkpoint")?;
        if let Some(reason) = &state.tripped_reason {
            bail!("stop-loss remains latched: {reason}; reconcile before restarting");
        }
        if !state.start_equity.is_some_and(|v| v > Decimal::ZERO)
            || !state.hour_start_equity.is_some_and(|v| v > Decimal::ZERO)
            || state.hour_start_ms > now
            || state.day_start_ms > now
        {
            bail!("invalid stop-loss checkpoint baseline or clock");
        }
        info!(
            day = ?state.start_equity,
            hour = ?state.hour_start_equity,
            "restored stop-loss baselines"
        );
        Ok(state)
    }

    pub fn checkpoint(&self, path: &Path) -> Result<()> {
        use std::io::Write;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let pending = path.with_extension("pending");
        let mut file = std::fs::File::create(&pending)?;
        file.write_all(&serde_json::to_vec(self)?)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(pending, path)?;
        #[cfg(unix)]
        if let Some(dir) = path.parent() {
            std::fs::File::open(dir)?.sync_all()?;
        }
        Ok(())
    }

    pub fn update_and_check(
        &mut self,
        equity: Decimal,
        now: u64,
        hourly_limit: Decimal,
        daily_limit: Decimal,
    ) -> Option<String> {
        if let Some(ref r) = self.tripped_reason {
            return Some(r.clone());
        }
        if equity <= Decimal::ZERO {
            let reason = "INVALID_OR_NONPOSITIVE_EQUITY".to_owned();
            self.tripped_reason = Some(reason.clone());
            return Some(reason);
        }
        if self.start_equity.is_none() {
            self.start_equity = Some(equity);
            self.hour_start_equity = Some(equity);
            self.hour_start_ms = now;
            self.day_start_ms = now;
            info!(
                start_equity_usd = %equity.round_dp(4),
                "initialized hard stop-loss baseline"
            );
            return None;
        }
        let hour_dd = self.hour_start_equity.unwrap() - equity;
        if hour_dd >= hourly_limit {
            let reason = format!(
                "HOURLY_STOP_LOSS_BREACHED (dd=${:.4} >= ${:.2})",
                hour_dd, hourly_limit
            );
            self.tripped_reason = Some(reason.clone());
            return Some(reason);
        }
        let day_dd = self.start_equity.unwrap() - equity;
        if day_dd >= daily_limit {
            let reason = format!(
                "DAILY_STOP_LOSS_BREACHED (dd=${:.4} >= ${:.2})",
                day_dd, daily_limit
            );
            self.tripped_reason = Some(reason.clone());
            return Some(reason);
        }
        // Check the first observation across a boundary before advancing the baseline.
        if now.saturating_sub(self.hour_start_ms) >= 3_600_000 {
            self.hour_start_equity = Some(equity);
            self.hour_start_ms = now;
        }
        if now.saturating_sub(self.day_start_ms) >= 86_400_000 {
            self.start_equity = Some(equity);
            self.day_start_ms = now;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    #[test]
    fn hourly_breach_latches_and_blocks_restart() {
        let dir = std::env::temp_dir().join(format!(
            "qfex_sl_test_{}_{}",
            std::process::id(),
            crate::marketdata::now_ms()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("stop_loss_test.json");

        let mut sl = StopLossGuard::new(1_000);
        assert!(sl
            .update_and_check(dec("300"), 1_000, dec("6"), dec("12"))
            .is_none());
        sl.checkpoint(&path).unwrap();

        let mut restored = StopLossGuard::restore(&path, 2_000).unwrap();
        assert_eq!(restored.start_equity, Some(dec("300")));
        let breach = restored.update_and_check(dec("293.5"), 3_000, dec("6"), dec("12"));
        assert!(breach
            .as_deref()
            .is_some_and(|r| r.contains("HOURLY_STOP_LOSS_BREACHED")));
        restored.checkpoint(&path).unwrap();

        assert!(StopLossGuard::restore(&path, 4_000).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn window_rollover_checks_before_advancing() {
        let mut sl = StopLossGuard::new(1_000);
        assert!(sl
            .update_and_check(dec("300"), 1_000, dec("6"), dec("12"))
            .is_none());
        // Across 1h boundary with safe equity advances hour baseline.
        assert!(sl
            .update_and_check(dec("302"), 3_602_000, dec("6"), dec("12"))
            .is_none());
        assert_eq!(sl.hour_start_equity, Some(dec("302")));
        assert_eq!(sl.start_equity, Some(dec("300")));
    }
}

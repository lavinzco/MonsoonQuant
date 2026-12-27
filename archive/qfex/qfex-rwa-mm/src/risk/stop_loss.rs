use anyhow::{bail, Context, Result};
use rust_decimal::Decimal;
use std::path::Path;
use tracing::info;

/// 原子持久化硬止损风控器：
/// - 维护 1 小时与 24 小时滚动窗口峰值权益基线（防跨窗口边界双倍亏损与获利回吐漏算）；
/// - 触发硬止损后持久化锁死（重启不会自动解除）；
/// - 检查点文件损坏、时钟回退至基线之前或存在未完成 `.pending` 文件时拒绝启动。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StopLossGuard {
    pub start_equity: Option<Decimal>,
    pub hour_start_equity: Option<Decimal>,
    pub hour_start_ms: u64,
    pub day_start_ms: u64,
    pub tripped_reason: Option<String>,
    /// 24h 内时间有序的权益样本（至少保留每个 10s 桶的峰值，确保 1h/24h 滚动高点准确）
    #[serde(default)]
    pub equity_samples: Vec<(u64, Decimal)>,
}

const HOUR_MS: u64 = 3_600_000;
const DAY_MS: u64 = 86_400_000;
const SAMPLE_BUCKET_MS: u64 = 10_000;

impl StopLossGuard {
    pub fn new(now: u64) -> Self {
        Self {
            start_equity: None,
            hour_start_equity: None,
            hour_start_ms: now,
            day_start_ms: now,
            tripped_reason: None,
            equity_samples: Vec::new(),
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
        let mut state: Self =
            serde_json::from_slice(&bytes).context("invalid stop-loss checkpoint")?;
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
        // 兼容旧版无 equity_samples 的检查点文件
        if state.equity_samples.is_empty() {
            if let Some(eq) = state.start_equity {
                state.equity_samples.push((state.day_start_ms, eq));
            }
            if let Some(eq) = state.hour_start_equity {
                if state.hour_start_ms != state.day_start_ms {
                    state.equity_samples.push((state.hour_start_ms, eq));
                }
            }
            state.equity_samples.sort_by_key(|(ts, _)| *ts);
        }
        info!(
            day = ?state.start_equity,
            hour = ?state.hour_start_equity,
            samples = state.equity_samples.len(),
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

    fn record_sample(&mut self, now: u64, equity: Decimal) {
        let cutoff = now.saturating_sub(DAY_MS);
        self.equity_samples.retain(|(ts, _)| *ts >= cutoff);
        if let Some((last_ts, last_eq)) = self.equity_samples.last_mut() {
            if now / SAMPLE_BUCKET_MS == *last_ts / SAMPLE_BUCKET_MS {
                // 同一 10s 桶内保留更高峰值与最新时间戳
                if equity > *last_eq {
                    *last_eq = equity;
                    *last_ts = now;
                }
                return;
            }
        }
        self.equity_samples.push((now, equity));
    }

    fn trailing_peak(&self, now: u64, window_ms: u64, current_equity: Decimal) -> Decimal {
        let cutoff = now.saturating_sub(window_ms);
        self.equity_samples
            .iter()
            .filter(|(ts, _)| *ts >= cutoff)
            .map(|(_, eq)| *eq)
            .fold(current_equity, |acc, v| acc.max(v))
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
            self.equity_samples.clear();
            self.equity_samples.push((now, equity));
            info!(
                start_equity_usd = %equity.round_dp(4),
                "initialized hard stop-loss baseline"
            );
            return None;
        }

        // 先按滚动 1h / 24h 窗口峰值计算回撤（包含当前样本之前仍在窗内的所有高点）
        let hour_peak = self.trailing_peak(now, HOUR_MS, equity);
        let day_peak = self.trailing_peak(now, DAY_MS, equity);

        self.hour_start_equity = Some(hour_peak);
        self.start_equity = Some(day_peak);
        self.hour_start_ms = now;
        self.day_start_ms = now;
        self.record_sample(now, equity);

        let hour_dd = hour_peak - equity;
        if hour_dd >= hourly_limit {
            let reason = format!(
                "HOURLY_STOP_LOSS_BREACHED (dd=${:.4} >= ${:.2})",
                hour_dd, hourly_limit
            );
            self.tripped_reason = Some(reason.clone());
            return Some(reason);
        }
        let day_dd = day_peak - equity;
        if day_dd >= daily_limit {
            let reason = format!(
                "DAILY_STOP_LOSS_BREACHED (dd=${:.4} >= ${:.2})",
                day_dd, daily_limit
            );
            self.tripped_reason = Some(reason.clone());
            return Some(reason);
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
        // Across 1h boundary with higher equity updates both rolling 1h and 24h peaks to 302.
        assert!(sl
            .update_and_check(dec("302"), 3_602_000, dec("6"), dec("12"))
            .is_none());
        assert_eq!(sl.hour_start_equity, Some(dec("302")));
        assert_eq!(sl.start_equity, Some(dec("302")));
    }

    #[test]
    fn rolling_window_catches_boundary_straddling_and_giveback() {
        // 1) Hourly boundary straddling: lose $5.90 before 1h mark and $5.90 right after -> must breach
        let mut sl = StopLossGuard::new(0);
        assert!(sl.update_and_check(dec("300"), 0, dec("6"), dec("12")).is_none());
        assert!(sl.update_and_check(dec("300"), 3_000_000, dec("6"), dec("12")).is_none());
        assert!(sl.update_and_check(dec("294.10"), 3_600_000, dec("6"), dec("12")).is_none());
        let breach = sl.update_and_check(dec("288.20"), 3_660_000, dec("6"), dec("12"));
        assert!(breach.as_deref().is_some_and(|r| r.contains("HOURLY_STOP_LOSS_BREACHED")));

        // 2) Give-back after gain: 300 -> 305.90 -> 294.10 (-$11.80 from 1h peak) -> must breach
        let mut sl2 = StopLossGuard::new(0);
        assert!(sl2.update_and_check(dec("300"), 0, dec("6"), dec("12")).is_none());
        assert!(sl2.update_and_check(dec("305.90"), 600_000, dec("6"), dec("12")).is_none());
        let breach2 = sl2.update_and_check(dec("294.10"), 1_200_000, dec("6"), dec("12"));
        assert!(breach2.as_deref().is_some_and(|r| r.contains("HOURLY_STOP_LOSS_BREACHED")));
    }
}

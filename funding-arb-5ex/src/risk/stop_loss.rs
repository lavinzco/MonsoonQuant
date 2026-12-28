use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

const HOUR_SECS: i64 = 3_600;
const DAY_SECS: i64 = 86_400;
const MAX_CLOCK_ROLLBACK_SECS: i64 = 120;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EquitySample {
    ts_secs: i64,
    equity_usd: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StopLossState {
    tripped: bool,
    trip_reason: Option<String>,
    tripped_at_secs: Option<i64>,
    last_ts_secs: i64,
    samples: VecDeque<EquitySample>,
}

/// Persistent rolling 1h & 24h peak-to-trough StopLossGuard.
/// Once tripped, it latches permanently to disk (atomic `.pending` + `sync_all` + rename)
/// and refuses to restart until manually inspected and cleared by an operator.
pub struct StopLossGuard {
    state_path: PathBuf,
    hourly_limit_usd: f64,
    daily_limit_usd: f64,
    state: StopLossState,
}

impl StopLossGuard {
    pub fn load_or_init(
        state_path: PathBuf,
        hourly_limit_usd: f64,
        daily_limit_usd: f64,
        now_secs: i64,
        initial_equity_usd: f64,
    ) -> Result<Self> {
        if let Some(parent) = state_path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create stop-loss dir {}", parent.display()))?;
        }
        let state = if state_path.exists() {
            let raw = fs::read_to_string(&state_path)
                .with_context(|| format!("read stop-loss state {}", state_path.display()))?;
            let st: StopLossState = serde_json::from_str(&raw).with_context(|| {
                format!(
                    "STOP_LOSS STATE CORRUPTED at {} — refusing to start",
                    state_path.display()
                )
            })?;
            if st.tripped {
                bail!(
                    "STOP_LOSS LATCHED (reason: {:?}, tripped_at: {:?}) — manual inspection required before restart",
                    st.trip_reason,
                    st.tripped_at_secs
                );
            }
            if now_secs + MAX_CLOCK_ROLLBACK_SECS < st.last_ts_secs {
                bail!(
                    "STOP_LOSS CLOCK ROLLBACK DETECTED: now={} < last_ts={}",
                    now_secs,
                    st.last_ts_secs
                );
            }
            st
        } else {
            let mut samples = VecDeque::new();
            samples.push_back(EquitySample {
                ts_secs: now_secs,
                equity_usd: initial_equity_usd,
            });
            StopLossState {
                tripped: false,
                trip_reason: None,
                tripped_at_secs: None,
                last_ts_secs: now_secs,
                samples,
            }
        };

        let guard = Self {
            state_path,
            hourly_limit_usd,
            daily_limit_usd,
            state,
        };
        guard.persist()?;
        Ok(guard)
    }

    pub fn is_tripped(&self) -> bool {
        self.state.tripped
    }

    pub fn trip_reason(&self) -> Option<&str> {
        self.state.trip_reason.as_deref()
    }

    /// Updates equity and returns `Some(reason)` if either rolling 1h or 24h drawdown breaches its cap.
    pub fn update(&mut self, now_secs: i64, equity_usd: f64) -> Result<Option<String>> {
        if self.state.tripped {
            return Ok(self.state.trip_reason.clone());
        }
        if !equity_usd.is_finite() {
            return self.latch(now_secs, "non_finite_equity".to_string());
        }
        if now_secs + MAX_CLOCK_ROLLBACK_SECS < self.state.last_ts_secs {
            return self.latch(
                now_secs,
                format!("clock_rollback: now={now_secs} < last={}", self.state.last_ts_secs),
            );
        }

        self.state.last_ts_secs = now_secs.max(self.state.last_ts_secs);
        self.state.samples.push_back(EquitySample {
            ts_secs: now_secs,
            equity_usd,
        });
        while let Some(front) = self.state.samples.front() {
            if now_secs - front.ts_secs > DAY_SECS {
                self.state.samples.pop_front();
            } else {
                break;
            }
        }

        let mut peak_1h = equity_usd;
        let mut peak_24h = equity_usd;
        for s in &self.state.samples {
            if s.equity_usd > peak_24h {
                peak_24h = s.equity_usd;
            }
            if now_secs - s.ts_secs <= HOUR_SECS && s.equity_usd > peak_1h {
                peak_1h = s.equity_usd;
            }
        }

        let dd_1h = peak_1h - equity_usd;
        let dd_24h = peak_24h - equity_usd;

        if dd_1h >= self.hourly_limit_usd {
            return self.latch(
                now_secs,
                format!(
                    "hourly_stop_loss_breached: dd_1h={dd_1h:.2} >= limit={:.2} (peak={peak_1h:.2}, eq={equity_usd:.2})",
                    self.hourly_limit_usd
                ),
            );
        }
        if dd_24h >= self.daily_limit_usd {
            return self.latch(
                now_secs,
                format!(
                    "daily_stop_loss_breached: dd_24h={dd_24h:.2} >= limit={:.2} (peak={peak_24h:.2}, eq={equity_usd:.2})",
                    self.daily_limit_usd
                ),
            );
        }

        self.persist()?;
        Ok(None)
    }

    /// Evaluates a determinable (confirmed-realized or fully-valued-pairs) equity figure against
    /// the existing rolling 1h / 24h peak baseline WITHOUT recording an incomplete sample into
    /// `samples`. Guarantees missing valuation on one leg can NEVER mask or bypass hard stop-loss,
    /// while also refusing to fabricate prices for unknown legs.
    pub fn check_determinable_drawdown(
        &mut self,
        now_secs: i64,
        equity_usd: f64,
        label: &str,
    ) -> Result<Option<String>> {
        if self.state.tripped {
            return Ok(self.state.trip_reason.clone());
        }
        if !equity_usd.is_finite() {
            return self.latch(now_secs, format!("non_finite_{label}_equity"));
        }
        if now_secs + MAX_CLOCK_ROLLBACK_SECS < self.state.last_ts_secs {
            return self.latch(
                now_secs,
                format!("clock_rollback: now={now_secs} < last={}", self.state.last_ts_secs),
            );
        }

        let mut peak_1h: Option<f64> = None;
        let mut peak_24h: Option<f64> = None;
        for s in &self.state.samples {
            if now_secs - s.ts_secs <= DAY_SECS {
                peak_24h = Some(peak_24h.map_or(s.equity_usd, |p| p.max(s.equity_usd)));
            }
            if now_secs - s.ts_secs <= HOUR_SECS {
                peak_1h = Some(peak_1h.map_or(s.equity_usd, |p| p.max(s.equity_usd)));
            }
        }
        // Fallback to the latest known baseline sample if all stored samples predate DAY_SECS
        // so a long valuation outage cannot erase the hard stop-loss baseline.
        if peak_24h.is_none() {
            peak_24h = self.state.samples.back().map(|s| s.equity_usd);
        }

        if let Some(p1h) = peak_1h {
            let dd_1h = p1h - equity_usd;
            if dd_1h >= self.hourly_limit_usd {
                return self.latch(
                    now_secs,
                    format!(
                        "hourly_stop_loss_breached({label}): dd_1h={dd_1h:.2} >= limit={:.2} (peak={p1h:.2}, eq={equity_usd:.2})",
                        self.hourly_limit_usd
                    ),
                );
            }
        }
        if let Some(p24h) = peak_24h {
            let dd_24h = p24h - equity_usd;
            if dd_24h >= self.daily_limit_usd {
                return self.latch(
                    now_secs,
                    format!(
                        "daily_stop_loss_breached({label}): dd_24h={dd_24h:.2} >= limit={:.2} (peak={p24h:.2}, eq={equity_usd:.2})",
                        self.daily_limit_usd
                    ),
                );
            }
        }
        Ok(None)
    }

    pub fn latch(&mut self, now_secs: i64, reason: String) -> Result<Option<String>> {
        self.state.tripped = true;
        self.state.trip_reason = Some(reason.clone());
        self.state.tripped_at_secs = Some(now_secs);
        self.persist()?;
        Ok(Some(reason))
    }

    fn persist(&self) -> Result<()> {
        let tmp_path = temp_pending_path(&self.state_path);
        let bytes = serde_json::to_vec_pretty(&self.state)?;
        let mut f = File::create(&tmp_path)
            .with_context(|| format!("create {}", tmp_path.display()))?;
        f.write_all(&bytes)?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp_path, &self.state_path).with_context(|| {
            format!(
                "atomic rename {} -> {}",
                tmp_path.display(),
                self.state_path.display()
            )
        })?;
        Ok(())
    }
}

fn temp_pending_path(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(".pending");
    PathBuf::from(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_stop_loss_latches_across_restarts() {
        let dir = tempdir().unwrap();
        let p = dir.path().join("stop_loss_paper.json");
        let mut guard = StopLossGuard::load_or_init(p.clone(), 100.0, 250.0, 10_000, 10_000.0).unwrap();
        assert!(guard.update(10_060, 10_050.0).unwrap().is_none());
        let tripped = guard.update(10_120, 9_940.0).unwrap();
        assert!(tripped.is_some());
        assert!(guard.is_tripped());

        // Attempting to reload MUST fail because latch persists on disk
        let reload = StopLossGuard::load_or_init(p, 100.0, 250.0, 10_200, 9_940.0);
        assert!(reload.is_err());
    }
}

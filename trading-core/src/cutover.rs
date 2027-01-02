//! Cross-Process Persistent Single-Writer Cutover & Rollback Coordinator (Offline Verification).
//!
//! Hardened against ALL cross-connection, cross-process, live-process lock-clearing, PID-reuse,
//! suspended-write, ABA epoch regression, omitted-venue/account-identity takeover, empty-OMS
//! takeover, and asymmetric/blind rollback hazards:
//! 1. **Persistent SQLite WAL Source of Truth**: Every write authorization (`begin_write` /
//!    `begin_write_for_order` / `authorize_write`) and lease transition reads & validates directly
//!    against SQLite WAL `BEGIN IMMEDIATE`.
//! 2. **Whole-Write-Lifecycle Persistent In-Flight Lock Bound to `(write_id, instance_id, epoch, cid)`**:
//!    `FencedGateway::place_order` / `cancel_order` acquire a persistent `inflight_write_leases`
//!    row bound to a non-reusable `instance_id`, `epoch`, and `client_order_id`. Any lease release,
//!    cutover, or rollback is REFUSED while `inflight_write_leases > 0`.
//! 3. **No PID-Only Clearing**: Bulk PID clearing is eliminated. Releasing a single orphaned
//!    in-flight write requires `InflightWriteReconcileProof` proving: (a) OS confirms original PID
//!    is NOT alive, (b) exact `(write_id, instance_id, owner, epoch, client_order_id)` match
//!    (defeating OS PID reuse), (c) valid `ExternalHardIsolationProof` naming `instance_id`, and
//!    (d) verified terminal/not-found order reconciliation receipt.
//! 4. **External Hard Isolation & Symmetric Rollback (Zero Legacy Rust Code Changes)**:
//!    Because legacy `funding-arb-5ex` is an independent Rust binary that does not read this SQLite
//!    lease, BOTH forward cutover (`Legacy -> TradingCore`) AND reverse rollback
//!    (`TradingCore -> Legacy`) require symmetric `ExternalHardIsolationProof` (stopped process +
//!    disabled auto-restart + revoked write credentials / blocked trade egress + strictly monotonic
//!    `external_fencing_token` + legacy stop-loss JSON verification on forward cutover).
//! 5. **Complete Venue & Account Identity Union**:
//!    Both directions union `required_venues`, `engine.configured_venues()`, registered gateways,
//!    snapshots, recovered OMS positions/orders, handover manifests, and `expected_venue_accounts`,
//!    requiring fresh snapshot + ready gateway + matching `account_id` + complete fill watermark
//!    for EVERY venue in the union.

use crate::engine::TradingEngine;
use crate::fixed::{Qty, SignedQty};
use crate::model::{
    is_canonical_id, validate_order_status_qty, AccountKey, AccountSnapshot, CancelOrderReceipt,
    CancelOrderRequest, CoreError, CoreEvent, FillPage, GatewayError, OrderQueryReceipt,
    OrderQueryRequest, OrderStatus, PlaceOrderReceipt, PlaceOrderRequest, Side, Venue,
    VenueGateway, DEFAULT_ACCOUNT_ID,
};
pub use crate::model::ProtectiveReduceProof;
use crate::path_guard::sha256_hex;
use crate::storage::StorageFaultHook;
use rusqlite::{params, Connection, OptionalExtension};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

static NEXT_INSTANCE_SEQ: AtomicU64 = AtomicU64::new(1);

fn generate_non_reusable_instance_id() -> String {
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = NEXT_INSTANCE_SEQ.fetch_add(1, Ordering::SeqCst);
    format!("inst:{pid}:{nanos}:{seq}")
}

fn parse_instance_pid(instance_id: &str) -> Option<u32> {
    instance_id
        .strip_prefix("inst:")
        .and_then(|s| s.split(':').next())
        .and_then(|s| s.parse::<u32>().ok())
}

fn is_revoked_holder_marker(holder: &str) -> bool {
    holder.starts_with("__REVOKED__:")
}

/// OS-level liveness probe preventing accidental clearing of an in-flight write lock held by a
/// still-running process! Returns `true` if the OS reports the process is still alive (or if
/// status cannot be proven dead — fail-closed!).
#[cfg(windows)]
fn is_process_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    if pid == std::process::id() {
        return true;
    }
    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
    const STILL_ACTIVE: u32 = 259;
    const ERROR_ACCESS_DENIED: i32 = 5;
    extern "system" {
        fn OpenProcess(
            dw_desired_access: u32,
            b_inherit_handle: i32,
            dw_process_id: u32,
        ) -> *mut std::ffi::c_void;
        fn GetExitCodeProcess(h_process: *mut std::ffi::c_void, lp_exit_code: *mut u32) -> i32;
        fn CloseHandle(h_object: *mut std::ffi::c_void) -> i32;
    }
    unsafe {
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if handle.is_null() {
            // If access denied, process exists (fail-closed: treat as alive).
            let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
            return err == ERROR_ACCESS_DENIED;
        }
        let mut exit_code: u32 = 0;
        let ok = GetExitCodeProcess(handle, &mut exit_code);
        CloseHandle(handle);
        if ok == 0 {
            return true; // Fail-closed if exit code query fails.
        }
        exit_code == STILL_ACTIVE
    }
}

#[cfg(unix)]
fn is_process_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    if pid == std::process::id() {
        return true;
    }
    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    let rc = unsafe { kill(pid as i32, 0) };
    if rc == 0 {
        return true;
    }
    let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
    // EPERM (1) means process exists but owned by another user -> fail-closed alive.
    err == 1
}

/// Exclusive writer identity holding the single-writer lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriterOwner {
    None,
    Legacy,
    TradingCore,
}

impl WriterOwner {
    pub const fn as_str(self) -> &'static str {
        match self {
            WriterOwner::None => "none",
            WriterOwner::Legacy => "legacy",
            WriterOwner::TradingCore => "trading_core",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "none" => Some(WriterOwner::None),
            "legacy" => Some(WriterOwner::Legacy),
            "trading_core" => Some(WriterOwner::TradingCore),
            _ => None,
        }
    }
}

/// Maximum allowed age (ms) of per-order reconciliation evidence when clearing a crashed
/// instance's orphaned `inflight_write_leases` row.
pub const MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS: i64 = 30_000;

/// Persisted single-writer lease with strictly monotonic fencing `epoch`, unique
/// `holder_instance_id`, strictly monotonic `external_fence_token`, and highest confirmed write
/// timestamp boundary (`last_confirmed_write_ts_ms`) so stale pre-write snapshots are rejected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterLease {
    pub owner: WriterOwner,
    pub epoch: u64,
    pub holder_instance_id: Option<String>,
    pub external_fence_token: u64,
    pub last_confirmed_write_ts_ms: i64,
    pub updated_ms: i64,
    pub reason: String,
}

/// Persisted row describing an active or crash-orphaned in-flight write lock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InflightWriteRecord {
    pub write_id: String,
    pub instance_id: String,
    pub owner: WriterOwner,
    pub epoch: u64,
    pub client_order_id: String,
    pub op_key: String,
    pub pid: u32,
    pub started_ms: i64,
    pub lease_external_fence_token: u64,
}

/// Persisted row describing an ambiguous / timeout / non-terminal write that may have landed on
/// the exchange. Survives process restarts and blocks lease release, forward cutover, AND reverse
/// rollback until reconciled with fresh post-write full-venue evidence (`resolve_uncertain_write`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UncertainWriteRecord {
    pub write_id: String,
    pub instance_id: String,
    pub owner: WriterOwner,
    pub epoch: u64,
    pub venue: Venue,
    pub client_order_id: String,
    pub op_key: String,
    pub op_kind: String,
    pub reason: String,
    pub started_ms: i64,
    pub last_possible_write_ms: i64,
    pub lease_external_fence_token: u64,
}

/// Verifiable External Hard Isolation proof provided by the external orchestrator / supervisor.
///
/// Required symmetrically for BOTH forward cutover (isolating legacy Rust `funding-arb-5ex` without
/// modifying legacy code) AND reverse rollback (isolating `trading-core`), as well as for releasing
/// a crashed instance's orphaned in-flight write lock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalHardIsolationProof {
    /// Which writer side has been externally isolated & stopped (`Legacy` or `TradingCore`).
    pub isolated_owner: WriterOwner,
    /// Non-empty list of unique non-reusable instance IDs confirmed terminated/isolated.
    pub stopped_instance_ids: Vec<String>,
    /// Supervisor confirmed all instances of `isolated_owner` are stopped AND auto-restart is disabled.
    pub process_stopped_and_restart_disabled: bool,
    /// Exchange API write credentials revoked OR trade egress physically isolated at network/proxy layer.
    pub write_credentials_revoked_or_egress_blocked: bool,
    /// Non-empty external revocation / supervisor isolation receipt ID.
    pub revocation_receipt_id: String,
    /// Strictly monotonic external orchestrator fencing token (must exceed persisted token on cutover/rollback).
    pub external_fencing_token: u64,
    /// On forward cutover from Rust `funding-arb-5ex`, confirms legacy stop-loss JSON state file was inspected.
    pub legacy_stop_loss_checked: bool,
    /// True if legacy stop-loss JSON file was tripped (must refuse cutover!).
    pub legacy_stop_loss_tripped: bool,
}

impl ExternalHardIsolationProof {
    pub fn validate_common(
        &self,
        expected_isolated_owner: WriterOwner,
        min_exclusive_token: u64,
        require_legacy_stop_loss_check: bool,
        reasons: &mut Vec<String>,
    ) {
        if self.isolated_owner != expected_isolated_owner
            || self.isolated_owner == WriterOwner::None
        {
            reasons.push(format!(
                "external_isolation_wrong_owner:expected={expected_isolated_owner:?}:actual={:?}",
                self.isolated_owner
            ));
        }
        if !self.process_stopped_and_restart_disabled {
            reasons.push("external_isolation_process_not_stopped_or_restart_enabled".into());
        }
        if !self.write_credentials_revoked_or_egress_blocked {
            reasons.push("external_isolation_write_credentials_not_revoked_or_egress_open".into());
        }
        if self.revocation_receipt_id.trim().is_empty() {
            reasons.push("external_isolation_missing_revocation_receipt_id".into());
        }
        if self.stopped_instance_ids.is_empty()
            || self
                .stopped_instance_ids
                .iter()
                .any(|id| id.trim().is_empty())
        {
            reasons.push("external_isolation_missing_stopped_instance_ids".into());
        }
        if self.external_fencing_token <= min_exclusive_token {
            reasons.push(format!(
                "external_fencing_token_not_monotonic:provided={}:required_gt={}",
                self.external_fencing_token, min_exclusive_token
            ));
        }
        if require_legacy_stop_loss_check {
            if !self.legacy_stop_loss_checked {
                reasons.push("legacy_stop_loss_json_not_verified".into());
            }
            if self.legacy_stop_loss_tripped {
                reasons.push("legacy_stop_loss_json_tripped".into());
            }
        }
    }
}

/// Verified per-order reconciliation outcome required before releasing an orphaned in-flight write
/// lock or resolving a persisted uncertain write.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReconciledOrderOutcome {
    /// Order confirmed in a terminal exchange state (`Filled`, `Cancelled`, `Rejected`, `Expired`).
    Terminal {
        status: OrderStatus,
        exchange_receipt_id: String,
        observed_ts_ms: i64,
    },
    /// Order confirmed absent on exchange via dual-source reconciliation (account snapshot + order query).
    VerifiedNotFoundDualSource {
        snapshot_ts_ms: i64,
        query_evidence: String,
    },
    /// Order confirmed STILL LIVE on exchange (e.g. `TimeoutLanded` ALO) with a real exchange order ID;
    /// valid for resolving `pending_uncertain_writes` when matched against `post_write_snapshots`
    /// (cutover still requires the order to be cancelled or explicitly handed over in OMS & manifest).
    ConfirmedLive {
        exchange_order_id: String,
        observed_ts_ms: i64,
    },
}

impl ReconciledOrderOutcome {
    pub fn evidence_ts_ms(&self) -> i64 {
        match self {
            ReconciledOrderOutcome::Terminal { observed_ts_ms, .. }
            | ReconciledOrderOutcome::ConfirmedLive { observed_ts_ms, .. } => *observed_ts_ms,
            ReconciledOrderOutcome::VerifiedNotFoundDualSource { snapshot_ts_ms, .. } => {
                *snapshot_ts_ms
            }
        }
    }

    pub fn audit_label(&self) -> String {
        match self {
            ReconciledOrderOutcome::Terminal {
                status,
                exchange_receipt_id,
                observed_ts_ms,
            } => format!(
                "RECONCILED_TERMINAL:{status:?}:rcpt={exchange_receipt_id}:ts={observed_ts_ms}"
            ),
            ReconciledOrderOutcome::VerifiedNotFoundDualSource {
                snapshot_ts_ms,
                query_evidence,
            } => format!("RECONCILED_NOT_FOUND:ts={snapshot_ts_ms}:ev={query_evidence}"),
            ReconciledOrderOutcome::ConfirmedLive {
                exchange_order_id,
                observed_ts_ms,
            } => format!("RECONCILED_CONFIRMED_LIVE:oid={exchange_order_id}:ts={observed_ts_ms}"),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        match self {
            ReconciledOrderOutcome::Terminal {
                status,
                exchange_receipt_id,
                observed_ts_ms,
            } => {
                if !status.is_terminal() {
                    return Err(format!("order_reconcile_status_not_terminal:{status:?}"));
                }
                if exchange_receipt_id.trim().is_empty() {
                    return Err("order_reconcile_missing_exchange_receipt_id".into());
                }
                if *observed_ts_ms <= 0 {
                    return Err("order_reconcile_missing_observed_ts_ms".into());
                }
                Ok(())
            }
            ReconciledOrderOutcome::VerifiedNotFoundDualSource {
                snapshot_ts_ms,
                query_evidence,
            } => {
                if *snapshot_ts_ms <= 0 || query_evidence.trim().is_empty() {
                    return Err("order_reconcile_missing_dual_source_evidence".into());
                }
                Ok(())
            }
            ReconciledOrderOutcome::ConfirmedLive {
                exchange_order_id,
                observed_ts_ms,
            } => {
                let oid = exchange_order_id.trim();
                if oid.is_empty() || oid.starts_with("cid:") {
                    return Err("order_reconcile_missing_real_exchange_order_id".into());
                }
                if *observed_ts_ms <= 0 {
                    return Err("order_reconcile_missing_observed_ts_ms".into());
                }
                Ok(())
            }
        }
    }

    /// Strict temporal & freshness check binding per-order reconciliation evidence to the exact
    /// persisted `baseline_ts_ms` (`started_ms` or `last_possible_write_ms`) and `now_ms`.
    pub fn validate_fresh(&self, baseline_ts_ms: i64, now_ms: i64) -> Result<i64, String> {
        self.validate()?;
        let ev_ts = self.evidence_ts_ms();
        if baseline_ts_ms <= 0 {
            return Err("inflight_record_invalid_started_ms".into());
        }
        if ev_ts < baseline_ts_ms {
            return Err(format!(
                "order_reconcile_stale_evidence_predates_inflight:evidence_ts={ev_ts}:inflight_started_ms={baseline_ts_ms}"
            ));
        }
        if ev_ts > now_ms {
            return Err(format!(
                "order_reconcile_future_evidence_ts:evidence_ts={ev_ts}:now_ms={now_ms}"
            ));
        }
        let age = now_ms.saturating_sub(ev_ts);
        if age > MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS {
            return Err(format!(
                "order_reconcile_evidence_outside_freshness_window:age_ms={age}:max_age_ms={MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS}"
            ));
        }
        Ok(ev_ts)
    }
}

/// Strict post-write reconciliation proof required to resolve ONE persisted `pending_uncertain_writes`
/// barrier (e.g. after `TimeoutUnknown` / `Transport` / `PendingCancel` / receiptless ack) before
/// lease release, forward cutover, or reverse rollback may proceed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UncertainWriteReconcileProof {
    pub write_id: String,
    pub instance_id: String,
    pub owner: WriterOwner,
    pub epoch: u64,
    pub venue: Venue,
    pub client_order_id: String,
    pub op_key: String,
    pub last_possible_write_ms: i64,
    pub isolation_proof: ExternalHardIsolationProof,
    /// Fresh account snapshot(s) taken strictly after `last_possible_write_ms` (must cover `venue`).
    pub post_write_snapshots: Vec<AccountSnapshot>,
    /// Fresh per-order reconciliation outcome taken strictly after `last_possible_write_ms`.
    pub order_outcome: ReconciledOrderOutcome,
    /// Timestamp of fill-history verification (must be `> last_possible_write_ms` and fresh).
    pub fills_verified_ts_ms: i64,
    pub fills_cursor_evidence: String,
    pub reason: String,
}

/// Strict per-write reconciliation proof required to release ONE orphaned `inflight_write_leases`
/// record after a writer crash (defeats live-process clearing, OS PID reuse, stale fencing tokens,
/// and stale pre-order evidence!).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InflightWriteReconcileProof {
    pub write_id: String,
    pub instance_id: String,
    pub owner: WriterOwner,
    pub epoch: u64,
    pub client_order_id: String,
    pub started_ms: i64,
    pub isolation_proof: ExternalHardIsolationProof,
    pub order_outcome: ReconciledOrderOutcome,
    pub reason: String,
}

/// Backing store for persistent cross-process or shared-in-memory SQLite lease enforcement.
#[derive(Clone)]
enum LeaseBackend {
    File(PathBuf),
    InMemory(Arc<Mutex<Connection>>),
}

impl LeaseBackend {
    fn is_file_backed(&self) -> bool {
        matches!(self, LeaseBackend::File(_))
    }

    fn with_conn<T, F>(&self, f: F) -> Result<T, CoreError>
    where
        F: FnOnce(&mut Connection) -> Result<T, CoreError>,
    {
        match self {
            LeaseBackend::File(path) => {
                let mut conn = Connection::open(path).map_err(|e| {
                    CoreError::Storage(format!("open lease db {}: {e}", path.display()))
                })?;
                conn.busy_timeout(std::time::Duration::from_millis(5_000))
                    .map_err(|e| CoreError::Storage(format!("busy_timeout: {e}")))?;
                f(&mut conn)
            }
            LeaseBackend::InMemory(arc) => {
                let mut guard = arc.lock().unwrap();
                f(&mut guard)
            }
        }
    }
}

/// Persistent cross-process single-writer fence backed directly by SQLite WAL.
pub struct WriterFence {
    backend: LeaseBackend,
    instance_id: String,
    legacy_writes_accepted: AtomicUsize,
    core_writes_accepted: AtomicUsize,
    fenced_writes_rejected: AtomicUsize,
    dual_write_violations: AtomicUsize,
    next_write_seq: AtomicU64,
    inflight_owner_mask: AtomicU64,
    bound_epoch: AtomicU64,
    bound_holder_generation: AtomicI64,
    bound_fence_token: AtomicI64,
}

/// Classified business outcome of a fenced write before `PersistentWriteGuard` releases the
/// temporary in-flight lock.
#[derive(Debug, Clone)]
enum WriteCompletionOutcome {
    /// Definitively confirmed outcome (normal `place_order` ack or terminal `ConfirmedCancelled` / `AlreadyFilled`).
    ConfirmedTerminal {
        label: String,
        confirmed_ts_ms: Option<i64>,
    },
    /// Definitively non-terminal & retryable cancel failure (`Rejected`, `RateLimited`, `BusinessError`).
    /// Does NOT create a `pending_uncertain_writes` barrier; requires fresh live order confirmation
    /// and backoff before retry.
    RetryableNonTerminal {
        label: String,
        attempt_done_ms: i64,
        backoff_until_ms: i64,
    },
    /// Ambiguous / timeout / transport / `PendingCancel` / `NotFound` / receiptless outcome that may
    /// have landed on the exchange. Persists durably into `pending_uncertain_writes` across restarts!
    UncertainPending {
        label: String,
        venue: Venue,
        op_kind: String,
        reason: String,
        last_possible_write_ms: i64,
        attempt_done_ms: i64,
        cancel_backoff_until_ms: i64,
    },
}

/// RAII guard holding a persistent `inflight_write_leases` row bound to `(write_id, instance_id,
/// owner, epoch, client_order_id, op_key)` across an entire gateway write call and post-send
/// persistence boundary.
pub struct PersistentWriteGuard {
    fence: Arc<WriterFence>,
    write_id: String,
    instance_id: String,
    owner: WriterOwner,
    client_order_id: String,
    op_key: String,
    epoch: u64,
    started_ms: i64,
    lease_external_fence_token: u64,
    owner_bit: u64,
    symbol: String,
    known_exchange_order_id: Option<String>,
    cancel_venue: Option<Venue>,
    gateway_venue: Option<(Venue, &'static str)>,
    completion: Option<WriteCompletionOutcome>,
}

impl PersistentWriteGuard {
    pub fn write_id(&self) -> &str {
        &self.write_id
    }
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }
    pub fn client_order_id(&self) -> &str {
        &self.client_order_id
    }
    pub fn op_key(&self) -> &str {
        &self.op_key
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn started_ms(&self) -> i64 {
        self.started_ms
    }
    /// Record a definitive confirmed outcome before releasing the persistent in-flight lease row.
    pub fn mark_completed(&mut self, outcome: impl Into<String>) {
        self.completion = Some(WriteCompletionOutcome::ConfirmedTerminal {
            label: outcome.into(),
            confirmed_ts_ms: None,
        });
    }
    fn mark_confirmed_at(&mut self, outcome: impl Into<String>, confirmed_ts_ms: Option<i64>) {
        self.completion = Some(WriteCompletionOutcome::ConfirmedTerminal {
            label: outcome.into(),
            confirmed_ts_ms,
        });
    }
    fn mark_retryable_cancel(
        &mut self,
        outcome: impl Into<String>,
        attempt_done_ms: i64,
        backoff_until_ms: i64,
    ) {
        self.completion = Some(WriteCompletionOutcome::RetryableNonTerminal {
            label: outcome.into(),
            attempt_done_ms,
            backoff_until_ms,
        });
    }
    #[allow(clippy::too_many_arguments)]
    fn mark_uncertain(
        &mut self,
        outcome: impl Into<String>,
        venue: Venue,
        op_kind: &str,
        reason: impl Into<String>,
        last_possible_write_ms: i64,
        attempt_done_ms: i64,
        cancel_backoff_until_ms: i64,
    ) {
        self.completion = Some(WriteCompletionOutcome::UncertainPending {
            label: outcome.into(),
            venue,
            op_kind: op_kind.to_string(),
            reason: reason.into(),
            last_possible_write_ms,
            attempt_done_ms,
            cancel_backoff_until_ms,
        });
    }
}

impl Drop for PersistentWriteGuard {
    fn drop(&mut self) {
        self.fence
            .inflight_owner_mask
            .fetch_and(!self.owner_bit, Ordering::SeqCst);
        let wall_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let completed_ms = wall_ms.max(self.started_ms);

        // If a gateway call unwound/panicked before classifying the outcome, fail CLOSED as uncertain!
        let effective_completion = match self.completion.take() {
            Some(c) => Some(c),
            None => {
                self.gateway_venue
                    .map(|(v, op_kind)| WriteCompletionOutcome::UncertainPending {
                        label: "UNCLASSIFIED_PANIC_DROP".into(),
                        venue: v,
                        op_kind: op_kind.to_string(),
                        reason: "gateway_call_dropped_without_receipt".into(),
                        last_possible_write_ms: completed_ms,
                        attempt_done_ms: completed_ms,
                        cancel_backoff_until_ms: completed_ms,
                    })
            }
        };

        let _ = self.fence.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("end_write begin: {e}")))?;

            let label: String = match &effective_completion {
                Some(WriteCompletionOutcome::ConfirmedTerminal { label, .. })
                | Some(WriteCompletionOutcome::RetryableNonTerminal { label, .. })
                | Some(WriteCompletionOutcome::UncertainPending { label, .. }) => label.clone(),
                None => "COMPLETED_DROPPED".to_string(),
            };

            tx.execute(
                "UPDATE submitted_write_ops
                 SET completed_ms = ?1,
                     outcome = ?2,
                     exchange_order_id = COALESCE(exchange_order_id, ?3)
                 WHERE write_id = ?4 AND instance_id = ?5",
                params![
                    completed_ms,
                    &label,
                    self.known_exchange_order_id.as_deref(),
                    &self.write_id,
                    &self.instance_id
                ],
            )
            .map_err(|e| CoreError::Storage(format!("end_write update op: {e}")))?;

            tx.execute(
                "DELETE FROM inflight_write_leases WHERE write_id = ?1 AND instance_id = ?2",
                params![&self.write_id, &self.instance_id],
            )
            .map_err(|e| CoreError::Storage(format!("end_write delete: {e}")))?;

            match effective_completion {
                Some(WriteCompletionOutcome::ConfirmedTerminal {
                    label,
                    confirmed_ts_ms,
                }) => {
                    if let Some(venue) = self.cancel_venue {
                        tx.execute(
                            "UPDATE cancel_attempt_state
                             SET state = 'CONFIRMED_TERMINAL', terminal_detail = ?1
                             WHERE owner = ?2 AND epoch = ?3 AND venue = ?4 AND client_order_id = ?5",
                            params![
                                &label,
                                self.owner.as_str(),
                                self.epoch as i64,
                                venue.as_str(),
                                &self.client_order_id
                            ],
                        )
                        .map_err(|e| CoreError::Storage(format!("mark cancel terminal: {e}")))?;
                        // Terminal cancel clears any prior ambiguous cancel barrier for this order.
                        tx.execute(
                            "DELETE FROM pending_uncertain_writes
                             WHERE owner = ?1 AND epoch = ?2 AND venue = ?3 AND client_order_id = ?4 AND op_kind = 'cancel'",
                            params![
                                self.owner.as_str(),
                                self.epoch as i64,
                                venue.as_str(),
                                &self.client_order_id
                            ],
                        )
                        .map_err(|e| CoreError::Storage(format!("clear resolved cancel uncertain: {e}")))?;
                    }
                    if let Some(ts) = confirmed_ts_ms {
                        if ts > 0 {
                            tx.execute(
                                "UPDATE writer_lease
                                 SET last_confirmed_write_ts_ms = MAX(last_confirmed_write_ts_ms, ?1)
                                 WHERE id = 1",
                                params![ts],
                            )
                            .map_err(|e| CoreError::Storage(format!("bump last_confirmed_write_ts_ms: {e}")))?;
                        }
                    }
                }
                Some(WriteCompletionOutcome::RetryableNonTerminal {
                    attempt_done_ms,
                    backoff_until_ms,
                    ..
                }) => {
                    if let Some(venue) = self.cancel_venue {
                        tx.execute(
                            "UPDATE cancel_attempt_state
                             SET state = 'RETRYABLE_NON_TERMINAL',
                                 last_attempt_ms = MAX(last_attempt_ms, ?1),
                                 backoff_until_ms = ?2
                             WHERE owner = ?3 AND epoch = ?4 AND venue = ?5 AND client_order_id = ?6",
                            params![
                                attempt_done_ms,
                                backoff_until_ms,
                                self.owner.as_str(),
                                self.epoch as i64,
                                venue.as_str(),
                                &self.client_order_id
                            ],
                        )
                        .map_err(|e| CoreError::Storage(format!("mark cancel retryable: {e}")))?;
                    }
                }
                Some(WriteCompletionOutcome::UncertainPending {
                    venue,
                    op_kind,
                    reason,
                    last_possible_write_ms,
                    attempt_done_ms,
                    cancel_backoff_until_ms,
                    ..
                }) => {
                    let lpw = last_possible_write_ms.max(self.started_ms);
                    tx.execute(
                        "INSERT OR REPLACE INTO pending_uncertain_writes
                         (write_id, instance_id, owner, epoch, venue, client_order_id, op_key, op_kind, reason, started_ms, last_possible_write_ms, lease_external_fence_token, symbol, exchange_order_id)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                        params![
                            &self.write_id,
                            &self.instance_id,
                            self.owner.as_str(),
                            self.epoch as i64,
                            venue.as_str(),
                            &self.client_order_id,
                            &self.op_key,
                            &op_kind,
                            &reason,
                            self.started_ms,
                            lpw,
                            self.lease_external_fence_token as i64,
                            &self.symbol,
                            self.known_exchange_order_id.as_deref()
                        ],
                    )
                    .map_err(|e| CoreError::Storage(format!("insert pending_uncertain_writes: {e}")))?;
                    if let Some(c_venue) = self.cancel_venue {
                        tx.execute(
                            "UPDATE cancel_attempt_state
                             SET state = 'AMBIGUOUS_PENDING_VERIFY',
                                 last_attempt_ms = MAX(last_attempt_ms, ?1),
                                 backoff_until_ms = ?2
                             WHERE owner = ?3 AND epoch = ?4 AND venue = ?5 AND client_order_id = ?6",
                            params![
                                attempt_done_ms,
                                cancel_backoff_until_ms,
                                self.owner.as_str(),
                                self.epoch as i64,
                                c_venue.as_str(),
                                &self.client_order_id
                            ],
                        )
                        .map_err(|e| CoreError::Storage(format!("mark cancel ambiguous: {e}")))?;
                    }
                }
                None => {}
            }

            tx.commit()
                .map_err(|e| CoreError::Storage(format!("end_write commit: {e}")))?;
            Ok(())
        });
    }
}

impl WriterFence {
    fn new(backend: LeaseBackend, instance_id: String) -> Self {
        Self {
            backend,
            instance_id,
            legacy_writes_accepted: AtomicUsize::new(0),
            core_writes_accepted: AtomicUsize::new(0),
            fenced_writes_rejected: AtomicUsize::new(0),
            dual_write_violations: AtomicUsize::new(0),
            next_write_seq: AtomicU64::new(1),
            inflight_owner_mask: AtomicU64::new(0),
            bound_epoch: AtomicU64::new(0),
            bound_holder_generation: AtomicI64::new(-1),
            bound_fence_token: AtomicI64::new(-1),
        }
    }

    fn record_bound_generation_and_token(&self, epoch: u64, holder_gen: i64, ext_tok: i64) {
        self.bound_epoch.store(epoch, Ordering::SeqCst);
        self.bound_holder_generation
            .store(holder_gen, Ordering::SeqCst);
        self.bound_fence_token.store(ext_tok, Ordering::SeqCst);
    }

    fn check_bound_generation_and_token(
        &self,
        epoch: u64,
        holder_gen: i64,
        ext_tok: i64,
    ) -> Result<(), String> {
        let prev_ep = self.bound_epoch.load(Ordering::SeqCst);
        if prev_ep != epoch {
            return Ok(());
        }
        let prev_gen = self.bound_holder_generation.load(Ordering::SeqCst);
        let prev_tok = self.bound_fence_token.load(Ordering::SeqCst);
        if prev_gen >= 0 && prev_gen != holder_gen {
            return Err(format!(
                "WRITER_FENCE_REJECTED: stale holder_generation (epoch={epoch} bound={prev_gen} active={holder_gen})"
            ));
        }
        if prev_tok >= 0 && prev_tok != ext_tok {
            return Err(format!(
                "WRITER_FENCE_REJECTED: stale external_fence_token (epoch={epoch} bound={prev_tok} active={ext_tok})"
            ));
        }
        Ok(())
    }

    /// Unique non-reusable instance identity bound to this `WriterFence` instance.
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// Read the authoritative live lease directly from SQLite WAL.
    pub fn current_lease(&self) -> Result<WriterLease, CoreError> {
        self.backend.with_conn(|conn| {
            let (owner_s, ep, holder_s, ext_tok, last_write_ts, ts, reason): (
                String,
                i64,
                String,
                i64,
                i64,
                i64,
                String,
            ) = conn
                .query_row(
                    "SELECT owner, epoch, holder_instance_id, external_fence_token, last_confirmed_write_ts_ms, updated_ms, reason FROM writer_lease WHERE id = 1",
                    [],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                        ))
                    },
                )
                .map_err(|e| CoreError::Storage(format!("read writer_lease: {e}")))?;
            let holder_instance_id = if holder_s.trim().is_empty() {
                None
            } else {
                Some(holder_s)
            };
            Ok(WriterLease {
                owner: WriterOwner::from_str_opt(&owner_s).unwrap_or(WriterOwner::None),
                epoch: ep.max(0) as u64,
                holder_instance_id,
                external_fence_token: ext_tok.max(0) as u64,
                last_confirmed_write_ts_ms: last_write_ts.max(0),
                updated_ms: ts,
                reason,
            })
        })
    }

    /// Atomically claim exclusive `holder_instance_id` ownership of the active `(caller, expected_epoch)`
    /// lease in SQLite WAL. Once claimed by one instance, NO second instance can ever claim or write
    /// under the same `(owner, epoch)`!
    pub fn claim_lease(
        &self,
        caller: WriterOwner,
        expected_epoch: u64,
    ) -> Result<WriterLease, GatewayError> {
        if caller == WriterOwner::None || expected_epoch == 0 {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(format!(
                "WRITER_FENCE_REJECTED: invalid claim caller=({caller:?}, epoch={expected_epoch})"
            )));
        }
        let res = self.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("claim_lease begin: {e}")))?;
            let (owner_s, ep, holder_s, ext_tok, last_write_ts, ts, reason, holder_gen): (
                String,
                i64,
                String,
                i64,
                i64,
                i64,
                String,
                i64,
            ) = tx
                .query_row(
                    "SELECT owner, epoch, holder_instance_id, external_fence_token, last_confirmed_write_ts_ms, updated_ms, reason, holder_generation FROM writer_lease WHERE id = 1",
                    [],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                            r.get(7)?,
                        ))
                    },
                )
                .map_err(|e| CoreError::Storage(format!("claim_lease read: {e}")))?;
            let is_revoked: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM revoked_instances WHERE instance_id = ?1)",
                    params![&self.instance_id],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(format!("claim_lease revoked check: {e}")))?;
            if is_revoked {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: instance_id='{}' permanently revoked",
                    self.instance_id
                )));
            }
            let active_owner = WriterOwner::from_str_opt(&owner_s).unwrap_or(WriterOwner::None);
            let active_epoch = ep.max(0) as u64;
            if active_owner != caller || active_epoch != expected_epoch {
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: claim caller=({caller:?}, epoch={expected_epoch}) active=({active_owner:?}, epoch={active_epoch})"
                )));
            }
            if is_revoked_holder_marker(&holder_s) {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: lease ({caller:?}, epoch={expected_epoch}) holder revoked ('{holder_s}')"
                )));
            }
            if holder_s.trim().is_empty() {
                let updated = tx
                    .execute(
                        "UPDATE writer_lease SET holder_instance_id = ?1
                         WHERE id = 1 AND owner = ?2 AND epoch = ?3 AND holder_instance_id = ''",
                        params![&self.instance_id, caller.as_str(), expected_epoch as i64],
                    )
                    .map_err(|e| CoreError::Storage(format!("claim_lease update: {e}")))?;
                if updated != 1 {
                    return Ok(Err(
                        "WRITER_FENCE_REJECTED: concurrent holder_instance_id claim conflict".into(),
                    ));
                }
            } else if holder_s != self.instance_id {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: lease ({caller:?}, epoch={expected_epoch}) already bound to holder_instance_id='{holder_s}' (caller='{}')",
                    self.instance_id
                )));
            }
            if let Err(msg) = self.check_bound_generation_and_token(expected_epoch, holder_gen, ext_tok) {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(msg));
            }
            self.record_bound_generation_and_token(expected_epoch, holder_gen, ext_tok);
            tx.commit()
                .map_err(|e| CoreError::Storage(format!("claim_lease commit: {e}")))?;
            Ok(Ok(WriterLease {
                owner: active_owner,
                epoch: active_epoch,
                holder_instance_id: Some(self.instance_id.clone()),
                external_fence_token: ext_tok.max(0) as u64,
                last_confirmed_write_ts_ms: last_write_ts.max(0),
                updated_ms: ts,
                reason,
            }))
        });
        match res {
            Ok(Ok(l)) => Ok(l),
            Ok(Err(msg)) => {
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                Err(GatewayError::BusinessError(msg))
            }
            Err(e) => {
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                Err(GatewayError::Transport(format!("lease db error: {e}")))
            }
        }
    }

    /// Count currently active (or crash-orphaned) in-flight writes in SQLite.
    pub fn inflight_write_count(&self) -> Result<usize, CoreError> {
        self.backend.with_conn(|conn| {
            let c: i64 = conn
                .query_row("SELECT COUNT(*) FROM inflight_write_leases", [], |r| {
                    r.get(0)
                })
                .map_err(|e| CoreError::Storage(format!("count inflight writes: {e}")))?;
            Ok(c.max(0) as usize)
        })
    }

    /// Count persisted unresolved ambiguous/timeout writes blocking cutover & rollback.
    pub fn uncertain_write_count(&self) -> Result<usize, CoreError> {
        self.backend.with_conn(|conn| {
            let c: i64 = conn
                .query_row("SELECT COUNT(*) FROM pending_uncertain_writes", [], |r| {
                    r.get(0)
                })
                .map_err(|e| CoreError::Storage(format!("count uncertain writes: {e}")))?;
            Ok(c.max(0) as usize)
        })
    }

    /// Inspect all currently persisted unresolved `pending_uncertain_writes` rows.
    pub fn list_uncertain_writes(&self) -> Result<Vec<UncertainWriteRecord>, CoreError> {
        self.backend.with_conn(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT write_id, instance_id, owner, epoch, venue, client_order_id, op_key, op_kind, reason, started_ms, last_possible_write_ms, lease_external_fence_token
                     FROM pending_uncertain_writes ORDER BY last_possible_write_ms ASC, write_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare list uncertain: {e}")))?;
            let rows = stmt
                .query_map([], |r| {
                    let owner_s: String = r.get(2)?;
                    let venue_s: String = r.get(4)?;
                    Ok(UncertainWriteRecord {
                        write_id: r.get(0)?,
                        instance_id: r.get(1)?,
                        owner: WriterOwner::from_str_opt(&owner_s).unwrap_or(WriterOwner::None),
                        epoch: r.get::<_, i64>(3)?.max(0) as u64,
                        venue: Venue::from_str_opt(&venue_s).unwrap_or(Venue::Bulk),
                        client_order_id: r.get(5)?,
                        op_key: r.get(6)?,
                        op_kind: r.get(7)?,
                        reason: r.get(8)?,
                        started_ms: r.get(9)?,
                        last_possible_write_ms: r.get(10)?,
                        lease_external_fence_token: r.get::<_, i64>(11)?.max(0) as u64,
                    })
                })
                .map_err(|e| CoreError::Storage(format!("query list uncertain: {e}")))?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(|e| CoreError::Storage(e.to_string()))?);
            }
            Ok(out)
        })
    }

    /// Inspect all currently persisted `inflight_write_leases` rows.
    pub fn list_inflight_writes(&self) -> Result<Vec<InflightWriteRecord>, CoreError> {
        self.backend.with_conn(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT write_id, instance_id, owner, epoch, client_order_id, op_key, pid, started_ms, lease_external_fence_token
                     FROM inflight_write_leases ORDER BY started_ms ASC, write_id ASC",
                )
                .map_err(|e| CoreError::Storage(format!("prepare list inflight: {e}")))?;
            let rows = stmt
                .query_map([], |r| {
                    let owner_s: String = r.get(2)?;
                    Ok(InflightWriteRecord {
                        write_id: r.get(0)?,
                        instance_id: r.get(1)?,
                        owner: WriterOwner::from_str_opt(&owner_s).unwrap_or(WriterOwner::None),
                        epoch: r.get::<_, i64>(3)?.max(0) as u64,
                        client_order_id: r.get(4)?,
                        op_key: r.get(5)?,
                        pid: r.get::<_, i64>(6)?.max(0) as u32,
                        started_ms: r.get(7)?,
                        lease_external_fence_token: r.get::<_, i64>(8)?.max(0) as u64,
                    })
                })
                .map_err(|e| CoreError::Storage(format!("query list inflight: {e}")))?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(|e| CoreError::Storage(e.to_string()))?);
            }
            Ok(out)
        })
    }

    /// Verify live SQLite authorization including exclusive `holder_instance_id`, revocation,
    /// `holder_generation`, and `external_fence_token` binding.
    pub fn authorize_write(
        &self,
        caller: WriterOwner,
        expected_epoch: u64,
    ) -> Result<(), GatewayError> {
        if caller == WriterOwner::None || expected_epoch == 0 {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(format!(
                "WRITER_FENCE_REJECTED: invalid caller=({caller:?}, epoch={expected_epoch})"
            )));
        }
        let check = self.backend.with_conn(|conn| {
            let is_revoked: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM revoked_instances WHERE instance_id = ?1)",
                    params![&self.instance_id],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(format!("read revoked_instances: {e}")))?;
            if is_revoked {
                return Ok(Err((
                    true,
                    format!(
                        "WRITER_FENCE_REJECTED: instance_id='{}' permanently revoked",
                        self.instance_id
                    ),
                )));
            }
            let unc_cnt: i64 = conn
                .query_row("SELECT COUNT(*) FROM pending_uncertain_writes", [], |r| {
                    r.get(0)
                })
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            if unc_cnt != 0 {
                return Ok(Err((false, "UNCERTAIN_WRITE_PENDING".into())));
            }
            let (owner_s, ep, holder_s, ext_tok, cancel_only, holder_gen): (
                String,
                i64,
                String,
                i64,
                i64,
                i64,
            ) = conn
                .query_row(
                    "SELECT owner, epoch, holder_instance_id, external_fence_token, cancel_only, holder_generation FROM writer_lease WHERE id = 1",
                    [],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                        ))
                    },
                )
                .map_err(|e| CoreError::Storage(format!("lease db read failed: {e}")))?;
            if cancel_only != 0 {
                return Ok(Err((
                    false,
                    "WRITER_FENCE_REJECTED: lease is in cancel_only recovery mode".into(),
                )));
            }
            let active_owner = WriterOwner::from_str_opt(&owner_s).unwrap_or(WriterOwner::None);
            let active_epoch = ep.max(0) as u64;
            if active_owner != caller || active_epoch != expected_epoch {
                return Ok(Err((
                    false,
                    format!(
                        "WRITER_FENCE_REJECTED: caller=({caller:?}, epoch={expected_epoch}) active=({active_owner:?}, epoch={active_epoch})"
                    ),
                )));
            }
            if is_revoked_holder_marker(&holder_s) {
                return Ok(Err((
                    true,
                    format!(
                        "WRITER_FENCE_REJECTED: lease ({caller:?}, epoch={expected_epoch}) holder revoked ('{holder_s}')"
                    ),
                )));
            }
            if !holder_s.trim().is_empty() && holder_s != self.instance_id {
                return Ok(Err((
                    true,
                    format!(
                        "WRITER_FENCE_REJECTED: lease ({caller:?}, epoch={expected_epoch}) bound to holder_instance_id='{holder_s}' (caller='{}')",
                        self.instance_id
                    ),
                )));
            }
            if let Err(msg) = self.check_bound_generation_and_token(expected_epoch, holder_gen, ext_tok) {
                return Ok(Err((true, msg)));
            }
            Ok(Ok(()))
        });
        match check {
            Ok(Ok(())) => Ok(()),
            Ok(Err((is_dual, msg))) => {
                if is_dual {
                    self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                }
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                Err(GatewayError::BusinessError(msg))
            }
            Err(e) => Err(GatewayError::Transport(e.to_string())),
        }
    }

    /// Convenience wrapper binding a write lock with an explicit `client_order_id` (`"write_op"` if generic).
    pub fn begin_write(
        self: &Arc<Self>,
        caller: WriterOwner,
        expected_epoch: u64,
    ) -> Result<PersistentWriteGuard, GatewayError> {
        self.begin_write_for_order(caller, expected_epoch, "write_op")
    }

    /// Atomically verify persistent `(owner, epoch, holder_instance_id)` in SQLite `BEGIN IMMEDIATE`,
    /// enforce duplicate-order protection on `(owner, epoch, op_key)`, AND register a persistent
    /// `inflight_write_leases` row bound to `(write_id, instance_id, owner, epoch, cid, op_key)`.
    pub fn begin_write_for_order(
        self: &Arc<Self>,
        caller: WriterOwner,
        expected_epoch: u64,
        client_order_id: &str,
    ) -> Result<PersistentWriteGuard, GatewayError> {
        let op_key = format!("order:{}", client_order_id.trim());
        self.begin_write_for_op(caller, expected_epoch, client_order_id, &op_key)
    }

    /// Full write-lifecycle exclusive persistent lock bound to unique `holder_instance_id` AND
    /// `(owner, epoch, op_key)` duplicate-submission prevention (survives concurrent OS processes
    /// and crashes).
    pub fn begin_write_for_op(
        self: &Arc<Self>,
        caller: WriterOwner,
        expected_epoch: u64,
        client_order_id: &str,
        op_key: &str,
    ) -> Result<PersistentWriteGuard, GatewayError> {
        self.begin_submission(
            caller,
            expected_epoch,
            client_order_id,
            op_key,
            "",
            None,
            0,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn begin_submission(
        self: &Arc<Self>,
        caller: WriterOwner,
        expected_epoch: u64,
        client_order_id: &str,
        op_key: &str,
        symbol: &str,
        account: Option<String>,
        order_qty_raw: i64,
    ) -> Result<PersistentWriteGuard, GatewayError> {
        let cid = client_order_id.trim();
        let op = op_key.trim();
        if caller == WriterOwner::None || expected_epoch == 0 || cid.is_empty() || op.is_empty() {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(format!(
                "WRITER_FENCE_REJECTED: invalid caller=({caller:?}, epoch={expected_epoch}, cid='{client_order_id}', op_key='{op_key}')"
            )));
        }
        let seq = self.next_write_seq.fetch_add(1, Ordering::SeqCst);
        let pid = std::process::id();
        let write_id = format!("w:{}:{expected_epoch}:{seq}", self.instance_id);
        let wall_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        let auth_res = self.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("begin_write immediate: {e}")))?;
            let is_revoked: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM revoked_instances WHERE instance_id = ?1)",
                    params![&self.instance_id],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(format!("check revoked_instances: {e}")))?;
            if is_revoked {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: instance_id='{}' permanently revoked",
                    self.instance_id
                )));
            }
            let (owner_s, ep, holder_s, ext_tok, lease_updated_ms, holder_gen): (
                String,
                i64,
                String,
                i64,
                i64,
                i64,
            ) = tx
                .query_row(
                    "SELECT owner, epoch, holder_instance_id, external_fence_token, updated_ms, holder_generation FROM writer_lease WHERE id = 1",
                    [],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                        ))
                    },
                )
                .map_err(|e| CoreError::Storage(format!("begin_write read lease: {e}")))?;
            let active_owner = WriterOwner::from_str_opt(&owner_s).unwrap_or(WriterOwner::None);
            let active_epoch = ep.max(0) as u64;
            if active_owner != caller || active_epoch != expected_epoch {
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: caller=({caller:?}, epoch={expected_epoch}) active=({active_owner:?}, epoch={active_epoch})"
                )));
            }
            if is_revoked_holder_marker(&holder_s) {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: lease ({caller:?}, epoch={expected_epoch}) holder revoked ('{holder_s}')"
                )));
            }

            // Enforce single unique `holder_instance_id` per `(owner, epoch)` across ALL OS processes!
            if holder_s.trim().is_empty() {
                let claimed = tx
                    .execute(
                        "UPDATE writer_lease SET holder_instance_id = ?1
                         WHERE id = 1 AND owner = ?2 AND epoch = ?3 AND holder_instance_id = ''",
                        params![&self.instance_id, caller.as_str(), expected_epoch as i64],
                    )
                    .map_err(|e| CoreError::Storage(format!("bind holder_instance_id: {e}")))?;
                if claimed != 1 {
                    self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                    return Ok(Err(
                        "WRITER_FENCE_REJECTED: concurrent holder_instance_id bind conflict".into(),
                    ));
                }
            } else if holder_s != self.instance_id {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: lease ({caller:?}, epoch={expected_epoch}) bound to holder_instance_id='{holder_s}' (caller='{}')",
                    self.instance_id
                )));
            }
            if let Err(msg) = self.check_bound_generation_and_token(expected_epoch, holder_gen, ext_tok) {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(msg));
            }

            // Reject if ANY foreign owner, epoch, or instance holds an active/orphaned in-flight lock!
            let foreign_inflight: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM inflight_write_leases
                     WHERE owner != ?1 OR epoch != ?2 OR instance_id != ?3",
                    params![caller.as_str(), expected_epoch as i64, &self.instance_id],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(format!("check foreign inflight: {e}")))?;
            if foreign_inflight > 0 {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: foreign inflight write active (count={foreign_inflight})"
                )));
            }

            // Enforce strict per-(owner, epoch, op_key) duplicate-submission prevention,
            // symmetrically covering both `place:` and `protective_reduce:` on the same CID!
            let sibling_protective_op = op
                .strip_prefix("place:")
                .map(|rest| format!("protective_reduce:{rest}"));
            let existing_op: Option<(String, String)> = match sibling_protective_op.as_deref() {
                Some(sibling) => tx
                    .query_row(
                        "SELECT write_id, outcome FROM submitted_write_ops
                         WHERE owner = ?1 AND epoch = ?2 AND op_key IN (?3, ?4)",
                        params![caller.as_str(), expected_epoch as i64, op, sibling],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(|e| CoreError::Storage(format!("check duplicate write op: {e}")))?,
                None => tx
                    .query_row(
                        "SELECT write_id, outcome FROM submitted_write_ops
                         WHERE owner = ?1 AND epoch = ?2 AND op_key = ?3",
                        params![caller.as_str(), expected_epoch as i64, op],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(|e| CoreError::Storage(format!("check duplicate write op: {e}")))?,
            };
            if let Some((prev_wid, prev_outcome)) = existing_op {
                return Ok(Err(format!(
                    "DUPLICATE_WRITE_OP_REJECTED: (owner={caller:?}, epoch={expected_epoch}, op_key='{op}') already recorded as write_id='{prev_wid}' outcome='{prev_outcome}'"
                )));
            }

            // Check inside admission, not only on the advisory read. An unfinished place
            // may also be a failed completion transaction, so serialize submissions.
            let blocked: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pending_uncertain_writes)
                     OR EXISTS(SELECT 1 FROM inflight_write_leases WHERE op_key LIKE 'place:%' OR op_key LIKE 'protective_reduce:%')
                     OR (SELECT cancel_only FROM writer_lease WHERE id=1)",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            if blocked {
                return Ok(Err("UNCERTAIN_WRITE_PENDING_OR_CANCEL_ONLY".into()));
            }
            let started_ms = wall_ms.max(lease_updated_ms).max(1);
            tx.execute(
                "INSERT INTO submitted_write_ops (owner, epoch, op_key, instance_id, write_id, client_order_id, started_ms, outcome, account_id, symbol, order_qty_raw)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'INFLIGHT', ?8, ?9, ?10)",
                params![
                    caller.as_str(),
                    expected_epoch as i64,
                    op,
                    &self.instance_id,
                    &write_id,
                    cid,
                    started_ms,
                    account,
                    symbol,
                    order_qty_raw
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert submitted_write_ops: {e}")))?;

            tx.execute(
                "INSERT INTO inflight_write_leases (write_id, instance_id, owner, epoch, client_order_id, op_key, pid, started_ms, lease_external_fence_token)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    &write_id,
                    &self.instance_id,
                    caller.as_str(),
                    expected_epoch as i64,
                    cid,
                    op,
                    pid as i64,
                    started_ms,
                    ext_tok
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert inflight write: {e}")))?;
            tx.commit()
                .map_err(|e| CoreError::Storage(format!("commit inflight write: {e}")))?;
            Ok(Ok((started_ms, ext_tok.max(0) as u64, holder_gen, ext_tok)))
        });

        let (started_ms, lease_external_fence_token, holder_gen, ext_tok_i64) = match auth_res {
            Ok(Ok(meta)) => meta,
            Ok(Err(msg)) => {
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                return Err(GatewayError::BusinessError(msg));
            }
            Err(e) => {
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                return Err(GatewayError::Transport(format!("lease db error: {e}")));
            }
        };
        self.record_bound_generation_and_token(expected_epoch, holder_gen, ext_tok_i64);

        let owner_bit: u64 = match caller {
            WriterOwner::Legacy => 1,
            WriterOwner::TradingCore => 2,
            WriterOwner::None => 0,
        };
        let prev = self
            .inflight_owner_mask
            .fetch_or(owner_bit, Ordering::SeqCst);
        if (prev & !owner_bit) != 0 {
            self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
        }
        match caller {
            WriterOwner::Legacy => {
                self.legacy_writes_accepted.fetch_add(1, Ordering::SeqCst);
            }
            WriterOwner::TradingCore => {
                self.core_writes_accepted.fetch_add(1, Ordering::SeqCst);
            }
            WriterOwner::None => {}
        }

        Ok(PersistentWriteGuard {
            fence: Arc::clone(self),
            write_id,
            instance_id: self.instance_id.clone(),
            owner: caller,
            client_order_id: cid.to_string(),
            op_key: op.to_string(),
            epoch: expected_epoch,
            started_ms,
            lease_external_fence_token,
            owner_bit,
            symbol: symbol.to_string(),
            known_exchange_order_id: None,
            cancel_venue: None,
            gateway_venue: None,
            completion: None,
        })
    }

    /// Strict verified protective-reduce admission (P1-1):
    /// Allows the active non-`cancel_only` exclusive lease holder to reduce an independent,
    /// freshly-verified position on an unaffected venue/account ONLY when ALL 5 proofs pass
    /// atomically inside SQLite `BEGIN IMMEDIATE`. Never relaxes risk-increasing `place_order`,
    /// never bypasses exclusive lease/revocation/cancel_only, and fails closed to manual
    /// intervention on any missing/stale/conflicting/non-native guarantee.
    #[allow(clippy::too_many_arguments)]
    fn begin_protective_reduce_submission(
        self: &Arc<Self>,
        caller: WriterOwner,
        expected_epoch: u64,
        req: &PlaceOrderRequest,
        proof: &ProtectiveReduceProof,
        account: Option<String>,
        native_reduce_only: bool,
        now_ms: i64,
    ) -> Result<PersistentWriteGuard, GatewayError> {
        if !native_reduce_only {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(
                "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED: gateway lacks native reduce_only guarantee".into(),
            ));
        }
        if !req.reduce_only || !req.role.requires_reduce_only() || !req.qty.is_positive() {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(
                "PROTECTIVE_REDUCE_REJECTED: request must be positive risk-reducing reduce_only"
                    .into(),
            ));
        }
        if caller == WriterOwner::None
            || expected_epoch == 0
            || !is_canonical_id(&req.client_order_id)
            || !is_canonical_id(&req.symbol)
            || proof.reason.trim().is_empty()
        {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(
                "PROTECTIVE_REDUCE_REJECTED: invalid caller, canonical identity, or audit reason"
                    .into(),
            ));
        }
        let Some(ref gw_acct) = account else {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(
                "PROTECTIVE_REDUCE_MANUAL_INTERVENTION_REQUIRED: missing gateway account_id".into(),
            ));
        };
        if !is_canonical_id(gw_acct) {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(
                "PROTECTIVE_REDUCE_REJECTED: non-canonical gateway account_id".into(),
            ));
        }

        // Validate independent snapshot identity, freshness, open-order hygiene, direction & size bound!
        let snap = &proof.independent_snapshot;
        if snap.venue != req.venue {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(format!(
                "PROTECTIVE_REDUCE_REJECTED: snapshot venue {} != request venue {}",
                snap.venue, req.venue
            )));
        }
        let snap_acct = snap.account_id.as_deref().unwrap_or("");
        if !is_canonical_id(snap_acct) || snap_acct != gw_acct {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(format!(
                "PROTECTIVE_REDUCE_REJECTED: snapshot account_id '{snap_acct}' != gateway account_id '{gw_acct}'"
            )));
        }
        if proof.max_snapshot_age_ms <= 0
            || proof.max_snapshot_age_ms > MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS
        {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(
                "PROTECTIVE_REDUCE_REJECTED: invalid max_snapshot_age_ms".into(),
            ));
        }
        let effective_now = if now_ms > 0 {
            now_ms
        } else {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0)
        };
        if snap.ts_ms <= 0
            || snap.ts_ms > effective_now
            || effective_now.saturating_sub(snap.ts_ms) > proof.max_snapshot_age_ms
        {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(format!(
                "PROTECTIVE_REDUCE_REJECTED: stale_or_future_independent_snapshot:snap_ts={}:now={effective_now}:max_age={}",
                snap.ts_ms, proof.max_snapshot_age_ms
            )));
        }
        // Check coupled legs canonicality
        for (_, sym) in &proof.coupled_legs {
            if !is_canonical_id(sym) {
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                return Err(GatewayError::BusinessError(
                    "PROTECTIVE_REDUCE_REJECTED: non-canonical coupled_leg symbol".into(),
                ));
            }
        }
        // Validate open orders hygiene & sum any resting same-side orders on target symbol
        let mut seen_oids: FxHashSet<&str> = FxHashSet::default();
        let mut seen_cids: FxHashSet<&str> = FxHashSet::default();
        let mut snap_open_same_side_raw: i64 = 0;
        for open in &snap.open_orders {
            if !is_canonical_id(&open.exchange_order_id)
                || open.exchange_order_id.starts_with("cid:")
                || !is_canonical_id(&open.symbol)
            {
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                return Err(GatewayError::BusinessError(
                    "PROTECTIVE_REDUCE_REJECTED: non-canonical open order in independent snapshot"
                        .into(),
                ));
            }
            if !seen_oids.insert(open.exchange_order_id.as_str()) {
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                return Err(GatewayError::BusinessError(
                    "PROTECTIVE_REDUCE_REJECTED: duplicate open order OID in independent snapshot"
                        .into(),
                ));
            }
            if let Some(cid) = open.client_order_id.as_deref() {
                if !is_canonical_id(cid) || !seen_cids.insert(cid) {
                    self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                    return Err(GatewayError::BusinessError(
                        "PROTECTIVE_REDUCE_REJECTED: non-canonical or duplicate open order CID in independent snapshot".into(),
                    ));
                }
            }
            if open.symbol == req.symbol && open.side == req.side {
                snap_open_same_side_raw =
                    snap_open_same_side_raw.saturating_add(open.remaining_qty.raw().max(0));
            }
        }

        // Exact independent net position check (reject duplicate position entries for same symbol!)
        let mut pos_for_sym: Option<SignedQty> = None;
        for (sym, sq) in &snap.positions {
            if !is_canonical_id(sym) {
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                return Err(GatewayError::BusinessError(
                    "PROTECTIVE_REDUCE_REJECTED: non-canonical position symbol in snapshot".into(),
                ));
            }
            if sym == &req.symbol {
                if pos_for_sym.is_some() {
                    self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                    return Err(GatewayError::BusinessError(
                        "PROTECTIVE_REDUCE_REJECTED: duplicate position entry for target symbol"
                            .into(),
                    ));
                }
                pos_for_sym = Some(*sq);
            }
        }
        let Some(net_pos) = pos_for_sym.filter(|q| !q.is_zero()) else {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(format!(
                "PROTECTIVE_REDUCE_REJECTED: no independent non-zero position for {}:{}",
                req.venue, req.symbol
            )));
        };
        let direction_ok = (net_pos.raw() > 0 && req.side == Side::Sell)
            || (net_pos.raw() < 0 && req.side == Side::Buy);
        if !direction_ok {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(format!(
                "PROTECTIVE_REDUCE_REJECTED: wrong direction side={:?} for net_pos={net_pos}",
                req.side
            )));
        }
        let effective_inflight_raw = proof
            .inflight_reduce_qty
            .raw()
            .max(snap_open_same_side_raw);
        let total_reduce_raw = req.qty.raw().checked_add(effective_inflight_raw);
        if total_reduce_raw.map_or(true, |tot| tot > net_pos.abs_qty().raw()) {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(format!(
                "PROTECTIVE_REDUCE_REJECTED: qty({}) + inflight({}) exceeds independent net_pos({})",
                req.qty,
                Qty::from_raw(effective_inflight_raw).unwrap_or(Qty::ZERO),
                net_pos.abs_qty()
            )));
        }

        let op_key = format!("protective_reduce:{}:{}", req.venue, req.client_order_id);
        let seq = self.next_write_seq.fetch_add(1, Ordering::SeqCst);
        let pid = std::process::id();
        let write_id = format!("w:{}:{expected_epoch}:{seq}", self.instance_id);
        let wall_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        let auth_res = self.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("begin_protective_reduce immediate: {e}")))?;

            let is_revoked: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM revoked_instances WHERE instance_id = ?1)",
                    params![&self.instance_id],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            if is_revoked {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: instance_id='{}' permanently revoked",
                    self.instance_id
                )));
            }

            let (owner_s, ep, holder_s, ext_tok, lease_updated_ms, cancel_only, holder_gen): (
                String,
                i64,
                String,
                i64,
                i64,
                i64,
                i64,
            ) = tx
                .query_row(
                    "SELECT owner, epoch, holder_instance_id, external_fence_token, updated_ms, cancel_only, holder_generation FROM writer_lease WHERE id = 1",
                    [],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                        ))
                    },
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            let active_owner = WriterOwner::from_str_opt(&owner_s).unwrap_or(WriterOwner::None);
            let active_epoch = ep.max(0) as u64;
            if active_owner != caller || active_epoch != expected_epoch {
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: caller=({caller:?}, epoch={expected_epoch}) active=({active_owner:?}, epoch={active_epoch})"
                )));
            }
            if cancel_only != 0 {
                return Ok(Err(
                    "PROTECTIVE_REDUCE_REJECTED: lease is in cancel_only recovery mode".into(),
                ));
            }
            if is_revoked_holder_marker(&holder_s) {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: lease ({caller:?}, epoch={expected_epoch}) holder revoked ('{holder_s}')"
                )));
            }
            if holder_s.trim().is_empty() {
                let claimed = tx
                    .execute(
                        "UPDATE writer_lease SET holder_instance_id = ?1
                         WHERE id = 1 AND owner = ?2 AND epoch = ?3 AND holder_instance_id = ''",
                        params![&self.instance_id, caller.as_str(), expected_epoch as i64],
                    )
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                if claimed != 1 {
                    self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                    return Ok(Err(
                        "WRITER_FENCE_REJECTED: concurrent holder_instance_id bind conflict".into(),
                    ));
                }
            } else if holder_s != self.instance_id {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: lease ({caller:?}, epoch={expected_epoch}) bound to holder_instance_id='{holder_s}' (caller='{}')",
                    self.instance_id
                )));
            }
            if let Err(msg) = self.check_bound_generation_and_token(expected_epoch, holder_gen, ext_tok) {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(msg));
            }

            let foreign_inflight: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM inflight_write_leases
                     WHERE owner != ?1 OR epoch != ?2 OR instance_id != ?3",
                    params![caller.as_str(), expected_epoch as i64, &self.instance_id],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            if foreign_inflight > 0 {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: foreign inflight write active (count={foreign_inflight})"
                )));
            }

            // Duplicate op_key prevention (covers both place: and protective_reduce: on same CID!)
            let dup_place_key = format!("place:{}:{}", req.venue, req.client_order_id);
            let existing_op: Option<(String, String)> = tx
                .query_row(
                    "SELECT write_id, outcome FROM submitted_write_ops
                     WHERE owner = ?1 AND epoch = ?2 AND (op_key = ?3 OR op_key = ?4)",
                    params![caller.as_str(), expected_epoch as i64, &op_key, &dup_place_key],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            if let Some((prev_wid, prev_outcome)) = existing_op {
                return Ok(Err(format!(
                    "DUPLICATE_WRITE_OP_REJECTED: (owner={caller:?}, epoch={expected_epoch}, op_key='{op_key}') already recorded as write_id='{prev_wid}' outcome='{prev_outcome}'"
                )));
            }

            // STRICT CONFLICT CHECK against ALL pending uncertain writes and in-flight places:
            // 1. Any pending uncertain write on the target venue OR matching a coupled (venue, symbol) -> REFUSE!
            let mut stmt = tx
                .prepare("SELECT venue, symbol FROM pending_uncertain_writes")
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            let unc_rows = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            for row in unc_rows {
                let (u_venue_s, u_sym) = row.map_err(|e| CoreError::Storage(e.to_string()))?;
                if u_venue_s == req.venue.as_str() {
                    return Ok(Err(format!(
                        "PROTECTIVE_REDUCE_CONFLICT_WITH_UNCERTAIN_VENUE: pending uncertain write exists on target venue {}",
                        req.venue
                    )));
                }
                if proof
                    .coupled_legs
                    .iter()
                    .any(|(cv, cs)| cv.as_str() == u_venue_s && (u_sym.is_empty() || u_sym == *cs))
                {
                    return Ok(Err(format!(
                        "PROTECTIVE_REDUCE_CONFLICT_WITH_UNCERTAIN_COUPLED_LEG: coupled leg ({u_venue_s}, {u_sym}) has pending uncertain write"
                    )));
                }
            }
            drop(stmt);

            // 2. Any active in-flight `place:%` or `protective_reduce:%` on target venue or coupled leg -> REFUSE!
            let mut istmt = tx
                .prepare(
                    "SELECT i.op_key, COALESCE(s.symbol, '')
                     FROM inflight_write_leases i
                     LEFT JOIN submitted_write_ops s ON s.write_id = i.write_id AND s.instance_id = i.instance_id
                     WHERE i.op_key LIKE 'place:%' OR i.op_key LIKE 'protective_reduce:%'",
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            let inf_rows = istmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            for row in inf_rows {
                let (i_op, i_sym) = row.map_err(|e| CoreError::Storage(e.to_string()))?;
                let i_venue_s = i_op
                    .split_once(':')
                    .and_then(|(_, rest)| rest.split_once(':'))
                    .map(|(v, _)| v)
                    .unwrap_or("");
                if i_venue_s.is_empty() || i_venue_s == req.venue.as_str() {
                    return Ok(Err(format!(
                        "PROTECTIVE_REDUCE_CONFLICT_WITH_INFLIGHT_WRITE: op_key='{i_op}'"
                    )));
                }
                if proof
                    .coupled_legs
                    .iter()
                    .any(|(cv, cs)| cv.as_str() == i_venue_s && (i_sym.is_empty() || i_sym == *cs))
                {
                    return Ok(Err(format!(
                        "PROTECTIVE_REDUCE_CONFLICT_WITH_INFLIGHT_COUPLED_LEG: op_key='{i_op}'"
                    )));
                }
            }
            drop(istmt);

            let started_ms = wall_ms.max(lease_updated_ms).max(1);
            tx.execute(
                "INSERT INTO submitted_write_ops (owner, epoch, op_key, instance_id, write_id, client_order_id, started_ms, outcome, account_id, symbol, order_qty_raw)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'INFLIGHT', ?8, ?9, ?10)",
                params![
                    caller.as_str(),
                    expected_epoch as i64,
                    &op_key,
                    &self.instance_id,
                    &write_id,
                    &req.client_order_id,
                    started_ms,
                    gw_acct,
                    &req.symbol,
                    req.qty.raw()
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert protective_reduce op: {e}")))?;

            tx.execute(
                "INSERT INTO inflight_write_leases (write_id, instance_id, owner, epoch, client_order_id, op_key, pid, started_ms, lease_external_fence_token)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    &write_id,
                    &self.instance_id,
                    caller.as_str(),
                    expected_epoch as i64,
                    &req.client_order_id,
                    &op_key,
                    pid as i64,
                    started_ms,
                    ext_tok
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert protective_reduce inflight: {e}")))?;

            tx.commit()
                .map_err(|e| CoreError::Storage(format!("commit protective_reduce: {e}")))?;
            Ok(Ok((started_ms, ext_tok.max(0) as u64, holder_gen, ext_tok)))
        });

        let (started_ms, lease_external_fence_token, holder_gen, ext_tok_i64) = match auth_res {
            Ok(Ok(meta)) => meta,
            Ok(Err(msg)) => {
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                return Err(GatewayError::BusinessError(msg));
            }
            Err(e) => {
                self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                return Err(GatewayError::Transport(format!("lease db error: {e}")));
            }
        };
        self.record_bound_generation_and_token(expected_epoch, holder_gen, ext_tok_i64);

        let owner_bit: u64 = match caller {
            WriterOwner::Legacy => 1,
            WriterOwner::TradingCore => 2,
            WriterOwner::None => 0,
        };
        let prev = self
            .inflight_owner_mask
            .fetch_or(owner_bit, Ordering::SeqCst);
        if (prev & !owner_bit) != 0 {
            self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
        }
        match caller {
            WriterOwner::Legacy => {
                self.legacy_writes_accepted.fetch_add(1, Ordering::SeqCst);
            }
            WriterOwner::TradingCore => {
                self.core_writes_accepted.fetch_add(1, Ordering::SeqCst);
            }
            WriterOwner::None => {}
        }

        Ok(PersistentWriteGuard {
            fence: Arc::clone(self),
            write_id,
            instance_id: self.instance_id.clone(),
            owner: caller,
            client_order_id: req.client_order_id.clone(),
            op_key,
            epoch: expected_epoch,
            started_ms,
            lease_external_fence_token,
            owner_bit,
            symbol: req.symbol.clone(),
            known_exchange_order_id: None,
            cancel_venue: None,
            gateway_venue: Some((req.venue, "place")),
            completion: None,
        })
    }

    /// Begin a fenced cancel attempt for `(caller, expected_epoch, venue, client_order_id)`:
    /// - Enforces unique `holder_instance_id` per `(owner, epoch)` and concurrent cancel dedup;
    /// - Permanently blocks duplicate cancels once business terminal confirmation (`ConfirmedCancelled`,
    ///   `AlreadyFilled`, or `query_order -> Found(terminal)`) is recorded;
    /// - Allows the legitimate lease holder to issue a backed-off re-cancel (incrementing attempt_seq)
    ///   ONLY after a non-terminal/ambiguous prior attempt has been followed by fresh live-order
    ///   confirmation (`query_order -> Found(active)` or `query_account_snapshot` showing the order live)
    ///   AND backoff has elapsed.
    pub fn begin_cancel_for_order(
        self: &Arc<Self>,
        caller: WriterOwner,
        expected_epoch: u64,
        venue: Venue,
        client_order_id: &str,
        now_ms: i64,
    ) -> Result<PersistentWriteGuard, GatewayError> {
        self.begin_cancel(
            caller,
            expected_epoch,
            venue,
            client_order_id,
            "",
            None,
            now_ms,
            None,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn begin_cancel(
        self: &Arc<Self>,
        caller: WriterOwner,
        expected_epoch: u64,
        venue: Venue,
        client_order_id: &str,
        symbol: &str,
        exchange_order_id: Option<&str>,
        now_ms: i64,
        account: Option<String>,
    ) -> Result<PersistentWriteGuard, GatewayError> {
        let cid = client_order_id.trim();
        if caller == WriterOwner::None || expected_epoch == 0 || cid.is_empty() {
            self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
            return Err(GatewayError::BusinessError(format!(
                "WRITER_FENCE_REJECTED: invalid cancel caller=({caller:?}, epoch={expected_epoch}, cid='{client_order_id}')"
            )));
        }
        let seq = self.next_write_seq.fetch_add(1, Ordering::SeqCst);
        let pid = std::process::id();
        let write_id = format!("w:{}:{expected_epoch}:{seq}", self.instance_id);
        let wall_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let effective_now_ms = if now_ms > 0 { now_ms } else { wall_ms };
        let inflight_key = format!("cancel:{venue}:{cid}");

        let auth_res = self.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("begin_cancel immediate: {e}")))?;
            let is_revoked: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM revoked_instances WHERE instance_id = ?1)",
                    params![&self.instance_id],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            if is_revoked {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: instance_id='{}' permanently revoked",
                    self.instance_id
                )));
            }
            let (owner_s, ep, holder_s, ext_tok, lease_updated_ms, holder_gen): (
                String,
                i64,
                String,
                i64,
                i64,
                i64,
            ) = tx
                .query_row(
                    "SELECT owner, epoch, holder_instance_id, external_fence_token, updated_ms, holder_generation FROM writer_lease WHERE id = 1",
                    [],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                        ))
                    },
                )
                .map_err(|e| CoreError::Storage(format!("begin_cancel read lease: {e}")))?;
            let active_owner = WriterOwner::from_str_opt(&owner_s).unwrap_or(WriterOwner::None);
            let active_epoch = ep.max(0) as u64;
            if active_owner != caller || active_epoch != expected_epoch {
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: caller=({caller:?}, epoch={expected_epoch}) active=({active_owner:?}, epoch={active_epoch})"
                )));
            }
            if is_revoked_holder_marker(&holder_s) {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: lease ({caller:?}, epoch={expected_epoch}) holder revoked ('{holder_s}')"
                )));
            }
            if holder_s.trim().is_empty() {
                let claimed = tx
                    .execute(
                        "UPDATE writer_lease SET holder_instance_id = ?1
                         WHERE id = 1 AND owner = ?2 AND epoch = ?3 AND holder_instance_id = ''",
                        params![&self.instance_id, caller.as_str(), expected_epoch as i64],
                    )
                    .map_err(|e| CoreError::Storage(format!("bind holder on cancel: {e}")))?;
                if claimed != 1 {
                    self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                    return Ok(Err(
                        "WRITER_FENCE_REJECTED: concurrent holder_instance_id bind conflict".into(),
                    ));
                }
            } else if holder_s != self.instance_id {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: lease ({caller:?}, epoch={expected_epoch}) bound to holder_instance_id='{holder_s}' (caller='{}')",
                    self.instance_id
                )));
            }
            if let Err(msg) = self.check_bound_generation_and_token(expected_epoch, holder_gen, ext_tok) {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(msg));
            }

            let foreign_inflight: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM inflight_write_leases
                     WHERE owner != ?1 OR epoch != ?2 OR instance_id != ?3",
                    params![caller.as_str(), expected_epoch as i64, &self.instance_id],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(format!("check foreign inflight on cancel: {e}")))?;
            if foreign_inflight > 0 {
                self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
                return Ok(Err(format!(
                    "WRITER_FENCE_REJECTED: foreign inflight write active (count={foreign_inflight})"
                )));
            }

            // Concurrent cancel dedup on the exact order!
            let concurrent_same: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM inflight_write_leases
                     WHERE owner = ?1 AND epoch = ?2 AND op_key = ?3",
                    params![caller.as_str(), expected_epoch as i64, &inflight_key],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(format!("check concurrent cancel: {e}")))?;
            if concurrent_same > 0 {
                return Ok(Err(format!(
                    "DUPLICATE_CONCURRENT_CANCEL_REJECTED: cancel already in-flight for ({venue}, {cid})"
                )));
            }

            let prev_state: Option<(i64, String, i64, i64, i64, String, Option<String>)> = tx
                .query_row(
                    "SELECT attempt_seq, state, backoff_until_ms, live_confirmed_for_attempt, live_confirmed_ts_ms, symbol, exchange_order_id
                     FROM cancel_attempt_state
                     WHERE owner = ?1 AND epoch = ?2 AND venue = ?3 AND client_order_id = ?4",
                    params![caller.as_str(), expected_epoch as i64, venue.as_str(), cid],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                        ))
                    },
                )
                .optional()
                .map_err(|e| CoreError::Storage(format!("read cancel_attempt_state: {e}")))?;

            if let Some((seq, _, _, _, _, ref stored_symbol, ref stored_oid)) = prev_state {
                let key = format!("cancel:{venue}:{cid}:try:{seq}");
                let same_account: bool = tx.query_row(
                    "SELECT account_id IS ?1 FROM submitted_write_ops WHERE owner=?2 AND epoch=?3 AND op_key=?4",
                    params![account, caller.as_str(), expected_epoch as i64, key], |r| r.get(0))
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                if !same_account {
                    return Ok(Err("CANCEL_ACCOUNT_MISMATCH".into()));
                }
                if !stored_symbol.is_empty() && !symbol.is_empty() && stored_symbol != symbol {
                    return Ok(Err(format!(
                        "CANCEL_SYMBOL_MISMATCH: stored='{stored_symbol}' provided='{symbol}'"
                    )));
                }
                if let (Some(prev_oid), Some(cur_oid)) = (stored_oid.as_deref(), exchange_order_id) {
                    if prev_oid != cur_oid {
                        return Ok(Err(format!(
                            "CANCEL_EXCHANGE_ORDER_ID_MISMATCH: stored='{prev_oid}' provided='{cur_oid}'"
                        )));
                    }
                }
            }
            let next_attempt: i64 = match prev_state {
                None => {
                    tx.execute(
                        "INSERT INTO cancel_attempt_state
                         (owner, epoch, venue, client_order_id, symbol, exchange_order_id, attempt_seq, state, last_attempt_ms, backoff_until_ms, live_confirmed_for_attempt, live_confirmed_ts_ms)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, 'INFLIGHT', ?7, 0, 0, 0)",
                        params![
                            caller.as_str(),
                            expected_epoch as i64,
                            venue.as_str(),
                            cid,
                            symbol,
                            exchange_order_id,
                            effective_now_ms
                        ],
                    )
                    .map_err(|e| CoreError::Storage(format!("insert cancel_attempt_state: {e}")))?;
                    1
                }
                Some((
                    attempt_seq,
                    state,
                    backoff_until_ms,
                    live_confirmed_for_attempt,
                    live_confirmed_ts_ms,
                    _,
                    _,
                )) => {
                    match state.as_str() {
                        "INFLIGHT" => {
                            return Ok(Err(format!(
                                "DUPLICATE_CONCURRENT_CANCEL_REJECTED: cancel attempt #{attempt_seq} still INFLIGHT for ({venue}, {cid})"
                            )));
                        }
                        "CONFIRMED_TERMINAL" => {
                            return Ok(Err(format!(
                                "DUPLICATE_WRITE_OP_REJECTED: (owner={caller:?}, epoch={expected_epoch}, op_key='{inflight_key}') already confirmed terminal after attempt #{attempt_seq}"
                            )));
                        }
                        "RETRYABLE_NON_TERMINAL" | "AMBIGUOUS_PENDING_VERIFY" => {
                            if live_confirmed_for_attempt < attempt_seq {
                                return Ok(Err(format!(
                                    "CANCEL_RETRY_REQUIRES_FRESH_LIVE_ORDER_EVIDENCE: ({venue}, {cid}) attempt #{attempt_seq} state={state} requires fresh live order confirmation before retry"
                                )));
                            }
                            if effective_now_ms < backoff_until_ms {
                                return Ok(Err(format!(
                                    "CANCEL_BACKOFF_ACTIVE: ({venue}, {cid}) now_ms={effective_now_ms} < backoff_until_ms={backoff_until_ms}"
                                )));
                            }
                            // Send-time freshness gate: refuse stale cached live-order observation
                            // and require an immediate fresh query_order refresh before re-cancel!
                            if live_confirmed_ts_ms <= 0
                                || live_confirmed_ts_ms > effective_now_ms
                                || effective_now_ms.saturating_sub(live_confirmed_ts_ms)
                                    > MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS
                            {
                                return Ok(Err(format!(
                                    "CANCEL_RETRY_LIVE_EVIDENCE_STALE: ({venue}, {cid}) live_confirmed_ts_ms={live_confirmed_ts_ms} now_ms={effective_now_ms} max_age_ms={MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS}"
                                )));
                            }
                            let next = attempt_seq.saturating_add(1);
                            tx.execute(
                                "UPDATE cancel_attempt_state
                                 SET attempt_seq = ?1,
                                     state = 'INFLIGHT',
                                     last_attempt_ms = ?2,
                                     symbol = CASE WHEN symbol = '' THEN ?3 ELSE symbol END,
                                     exchange_order_id = COALESCE(exchange_order_id, ?4)
                                 WHERE owner = ?5 AND epoch = ?6 AND venue = ?7 AND client_order_id = ?8",
                                params![
                                    next,
                                    effective_now_ms,
                                    symbol,
                                    exchange_order_id,
                                    caller.as_str(),
                                    expected_epoch as i64,
                                    venue.as_str(),
                                    cid
                                ],
                            )
                            .map_err(|e| CoreError::Storage(format!("advance cancel_attempt_state: {e}")))?;
                            next
                        }
                        other => {
                            return Ok(Err(format!(
                                "CANCEL_RETRY_REJECTED: unknown persisted cancel state '{other}' for ({venue}, {cid})"
                            )));
                        }
                    }
                }
            };

            let started_ms = wall_ms.max(lease_updated_ms).max(1);
            let op_key_attempt = format!("cancel:{venue}:{cid}:try:{next_attempt}");
            tx.execute(
                "INSERT INTO submitted_write_ops (owner, epoch, op_key, instance_id, write_id, client_order_id, started_ms, outcome, account_id, symbol, exchange_order_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'INFLIGHT', ?8, ?9, ?10)",
                params![
                    caller.as_str(),
                    expected_epoch as i64,
                    &op_key_attempt,
                    &self.instance_id,
                    &write_id,
                    cid,
                    started_ms,
                    account,
                    symbol,
                    exchange_order_id
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert cancel submitted_write_ops: {e}")))?;

            tx.execute(
                "INSERT INTO inflight_write_leases (write_id, instance_id, owner, epoch, client_order_id, op_key, pid, started_ms, lease_external_fence_token)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    &write_id,
                    &self.instance_id,
                    caller.as_str(),
                    expected_epoch as i64,
                    cid,
                    &inflight_key,
                    pid as i64,
                    started_ms,
                    ext_tok
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert cancel inflight write: {e}")))?;
            tx.commit()
                .map_err(|e| CoreError::Storage(format!("commit cancel inflight write: {e}")))?;
            Ok(Ok((
                started_ms,
                ext_tok.max(0) as u64,
                op_key_attempt,
                holder_gen,
                ext_tok,
            )))
        });

        let (started_ms, lease_external_fence_token, op_key_attempt, holder_gen, ext_tok_i64) =
            match auth_res {
                Ok(Ok(meta)) => meta,
                Ok(Err(msg)) => {
                    self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                    return Err(GatewayError::BusinessError(msg));
                }
                Err(e) => {
                    self.fenced_writes_rejected.fetch_add(1, Ordering::SeqCst);
                    return Err(GatewayError::Transport(format!("lease db error: {e}")));
                }
            };
        self.record_bound_generation_and_token(expected_epoch, holder_gen, ext_tok_i64);

        let owner_bit: u64 = match caller {
            WriterOwner::Legacy => 1,
            WriterOwner::TradingCore => 2,
            WriterOwner::None => 0,
        };
        let prev = self
            .inflight_owner_mask
            .fetch_or(owner_bit, Ordering::SeqCst);
        if (prev & !owner_bit) != 0 {
            self.dual_write_violations.fetch_add(1, Ordering::SeqCst);
        }
        match caller {
            WriterOwner::Legacy => {
                self.legacy_writes_accepted.fetch_add(1, Ordering::SeqCst);
            }
            WriterOwner::TradingCore => {
                self.core_writes_accepted.fetch_add(1, Ordering::SeqCst);
            }
            WriterOwner::None => {}
        }

        Ok(PersistentWriteGuard {
            fence: Arc::clone(self),
            write_id,
            instance_id: self.instance_id.clone(),
            owner: caller,
            client_order_id: cid.to_string(),
            op_key: op_key_attempt,
            epoch: expected_epoch,
            started_ms,
            lease_external_fence_token,
            owner_bit,
            symbol: symbol.to_string(),
            known_exchange_order_id: exchange_order_id.map(str::to_string),
            cancel_venue: Some(venue),
            gateway_venue: Some((venue, "cancel")),
            completion: None,
        })
    }

    // Capture the attempt BEFORE the RPC. A slow result must never arm a later retry.
    fn query_attempt(
        &self,
        owner: WriterOwner,
        epoch: u64,
        req: &OrderQueryRequest,
        account: Option<String>,
    ) -> Option<i64> {
        self.backend.with_conn(|conn|conn.query_row(
            "SELECT c.attempt_seq FROM cancel_attempt_state c JOIN submitted_write_ops w
             ON w.owner=c.owner AND w.epoch=c.epoch AND w.op_key='cancel:'||c.venue||':'||c.client_order_id||':try:'||c.attempt_seq
             WHERE c.owner=?1 AND c.epoch=?2 AND c.venue=?3 AND c.client_order_id=?4 AND w.account_id IS ?5
             AND c.state IN ('RETRYABLE_NON_TERMINAL','AMBIGUOUS_PENDING_VERIFY')",
            params![owner.as_str(),epoch as i64,req.venue.as_str(),req.client_order_id,account],|r|r.get(0))
            .optional().map_err(|e|CoreError::Storage(e.to_string()))).ok().flatten()
    }

    fn lookup_submitted_order_qty(
        &self,
        owner: WriterOwner,
        epoch: u64,
        venue: Venue,
        client_order_id: &str,
    ) -> Option<Qty> {
        let place_key = format!("place:{venue}:{client_order_id}");
        let prot_key = format!("protective_reduce:{venue}:{client_order_id}");
        self.backend
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT order_qty_raw FROM submitted_write_ops
                     WHERE owner = ?1 AND epoch = ?2 AND (op_key = ?3 OR op_key = ?4)
                     LIMIT 1",
                    params![owner.as_str(), epoch as i64, &place_key, &prot_key],
                    |r| r.get::<_, i64>(0),
                )
                .optional()
                .map_err(|e| CoreError::Storage(e.to_string()))
            })
            .ok()
            .flatten()
            .and_then(|raw| if raw > 0 { Qty::from_raw(raw) } else { None })
    }

    /// Unified identity, temporal, lease, and business status/qty verification for `query_order`.
    /// Returns:
    /// - `Ok(None)` when the report is fully valid and safe to return verbatim;
    /// - `Ok(Some(reason))` when the report has valid identity & fresh timestamp `>= last_attempt_ms`,
    ///   carries a credible partial fill (`0 < cum < expected_qty`), yet falsely claims a contradictory
    ///   status (e.g. `Filled 0.5` on `1.0`) — persisted into `pending_uncertain_writes` and downgraded
    ///   to `OrderStatus::Unknown` so callers preserve the fill while tracking the remainder;
    /// - `Err(reason)` when the report is stale, predates a cancel attempt, is in the future,
    ///   has mismatched identity (`venue`/`cid`/`oid`/`symbol`/`account`), or is unrecoverably
    ///   contradictory — caller MUST NOT return `Ok(Found(report))`!
    #[allow(clippy::too_many_arguments)]
    fn verify_and_record_order_query_observation(
        &self,
        caller: WriterOwner,
        expected_epoch: u64,
        req: &OrderQueryRequest,
        report: &crate::model::OrderReport,
        attempt: Option<i64>,
        account: Option<String>,
        now: i64,
    ) -> Result<Option<String>, String> {
        let venue = req.venue;
        let cid = &req.client_order_id;
        let obs_ts = report.ts_ms;
        if report.venue != venue {
            return Err(format!(
                "QUERY_VENUE_MISMATCH:req={venue}:report={}",
                report.venue
            ));
        }
        if !is_canonical_id(&report.client_order_id) || report.client_order_id != *cid {
            return Err(format!(
                "QUERY_CID_MISMATCH:req={cid:?}:report={:?}",
                report.client_order_id
            ));
        }
        if let Some(ref oid) = report.exchange_order_id {
            if !is_canonical_id(oid) {
                return Err(format!("QUERY_NON_CANONICAL_OID:{oid:?}"));
            }
        }
        if let Some(ref req_oid) = req.exchange_order_id {
            if !req_oid.starts_with("cid:")
                && report.exchange_order_id.as_deref() != Some(req_oid.as_str())
            {
                return Err(format!(
                    "QUERY_OID_MISMATCH:req={req_oid:?}:report={:?}",
                    report.exchange_order_id
                ));
            }
        }
        if obs_ts <= 0 {
            return Err(format!("QUERY_INVALID_TIMESTAMP:obs_ts={obs_ts}"));
        }
        if now > 0 && obs_ts > now {
            return Err(format!(
                "QUERY_FUTURE_TIMESTAMP:obs_ts={obs_ts}:now_ms={now}"
            ));
        }
        if now > 0 && now.saturating_sub(obs_ts) > MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS {
            return Err(format!(
                "QUERY_EVIDENCE_STALE:obs_ts={obs_ts}:now_ms={now}:max_age_ms={MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS}"
            ));
        }

        let place_key = format!("place:{venue}:{cid}");
        let prot_key = format!("protective_reduce:{venue}:{cid}");
        let res = self.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(e.to_string()))?;

            // 1. Cross-check against persisted place/protective_reduce metadata if recorded.
            let place_meta: Option<(String, Option<String>, Option<String>, i64)> = tx
                .query_row(
                    "SELECT symbol, exchange_order_id, account_id, order_qty_raw
                     FROM submitted_write_ops
                     WHERE owner = ?1 AND epoch = ?2 AND (op_key = ?3 OR op_key = ?4)
                     LIMIT 1",
                    params![caller.as_str(), expected_epoch as i64, &place_key, &prot_key],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()
                .map_err(|e| CoreError::Storage(e.to_string()))?;

            let mut expected_qty: Option<Qty> = None;
            if let Some((stored_symbol, stored_oid, stored_account, stored_qty_raw)) = place_meta {
                if !stored_symbol.is_empty() && stored_symbol != req.symbol {
                    return Ok(Err(format!(
                        "QUERY_SYMBOL_MISMATCH:stored={stored_symbol}:req={}",
                        req.symbol
                    )));
                }
                if stored_account != account {
                    return Ok(Err(format!(
                        "QUERY_ACCOUNT_MISMATCH:stored={stored_account:?}:caller={account:?}"
                    )));
                }
                if let Some(ref oid) = stored_oid {
                    if !oid.trim().is_empty()
                        && !oid.starts_with("cid:")
                        && report.exchange_order_id.as_deref() != Some(oid.as_str())
                    {
                        return Ok(Err(format!(
                            "QUERY_STORED_OID_MISMATCH:stored={oid}:report={:?}",
                            report.exchange_order_id
                        )));
                    }
                }
                if stored_qty_raw > 0 {
                    expected_qty = Qty::from_raw(stored_qty_raw);
                }
            }

            // 2. Cross-check against any existing cancel_attempt_state (even when attempt is None!).
            let cancel_row: Option<(i64, String, i64, String, Option<String>)> = tx
                .query_row(
                    "SELECT attempt_seq, state, last_attempt_ms, symbol, exchange_order_id
                     FROM cancel_attempt_state
                     WHERE owner = ?1 AND epoch = ?2 AND venue = ?3 AND client_order_id = ?4",
                    params![caller.as_str(), expected_epoch as i64, venue.as_str(), cid],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .optional()
                .map_err(|e| CoreError::Storage(e.to_string()))?;

            if let Some((_, _, last_attempt_ms, ref stored_symbol, ref stored_oid)) = cancel_row {
                if obs_ts < last_attempt_ms {
                    return Ok(Err(format!(
                        "QUERY_STALE_BEFORE_CANCEL_ATTEMPT:obs_ts={obs_ts}:last_attempt_ms={last_attempt_ms}"
                    )));
                }
                if !stored_symbol.is_empty() && stored_symbol != &req.symbol {
                    return Ok(Err(format!(
                        "QUERY_CANCEL_SYMBOL_MISMATCH:stored={stored_symbol}:req={}",
                        req.symbol
                    )));
                }
                if let Some(ref oid) = stored_oid {
                    if !oid.trim().is_empty()
                        && !oid.starts_with("cid:")
                        && report.exchange_order_id.as_deref() != Some(oid.as_str())
                    {
                        return Ok(Err(format!(
                            "QUERY_CANCEL_OID_MISMATCH:stored={oid}:report={:?}",
                            report.exchange_order_id
                        )));
                    }
                }
            }

            // 3. Unified business status/qty invariant validation.
            if let Err(sq_err) = validate_order_status_qty(
                report.status,
                report.cum_filled_qty,
                expected_qty,
                report.avg_fill_px,
                report.exchange_order_id.as_deref(),
                true,
            ) {
                let credible_partial_contradiction = expected_qty.is_some_and(|q| {
                    report.cum_filled_qty.is_positive()
                        && report.cum_filled_qty < q
                        && report.avg_fill_px.is_positive()
                        && report
                            .exchange_order_id
                            .as_deref()
                            .is_some_and(|oid| is_canonical_id(oid) && !oid.starts_with("cid:"))
                });
                if credible_partial_contradiction {
                    // Persist durable uncertain write barrier so new risk & handover stay locked,
                    // NEVER confirm terminal/live retry, and downgrade returned report to Unknown!
                    let wall_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as i64)
                        .unwrap_or(0);
                    let lpw = wall_ms.max(now).max(obs_ts).max(1);
                    let ext_tok: i64 = tx
                        .query_row(
                            "SELECT external_fence_token FROM writer_lease WHERE id = 1",
                            [],
                            |r| r.get(0),
                        )
                        .unwrap_or(0);
                    let q_wid = format!("q:{}:{}:{}:{}", self.instance_id, expected_epoch, venue, cid);
                    let q_op_key = format!("query_contradiction:{venue}:{cid}");
                    let detail = format!(
                        "CONTRADICTORY_STATUS_QTY:reported={:?}:cum={}:req_qty={:?}:{sq_err}",
                        report.status, report.cum_filled_qty, expected_qty
                    );
                    tx.execute(
                        "INSERT OR REPLACE INTO pending_uncertain_writes
                         (write_id, instance_id, owner, epoch, venue, client_order_id, op_key, op_kind, reason, started_ms, last_possible_write_ms, lease_external_fence_token, symbol, exchange_order_id)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'place', ?8, ?9, ?10, ?11, ?12, ?13)",
                        params![
                            &q_wid,
                            &self.instance_id,
                            caller.as_str(),
                            expected_epoch as i64,
                            venue.as_str(),
                            cid,
                            &q_op_key,
                            &detail,
                            lpw,
                            lpw,
                            ext_tok,
                            &req.symbol,
                            report.exchange_order_id.as_deref()
                        ],
                    )
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                    tx.commit().map_err(|e| CoreError::Storage(e.to_string()))?;
                    return Ok(Ok(Some(detail)));
                }
                return Ok(Err(format!("QUERY_STATUS_QTY_CONTRADICTION:{sq_err}")));
            }

            // 4. If correlated with an active cancel retry attempt, verify lease + attempt and record!
            if let Some(attempt_seq_expected) = attempt {
                let lease_row: Option<(String, i64, String)> = tx
                    .query_row(
                        "SELECT owner, epoch, holder_instance_id FROM writer_lease WHERE id = 1",
                        [],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                let Some((owner_s, ep, holder_s)) = lease_row else {
                    return Ok(Err("QUERY_LEASE_MISSING".into()));
                };
                if WriterOwner::from_str_opt(&owner_s) != Some(caller)
                    || ep.max(0) as u64 != expected_epoch
                    || (!holder_s.trim().is_empty() && holder_s != self.instance_id)
                {
                    return Ok(Err(format!(
                        "QUERY_LEASE_MISMATCH:owner={owner_s}:epoch={ep}:holder={holder_s}"
                    )));
                }

                let Some((cur_seq, cur_state, last_attempt_ms, _, _)) = cancel_row else {
                    return Ok(Err("QUERY_CANCEL_ATTEMPT_STATE_MISSING".into()));
                };
                if cur_seq != attempt_seq_expected
                    || !matches!(
                        cur_state.as_str(),
                        "RETRYABLE_NON_TERMINAL" | "AMBIGUOUS_PENDING_VERIFY"
                    )
                {
                    return Ok(Err(format!(
                        "QUERY_CANCEL_ATTEMPT_MISMATCH:expected_seq={attempt_seq_expected}:cur_seq={cur_seq}:state={cur_state}"
                    )));
                }
                if obs_ts < last_attempt_ms {
                    return Ok(Err(format!(
                        "QUERY_STALE_BEFORE_CANCEL_ATTEMPT:obs_ts={obs_ts}:last_attempt_ms={last_attempt_ms}"
                    )));
                }

                let observed_real_oid = report
                    .exchange_order_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.starts_with("cid:"));
                if matches!(
                    report.status,
                    OrderStatus::Resting | OrderStatus::PartiallyFilled
                ) {
                    tx.execute(
                        "UPDATE cancel_attempt_state
                         SET live_confirmed_for_attempt = attempt_seq,
                             live_confirmed_ts_ms = ?1,
                             exchange_order_id = COALESCE(exchange_order_id, ?2)
                         WHERE owner = ?3 AND epoch = ?4 AND venue = ?5 AND client_order_id = ?6
                           AND state IN ('RETRYABLE_NON_TERMINAL', 'AMBIGUOUS_PENDING_VERIFY')
                           AND last_attempt_ms <= ?1",
                        params![
                            obs_ts,
                            observed_real_oid,
                            caller.as_str(),
                            expected_epoch as i64,
                            venue.as_str(),
                            cid
                        ],
                    )
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                } else if report.status.is_terminal() {
                    tx.execute(
                        "UPDATE cancel_attempt_state
                         SET state = 'CONFIRMED_TERMINAL', terminal_detail = ?1
                         WHERE owner = ?2 AND epoch = ?3 AND venue = ?4 AND client_order_id = ?5",
                        params![
                            format!("QUERY_TERMINAL:{:?}", report.status),
                            caller.as_str(),
                            expected_epoch as i64,
                            venue.as_str(),
                            cid
                        ],
                    )
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                    tx.execute(
                        "UPDATE writer_lease SET last_confirmed_write_ts_ms=MAX(last_confirmed_write_ts_ms,?1) WHERE id=1",
                        [obs_ts],
                    )
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                    tx.execute(
                        "DELETE FROM pending_uncertain_writes
                         WHERE owner = ?1 AND epoch = ?2 AND venue = ?3 AND client_order_id = ?4 AND op_kind = 'cancel'",
                        params![caller.as_str(), expected_epoch as i64, venue.as_str(), cid],
                    )
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                }
            }
            tx.commit().map_err(|e| CoreError::Storage(e.to_string()))?;
            Ok(Ok(None))
        });
        match res {
            Ok(Ok(downgrade)) => Ok(downgrade),
            Ok(Err(reason)) => Err(reason),
            Err(e) => Err(format!("QUERY_VERIFY_STORAGE_ERROR:{e}")),
        }
    }

    pub fn dual_write_violations(&self) -> usize {
        self.dual_write_violations.load(Ordering::SeqCst)
    }

    pub fn fenced_writes_rejected(&self) -> usize {
        self.fenced_writes_rejected.load(Ordering::SeqCst)
    }

    pub fn legacy_writes_accepted(&self) -> usize {
        self.legacy_writes_accepted.load(Ordering::SeqCst)
    }

    pub fn core_writes_accepted(&self) -> usize {
        self.core_writes_accepted.load(Ordering::SeqCst)
    }
}

/// Gateway wrapper enforcing persistent cross-process `WriterFence` `(owner, epoch, holder_instance_id)`,
/// strict `place_order` idempotency, outcome-aware `cancel_order` retry gating, and durable
/// `pending_uncertain_writes` persistence on any ambiguous/timeout/non-terminal write.
pub struct FencedGateway<G: VenueGateway> {
    inner: G,
    owner: WriterOwner,
    claimed_epoch: AtomicU64,
    last_sim_clock_ms: AtomicI64,
    fence: Arc<WriterFence>,
}

impl<G: VenueGateway> FencedGateway<G> {
    pub fn new(inner: G, owner: WriterOwner, initial_epoch: u64, fence: Arc<WriterFence>) -> Self {
        Self {
            inner,
            owner,
            claimed_epoch: AtomicU64::new(initial_epoch),
            last_sim_clock_ms: AtomicI64::new(0),
            fence,
        }
    }

    pub fn set_claimed_epoch(&self, epoch: u64) {
        self.claimed_epoch.store(epoch, Ordering::SeqCst);
    }

    pub fn claimed_epoch(&self) -> u64 {
        self.claimed_epoch.load(Ordering::SeqCst)
    }

    pub fn owner(&self) -> WriterOwner {
        self.owner
    }

    pub fn fence(&self) -> &Arc<WriterFence> {
        &self.fence
    }

    fn effective_now_ms(&self) -> i64 {
        let sim = self.last_sim_clock_ms.load(Ordering::SeqCst);
        if self.inner.is_simulated() && sim > 0 {
            sim
        } else {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0)
        }
    }

    fn observe_clock(&self, ts_ms: i64) {
        if ts_ms > 0 {
            self.last_sim_clock_ms.fetch_max(ts_ms, Ordering::SeqCst);
        }
    }

    /// Explicitly verified protective risk-reducing order path (P1-1).
    /// Requires fresh independent account/position evidence, direction & size safety,
    /// zero conflict with pending uncertain writes / coupled legs, active non-`cancel_only`
    /// exclusive lease, and native exchange `reduce_only` guarantee.
    pub fn place_protective_reduce_order(
        &self,
        req: &PlaceOrderRequest,
        proof: &ProtectiveReduceProof,
    ) -> Result<PlaceOrderReceipt, GatewayError> {
        if req.venue != self.venue()
            || !is_canonical_id(&req.client_order_id)
            || !is_canonical_id(&req.symbol)
        {
            return Err(GatewayError::BusinessError(
                "invalid protective reduce identity".into(),
            ));
        }
        let (price, qty) = self.submission_terms(req)?;
        let normalized = PlaceOrderRequest { price, qty, ..req.clone() };
        let req = &normalized;
        let guard = self.fence.begin_protective_reduce_submission(
            self.owner,
            self.claimed_epoch.load(Ordering::SeqCst),
            req,
            proof,
            self.account_id(),
            self.inner.supports_native_reduce_only(),
            self.effective_now_ms(),
        )?;
        self.dispatch_and_verify_place_receipt(req, guard)
    }

    fn dispatch_and_verify_place_receipt(
        &self,
        req: &PlaceOrderRequest,
        mut guard: PersistentWriteGuard,
    ) -> Result<PlaceOrderReceipt, GatewayError> {
        guard.gateway_venue = Some((req.venue, "place"));
        let res = self.inner.place_order(req);
        let wall_done_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        match res {
            Ok(rcpt) => {
                // P0-2: STRICTLY verify receipt identity, canonical OID, timestamp, and unified
                // status/qty invariants BEFORE confirming!
                let cid_matches = rcpt.client_order_id == req.client_order_id
                    && is_canonical_id(&rcpt.client_order_id);
                let oid_canonical = rcpt
                    .exchange_order_id
                    .as_deref()
                    .map_or(true, is_canonical_id);
                let receiptless = match rcpt.exchange_order_id.as_deref() {
                    Some(oid) if is_canonical_id(oid) && !oid.starts_with("cid:") => false,
                    _ => true,
                };
                const MAX_RECEIPT_FUTURE_SKEW_MS: i64 = 5_000;
                let local_done_ms = wall_done_ms
                    .max(guard.started_ms())
                    .max(self.effective_now_ms());
                let ts_valid = rcpt.ts_ms > 0
                    && rcpt.ts_ms <= local_done_ms.saturating_add(MAX_RECEIPT_FUTURE_SKEW_MS);
                let within_qty = rcpt.cum_filled_qty <= req.qty;
                let zero_qty_filled =
                    rcpt.status == OrderStatus::Filled && !rcpt.cum_filled_qty.is_positive();
                let rejected_with_fill =
                    rcpt.status == OrderStatus::Rejected && rcpt.cum_filled_qty.is_positive();
                let terminal_requires_real_oid = matches!(
                    rcpt.status,
                    OrderStatus::Filled | OrderStatus::Cancelled | OrderStatus::Expired
                ) && receiptless;
                let fill_px_ok = !rcpt.cum_filled_qty.is_positive() || rcpt.avg_fill_px.is_positive();

                if !cid_matches
                    || !oid_canonical
                    || !ts_valid
                    || !within_qty
                    || zero_qty_filled
                    || rejected_with_fill
                    || terminal_requires_real_oid
                    || !fill_px_ok
                {
                    let lpw = local_done_ms;
                    let detail = format!(
                        "contradictory_or_foreign_place_receipt:req_cid={}:rcpt_cid={}:oid={:?}:status={:?}:filled={}:req_qty={}:ts={}",
                        req.client_order_id,
                        rcpt.client_order_id,
                        rcpt.exchange_order_id,
                        rcpt.status,
                        rcpt.cum_filled_qty,
                        req.qty,
                        rcpt.ts_ms
                    );
                    guard.mark_uncertain(
                        "PLACE_CONTRADICTORY_RECEIPT",
                        req.venue,
                        "place",
                        detail.clone(),
                        lpw,
                        0,
                        0,
                    );
                    return Err(GatewayError::Malformed(detail));
                }

                if !receiptless {
                    guard.known_exchange_order_id = rcpt.exchange_order_id.clone();
                }
                let clamped_rcpt_ts_ms = rcpt.ts_ms.min(local_done_ms);
                self.observe_clock(clamped_rcpt_ts_ms);

                // Unified business status/qty invariant check (e.g. Filled 0.5 on qty 1.0,
                // Cancelled/Expired with full qty 1.0, Resting with fills, PartiallyFilled with 0/full qty).
                if let Err(sq_err) = validate_order_status_qty(
                    rcpt.status,
                    rcpt.cum_filled_qty,
                    Some(req.qty),
                    rcpt.avg_fill_px,
                    rcpt.exchange_order_id.as_deref(),
                    true,
                ) {
                    let lpw = local_done_ms;
                    let detail = format!(
                        "CONTRADICTORY_STATUS_QTY:reported={:?}:cum={}:req_qty={}:{sq_err}",
                        rcpt.status, rcpt.cum_filled_qty, req.qty
                    );
                    guard.mark_uncertain(
                        "PLACE_CONTRADICTORY_STATUS_QTY",
                        req.venue,
                        "place",
                        detail.clone(),
                        lpw,
                        0,
                        0,
                    );
                    let px_within_limit = match req.side {
                        Side::Buy => rcpt.avg_fill_px <= req.price,
                        Side::Sell => rcpt.avg_fill_px >= req.price,
                    };
                    if rcpt.cum_filled_qty.is_positive() && rcpt.avg_fill_px.is_positive() && px_within_limit {
                        // Preserve credible partial fill increment for upstream OMS/Ledger accounting
                        // while stripping the contradictory terminal/resting status to `Unknown`!
                        let mut sanitized = rcpt;
                        sanitized.status = OrderStatus::Unknown;
                        sanitized.reason = Some(detail);
                        return Ok(sanitized);
                    }
                    return Err(GatewayError::Malformed(detail));
                }

                if rcpt.status.is_uncertain()
                    || rcpt.status == OrderStatus::PendingCancel
                    || (!rcpt.status.is_terminal() && receiptless)
                {
                    let lpw = local_done_ms;
                    guard.mark_uncertain(
                        "PLACE_UNCERTAIN_RECEIPT",
                        req.venue,
                        "place",
                        format!(
                            "uncertain_or_receiptless_place_ack:status={:?}:oid={:?}",
                            rcpt.status, rcpt.exchange_order_id
                        ),
                        lpw,
                        0,
                        0,
                    );
                } else {
                    guard.mark_confirmed_at(
                        format!("PLACE_OK:{:?}", rcpt.status),
                        Some(clamped_rcpt_ts_ms),
                    );
                }
                Ok(rcpt)
            }
            Err(GatewayError::BusinessError(msg)) => {
                guard.mark_confirmed_at(format!("PLACE_DEFINITIVE_REJECT:{msg}"), None);
                Err(GatewayError::BusinessError(msg))
            }
            Err(GatewayError::RateLimited {
                retry_after_ms,
                message,
            }) => {
                guard.mark_confirmed_at(format!("PLACE_DEFINITIVE_RATE_LIMITED:{message}"), None);
                Err(GatewayError::RateLimited {
                    retry_after_ms,
                    message,
                })
            }
            Err(GatewayError::TimeoutUnknown(msg)) => {
                let lpw = wall_done_ms
                    .max(guard.started_ms())
                    .max(self.effective_now_ms());
                guard.mark_uncertain(
                    "PLACE_TIMEOUT_UNKNOWN",
                    req.venue,
                    "place",
                    format!("place_timeout_unknown:{msg}"),
                    lpw,
                    0,
                    0,
                );
                Err(GatewayError::TimeoutUnknown(msg))
            }
            Err(GatewayError::Transport(msg)) => {
                let lpw = wall_done_ms
                    .max(guard.started_ms())
                    .max(self.effective_now_ms());
                guard.mark_uncertain(
                    "PLACE_TRANSPORT_AMBIGUOUS",
                    req.venue,
                    "place",
                    format!("place_transport_ambiguous:{msg}"),
                    lpw,
                    0,
                    0,
                );
                Err(GatewayError::Transport(msg))
            }
            Err(GatewayError::Malformed(msg)) => {
                let lpw = wall_done_ms
                    .max(guard.started_ms())
                    .max(self.effective_now_ms());
                guard.mark_uncertain(
                    "PLACE_MALFORMED_AMBIGUOUS",
                    req.venue,
                    "place",
                    format!("place_malformed_ambiguous:{msg}"),
                    lpw,
                    0,
                    0,
                );
                Err(GatewayError::Malformed(msg))
            }
        }
    }
}

impl<G: VenueGateway> VenueGateway for FencedGateway<G> {
    fn ordinary_write_blocked(&self) -> bool {
        self.fence.uncertain_write_count().map_or(true, |n| n != 0)
            || self.fence.backend.with_conn(|conn| {
                conn.query_row("SELECT cancel_only FROM writer_lease WHERE id=1", [], |r| r.get::<_, bool>(0))
                    .map_err(|e| CoreError::Storage(e.to_string()))
            }).unwrap_or(true)
    }
    fn is_simulated(&self) -> bool {
        self.inner.is_simulated()
    }
    fn ready(&self) -> bool {
        self.inner.ready()
    }
    fn supports_native_reduce_only(&self) -> bool {
        self.inner.supports_native_reduce_only()
    }
    fn advance_sim_clock(&self, now_ms: i64) {
        self.observe_clock(now_ms);
        self.inner.advance_sim_clock(now_ms);
    }
    fn venue(&self) -> Venue {
        self.inner.venue()
    }
    fn account_id(&self) -> Option<String> {
        self.inner.account_id()
    }
    /// Idempotent wire terms, before OMS persistence and write fencing.
    fn submission_terms(&self, req: &PlaceOrderRequest) -> Result<(crate::fixed::Price, Qty), GatewayError> {
        self.inner.submission_terms(req)
    }

    fn place_order(&self, req: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        if req.venue != self.venue()
            || !is_canonical_id(&req.client_order_id)
            || !is_canonical_id(&req.symbol)
            || !req.qty.is_positive()
        {
            return Err(GatewayError::BusinessError("invalid place identity".into()));
        }
        let (price, qty) = self.submission_terms(req)?;
        let normalized = PlaceOrderRequest { price, qty, ..req.clone() };
        let req = &normalized;
        let op_key = format!("place:{}:{}", req.venue, req.client_order_id);
        let guard = self.fence.begin_submission(
            self.owner,
            self.claimed_epoch.load(Ordering::SeqCst),
            &req.client_order_id,
            &op_key,
            &req.symbol,
            self.account_id(),
            req.qty.raw(),
        )?;
        self.dispatch_and_verify_place_receipt(req, guard)
    }
    fn place_protective_reduce_order(
        &self,
        req: &PlaceOrderRequest,
        proof: &ProtectiveReduceProof,
    ) -> Result<PlaceOrderReceipt, GatewayError> {
        FencedGateway::place_protective_reduce_order(self, req, proof)
    }
    fn cancel_order(&self, req: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        if req.venue != self.venue()
            || !is_canonical_id(&req.client_order_id)
            || !is_canonical_id(&req.symbol)
            || req
                .exchange_order_id
                .as_deref()
                .is_some_and(|oid| !is_canonical_id(oid))
        {
            return Err(GatewayError::BusinessError(
                "invalid cancel identity".into(),
            ));
        }
        let epoch = self.claimed_epoch.load(Ordering::SeqCst);
        let now_before = self.effective_now_ms();
        let mut guard = self.fence.begin_cancel(
            self.owner,
            epoch,
            req.venue,
            &req.client_order_id,
            &req.symbol,
            req.exchange_order_id.as_deref(),
            now_before,
            self.account_id(),
        )?;
        let expected_qty = self.fence.lookup_submitted_order_qty(
            self.owner,
            epoch,
            req.venue,
            &req.client_order_id,
        );
        let res = self.inner.cancel_order(req);
        let wall_done_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let now_after = self.effective_now_ms();
        let retry_at = now_after.saturating_add(500);
        match &res {
            Ok(CancelOrderReceipt::ConfirmedCancelled {
                cum_filled_qty,
                avg_fill_px,
                ..
            }) => {
                let qty_contradiction = cum_filled_qty.is_some_and(|c| {
                    expected_qty.is_some_and(|q| c >= q)
                        || (c.is_positive() && avg_fill_px.map_or(true, |p| !p.is_positive()))
                });
                if qty_contradiction {
                    let lpw = wall_done_ms.max(guard.started_ms()).max(now_after);
                    let detail = format!(
                        "CANCEL_CONTRADICTORY_CONFIRMED_CANCELLED:cum={cum_filled_qty:?}:order_qty={expected_qty:?}"
                    );
                    guard.mark_uncertain(
                        "CANCEL_CONTRADICTORY_RECEIPT",
                        req.venue,
                        "cancel",
                        detail.clone(),
                        lpw,
                        now_after,
                        retry_at,
                    );
                    return Err(GatewayError::Malformed(detail));
                }
                guard.mark_confirmed_at("CANCEL_CONFIRMED_CANCELLED", Some(now_after));
            }
            Ok(CancelOrderReceipt::AlreadyFilled {
                cum_filled_qty,
                avg_fill_px,
                ..
            }) => {
                let qty_contradiction = !cum_filled_qty.is_positive()
                    || !avg_fill_px.is_positive()
                    || expected_qty.is_some_and(|q| *cum_filled_qty != q);
                if qty_contradiction {
                    let lpw = wall_done_ms.max(guard.started_ms()).max(now_after);
                    let detail = format!(
                        "CANCEL_CONTRADICTORY_ALREADY_FILLED:cum={cum_filled_qty}:order_qty={expected_qty:?}"
                    );
                    guard.mark_uncertain(
                        "CANCEL_CONTRADICTORY_RECEIPT",
                        req.venue,
                        "cancel",
                        detail.clone(),
                        lpw,
                        now_after,
                        retry_at,
                    );
                    if cum_filled_qty.is_positive()
                        && avg_fill_px.is_positive()
                        && expected_qty.is_some_and(|q| *cum_filled_qty < q)
                    {
                        // Return the receipt so upstream EMS/OMS catches StatusQtyContradiction,
                        // preserves the credible partial fill, keeps order Unknown, while fence
                        // ALREADY persisted pending_uncertain_writes and refused CONFIRMED_TERMINAL!
                        return res;
                    }
                    return Err(GatewayError::Malformed(detail));
                }
                guard.mark_confirmed_at("CANCEL_ALREADY_FILLED", Some(now_after));
            }
            Ok(CancelOrderReceipt::Rejected { reason }) => {
                guard.mark_retryable_cancel(
                    format!("CANCEL_BUSINESS_REJECTED:{reason}"),
                    now_after,
                    retry_at,
                );
            }
            Err(GatewayError::RateLimited {
                retry_after_ms,
                message,
            }) => {
                let backoff = now_after.saturating_add(retry_after_ms.unwrap_or(0).max(500));
                guard.mark_retryable_cancel(
                    format!("CANCEL_RATE_LIMITED:{message}"),
                    now_after,
                    backoff,
                );
            }
            Err(GatewayError::BusinessError(msg)) => {
                guard.mark_retryable_cancel(
                    format!("CANCEL_BUSINESS_ERROR:{msg}"),
                    now_after,
                    retry_at,
                );
            }
            Ok(CancelOrderReceipt::PendingCancel { reason }) => {
                let lpw = wall_done_ms.max(guard.started_ms()).max(now_after);
                guard.mark_uncertain(
                    "CANCEL_PENDING_CANCEL",
                    req.venue,
                    "cancel",
                    format!(
                        "cancel_pending_cancel:{}",
                        reason.as_deref().unwrap_or("async")
                    ),
                    lpw,
                    now_after,
                    retry_at,
                );
            }
            Ok(CancelOrderReceipt::NotFound { reason }) => {
                let lpw = wall_done_ms.max(guard.started_ms()).max(now_after);
                guard.mark_uncertain(
                    "CANCEL_NOT_FOUND_UNVERIFIED",
                    req.venue,
                    "cancel",
                    format!(
                        "cancel_not_found:{}",
                        reason.as_deref().unwrap_or("unverified")
                    ),
                    lpw,
                    now_after,
                    retry_at,
                );
            }
            Err(GatewayError::TimeoutUnknown(msg)) => {
                let lpw = wall_done_ms.max(guard.started_ms()).max(now_after);
                guard.mark_uncertain(
                    "CANCEL_TIMEOUT_UNKNOWN",
                    req.venue,
                    "cancel",
                    format!("cancel_timeout_unknown:{msg}"),
                    lpw,
                    now_after,
                    retry_at,
                );
            }
            Err(GatewayError::Transport(msg)) => {
                let lpw = wall_done_ms.max(guard.started_ms()).max(now_after);
                guard.mark_uncertain(
                    "CANCEL_TRANSPORT_AMBIGUOUS",
                    req.venue,
                    "cancel",
                    format!("cancel_transport_ambiguous:{msg}"),
                    lpw,
                    now_after,
                    retry_at,
                );
            }
            Err(GatewayError::Malformed(msg)) => {
                let lpw = wall_done_ms.max(guard.started_ms()).max(now_after);
                guard.mark_uncertain(
                    "CANCEL_MALFORMED_AMBIGUOUS",
                    req.venue,
                    "cancel",
                    format!("cancel_malformed_ambiguous:{msg}"),
                    lpw,
                    now_after,
                    retry_at,
                );
            }
        }
        res
    }
    fn query_order(&self, req: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        if req.venue != self.venue()
            || !is_canonical_id(&req.client_order_id)
            || !is_canonical_id(&req.symbol)
            || req
                .exchange_order_id
                .as_deref()
                .is_some_and(|oid| !is_canonical_id(oid))
        {
            return Err(GatewayError::Malformed(
                "QUERY_ORDER_REJECTED: invalid query request identity".into(),
            ));
        }
        let epoch = self.claimed_epoch();
        let account = self.account_id();
        let attempt = self
            .fence
            .query_attempt(self.owner, epoch, req, account.clone());
        let res = self.inner.query_order(req);
        match res {
            Ok(OrderQueryReceipt::Found(mut report)) => {
                let now = self.effective_now_ms();
                match self.fence.verify_and_record_order_query_observation(
                    self.owner,
                    epoch,
                    req,
                    &report,
                    attempt,
                    account,
                    now,
                ) {
                    Ok(None) => Ok(OrderQueryReceipt::Found(report)),
                    Ok(Some(detail)) => {
                        report.status = OrderStatus::Unknown;
                        report.reason = Some(detail);
                        Ok(OrderQueryReceipt::Found(report))
                    }
                    Err(reason) => Err(GatewayError::Malformed(reason)),
                }
            }
            other => other,
        }
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        // A snapshot alone cannot correlate a query with a particular cancel attempt.
        self.inner.query_account_snapshot()
    }
    fn query_account_snapshot_observed(
        &self,
        request_ts_ms: i64,
    ) -> Result<crate::model::SnapshotObservation, GatewayError> {
        self.inner.query_account_snapshot_observed(request_ts_ms)
    }
    fn fetch_fills_page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<FillPage, GatewayError> {
        self.inner.fetch_fills_page(cursor, limit)
    }
    fn fetch_funding_settlements_page(
        &self,
        since_ms: i64,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<crate::model::FundingSettlementPage, GatewayError> {
        self.inner
            .fetch_funding_settlements_page(since_ms, cursor, limit)
    }
}

/// Legacy writer drain status attested before forward cutover.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyDrainStatus {
    pub drain_mode_enabled: bool,
    pub new_risk_stopped: bool,
    pub active_writer_released: bool,
    pub last_legacy_epoch: u64,
}

/// Explicit order handover entry transferred across cutover / rollback.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoverOrderEntry {
    pub venue: Venue,
    pub symbol: String,
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
    pub status: OrderStatus,
    pub remaining_qty: Qty,
}

/// Full pre-flight handover bundle verified before promoting `trading-core` to single writer.
#[derive(Debug, Clone)]
pub struct CutoverPreflightInput {
    pub legacy_drain: LegacyDrainStatus,
    /// Expected net signed positions by `(venue, symbol)` handed over from legacy.
    pub expected_positions: Vec<(Venue, String, SignedQty)>,
    /// Explicit handover manifest for orders known to legacy.
    pub handover_orders: Vec<HandoverOrderEntry>,
    /// Fresh live account snapshots queried across all active/required venues.
    pub live_snapshots: Vec<AccountSnapshot>,
    /// Explicitly requested venues (always unioned with configured venues, registered gateways,
    /// snapshots, OMS positions/orders, handover manifests, and `expected_venue_accounts`).
    pub required_venues: Vec<Venue>,
    /// Authoritative expected `(venue, account_id)` identity map for every venue in the union.
    pub expected_venue_accounts: Vec<(Venue, String)>,
    /// Verifiable external hard-isolation proof that legacy Rust `funding-arb-5ex` is stopped,
    /// restart-disabled, write-revoked/egress-isolated, and its stop-loss JSON is verified untripped.
    pub external_isolation: ExternalHardIsolationProof,
    /// Snapshot freshness window in milliseconds (default 5_000ms).
    pub max_snapshot_age_ms: i64,
}

/// Full symmetric pre-flight verification bundle required before reverse rollback (`TradingCore -> Legacy`).
#[derive(Debug, Clone)]
pub struct RollbackPreflightInput {
    pub core_new_risk_stopped: bool,
    /// Expected current lease epoch for strict CAS (prevents stale/ABA rollback!).
    pub expected_current_epoch: u64,
    /// Fresh live account snapshots across all active/required venues.
    pub live_snapshots: Vec<AccountSnapshot>,
    /// Explicitly requested venues (unioned with configured venues, registered gateways, snapshots,
    /// OMS positions/orders, and `expected_venue_accounts`).
    pub required_venues: Vec<Venue>,
    /// Authoritative expected `(venue, account_id)` identity map for every venue in the union.
    pub expected_venue_accounts: Vec<(Venue, String)>,
    /// Symmetric external hard-isolation proof that `trading-core` is stopped, restart-disabled,
    /// and write-revoked/egress-isolated before handing single-writer authority back to legacy.
    pub external_isolation: ExternalHardIsolationProof,
    pub max_snapshot_age_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CutoverDecision {
    Promoted {
        new_owner: WriterOwner,
        new_epoch: u64,
    },
    Refused {
        reasons: Vec<String>,
    },
}

/// Deterministic cryptographic digest of the FULL persisted ledger state (all fills, funding
/// settlements, account ledger entries, strategy sub-ledger entries, and watermarks) regardless of
/// business `settle_ts_ms`. Captures late-arriving historical backfills whose `settle_ts_ms <= cutover_ts_ms`
/// so ANY new record written after cutover or after an earlier rollback verification immediately
/// invalidates stale rollback authorizations (P1-02 & P1-03).
pub fn compute_post_cutover_ledger_digest(
    loaded: &crate::storage::RecoveredStorageState,
    cutover_ts_ms: i64,
) -> String {
    let mut lines: Vec<String> = Vec::new();
    let mut fills: Vec<String> = loaded
        .fills
        .iter()
        .map(|f| {
            format!(
                "fill|{}|{}|{}|{}|{:?}|{}|{}|{}|{}",
                f.environment,
                f.venue.as_str(),
                f.account_id,
                f.fill_id,
                f.side,
                f.qty.raw(),
                f.price.raw(),
                f.settle_ts_ms,
                f.backfill_ts_ms
            )
        })
        .collect();
    fills.sort();
    lines.extend(fills);

    let mut fundings: Vec<String> = loaded
        .funding_settlements
        .iter()
        .map(|f| {
            format!(
                "funding|{}|{}|{}|{}|{}|{}|{}",
                f.environment,
                f.venue.as_str(),
                f.account_id,
                f.settlement_id,
                f.symbol,
                f.amount_usd.raw(),
                f.settle_ts_ms
            )
        })
        .collect();
    fundings.sort();
    lines.extend(fundings);

    let mut ledger_entries: Vec<String> = loaded
        .account_ledger_entries
        .iter()
        .map(|e| {
            format!(
                "acct_le|{}|{}|{}|{}|{}|{}|{}|{}",
                e.environment,
                e.venue.as_str(),
                e.account_id,
                e.entry_id,
                e.source_event_id,
                e.currency,
                e.amount.raw(),
                e.event_ts_ms
            )
        })
        .collect();
    ledger_entries.sort();
    lines.extend(ledger_entries);

    let mut sub_entries: Vec<String> = loaded
        .strategy_subledger_entries
        .iter()
        .map(|e| {
            format!(
                "sub_le|{}|{}|{}|{}|{}|{}|{}|{}",
                e.environment,
                e.venue.as_str(),
                e.account_id,
                e.entry_id,
                e.source_event_id,
                e.strategy_instance_id,
                e.amount.raw(),
                e.event_ts_ms
            )
        })
        .collect();
    sub_entries.sort();
    lines.extend(sub_entries);

    let mut wms: Vec<String> = loaded
        .watermarks
        .iter()
        .map(|w| {
            format!(
                "wm|{}|{}|{}|{:?}|{}",
                w.environment,
                w.venue.as_str(),
                w.account_id,
                w.cursor,
                w.last_settle_ts_ms
            )
        })
        .chain(loaded.funding_watermarks.iter().map(|w| {
            format!(
                "fwm|{}|{}|{}|{:?}|{}",
                w.environment,
                w.venue.as_str(),
                w.account_id,
                w.cursor,
                w.last_settle_ts_ms
            )
        }))
        .collect();
    wms.sort();
    lines.extend(wms);

    let joined = format!("cutover_ts={cutover_ts_ms}\n{}", lines.join("\n"));
    sha256_hex(joined.as_bytes())
}

/// Durable mainnet promotion binding persisted in `lease.db` (`promotion_bindings`) tying a
/// promoted `TradingCore` epoch to its exact runtime environment, mainnet account set, migration
/// run ID, state DB identity, and verified readiness digest (P0).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MainnetPromotionBinding {
    pub environment: String,
    pub accounts: Vec<AccountKey>,
    pub migration_run_id: String,
    pub state_db_identity: String,
    pub readiness_verified: bool,
    pub readiness_digest: String,
}

/// Durable pre-cutover backup binding persisted in `lease.db` (`cutover_backup_bindings`) so
/// `attempt_rollback_to_legacy` directly enforces backup SHA-256 integrity and post-cutover delta
/// verification before allowing any rollback (P1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CutoverBackupBinding {
    pub cutover_ts_ms: i64,
    pub backup_legacy_db_path: PathBuf,
    pub legacy_db_sha256: String,
    pub backup_stop_loss_path: PathBuf,
    pub legacy_stop_loss_sha256: String,
    #[serde(default)]
    pub baseline_ledger_digest: String,
}

/// Persistent SQLite WAL Single-Writer Cutover & Rollback Coordinator.
pub struct CutoverCoordinator {
    backend: LeaseBackend,
    fault_hook: Arc<StorageFaultHook>,
    fence: Arc<WriterFence>,
}

impl CutoverCoordinator {
    pub fn open_file(
        path: &Path,
        initial_owner: WriterOwner,
        now_ms: i64,
    ) -> Result<Self, CoreError> {
        Self::open_file_with_hook(
            path,
            initial_owner,
            now_ms,
            Arc::new(StorageFaultHook::new()),
        )
    }

    pub fn open_file_with_hook(
        path: &Path,
        initial_owner: WriterOwner,
        now_ms: i64,
        fault_hook: Arc<StorageFaultHook>,
    ) -> Result<Self, CoreError> {
        let mut conn = Connection::open(path)
            .map_err(|e| CoreError::Storage(format!("open cutover db {}: {e}", path.display())))?;
        Self::init_schema(&mut conn, initial_owner, now_ms)?;
        drop(conn);
        let backend = LeaseBackend::File(path.to_path_buf());
        let fence = Arc::new(WriterFence::new(
            backend.clone(),
            generate_non_reusable_instance_id(),
        ));
        Ok(Self {
            backend,
            fault_hook,
            fence,
        })
    }

    /// Strict fail-closed opener for `mainnet-live` `TradingCore` startup (P0):
    /// - NEVER creates a missing lease DB file (refuses if path does not exist or is not a file).
    /// - Refuses any unpromoted `initial_lease`, `owner != TradingCore`, `epoch < 2`, or
    ///   `external_fence_token == 0`.
    /// - Verifies a formal `PROMOTED` cutover audit record with external isolation receipt AND
    ///   at least one revoked prior instance at the matching fencing token.
    /// - Verifies `promotion_bindings` at the current epoch matches `expected_environment`
    ///   (`"mainnet_live"`), the exact `expected_accounts` set (no sim/default accounts),
    ///   `readiness_verified == true`, and (when provided) `expected_state_db_identity`.
    /// - Refuses if any orphaned `inflight_write_leases` or `pending_uncertain_writes` exist.
    pub fn open_existing_promoted_core(
        path: &Path,
        expected_environment: &str,
        expected_accounts: &[AccountKey],
        expected_state_db_identity: Option<&str>,
    ) -> Result<Self, CoreError> {
        if expected_environment.trim() != "mainnet_live" {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_wrong_expected_environment: expected 'mainnet_live', got '{expected_environment}'"
            )));
        }
        if expected_accounts.is_empty() {
            return Err(CoreError::InvariantViolation(
                "mainnet_lease_empty_expected_accounts".into(),
            ));
        }
        let mut expected_sorted: Vec<AccountKey> = expected_accounts.to_vec();
        expected_sorted.sort();
        for w in expected_sorted.windows(2) {
            if w[0] == w[1] {
                return Err(CoreError::InvariantViolation(format!(
                    "mainnet_lease_duplicate_expected_account:{}",
                    w[0]
                )));
            }
        }
        for ak in &expected_sorted {
            if ak.environment != "mainnet_live"
                || ak.account_id.trim().is_empty()
                || ak.account_id == DEFAULT_ACCOUNT_ID
            {
                return Err(CoreError::InvariantViolation(format!(
                    "mainnet_lease_invalid_expected_account:{ak}"
                )));
            }
        }
        if !path.exists() || !path.is_file() {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_db_missing: '{}' does not exist; mainnet-live refuses to auto-create a fresh lease DB",
                path.display()
            )));
        }
        let conn = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|e| {
            CoreError::Storage(format!(
                "open existing mainnet lease db {}: {e}",
                path.display()
            ))
        })?;
        conn.busy_timeout(std::time::Duration::from_millis(5_000))
            .map_err(|e| CoreError::Storage(format!("busy_timeout: {e}")))?;

        let lease_row: Option<(String, i64, i64, String)> = conn
            .query_row(
                "SELECT owner, epoch, external_fence_token, reason FROM writer_lease WHERE id = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
            .map_err(|e| CoreError::Storage(format!("read existing writer_lease: {e}")))?;
        let (owner_s, epoch_i, ext_tok_i, reason) = lease_row.ok_or_else(|| {
            CoreError::InvariantViolation(
                "mainnet_lease_invalid: writer_lease row id=1 missing".into(),
            )
        })?;
        let owner = WriterOwner::from_str_opt(&owner_s).ok_or_else(|| {
            CoreError::InvariantViolation(format!(
                "mainnet_lease_invalid: unknown owner '{owner_s}'"
            ))
        })?;
        if owner != WriterOwner::TradingCore {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_not_core: owner={owner:?} (expected TradingCore)"
            )));
        }
        if epoch_i < 2 || reason.trim() == "initial_lease" || reason.trim().is_empty() {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_not_formally_promoted: epoch={epoch_i} reason='{reason}'"
            )));
        }
        if ext_tok_i <= 0 {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_missing_external_fence_token: external_fence_token={ext_tok_i}"
            )));
        }

        let promoted_audit_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM cutover_audit
                 WHERE to_owner = 'trading_core'
                   AND epoch = ?1
                   AND outcome = 'PROMOTED'
                   AND detail LIKE '%receipt=%'",
                params![epoch_i],
                |r| r.get(0),
            )
            .map_err(|e| CoreError::Storage(format!("verify cutover_audit promotion: {e}")))?;
        if promoted_audit_count == 0 {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_missing_promotion_audit: no PROMOTED cutover_audit record with external isolation receipt for epoch={epoch_i}"
            )));
        }

        let revoked_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM revoked_instances WHERE external_fence_token = ?1",
                params![ext_tok_i],
                |r| r.get(0),
            )
            .map_err(|e| CoreError::Storage(format!("verify revoked_instances: {e}")))?;
        if revoked_count == 0 {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_missing_revoked_instance: no revoked prior instance recorded for external_fence_token={ext_tok_i}"
            )));
        }

        // Verify persisted mainnet promotion binding (rejects sim/drill leases or account/DB mismatch!)
        let has_binding_table: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='promotion_bindings'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| CoreError::Storage(format!("check promotion_bindings table: {e}")))?;
        if has_binding_table == 0 {
            return Err(CoreError::InvariantViolation(
                "mainnet_lease_missing_promotion_binding: promotion_bindings table absent".into(),
            ));
        }
        let binding_row: Option<(String, String, String, String, i64, String)> = conn
            .query_row(
                "SELECT environment, accounts_json, migration_run_id, state_db_identity,
                        readiness_verified, readiness_digest
                 FROM promotion_bindings WHERE epoch = ?1",
                params![epoch_i],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| CoreError::Storage(format!("read promotion_bindings: {e}")))?;
        let (b_env, b_accts_json, b_run_id, b_db_id, b_ready, b_digest) =
            binding_row.ok_or_else(|| {
                CoreError::InvariantViolation(format!(
                    "mainnet_lease_missing_promotion_binding: no mainnet promotion binding recorded for epoch={epoch_i} (sim/drill lease cannot boot mainnet-live)"
                ))
            })?;
        if b_env != "mainnet_live" {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_environment_mismatch: bound='{b_env}' expected='mainnet_live'"
            )));
        }
        if b_ready != 1 || b_digest.trim().is_empty() || b_run_id.trim().is_empty() {
            return Err(CoreError::InvariantViolation(
                "mainnet_lease_readiness_not_verified".into(),
            ));
        }
        let mut bound_accounts: Vec<AccountKey> =
            serde_json::from_str(&b_accts_json).map_err(|e| {
                CoreError::Storage(format!("parse promotion_bindings accounts_json: {e}"))
            })?;
        bound_accounts.sort();
        if bound_accounts != expected_sorted {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_accounts_mismatch: bound={bound_accounts:?} expected={expected_sorted:?}"
            )));
        }
        if let Some(exp_db) = expected_state_db_identity {
            if b_db_id != exp_db {
                return Err(CoreError::InvariantViolation(format!(
                    "mainnet_lease_state_db_mismatch: bound='{b_db_id}' expected='{exp_db}'"
                )));
            }
        }

        let inflight_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM inflight_write_leases", [], |r| {
                r.get(0)
            })
            .map_err(|e| CoreError::Storage(format!("check inflight_write_leases: {e}")))?;
        if inflight_count > 0 {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_has_inflight_writes: count={inflight_count}"
            )));
        }
        let uncertain_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM pending_uncertain_writes", [], |r| {
                r.get(0)
            })
            .map_err(|e| CoreError::Storage(format!("check pending_uncertain_writes: {e}")))?;
        if uncertain_count > 0 {
            return Err(CoreError::InvariantViolation(format!(
                "mainnet_lease_has_uncertain_writes: count={uncertain_count}"
            )));
        }
        drop(conn);

        let backend = LeaseBackend::File(path.to_path_buf());
        let fence = Arc::new(WriterFence::new(
            backend.clone(),
            generate_non_reusable_instance_id(),
        ));
        Ok(Self {
            backend,
            fault_hook: Arc::new(StorageFaultHook::new()),
            fence,
        })
    }

    /// Persist the pre-cutover backup checksum binding for `epoch` so `attempt_rollback_to_legacy`
    /// refuses rollback if the backup is corrupted or post-cutover delta is unverified (P1).
    pub fn record_cutover_backup_binding(
        &mut self,
        epoch: u64,
        backup: &CutoverBackupBinding,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        self.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("begin backup_binding tx: {e}")))?;
            tx.execute(
                "INSERT OR REPLACE INTO cutover_backup_bindings
                 (epoch, cutover_ts_ms, backup_legacy_db_path, legacy_db_sha256,
                  backup_stop_loss_path, legacy_stop_loss_sha256,
                  baseline_ledger_digest, delta_verified, delta_digest, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, '', ?8)",
                params![
                    epoch as i64,
                    backup.cutover_ts_ms,
                    backup.backup_legacy_db_path.to_string_lossy().as_ref(),
                    &backup.legacy_db_sha256,
                    backup.backup_stop_loss_path.to_string_lossy().as_ref(),
                    &backup.legacy_stop_loss_sha256,
                    &backup.baseline_ledger_digest,
                    now_ms
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert cutover_backup_bindings: {e}")))?;
            tx.commit()
                .map_err(|e| CoreError::Storage(format!("commit cutover_backup_bindings: {e}")))
        })
    }

    /// Mark the post-cutover rollback delta bundle as verified for `epoch` after
    /// `verify_post_cutover_rollback_safety` succeeds (P1).
    pub fn record_verified_rollback_delta(
        &mut self,
        epoch: u64,
        delta_digest: &str,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        if delta_digest.trim().is_empty() {
            return Err(CoreError::InvariantViolation(
                "rollback_delta_digest_empty".into(),
            ));
        }
        self.backend.with_conn(|conn| {
            let changed = conn
                .execute(
                    "UPDATE cutover_backup_bindings
                     SET delta_verified = 1, delta_digest = ?1, updated_ms = ?2
                     WHERE epoch = ?3",
                    params![delta_digest, now_ms, epoch as i64],
                )
                .map_err(|e| CoreError::Storage(format!("update rollback delta: {e}")))?;
            if changed == 0 {
                return Err(CoreError::InvariantViolation(format!(
                    "no cutover_backup_bindings row for epoch={epoch}"
                )));
            }
            Ok(())
        })
    }

    pub fn open_in_memory(initial_owner: WriterOwner, now_ms: i64) -> Result<Self, CoreError> {
        let mut conn = Connection::open_in_memory()
            .map_err(|e| CoreError::Storage(format!("open in-memory cutover db: {e}")))?;
        Self::init_schema(&mut conn, initial_owner, now_ms)?;
        let backend = LeaseBackend::InMemory(Arc::new(Mutex::new(conn)));
        let fence = Arc::new(WriterFence::new(
            backend.clone(),
            generate_non_reusable_instance_id(),
        ));
        Ok(Self {
            backend,
            fault_hook: Arc::new(StorageFaultHook::new()),
            fence,
        })
    }

    fn init_schema(
        conn: &mut Connection,
        initial_owner: WriterOwner,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        conn.busy_timeout(std::time::Duration::from_millis(5_000))
            .map_err(|e| CoreError::Storage(format!("busy_timeout: {e}")))?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            CREATE TABLE IF NOT EXISTS writer_lease (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                owner TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                holder_instance_id TEXT NOT NULL DEFAULT '',
                external_fence_token INTEGER NOT NULL DEFAULT 0,
                last_confirmed_write_ts_ms INTEGER NOT NULL DEFAULT 0,
                updated_ms INTEGER NOT NULL,
                reason TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS inflight_write_leases (
                write_id TEXT PRIMARY KEY,
                instance_id TEXT NOT NULL,
                owner TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                client_order_id TEXT NOT NULL,
                op_key TEXT NOT NULL DEFAULT '',
                pid INTEGER NOT NULL,
                started_ms INTEGER NOT NULL,
                lease_external_fence_token INTEGER NOT NULL DEFAULT 0,
                UNIQUE(owner, epoch, op_key)
            );
            CREATE TABLE IF NOT EXISTS submitted_write_ops (
                owner TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                op_key TEXT NOT NULL,
                instance_id TEXT NOT NULL,
                write_id TEXT NOT NULL,
                client_order_id TEXT NOT NULL,
                started_ms INTEGER NOT NULL,
                completed_ms INTEGER,
                outcome TEXT NOT NULL DEFAULT 'INFLIGHT',
                PRIMARY KEY (owner, epoch, op_key)
            );
            CREATE TABLE IF NOT EXISTS cancel_attempt_state (
                owner TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                venue TEXT NOT NULL,
                client_order_id TEXT NOT NULL,
                attempt_seq INTEGER NOT NULL,
                state TEXT NOT NULL,
                last_attempt_ms INTEGER NOT NULL,
                backoff_until_ms INTEGER NOT NULL DEFAULT 0,
                live_confirmed_for_attempt INTEGER NOT NULL DEFAULT 0,
                live_confirmed_ts_ms INTEGER NOT NULL DEFAULT 0,
                terminal_detail TEXT,
                PRIMARY KEY (owner, epoch, venue, client_order_id)
            );
            CREATE TABLE IF NOT EXISTS pending_uncertain_writes (
                write_id TEXT PRIMARY KEY,
                instance_id TEXT NOT NULL,
                owner TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                venue TEXT NOT NULL,
                client_order_id TEXT NOT NULL,
                op_key TEXT NOT NULL,
                op_kind TEXT NOT NULL,
                reason TEXT NOT NULL,
                started_ms INTEGER NOT NULL,
                last_possible_write_ms INTEGER NOT NULL,
                lease_external_fence_token INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS revoked_instances (
                instance_id TEXT PRIMARY KEY,
                owner TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                external_fence_token INTEGER NOT NULL,
                revoked_ms INTEGER NOT NULL,
                reason TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS cutover_audit (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                from_owner TEXT NOT NULL,
                to_owner TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                outcome TEXT NOT NULL,
                detail TEXT NOT NULL,
                ts_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS promotion_bindings (
                epoch INTEGER PRIMARY KEY,
                environment TEXT NOT NULL,
                accounts_json TEXT NOT NULL,
                migration_run_id TEXT NOT NULL,
                state_db_identity TEXT NOT NULL,
                readiness_verified INTEGER NOT NULL DEFAULT 0,
                readiness_digest TEXT NOT NULL,
                recorded_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS cutover_backup_bindings (
                epoch INTEGER PRIMARY KEY,
                cutover_ts_ms INTEGER NOT NULL,
                backup_legacy_db_path TEXT NOT NULL,
                legacy_db_sha256 TEXT NOT NULL,
                backup_stop_loss_path TEXT NOT NULL,
                legacy_stop_loss_sha256 TEXT NOT NULL,
                baseline_ledger_digest TEXT NOT NULL DEFAULT '',
                delta_verified INTEGER NOT NULL DEFAULT 0,
                delta_digest TEXT NOT NULL DEFAULT '',
                updated_ms INTEGER NOT NULL
            );
            ",
        )
        .map_err(|e| CoreError::Storage(format!("init cutover schema: {e}")))?;

        // Safe additive migrations for any pre-existing cutover DBs.
        let ensure_col =
            |conn: &Connection, table: &str, col: &str, ddl: &str| -> Result<(), CoreError> {
                let mut stmt = conn
                    .prepare(&format!("PRAGMA table_info({table})"))
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                let has = stmt
                    .query_map([], |r| r.get::<_, String>(1))
                    .map_err(|e| CoreError::Storage(e.to_string()))?
                    .flatten()
                    .any(|c| c == col);
                if !has {
                    conn.execute(&format!("ALTER TABLE {table} ADD COLUMN {ddl}"), [])
                        .map_err(|e| CoreError::Storage(format!("migrate {table}.{col}: {e}")))?;
                }
                Ok(())
            };
        ensure_col(conn, "submitted_write_ops", "account_id", "account_id TEXT")?;
        ensure_col(
            conn,
            "submitted_write_ops",
            "symbol",
            "symbol TEXT NOT NULL DEFAULT ''",
        )?;
        ensure_col(
            conn,
            "submitted_write_ops",
            "exchange_order_id",
            "exchange_order_id TEXT",
        )?;
        ensure_col(
            conn,
            "submitted_write_ops",
            "order_qty_raw",
            "order_qty_raw INTEGER NOT NULL DEFAULT 0",
        )?;
        ensure_col(
            conn,
            "pending_uncertain_writes",
            "symbol",
            "symbol TEXT NOT NULL DEFAULT ''",
        )?;
        ensure_col(
            conn,
            "pending_uncertain_writes",
            "exchange_order_id",
            "exchange_order_id TEXT",
        )?;
        ensure_col(
            conn,
            "cancel_attempt_state",
            "symbol",
            "symbol TEXT NOT NULL DEFAULT ''",
        )?;
        ensure_col(
            conn,
            "cancel_attempt_state",
            "exchange_order_id",
            "exchange_order_id TEXT",
        )?;
        ensure_col(
            conn,
            "writer_lease",
            "cancel_only",
            "cancel_only INTEGER NOT NULL DEFAULT 0",
        )?;
        ensure_col(
            conn,
            "writer_lease",
            "holder_generation",
            "holder_generation INTEGER NOT NULL DEFAULT 0",
        )?;
        ensure_col(
            conn,
            "writer_lease",
            "holder_instance_id",
            "holder_instance_id TEXT NOT NULL DEFAULT ''",
        )?;
        ensure_col(
            conn,
            "writer_lease",
            "last_confirmed_write_ts_ms",
            "last_confirmed_write_ts_ms INTEGER NOT NULL DEFAULT 0",
        )?;
        ensure_col(
            conn,
            "inflight_write_leases",
            "op_key",
            "op_key TEXT NOT NULL DEFAULT ''",
        )?;
        ensure_col(
            conn,
            "inflight_write_leases",
            "lease_external_fence_token",
            "lease_external_fence_token INTEGER NOT NULL DEFAULT 0",
        )?;
        ensure_col(
            conn,
            "cutover_backup_bindings",
            "baseline_ledger_digest",
            "baseline_ledger_digest TEXT NOT NULL DEFAULT ''",
        )?;

        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| CoreError::Storage(format!("init lease tx: {e}")))?;
        let exists: i64 = tx
            .query_row("SELECT COUNT(*) FROM writer_lease WHERE id = 1", [], |r| {
                r.get(0)
            })
            .map_err(|e| CoreError::Storage(format!("check writer_lease: {e}")))?;
        if exists == 0 {
            tx.execute(
                "INSERT INTO writer_lease (id, owner, epoch, holder_instance_id, external_fence_token, last_confirmed_write_ts_ms, updated_ms, reason)
                 VALUES (1, ?1, 1, '', 0, 0, ?2, 'initial_lease')",
                params![initial_owner.as_str(), now_ms],
            )
            .map_err(|e| CoreError::Storage(format!("seed writer_lease: {e}")))?;
        }
        tx.commit()
            .map_err(|e| CoreError::Storage(format!("commit init lease: {e}")))?;
        Ok(())
    }

    pub fn fence(&self) -> Arc<WriterFence> {
        Arc::clone(&self.fence)
    }

    pub fn fault_hook(&self) -> Arc<StorageFaultHook> {
        Arc::clone(&self.fault_hook)
    }

    /// Always reads the live authoritative lease directly from SQLite WAL.
    pub fn current_lease(&self) -> WriterLease {
        self.fence.current_lease().unwrap_or(WriterLease {
            owner: WriterOwner::None,
            epoch: 0,
            holder_instance_id: None,
            external_fence_token: 0,
            last_confirmed_write_ts_ms: 0,
            updated_ms: 0,
            reason: "lease_read_error".into(),
        })
    }

    /// Step 1 of cutover: Legacy enters drain/read-only and atomically releases its active write lease
    /// (`Legacy/expected_epoch -> None/(expected_epoch + 1)`).
    pub fn legacy_release_lease(
        &mut self,
        expected_legacy_epoch: u64,
        reason: &str,
        now_ms: i64,
    ) -> Result<WriterLease, CoreError> {
        if reason.trim().is_empty() {
            return Err(CoreError::InvariantViolation(
                "legacy_release_lease requires a non-empty audit reason".into(),
            ));
        }
        let cur_ext = self.current_lease().external_fence_token;
        self.commit_transition(
            WriterOwner::Legacy,
            expected_legacy_epoch,
            WriterOwner::None,
            cur_ext,
            &[],
            &[],
            "RELEASED",
            reason,
            now_ms,
        )
    }

    /// Recover the same epoch for cancellation only. Never re-enable submissions
    /// on a restarted instance, or carry a pre-restart observation into a retry.
    pub fn recover_cancel_only(
        &mut self,
        proof: &ExternalHardIsolationProof,
        epoch: u64,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        if self.fault_hook.should_fail_commit() {
            return Err(CoreError::Storage("injected_cutover_db_failure".into()));
        }
        let lease = self.fence.current_lease()?;
        let mut reasons = Vec::new();
        proof.validate_common(
            lease.owner,
            lease.external_fence_token,
            lease.owner == WriterOwner::Legacy,
            &mut reasons,
        );
        let raw_old = lease.holder_instance_id.unwrap_or_default();
        let old_id = raw_old.strip_prefix("__REVOKED__:").unwrap_or(&raw_old);
        let pid = parse_instance_pid(old_id);
        let any_stopped_alive = proof
            .stopped_instance_ids
            .iter()
            .filter_map(|id| parse_instance_pid(id))
            .any(is_process_alive);
        if epoch != lease.epoch
            || !reasons.is_empty()
            || old_id.is_empty()
            || old_id == self.fence.instance_id()
            || !proof.stopped_instance_ids.iter().any(|s| s == old_id)
            || pid.map(is_process_alive).unwrap_or(true)
            || any_stopped_alive
            || now_ms < lease.updated_ms
            || proof.external_fencing_token > i64::MAX as u64
        {
            return Err(CoreError::InvariantViolation(
                "cancel recovery requires isolated dead holder".into(),
            ));
        }
        let new_gen = self.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            let caller_revoked: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM revoked_instances WHERE instance_id = ?1)",
                    params![self.fence.instance_id()],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            if caller_revoked {
                return Err(CoreError::InvariantViolation(
                    "cancel recovery caller instance is permanently revoked".into(),
                ));
            }
            let changed = tx
                .execute(
                    "UPDATE writer_lease
                     SET holder_instance_id = ?1,
                         cancel_only = 1,
                         holder_generation = holder_generation + 1,
                         external_fence_token = ?2,
                         updated_ms = ?3,
                         reason = 'cancel-only recovery'
                     WHERE id = 1 AND owner = ?4 AND epoch = ?5 AND holder_instance_id = ?6 AND external_fence_token = ?7
                       AND NOT EXISTS(SELECT 1 FROM inflight_write_leases)",
                    params![
                        self.fence.instance_id(),
                        proof.external_fencing_token as i64,
                        now_ms,
                        lease.owner.as_str(),
                        epoch as i64,
                        raw_old,
                        lease.external_fence_token as i64
                    ],
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            if changed != 1 {
                return Err(CoreError::InvariantViolation(
                    "cancel recovery conflict or inflight".into(),
                ));
            }
            let gen_now: i64 = tx
                .query_row(
                    "SELECT holder_generation FROM writer_lease WHERE id = 1",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            for rev_id in std::iter::once(old_id).chain(
                proof
                    .stopped_instance_ids
                    .iter()
                    .map(String::as_str),
            ) {
                if !rev_id.trim().is_empty() {
                    tx.execute(
                        "INSERT OR IGNORE INTO revoked_instances (instance_id, owner, epoch, external_fence_token, revoked_ms, reason)
                         VALUES (?1, ?2, ?3, ?4, ?5, 'cancel_only_recovery')",
                        params![
                            rev_id,
                            lease.owner.as_str(),
                            epoch as i64,
                            proof.external_fencing_token as i64,
                            now_ms
                        ],
                    )
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                }
            }
            tx.execute(
                "UPDATE cancel_attempt_state
                 SET live_confirmed_for_attempt = 0,
                     live_confirmed_ts_ms = 0,
                     last_attempt_ms = MAX(last_attempt_ms, ?1)
                 WHERE owner = ?2 AND epoch = ?3",
                params![now_ms, lease.owner.as_str(), epoch as i64],
            )
            .map_err(|e| CoreError::Storage(e.to_string()))?;
            tx.execute(
                "INSERT INTO cutover_audit(from_owner,to_owner,epoch,outcome,detail,ts_ms)
                 VALUES(?1,?1,?2,'CANCEL_ONLY_RECOVERY',?3,?4)",
                params![
                    lease.owner.as_str(),
                    epoch as i64,
                    format!(
                        "{} -> {} gen={} receipt={}",
                        old_id,
                        self.fence.instance_id(),
                        gen_now,
                        proof.revocation_receipt_id
                    ),
                    now_ms
                ],
            )
            .map_err(|e| CoreError::Storage(e.to_string()))?;
            tx.commit().map_err(|e| CoreError::Storage(e.to_string()))?;
            Ok(gen_now)
        })?;
        self.fence.record_bound_generation_and_token(
            epoch,
            new_gen,
            proof.external_fencing_token as i64,
        );
        Ok(())
    }

    /// Release ONE specific crash-orphaned `inflight_write_leases` record ONLY when ALL of the
    /// following hold inside a single atomic SQLite `BEGIN IMMEDIATE` transaction:
    /// 1. Non-empty `write_id`, `instance_id`, `client_order_id`, positive `started_ms`, and `reason`;
    /// 2. Exact row `(write_id, instance_id, owner, epoch, client_order_id)` exists in SQLite AND
    ///    its persisted `started_ms` matches `proof.started_ms` (defeating OS PID reuse & timeline forgery);
    /// 3. OS-level liveness check confirms `row.pid` is NOT alive (NEVER clears a live process's lock!);
    /// 4. Valid `ExternalHardIsolationProof` whose `external_fencing_token` is STRICTLY GREATER than
    ///    BOTH persisted `writer_lease.external_fence_token` AND `row.lease_external_fence_token`
    ///    (rejecting stale/replayed/forged tokens), naming `proof.instance_id`;
    /// 5. Strictly fresh per-order `ReconciledOrderOutcome` (`evidence_ts_ms >= row.started_ms`,
    ///    `evidence_ts_ms <= now_ms`, and within `MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS`);
    /// 6. Atomically advances `writer_lease.external_fence_token` (single-use monotonic burn),
    ///    records the reconciled outcome in `submitted_write_ops` & `cutover_audit`, and deletes the
    ///    orphaned `inflight_write_leases` row.
    pub fn release_reconciled_inflight_write(
        &mut self,
        proof: &InflightWriteReconcileProof,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        if self.fault_hook.should_fail_commit() {
            return Err(CoreError::Storage("injected_cutover_db_failure".into()));
        }
        if proof.write_id.trim().is_empty()
            || proof.instance_id.trim().is_empty()
            || proof.client_order_id.trim().is_empty()
            || proof.reason.trim().is_empty()
            || proof.owner == WriterOwner::None
            || proof.epoch == 0
            || proof.started_ms <= 0
        {
            return Err(CoreError::InvariantViolation(
                "INFLIGHT_RELEASE_REJECTED: missing write_id, instance_id, owner, epoch, client_order_id, started_ms, or audit reason"
                    .into(),
            ));
        }

        self.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("release inflight tx: {e}")))?;

            let (cur_owner_s, cur_ep_i64, cur_holder_s, cur_ext_tok_i64): (
                String,
                i64,
                String,
                i64,
            ) = tx
                .query_row(
                    "SELECT owner, epoch, holder_instance_id, external_fence_token FROM writer_lease WHERE id = 1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .map_err(|e| CoreError::Storage(format!("read lease for inflight release: {e}")))?;
            let cur_owner = WriterOwner::from_str_opt(&cur_owner_s).unwrap_or(WriterOwner::None);
            let cur_epoch = cur_ep_i64.max(0) as u64;
            let cur_ext_tok = cur_ext_tok_i64.max(0) as u64;

            let row_opt: Option<(i64, i64, String, i64)> = tx
                .query_row(
                    "SELECT pid, started_ms, op_key, lease_external_fence_token FROM inflight_write_leases
                     WHERE write_id = ?1 AND instance_id = ?2 AND owner = ?3 AND epoch = ?4 AND client_order_id = ?5",
                    params![
                        &proof.write_id,
                        &proof.instance_id,
                        proof.owner.as_str(),
                        proof.epoch as i64,
                        &proof.client_order_id
                    ],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()
                .map_err(|e| CoreError::Storage(format!("lookup inflight write: {e}")))?;

            let Some((pid_i64, row_started_ms, row_op_key, row_ext_tok_i64)) = row_opt else {
                return Err(CoreError::InvariantViolation(format!(
                    "INFLIGHT_RELEASE_REJECTED: no matching inflight write row for (write_id={}, instance_id={}, owner={:?}, epoch={}, cid={})",
                    proof.write_id, proof.instance_id, proof.owner, proof.epoch, proof.client_order_id
                )));
            };

            // 1. OS liveness check FIRST: NEVER allow clearing a still-running process's lock!
            let pid = pid_i64.max(0) as u32;
            if is_process_alive(pid) {
                return Err(CoreError::InvariantViolation(format!(
                    "INFLIGHT_RELEASE_REJECTED: process pid={pid} holding write_id={} (instance={}) is STILL ALIVE",
                    proof.write_id, proof.instance_id
                )));
            }

            // 2. Strict persisted `started_ms`, epoch/holder, monotonic `external_fence_token`,
            //    per-ID self/liveness isolation checks, and fresh per-order reconciliation
            //    evidence verification inside the SAME tx!
            let mut reasons = Vec::new();
            if proof.instance_id == self.fence.instance_id() {
                reasons.push("cannot_self_isolate_running_instance".into());
            }
            for sid in &proof.isolation_proof.stopped_instance_ids {
                if sid == self.fence.instance_id() {
                    reasons.push("cannot_self_isolate_running_instance".into());
                }
                if let Some(spid) = parse_instance_pid(sid) {
                    if is_process_alive(spid) {
                        reasons.push(format!("isolated_instance_still_alive:{sid}"));
                    }
                }
            }
            let min_exclusive_token = cur_ext_tok.max(row_ext_tok_i64.max(0) as u64);
            proof.isolation_proof.validate_common(
                proof.owner,
                min_exclusive_token,
                false,
                &mut reasons,
            );
            if !proof
                .isolation_proof
                .stopped_instance_ids
                .iter()
                .any(|id| id == &proof.instance_id)
            {
                reasons.push(format!(
                    "isolation_proof_does_not_cover_instance_id:{}",
                    proof.instance_id
                ));
            }
            if proof.epoch > cur_epoch {
                reasons.push(format!(
                    "inflight_epoch_exceeds_current_lease:row_epoch={}:lease_epoch={cur_epoch}",
                    proof.epoch
                ));
            }
            if proof.epoch == cur_epoch
                && (proof.owner != cur_owner
                    || (!cur_holder_s.trim().is_empty()
                        && cur_holder_s.strip_prefix("__REVOKED__:").unwrap_or(&cur_holder_s)
                            != proof.instance_id))
            {
                reasons.push(format!(
                    "inflight_lease_holder_mismatch:row=({:?},{}) lease=({cur_owner:?},{cur_holder_s})",
                    proof.owner, proof.instance_id
                ));
            }
            if row_started_ms != proof.started_ms {
                reasons.push(format!(
                    "inflight_started_ms_mismatch:persisted={row_started_ms}:provided={}",
                    proof.started_ms
                ));
            }
            if now_ms < row_started_ms {
                reasons.push(format!(
                    "inflight_release_now_predates_started_ms:now_ms={now_ms}:started_ms={row_started_ms}"
                ));
            }
            let evidence_ts_ms = match proof.order_outcome.validate_fresh(row_started_ms, now_ms) {
                Ok(ts) => ts,
                Err(e) => {
                    reasons.push(e);
                    0
                }
            };
            if matches!(
                proof.order_outcome,
                ReconciledOrderOutcome::ConfirmedLive { .. }
            ) {
                reasons.push("inflight_release_requires_terminal_or_not_found_outcome".into());
            }
            if !reasons.is_empty() {
                return Err(CoreError::InvariantViolation(format!(
                    "INFLIGHT_RELEASE_REJECTED: {}",
                    reasons.join("; ")
                )));
            }

            let removed = tx
                .execute(
                    "DELETE FROM inflight_write_leases
                     WHERE write_id = ?1 AND instance_id = ?2 AND owner = ?3 AND epoch = ?4 AND client_order_id = ?5 AND started_ms = ?6",
                    params![
                        &proof.write_id,
                        &proof.instance_id,
                        proof.owner.as_str(),
                        proof.epoch as i64,
                        &proof.client_order_id,
                        row_started_ms
                    ],
                )
                .map_err(|e| CoreError::Storage(format!("delete verified inflight write: {e}")))?;

            let outcome_label = proof.order_outcome.audit_label();
            tx.execute(
                "UPDATE submitted_write_ops SET completed_ms = ?1, outcome = ?2
                 WHERE write_id = ?3 AND instance_id = ?4",
                params![now_ms, &outcome_label, &proof.write_id, &proof.instance_id],
            )
            .map_err(|e| CoreError::Storage(format!("update submitted_write_ops reconcile: {e}")))?;

            let sub_meta: Option<(String, Option<String>)> = tx
                .query_row(
                    "SELECT symbol, exchange_order_id FROM submitted_write_ops WHERE write_id = ?1 AND instance_id = ?2",
                    params![&proof.write_id, &proof.instance_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            let (sub_sym, sub_oid) = sub_meta.unwrap_or_else(|| (String::new(), None));

            // The crash path has no completion timestamp. The isolation time bounds
            // the final possible send. A terminal assertion alone cannot clear a place.
            if let Some(key) = row_op_key
                .strip_prefix("place:")
                .or_else(|| row_op_key.strip_prefix("protective_reduce:"))
            {
                let (venue, _) = key
                    .split_once(':')
                    .ok_or_else(|| CoreError::InvariantViolation("bad place key".into()))?;
                tx.execute(
                    "INSERT INTO pending_uncertain_writes
                     (write_id,instance_id,owner,epoch,venue,client_order_id,op_key,op_kind,reason,started_ms,last_possible_write_ms,lease_external_fence_token,symbol,exchange_order_id)
                     VALUES(?1,?2,?3,?4,?5,?6,?7,'place','orphaned submission',?8,?9,?10,?11,?12)",
                    params![
                        proof.write_id,
                        proof.instance_id,
                        proof.owner.as_str(),
                        proof.epoch as i64,
                        venue,
                        proof.client_order_id,
                        row_op_key,
                        row_started_ms,
                        now_ms,
                        proof.isolation_proof.external_fencing_token as i64,
                        sub_sym,
                        sub_oid
                    ],
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            } else if let Some(key) = row_op_key.strip_prefix("cancel:") {
                let (venue, _) = key
                    .split_once(':')
                    .ok_or_else(|| CoreError::InvariantViolation("bad cancel key".into()))?;
                tx.execute(
                    "UPDATE cancel_attempt_state SET state='CONFIRMED_TERMINAL',terminal_detail=?1
                     WHERE owner=?2 AND epoch=?3 AND venue=?4 AND client_order_id=?5",
                    params![
                        outcome_label,
                        proof.owner.as_str(),
                        proof.epoch as i64,
                        venue,
                        proof.client_order_id
                    ],
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
                tx.execute(
                    "UPDATE writer_lease SET last_confirmed_write_ts_ms=MAX(last_confirmed_write_ts_ms,?1) WHERE id=1",
                    [now_ms],
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            }

            // Permanently revoke the crashed instance and all isolated IDs!
            for rev_id in std::iter::once(proof.instance_id.as_str()).chain(
                proof
                    .isolation_proof
                    .stopped_instance_ids
                    .iter()
                    .map(String::as_str),
            ) {
                if !rev_id.trim().is_empty() {
                    tx.execute(
                        "INSERT OR IGNORE INTO revoked_instances (instance_id, owner, epoch, external_fence_token, revoked_ms, reason)
                         VALUES (?1, ?2, ?3, ?4, ?5, 'inflight_write_reconciled')",
                        params![
                            rev_id,
                            proof.owner.as_str(),
                            proof.epoch as i64,
                            proof.isolation_proof.external_fencing_token as i64,
                            now_ms
                        ],
                    )
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                }
            }

            // Burn the verified monotonic external_fencing_token and advance holder_generation
            // so neither the token nor the crashed instance can ever be replayed!
            let token_updated = tx
                .execute(
                    "UPDATE writer_lease
                     SET external_fence_token = ?1,
                         holder_generation = holder_generation + 1,
                         holder_instance_id = CASE
                             WHEN holder_instance_id = ?3 THEN '__REVOKED__:' || ?3
                             ELSE holder_instance_id
                         END
                     WHERE id = 1 AND external_fence_token = ?2 AND external_fence_token < ?1",
                    params![
                        proof.isolation_proof.external_fencing_token as i64,
                        cur_ext_tok as i64,
                        &proof.instance_id
                    ],
                )
                .map_err(|e| CoreError::Storage(format!("advance external_fence_token: {e}")))?;
            if token_updated != 1 {
                return Err(CoreError::InvariantViolation(
                    "INFLIGHT_RELEASE_REJECTED: concurrent external_fence_token CAS failure".into(),
                ));
            }

            tx.execute(
                "INSERT INTO cutover_audit (from_owner, to_owner, epoch, outcome, detail, ts_ms)
                 VALUES (?1, ?2, ?3, 'INFLIGHT_WRITE_RECONCILED', ?4, ?5)",
                params![
                    cur_owner_s,
                    cur_owner_s,
                    cur_ep_i64,
                    format!(
                        "write_id={} instance={} cid={} op_key={} started_ms={} evidence_ts_ms={} ext_token={} outcome={} receipt={} reason={}",
                        proof.write_id,
                        proof.instance_id,
                        proof.client_order_id,
                        row_op_key,
                        row_started_ms,
                        evidence_ts_ms,
                        proof.isolation_proof.external_fencing_token,
                        outcome_label,
                        proof.isolation_proof.revocation_receipt_id,
                        proof.reason
                    ),
                    now_ms
                ],
            )
            .map_err(|e| CoreError::Storage(e.to_string()))?;

            tx.commit()
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            Ok(removed == 1)
        })
    }

    /// Resolve ONE persisted `pending_uncertain_writes` barrier ONLY after verifying ALL of the
    /// following inside a single atomic SQLite `BEGIN IMMEDIATE` transaction:
    /// 1. Exact matching row `(write_id, instance_id, owner, epoch, venue, client_order_id, op_key,
    ///    last_possible_write_ms)` exists in `pending_uncertain_writes`;
    /// 2. Valid `ExternalHardIsolationProof` with strictly monotonic `external_fencing_token` >
    ///    `max(writer_lease.external_fence_token, row.lease_external_fence_token)`, naming `instance_id`;
    /// 3. Fresh post-write account snapshot(s) covering `venue`, every snapshot taken AT OR AFTER
    ///    `row.last_possible_write_ms` (and within `MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS`), with
    ///    non-empty `account_id`, cross-consistent with `proof.order_outcome`;
    /// 4. Fresh `order_outcome` AND fresh `fills_verified_ts_ms` both `> row.last_possible_write_ms`
    ///    and within `MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS`, with non-empty `fills_cursor_evidence`;
    /// 5. Atomically deletes the barrier, updates `submitted_write_ops`, burns `external_fence_token`,
    ///    and advances `writer_lease.last_confirmed_write_ts_ms` so pre-write snapshots can never be reused!
    pub fn resolve_uncertain_write(
        &mut self,
        proof: &UncertainWriteReconcileProof,
        now_ms: i64,
    ) -> Result<bool, CoreError> {
        if self.fault_hook.should_fail_commit() {
            return Err(CoreError::Storage("injected_cutover_db_failure".into()));
        }
        if !is_canonical_id(&proof.write_id)
            || !is_canonical_id(&proof.instance_id)
            || !is_canonical_id(&proof.client_order_id)
            || !is_canonical_id(&proof.op_key)
            || !is_canonical_id(&proof.fills_cursor_evidence)
            || proof.reason.trim().is_empty()
            || proof.owner == WriterOwner::None
            || proof.epoch == 0
            || proof.last_possible_write_ms <= 0
        {
            return Err(CoreError::InvariantViolation(
                "UNCERTAIN_RESOLVE_REJECTED: missing or non-canonical write/order/fills/audit metadata"
                    .into(),
            ));
        }

        self.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("resolve uncertain tx: {e}")))?;

            let (cur_owner_s, cur_ep_i64, cur_ext_tok_i64): (String, i64, i64) = tx
                .query_row(
                    "SELECT owner, epoch, external_fence_token FROM writer_lease WHERE id = 1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(|e| CoreError::Storage(format!("read lease for uncertain resolve: {e}")))?;
            let cur_ext_tok = cur_ext_tok_i64.max(0) as u64;

            let row_opt: Option<(i64, i64, String, Option<String>)> = tx
                .query_row(
                    "SELECT last_possible_write_ms, lease_external_fence_token, op_kind, exchange_order_id
                     FROM pending_uncertain_writes
                     WHERE write_id = ?1 AND instance_id = ?2 AND owner = ?3 AND epoch = ?4
                       AND venue = ?5 AND client_order_id = ?6 AND op_key = ?7",
                    params![
                        &proof.write_id,
                        &proof.instance_id,
                        proof.owner.as_str(),
                        proof.epoch as i64,
                        proof.venue.as_str(),
                        &proof.client_order_id,
                        &proof.op_key
                    ],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()
                .map_err(|e| CoreError::Storage(format!("lookup pending_uncertain_writes: {e}")))?;

            let Some((row_lpw_ms, row_ext_tok_i64, row_op_kind, row_oid)) = row_opt else {
                return Err(CoreError::InvariantViolation(format!(
                    "UNCERTAIN_RESOLVE_REJECTED: no matching pending_uncertain_writes row for (write_id={}, instance_id={}, owner={:?}, epoch={}, venue={}, cid={}, op_key={})",
                    proof.write_id, proof.instance_id, proof.owner, proof.epoch, proof.venue, proof.client_order_id, proof.op_key
                )));
            };

            let mut reasons = Vec::new();
            if proof.instance_id == self.fence.instance_id() {
                reasons.push("cannot_self_isolate_running_instance".into());
            }
            // P1-2: Verify OS liveness of the original uncertain-write holder (and any `inst:<pid>:`
            // listed in `stopped_instance_ids`) — a still-running holder MUST NEVER be resolved away!
            if parse_instance_pid(&proof.instance_id)
                .map(is_process_alive)
                .unwrap_or(true)
            {
                reasons.push(format!(
                    "uncertain_write_holder_still_alive:{}",
                    proof.instance_id
                ));
            }
            for sid in &proof.isolation_proof.stopped_instance_ids {
                if let Some(spid) = parse_instance_pid(sid) {
                    if is_process_alive(spid) {
                        reasons.push(format!("isolated_instance_still_alive:{sid}"));
                    }
                }
            }

            let (account, sub_oid): (Option<String>, Option<String>) = tx
                .query_row(
                    "SELECT account_id, exchange_order_id FROM submitted_write_ops WHERE write_id=?1 AND instance_id=?2",
                    params![proof.write_id, proof.instance_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            if account.as_deref().map_or(true, |a| !is_canonical_id(a)) {
                reasons.push("missing_or_non_canonical_original_account".into());
            }
            let known_oid: Option<String> = row_oid
                .or(sub_oid)
                .filter(|s| is_canonical_id(s) && !s.starts_with("cid:"));

            if cur_owner_s != proof.owner.as_str() || cur_ep_i64 != proof.epoch as i64 {
                reasons.push("wrong_current_lease".into());
            }
            if row_lpw_ms != proof.last_possible_write_ms {
                reasons.push(format!(
                    "last_possible_write_ms_mismatch:persisted={row_lpw_ms}:provided={}",
                    proof.last_possible_write_ms
                ));
            }
            if now_ms < row_lpw_ms {
                reasons.push(format!(
                    "resolve_now_predates_last_possible_write_ms:now_ms={now_ms}:lpw={row_lpw_ms}"
                ));
            }
            let min_exclusive_token = cur_ext_tok.max(row_ext_tok_i64.max(0) as u64);
            proof.isolation_proof.validate_common(
                proof.owner,
                min_exclusive_token,
                false,
                &mut reasons,
            );
            if !proof
                .isolation_proof
                .stopped_instance_ids
                .iter()
                .any(|id| id == &proof.instance_id)
            {
                reasons.push(format!(
                    "isolation_proof_does_not_cover_instance_id:{}",
                    proof.instance_id
                ));
            }

            if proof.fills_verified_ts_ms <= row_lpw_ms {
                reasons.push(format!(
                    "fills_evidence_predates_last_possible_write:fills_ts={}:lpw={row_lpw_ms}",
                    proof.fills_verified_ts_ms
                ));
            } else if proof.fills_verified_ts_ms > now_ms {
                reasons.push(format!(
                    "fills_evidence_future_ts:fills_ts={}:now_ms={now_ms}",
                    proof.fills_verified_ts_ms
                ));
            } else if now_ms.saturating_sub(proof.fills_verified_ts_ms)
                > MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS
            {
                reasons.push(format!(
                    "fills_evidence_stale:age_ms={}",
                    now_ms.saturating_sub(proof.fills_verified_ts_ms)
                ));
            }

            let evidence_ts_ms =
                match proof.order_outcome.validate_fresh(row_lpw_ms.saturating_add(1), now_ms) {
                    Ok(ts) => ts,
                    Err(e) => {
                        reasons.push(e);
                        0
                    }
                };
            // P0-1: Validate canonical receipt/order IDs inside order_outcome & consistency with known_oid!
            match &proof.order_outcome {
                ReconciledOrderOutcome::Terminal {
                    exchange_receipt_id,
                    ..
                } => {
                    if !is_canonical_id(exchange_receipt_id)
                        || exchange_receipt_id.starts_with("cid:")
                    {
                        reasons.push(format!(
                            "non_canonical_terminal_receipt_id:{exchange_receipt_id}"
                        ));
                    }
                    if let Some(ref koid) = known_oid {
                        if koid != exchange_receipt_id {
                            reasons.push(format!(
                                "terminal_receipt_oid_mismatch:known={koid}:provided={exchange_receipt_id}"
                            ));
                        }
                    }
                }
                ReconciledOrderOutcome::ConfirmedLive {
                    exchange_order_id, ..
                } => {
                    if !is_canonical_id(exchange_order_id)
                        || exchange_order_id.starts_with("cid:")
                    {
                        reasons.push(format!(
                            "non_canonical_confirmed_live_oid:{exchange_order_id}"
                        ));
                    }
                    if let Some(ref koid) = known_oid {
                        if koid != exchange_order_id {
                            reasons.push(format!(
                                "confirmed_live_oid_mismatch:known={koid}:provided={exchange_order_id}"
                            ));
                        }
                    }
                }
                ReconciledOrderOutcome::VerifiedNotFoundDualSource { query_evidence, .. } => {
                    if query_evidence.trim().is_empty()
                        || query_evidence.chars().any(char::is_control)
                    {
                        reasons.push("non_canonical_not_found_query_evidence".into());
                    }
                }
            }

            if proof.post_write_snapshots.is_empty() {
                reasons.push("missing_post_write_account_snapshots".into());
            }
            let mut venue_snap: Option<&AccountSnapshot> = None;
            let mut max_snap_ts = row_lpw_ms;
            for snap in &proof.post_write_snapshots {
                if snap.account_id.as_deref().map_or(true, |a| !is_canonical_id(a)) {
                    reasons.push(format!(
                        "post_write_snapshot_missing_or_non_canonical_account_id:{}",
                        snap.venue
                    ));
                }
                if snap.ts_ms <= row_lpw_ms {
                    reasons.push(format!(
                        "post_write_snapshot_predates_last_possible_write:{}:snap_ts={}:lpw={row_lpw_ms}",
                        snap.venue, snap.ts_ms
                    ));
                } else if snap.ts_ms > now_ms {
                    reasons.push(format!(
                        "post_write_snapshot_future_ts:{}:snap_ts={}:now_ms={now_ms}",
                        snap.venue, snap.ts_ms
                    ));
                } else if now_ms.saturating_sub(snap.ts_ms)
                    > MAX_INFLIGHT_RECONCILE_EVIDENCE_AGE_MS
                {
                    reasons.push(format!(
                        "post_write_snapshot_stale:{}:age_ms={}",
                        snap.venue,
                        now_ms.saturating_sub(snap.ts_ms)
                    ));
                }

                // P0-1: Validate EVERY open order in EVERY post-write snapshot for canonical OID,
                // canonical CID, canonical symbol, and zero duplicate OID/CID (including trimmed!).
                let mut seen_oids: FxHashSet<String> = FxHashSet::default();
                let mut seen_cids: FxHashSet<String> = FxHashSet::default();
                for o in &snap.open_orders {
                    if !is_canonical_id(&o.exchange_order_id)
                        || o.exchange_order_id.starts_with("cid:")
                    {
                        reasons.push(format!(
                            "non_canonical_open_order_oid:{}:{}",
                            snap.venue, o.exchange_order_id
                        ));
                    } else if !seen_oids.insert(o.exchange_order_id.clone()) {
                        reasons.push(format!(
                            "duplicate_open_order_oid:{}:{}",
                            snap.venue, o.exchange_order_id
                        ));
                    }
                    if !is_canonical_id(&o.symbol) {
                        reasons.push(format!(
                            "non_canonical_open_order_symbol:{}:{}",
                            snap.venue, o.symbol
                        ));
                    }
                    match o.client_order_id.as_deref() {
                        Some(cid) if is_canonical_id(cid) => {
                            if !seen_cids.insert(cid.to_string()) {
                                reasons.push(format!(
                                    "duplicate_open_order_cid:{}:{}",
                                    snap.venue, cid
                                ));
                            }
                        }
                        other => {
                            reasons.push(format!(
                                "non_canonical_or_missing_open_order_cid:{}:{:?}",
                                snap.venue, other
                            ));
                        }
                    }
                }

                max_snap_ts = max_snap_ts.max(snap.ts_ms);
                if snap.venue == proof.venue {
                    if venue_snap.is_some() || snap.account_id != account {
                        reasons.push("duplicate_or_wrong_target_account".into());
                    }
                    if snap.ts_ms < evidence_ts_ms || proof.fills_verified_ts_ms < snap.ts_ms {
                        reasons.push("incomplete_order_snapshot_fill_coverage".into());
                    }
                    venue_snap = Some(snap);
                }
            }

            // P0-1: Bidirectional CID & OID conflict detection against live open orders!
            let cid_conflicts_open = |open_cid: Option<&str>, target_cid: &str| {
                open_cid.is_some_and(|c| c == target_cid || c.trim() == target_cid.trim())
            };
            let oid_conflicts_open = |open_oid: &str, target_oid: &str| {
                open_oid == target_oid || open_oid.trim() == target_oid.trim()
            };

            match venue_snap {
                None => {
                    reasons.push(format!(
                        "post_write_snapshots_missing_target_venue:{}",
                        proof.venue
                    ));
                }
                Some(snap) => match &proof.order_outcome {
                    ReconciledOrderOutcome::Terminal {
                        exchange_receipt_id,
                        ..
                    } => {
                        if snap.open_orders.iter().any(|o| {
                            cid_conflicts_open(o.client_order_id.as_deref(), &proof.client_order_id)
                                || oid_conflicts_open(&o.exchange_order_id, exchange_receipt_id)
                                || known_oid
                                    .as_deref()
                                    .is_some_and(|k| oid_conflicts_open(&o.exchange_order_id, k))
                        }) {
                            reasons.push(format!(
                                "uncertain_order_still_open_in_post_write_snapshot:{}:{}",
                                proof.venue, proof.client_order_id
                            ));
                        }
                    }
                    ReconciledOrderOutcome::VerifiedNotFoundDualSource { .. } => {
                        if snap.open_orders.iter().any(|o| {
                            cid_conflicts_open(o.client_order_id.as_deref(), &proof.client_order_id)
                                || known_oid
                                    .as_deref()
                                    .is_some_and(|k| oid_conflicts_open(&o.exchange_order_id, k))
                        }) {
                            reasons.push(format!(
                                "uncertain_order_still_open_in_post_write_snapshot:{}:{}",
                                proof.venue, proof.client_order_id
                            ));
                        }
                    }
                    ReconciledOrderOutcome::ConfirmedLive {
                        exchange_order_id, ..
                    } => {
                        let mut exact_matches = 0usize;
                        let mut conflicting_rows = 0usize;
                        for o in &snap.open_orders {
                            let same_oid = oid_conflicts_open(&o.exchange_order_id, exchange_order_id)
                                || known_oid
                                    .as_deref()
                                    .is_some_and(|k| oid_conflicts_open(&o.exchange_order_id, k));
                            let same_cid = cid_conflicts_open(
                                o.client_order_id.as_deref(),
                                &proof.client_order_id,
                            );
                            if o.exchange_order_id == *exchange_order_id
                                && o.client_order_id.as_deref()
                                    == Some(proof.client_order_id.as_str())
                            {
                                exact_matches += 1;
                            } else if same_oid || same_cid {
                                conflicting_rows += 1;
                            }
                        }
                        if exact_matches != 1 || conflicting_rows > 0 {
                            reasons.push(format!(
                                "confirmed_live_order_not_present_or_conflicting_in_post_write_snapshot:{}:{}:exact={exact_matches}:conflicts={conflicting_rows}",
                                proof.venue, exchange_order_id
                            ));
                        }
                    }
                },
            }

            if !reasons.is_empty() {
                return Err(CoreError::InvariantViolation(format!(
                    "UNCERTAIN_RESOLVE_REJECTED: {}",
                    reasons.join("; ")
                )));
            }

            let removed = tx
                .execute(
                    "DELETE FROM pending_uncertain_writes
                     WHERE write_id = ?1 AND instance_id = ?2 AND owner = ?3 AND epoch = ?4
                       AND venue = ?5 AND client_order_id = ?6 AND op_key = ?7 AND last_possible_write_ms = ?8",
                    params![
                        &proof.write_id,
                        &proof.instance_id,
                        proof.owner.as_str(),
                        proof.epoch as i64,
                        proof.venue.as_str(),
                        &proof.client_order_id,
                        &proof.op_key,
                        row_lpw_ms
                    ],
                )
                .map_err(|e| CoreError::Storage(format!("delete resolved uncertain write: {e}")))?;

            let outcome_label = proof.order_outcome.audit_label();
            tx.execute(
                "UPDATE submitted_write_ops SET completed_ms = ?1, outcome = ?2
                 WHERE write_id = ?3 AND instance_id = ?4",
                params![now_ms, &outcome_label, &proof.write_id, &proof.instance_id],
            )
            .map_err(|e| CoreError::Storage(format!("update submitted_write_ops uncertain: {e}")))?;

            if row_op_kind == "cancel" {
                let latest: bool = tx
                    .query_row(
                        "SELECT 'cancel:'||venue||':'||client_order_id||':try:'||attempt_seq=?1
                         FROM cancel_attempt_state WHERE owner=?2 AND epoch=?3 AND venue=?4 AND client_order_id=?5",
                        params![
                            proof.op_key,
                            proof.owner.as_str(),
                            proof.epoch as i64,
                            proof.venue.as_str(),
                            proof.client_order_id
                        ],
                        |r| r.get(0),
                    )
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                if latest {
                    if matches!(proof.order_outcome, ReconciledOrderOutcome::Terminal { .. }) {
                        tx.execute(
                            "UPDATE cancel_attempt_state SET state = 'CONFIRMED_TERMINAL', terminal_detail = ?1
                             WHERE owner = ?2 AND epoch = ?3 AND venue = ?4 AND client_order_id = ?5",
                            params![
                                &outcome_label,
                                proof.owner.as_str(),
                                proof.epoch as i64,
                                proof.venue.as_str(),
                                &proof.client_order_id
                            ],
                        )
                        .map_err(|e| CoreError::Storage(e.to_string()))?;
                    } else if matches!(
                        proof.order_outcome,
                        ReconciledOrderOutcome::ConfirmedLive { .. }
                    ) {
                        tx.execute(
                            "UPDATE cancel_attempt_state
                             SET live_confirmed_for_attempt = attempt_seq, live_confirmed_ts_ms = ?1
                             WHERE owner = ?2 AND epoch = ?3 AND venue = ?4 AND client_order_id = ?5",
                            params![
                                evidence_ts_ms,
                                proof.owner.as_str(),
                                proof.epoch as i64,
                                proof.venue.as_str(),
                                &proof.client_order_id
                            ],
                        )
                        .map_err(|e| CoreError::Storage(e.to_string()))?;
                    }
                }
            }

            // P1-2: Permanently revoke `proof.instance_id` and all isolated instance IDs, latch
            // `cancel_only = 1`, mark `holder_instance_id` revoked, and advance `holder_generation`
            // so the resolved old instance can NEVER regain write authority!
            for rev_id in std::iter::once(proof.instance_id.as_str()).chain(
                proof
                    .isolation_proof
                    .stopped_instance_ids
                    .iter()
                    .map(String::as_str),
            ) {
                if !rev_id.trim().is_empty() {
                    tx.execute(
                        "INSERT OR IGNORE INTO revoked_instances (instance_id, owner, epoch, external_fence_token, revoked_ms, reason)
                         VALUES (?1, ?2, ?3, ?4, ?5, 'uncertain_write_resolved')",
                        params![
                            rev_id,
                            proof.owner.as_str(),
                            proof.epoch as i64,
                            proof.isolation_proof.external_fencing_token as i64,
                            now_ms
                        ],
                    )
                    .map_err(|e| CoreError::Storage(e.to_string()))?;
                }
            }
            let tok_updated = tx
                .execute(
                    "UPDATE writer_lease
                     SET external_fence_token = ?1,
                         last_confirmed_write_ts_ms = MAX(last_confirmed_write_ts_ms, ?2),
                         cancel_only = 1,
                         holder_generation = holder_generation + 1,
                         holder_instance_id = CASE
                             WHEN holder_instance_id = ?4 THEN '__REVOKED__:' || ?4
                             ELSE holder_instance_id
                         END
                     WHERE id = 1 AND external_fence_token = ?3 AND external_fence_token < ?1",
                    params![
                        proof.isolation_proof.external_fencing_token as i64,
                        max_snap_ts.max(proof.fills_verified_ts_ms),
                        cur_ext_tok as i64,
                        &proof.instance_id
                    ],
                )
                .map_err(|e| CoreError::Storage(format!("advance token on uncertain resolve: {e}")))?;
            if tok_updated != 1 {
                return Err(CoreError::InvariantViolation(
                    "UNCERTAIN_RESOLVE_REJECTED: concurrent external_fence_token CAS failure".into(),
                ));
            }

            tx.execute(
                "INSERT INTO cutover_audit (from_owner, to_owner, epoch, outcome, detail, ts_ms)
                 VALUES (?1, ?2, ?3, 'UNCERTAIN_WRITE_RECONCILED', ?4, ?5)",
                params![
                    cur_owner_s,
                    cur_owner_s,
                    cur_ep_i64,
                    format!(
                        "write_id={} instance={} venue={} cid={} op_key={} lpw={} ev_ts={} fills_ts={} fills_cur={} ext_token={} outcome={} receipt={} reason={}",
                        proof.write_id,
                        proof.instance_id,
                        proof.venue,
                        proof.client_order_id,
                        proof.op_key,
                        row_lpw_ms,
                        evidence_ts_ms,
                        proof.fills_verified_ts_ms,
                        proof.fills_cursor_evidence,
                        proof.isolation_proof.external_fencing_token,
                        outcome_label,
                        proof.isolation_proof.revocation_receipt_id,
                        proof.reason
                    ),
                    now_ms
                ],
            )
            .map_err(|e| CoreError::Storage(e.to_string()))?;

            tx.commit()
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            Ok(removed == 1)
        })
    }

    /// Compute authoritative net signed positions directly from recovered `engine.oms.positions()`.
    fn oms_net_positions(engine: &TradingEngine) -> FxHashMap<(Venue, String), SignedQty> {
        let mut map: FxHashMap<(Venue, String), SignedQty> = FxHashMap::default();
        for pos in engine.oms.positions().values() {
            if pos.long_qty.is_positive() {
                let entry = map
                    .entry((pos.long_venue, pos.symbol.clone()))
                    .or_insert(SignedQty::ZERO);
                *entry = *entry + pos.long_qty.to_signed();
            }
            if pos.short_qty.is_positive() {
                let entry = map
                    .entry((pos.short_venue, pos.symbol.clone()))
                    .or_insert(SignedQty::ZERO);
                *entry = *entry - pos.short_qty.to_signed();
            }
        }
        map.retain(|_, q| !q.is_zero());
        map
    }

    /// Common verification binding the COMPLETE venue union (configured venues + registered gateways
    /// + live snapshots + recovered OMS positions/orders + handover manifests + expected venue
    /// accounts) AND exact account identities against live venue snapshots & watermarks.
    #[allow(clippy::too_many_arguments)]
    fn verify_engine_against_snapshots(
        &self,
        engine: &TradingEngine,
        live_snapshots: &[AccountSnapshot],
        required_venues: &[Venue],
        expected_venue_accounts: &[(Venue, String)],
        max_snapshot_age_ms: i64,
        expected_handover_positions: Option<&[(Venue, String, SignedQty)]>,
        handover_orders: Option<&[HandoverOrderEntry]>,
        now_ms: i64,
        reasons: &mut Vec<String>,
    ) {
        // 1. Core OMS & Ledger health
        if engine.oms.has_hard_reconcile_locks() {
            reasons.push(format!(
                "core_has_hard_reconcile_locks:{:?}",
                engine.oms.reconcile_locks().keys().collect::<Vec<_>>()
            ));
        }
        if engine.oms.has_incomplete_terminal_order_fees() {
            reasons.push("core_has_incomplete_terminal_order_fees".into());
        }
        if engine.ledger.pending_count() > 0 {
            reasons.push(format!(
                "core_has_unresolved_pending_trades:{}",
                engine.ledger.pending_count()
            ));
        }
        if engine.risk.is_halted() {
            reasons.push(format!(
                "core_stop_loss_latched:{:?}",
                engine.risk.latch_reason()
            ));
        }

        // 2. Active OMS orders must have real exchange_order_ids and zero uncertain status
        let mut oms_active_oids: FxHashSet<(Venue, String)> = FxHashSet::default();
        for ord in engine.oms.active_orders() {
            if ord.status.is_uncertain() || ord.is_receiptless() {
                reasons.push(format!(
                    "core_oms_uncertain_or_receiptless_order:{}:{}:{:?}",
                    ord.venue, ord.client_order_id, ord.status
                ));
            } else if let Some(ref oid) = ord.exchange_order_id {
                oms_active_oids.insert((ord.venue, oid.clone()));
            }
        }

        // 3. Handover orders manifest (when provided on forward cutover) must bind 1:1 to OMS active orders
        let mut handed_open_oids: Option<FxHashSet<(Venue, String)>> = None;
        if let Some(orders) = handover_orders {
            let mut set = FxHashSet::default();
            for ho in orders {
                if ho.status.is_active() {
                    if ho.status.is_uncertain() {
                        reasons.push(format!(
                            "uncertain_handover_order:{}:{}:{:?}",
                            ho.venue, ho.client_order_id, ho.status
                        ));
                        continue;
                    }
                    match ho.exchange_order_id.as_deref().map(str::trim) {
                        Some(oid) if !oid.is_empty() && !oid.starts_with("cid:") => {
                            if !oms_active_oids.contains(&(ho.venue, oid.to_string())) {
                                reasons.push(format!(
                                    "handover_order_missing_in_recovered_oms:{}:{}",
                                    ho.venue, oid
                                ));
                            }
                            set.insert((ho.venue, oid.to_string()));
                        }
                        _ => {
                            reasons.push(format!(
                                "receiptless_active_handover_order:{}:{}",
                                ho.venue, ho.client_order_id
                            ));
                        }
                    }
                }
            }
            handed_open_oids = Some(set);
        }

        // 4. Build COMPLETE venue union across EVERY authoritative source (never trust caller's `required_venues` alone!).
        let oms_pos = Self::oms_net_positions(engine);
        let mut all_required_venues: FxHashSet<Venue> = required_venues.iter().copied().collect();
        for &v in engine.configured_venues() {
            all_required_venues.insert(v);
        }
        for &v in engine.ems.gateways().keys() {
            all_required_venues.insert(v);
        }
        for snap in live_snapshots {
            all_required_venues.insert(snap.venue);
        }
        for &(v, _) in oms_pos.keys() {
            all_required_venues.insert(v);
        }
        for &(v, _) in &oms_active_oids {
            all_required_venues.insert(v);
        }
        for ord in engine.oms.orders().values() {
            all_required_venues.insert(ord.venue);
        }
        for v in Venue::ALL {
            if engine.ledger.watermark(v).is_some() {
                all_required_venues.insert(v);
            }
        }
        if let Some(exp) = expected_handover_positions {
            for &(v, _, q) in exp {
                if !q.is_zero() {
                    all_required_venues.insert(v);
                }
            }
        }
        if let Some(orders) = handover_orders {
            for ho in orders {
                all_required_venues.insert(ho.venue);
            }
        }

        let mut expected_accounts: FxHashMap<Venue, String> = FxHashMap::default();
        for (v, acct) in expected_venue_accounts {
            all_required_venues.insert(*v);
            let trimmed = acct.trim();
            if trimmed.is_empty() {
                reasons.push(format!("blank_expected_account_identity:{v}"));
            } else if let Some(prev) = expected_accounts.insert(*v, trimmed.to_string()) {
                if prev != trimmed {
                    reasons.push(format!(
                        "conflicting_expected_account_identity:{v}:{prev}:{trimmed}"
                    ));
                }
            }
        }

        if all_required_venues.is_empty() {
            reasons.push("empty_venue_coverage_scope".into());
        }
        if live_snapshots.is_empty() {
            reasons.push("missing_live_account_snapshots".into());
        }

        // 5. Check expected_positions vs recovered OMS positions (blocks empty OMS taking over non-empty accounts!)
        let mut exp_map: FxHashMap<(Venue, String), SignedQty> = FxHashMap::default();
        if let Some(exp) = expected_handover_positions {
            for &(v, ref sym, q) in exp {
                if !q.is_zero() {
                    exp_map.insert((v, sym.clone()), q);
                }
            }
            let mut keys: Vec<(Venue, String)> =
                exp_map.keys().chain(oms_pos.keys()).cloned().collect();
            keys.sort();
            keys.dedup();
            for (v, sym) in keys {
                let e = exp_map
                    .get(&(v, sym.clone()))
                    .copied()
                    .unwrap_or(SignedQty::ZERO);
                let o = oms_pos
                    .get(&(v, sym.clone()))
                    .copied()
                    .unwrap_or(SignedQty::ZERO);
                if e != o {
                    reasons.push(format!(
                        "recovered_oms_position_mismatch:{v}:{sym}:expected={e}:oms={o}"
                    ));
                }
            }
        }

        // 6. Check every live snapshot against recovered OMS positions, active orders, and account identity
        let mut snapshot_by_venue: FxHashMap<Venue, &AccountSnapshot> = FxHashMap::default();
        for snap in live_snapshots {
            if snapshot_by_venue.insert(snap.venue, snap).is_some() {
                reasons.push(format!("duplicate_snapshot_for_venue:{}", snap.venue));
            }
            let age = now_ms.saturating_sub(snap.ts_ms);
            if age < 0 || age > max_snapshot_age_ms {
                reasons.push(format!("stale_snapshot:{}:age_ms={age}", snap.venue));
            }
            let mut snap_open_oids: FxHashSet<String> = FxHashSet::default();
            let mut snap_open_cids: FxHashSet<String> = FxHashSet::default();
            for open in &snap.open_orders {
                if !is_canonical_id(&open.exchange_order_id)
                    || open.exchange_order_id.starts_with("cid:")
                {
                    reasons.push(format!(
                        "non_canonical_snapshot_open_order_oid:{}:{}",
                        snap.venue, open.exchange_order_id
                    ));
                } else if !snap_open_oids.insert(open.exchange_order_id.clone()) {
                    reasons.push(format!(
                        "duplicate_snapshot_open_order_oid:{}:{}",
                        snap.venue, open.exchange_order_id
                    ));
                }
                if let Some(cid) = open.client_order_id.as_deref() {
                    if !is_canonical_id(cid) {
                        reasons.push(format!(
                            "non_canonical_snapshot_open_order_cid:{}:{cid}",
                            snap.venue
                        ));
                    } else if !snap_open_cids.insert(cid.to_string()) {
                        reasons.push(format!(
                            "duplicate_snapshot_open_order_cid:{}:{cid}",
                            snap.venue
                        ));
                    }
                }
                if !oms_active_oids.contains(&(snap.venue, open.exchange_order_id.clone())) {
                    reasons.push(format!(
                        "dangling_untracked_open_order:{}:{}",
                        snap.venue, open.exchange_order_id
                    ));
                }
                if let Some(ref handed) = handed_open_oids {
                    if !handed.contains(&(snap.venue, open.exchange_order_id.clone())) {
                        reasons.push(format!(
                            "snapshot_open_order_not_in_handover_manifest:{}:{}",
                            snap.venue, open.exchange_order_id
                        ));
                    }
                }
            }
            for (ov, oid) in &oms_active_oids {
                if *ov == snap.venue && !snap_open_oids.contains(oid) {
                    reasons.push(format!("oms_active_order_missing_on_venue:{ov}:{oid}"));
                }
            }

            let mut actual_map: FxHashMap<String, SignedQty> = FxHashMap::default();
            for (sym, q) in &snap.positions {
                if !q.is_zero() {
                    actual_map.insert(sym.clone(), *q);
                }
            }
            let mut syms: Vec<String> = actual_map
                .keys()
                .cloned()
                .chain(
                    oms_pos
                        .keys()
                        .filter(|(v, _)| *v == snap.venue)
                        .map(|(_, s)| s.clone()),
                )
                .collect();
            syms.sort();
            syms.dedup();
            for sym in syms {
                let act = actual_map.get(&sym).copied().unwrap_or(SignedQty::ZERO);
                let oms_q = oms_pos
                    .get(&(snap.venue, sym.clone()))
                    .copied()
                    .unwrap_or(SignedQty::ZERO);
                if act != oms_q {
                    reasons.push(format!(
                        "position_mismatch:{}:{}:oms={oms_q}:actual={act}",
                        snap.venue, sym
                    ));
                }
            }
        }

        // 7. Verify FULL venue union: expected account identity, snapshot + account match,
        //    registered ready gateway + account match, and complete fill watermark/history!
        let mut req_sorted: Vec<Venue> = all_required_venues.into_iter().collect();
        req_sorted.sort();
        for v in req_sorted {
            let exp_acct = expected_accounts.get(&v).map(String::as_str);
            if exp_acct.is_none() {
                reasons.push(format!("missing_expected_account_identity:{v}"));
            }

            match snapshot_by_venue.get(&v) {
                None => reasons.push(format!("missing_snapshot_for_required_venue:{v}")),
                Some(snap) => {
                    let snap_acct = snap
                        .account_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    match (exp_acct, snap_acct) {
                        (_, None) => {
                            reasons.push(format!("missing_snapshot_account_identity:{v}"));
                        }
                        (Some(exp), Some(got)) if exp != got => {
                            reasons.push(format!(
                                "snapshot_account_identity_mismatch:{v}:expected={exp}:actual={got}"
                            ));
                        }
                        _ => {}
                    }
                }
            }

            match engine.ems.gateway(v) {
                None => reasons.push(format!("missing_or_unready_gateway_for_venue:{v}")),
                Some(gw) => {
                    if !gw.ready() {
                        reasons.push(format!("missing_or_unready_gateway_for_venue:{v}"));
                    }
                    let gw_acct = gw
                        .account_id()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty());
                    match (exp_acct, gw_acct.as_deref()) {
                        (_, None) => {
                            reasons.push(format!("missing_gateway_account_identity:{v}"));
                        }
                        (Some(exp), Some(got)) if exp != got => {
                            reasons.push(format!(
                                "gateway_account_identity_mismatch:{v}:expected={exp}:actual={got}"
                            ));
                        }
                        _ => {}
                    }
                }
            }

            if engine.ledger.watermark(v).is_none() {
                reasons.push(format!("missing_fill_watermark_for_venue:{v}"));
            }
            if engine.oms.storage().history_incomplete(v).unwrap_or(true) {
                reasons.push(format!("incomplete_fill_history_for_venue:{v}"));
            }
        }
    }

    /// Evaluate all forward cutover pre-flight checks deterministically against live SQLite lease,
    /// verifiable external hard-isolation proof, AND real SQLite-recovered `TradingEngine` state.
    pub fn evaluate_preflight(
        &self,
        engine: &TradingEngine,
        input: &CutoverPreflightInput,
        now_ms: i64,
    ) -> Vec<String> {
        let mut reasons = Vec::new();

        // 0. Require file-backed persistent SQLite WAL lease!
        if !self.backend.is_file_backed() {
            reasons.push("cross_process_persistent_lease_not_file_backed".into());
        }

        let cur = match self.fence.current_lease() {
            Ok(l) => l,
            Err(e) => {
                reasons.push(format!("lease_db_read_failed:{e}"));
                return reasons;
            }
        };

        // 1. Verify External Hard Isolation of legacy Rust `funding-arb-5ex` + stop-loss JSON check!
        input.external_isolation.validate_common(
            WriterOwner::Legacy,
            cur.external_fence_token,
            true,
            &mut reasons,
        );

        // 2. Zero active/crash-orphaned in-flight writes AND zero unresolved uncertain writes!
        match self.fence.inflight_write_count() {
            Ok(0) => {}
            Ok(n) => reasons.push(format!("inflight_writes_active:{n}")),
            Err(e) => reasons.push(format!("inflight_write_check_failed:{e}")),
        }
        match self.fence.uncertain_write_count() {
            Ok(0) => {}
            Ok(n) => reasons.push(format!("uncertain_writes_pending:{n}")),
            Err(e) => reasons.push(format!("uncertain_write_check_failed:{e}")),
        }
        if cur.last_confirmed_write_ts_ms > 0 {
            for snap in &input.live_snapshots {
                if snap.ts_ms < cur.last_confirmed_write_ts_ms {
                    reasons.push(format!(
                        "snapshot_predates_last_write:{}:snap_ts={}:last_write_ts={}",
                        snap.venue, snap.ts_ms, cur.last_confirmed_write_ts_ms
                    ));
                }
            }
        }

        // 3. Legacy must have stopped new risk AND released active writer lease at exact last epoch!
        if !input.legacy_drain.drain_mode_enabled {
            reasons.push("legacy_not_in_drain_mode".into());
        }
        if !input.legacy_drain.new_risk_stopped {
            reasons.push("legacy_still_allowing_new_risk".into());
        }
        if !input.legacy_drain.active_writer_released || cur.owner == WriterOwner::Legacy {
            reasons.push("legacy_writer_lease_still_active".into());
        }
        if cur.owner == WriterOwner::TradingCore {
            reasons.push("trading_core_already_active_writer".into());
        }
        if cur.owner == WriterOwner::None
            && (input.legacy_drain.last_legacy_epoch == 0
                || input.legacy_drain.last_legacy_epoch.saturating_add(1) != cur.epoch)
        {
            reasons.push(format!(
                "last_legacy_epoch_mismatch:claimed={}:expected={}",
                input.legacy_drain.last_legacy_epoch,
                cur.epoch.saturating_sub(1)
            ));
        }

        // 4. Bind COMPLETE venue union + account identities + recovered OMS/orders/watermarks to snapshots!
        self.verify_engine_against_snapshots(
            engine,
            &input.live_snapshots,
            &input.required_venues,
            &input.expected_venue_accounts,
            input.max_snapshot_age_ms,
            Some(&input.expected_positions),
            Some(&input.handover_orders),
            now_ms,
            &mut reasons,
        );

        reasons
    }

    /// Attempt atomic cutover promotion (`None/cur_epoch -> TradingCore/(cur_epoch + 1)`).
    pub fn attempt_cutover_to_core(
        &mut self,
        engine: &TradingEngine,
        input: &CutoverPreflightInput,
        now_ms: i64,
    ) -> Result<CutoverDecision, CoreError> {
        let reasons = self.evaluate_preflight(engine, input, now_ms);
        let cur = self.current_lease();
        if !reasons.is_empty() {
            let _ = self.record_audit(
                cur.owner,
                WriterOwner::TradingCore,
                cur.epoch,
                "REFUSED",
                &reasons.join("; "),
                now_ms,
            );
            return Ok(CutoverDecision::Refused { reasons });
        }

        match self.commit_transition(
            WriterOwner::None,
            cur.epoch,
            WriterOwner::TradingCore,
            input.external_isolation.external_fencing_token,
            &input.live_snapshots,
            &input.external_isolation.stopped_instance_ids,
            "PROMOTED",
            &format!(
                "cutover_preflight_passed receipt={}",
                input.external_isolation.revocation_receipt_id
            ),
            now_ms,
        ) {
            Ok(lease) => Ok(CutoverDecision::Promoted {
                new_owner: lease.owner,
                new_epoch: lease.epoch,
            }),
            Err(e) => Ok(CutoverDecision::Refused {
                reasons: vec![format!("db_commit_failed:{e}")],
            }),
        }
    }

    /// Crate-internal atomic mainnet promotion (`None/cur_epoch -> TradingCore/(cur_epoch + 1)`)
    /// callable ONLY by `cutover_migration::promote_mainnet_core_with_readiness` (P0-01 & P0-02).
    /// Commits `writer_lease`, `revoked_instances`, `cutover_audit`, `promotion_bindings`, AND
    /// `cutover_backup_bindings` in ONE single SQLite IMMEDIATE transaction.
    pub(crate) fn attempt_mainnet_cutover_to_core_atomic(
        &mut self,
        engine: &TradingEngine,
        input: &CutoverPreflightInput,
        binding: &MainnetPromotionBinding,
        backup: &CutoverBackupBinding,
        now_ms: i64,
    ) -> Result<CutoverDecision, CoreError> {
        let reasons = self.evaluate_preflight(engine, input, now_ms);
        let cur = self.current_lease();
        if !reasons.is_empty() {
            let _ = self.record_audit(
                cur.owner,
                WriterOwner::TradingCore,
                cur.epoch,
                "REFUSED",
                &reasons.join("; "),
                now_ms,
            );
            return Ok(CutoverDecision::Refused { reasons });
        }

        match self.commit_transition_with_bindings(
            WriterOwner::None,
            cur.epoch,
            WriterOwner::TradingCore,
            input.external_isolation.external_fencing_token,
            &input.live_snapshots,
            &input.external_isolation.stopped_instance_ids,
            "PROMOTED",
            &format!(
                "cutover_preflight_passed receipt={}",
                input.external_isolation.revocation_receipt_id
            ),
            now_ms,
            Some((binding, backup)),
        ) {
            Ok(lease) => Ok(CutoverDecision::Promoted {
                new_owner: lease.owner,
                new_epoch: lease.epoch,
            }),
            Err(e) => Ok(CutoverDecision::Refused {
                reasons: vec![format!("db_commit_failed:{e}")],
            }),
        }
    }

    /// Evaluate symmetric reverse rollback pre-flight checks (`TradingCore` or `None` -> `Legacy`),
    /// enforcing external hard isolation of `TradingCore`, complete venue & account identity union,
    /// recovered OMS/snapshot/watermark parity, and zero in-flight writes.
    pub fn evaluate_rollback_preflight(
        &self,
        engine: &TradingEngine,
        input: &RollbackPreflightInput,
        now_ms: i64,
    ) -> Vec<String> {
        let mut reasons = Vec::new();
        if !self.backend.is_file_backed() {
            reasons.push("cross_process_persistent_lease_not_file_backed".into());
        }
        let cur = match self.fence.current_lease() {
            Ok(l) => l,
            Err(e) => {
                reasons.push(format!("lease_db_read_failed:{e}"));
                return reasons;
            }
        };
        input.external_isolation.validate_common(
            WriterOwner::TradingCore,
            cur.external_fence_token,
            false,
            &mut reasons,
        );
        if let Some(holder) = cur.holder_instance_id.as_deref() {
            let holder = holder.strip_prefix("__REVOKED__:").unwrap_or(holder);
            if !holder.trim().is_empty()
                && !input
                    .external_isolation
                    .stopped_instance_ids
                    .iter()
                    .any(|s| s == holder)
            {
                reasons.push(format!("rollback_isolation_missing_bound_holder:{holder}"));
            }
        }
        if cur.owner == WriterOwner::Legacy {
            reasons.push("legacy_already_active_writer".into());
        }
        if cur.epoch != input.expected_current_epoch {
            reasons.push(format!(
                "rollback_epoch_mismatch:expected={}:actual={}",
                input.expected_current_epoch, cur.epoch
            ));
        }
        if !input.core_new_risk_stopped {
            reasons.push("core_still_allowing_new_risk".into());
        }
        match self.fence.inflight_write_count() {
            Ok(0) => {}
            Ok(n) => reasons.push(format!("inflight_writes_active:{n}")),
            Err(e) => reasons.push(format!("inflight_write_check_failed:{e}")),
        }
        match self.fence.uncertain_write_count() {
            Ok(0) => {}
            Ok(n) => reasons.push(format!("uncertain_writes_pending:{n}")),
            Err(e) => reasons.push(format!("uncertain_write_check_failed:{e}")),
        }
        if cur.last_confirmed_write_ts_ms > 0 {
            for snap in &input.live_snapshots {
                if snap.ts_ms < cur.last_confirmed_write_ts_ms {
                    reasons.push(format!(
                        "snapshot_predates_last_write:{}:snap_ts={}:last_write_ts={}",
                        snap.venue, snap.ts_ms, cur.last_confirmed_write_ts_ms
                    ));
                }
            }
        }

        self.verify_engine_against_snapshots(
            engine,
            &input.live_snapshots,
            &input.required_venues,
            &input.expected_venue_accounts,
            input.max_snapshot_age_ms,
            None,
            None,
            now_ms,
            &mut reasons,
        );

        // Enforce persisted promotion binding (DB UUID + accounts), pre-cutover backup integrity,
        // and live full-ledger delta verification (P1-01, P1-02, P1-03).
        let binding_check_res: Result<
            (
                Option<(String, String)>, // (state_db_identity, accounts_json) if mainnet promoted
                Option<(i64, String, String, String, String, String, i64, String)>,
            ),
            CoreError,
        > = self.backend.with_conn(|conn| {
            let has_promo_tbl: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='promotion_bindings'",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(format!("check promotion_bindings: {e}")))?;
            let promo_row = if has_promo_tbl > 0 {
                conn.query_row(
                    "SELECT state_db_identity, accounts_json FROM promotion_bindings WHERE epoch = ?1",
                    params![cur.epoch as i64],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()
                .map_err(|e| CoreError::Storage(format!("read promotion_bindings: {e}")))?
            } else {
                None
            };

            let has_tbl: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='cutover_backup_bindings'",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| CoreError::Storage(format!("check cutover_backup_bindings: {e}")))?;
            if has_tbl == 0 {
                return Ok((promo_row, None));
            }
            let backup_row = conn
                .query_row(
                    "SELECT cutover_ts_ms, backup_legacy_db_path, legacy_db_sha256,
                            backup_stop_loss_path, legacy_stop_loss_sha256,
                            baseline_ledger_digest, delta_verified, delta_digest
                     FROM cutover_backup_bindings WHERE epoch = ?1",
                    params![cur.epoch as i64],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                            r.get(7)?,
                        ))
                    },
                )
                .optional()
                .map_err(|e| CoreError::Storage(format!("read cutover_backup_bindings: {e}")))?;
            Ok((promo_row, backup_row))
        });
        match binding_check_res {
            Ok((promo_opt, backup_opt)) => {
                // P1-01: If this epoch has a mainnet promotion binding, verify engine DB UUID & accounts!
                if let Some((bound_db_id, bound_accts_json)) = &promo_opt {
                    match engine.oms.storage().state_db_identity() {
                        Ok(eng_db_id) if eng_db_id == *bound_db_id => {}
                        Ok(eng_db_id) => {
                            reasons.push(format!(
                                "rollback_state_db_identity_mismatch:engine='{eng_db_id}':bound='{bound_db_id}'"
                            ));
                        }
                        Err(e) => {
                            reasons.push(format!("rollback_state_db_identity_read_failed:{e}"));
                        }
                    }
                    if let Ok(mut bound_accts) = serde_json::from_str::<Vec<AccountKey>>(bound_accts_json) {
                        bound_accts.sort();
                        let mut rb_accts: Vec<AccountKey> = input
                            .expected_venue_accounts
                            .iter()
                            .map(|(v, aid)| AccountKey::normalized("mainnet_live", *v, aid))
                            .collect();
                        rb_accts.sort();
                        if rb_accts != bound_accts {
                            reasons.push(format!(
                                "rollback_accounts_mismatch_with_promotion_binding:rollback={rb_accts:?}:bound={bound_accts:?}"
                            ));
                        }
                    }
                }

                match (promo_opt.is_some(), backup_opt) {
                    (
                        _,
                        Some((
                            cutover_ts,
                            db_path_s,
                            db_sha,
                            stop_path_s,
                            stop_sha,
                            baseline_digest,
                            delta_ok,
                            delta_digest,
                        )),
                    ) => {
                        let db_intact = std::fs::read(&db_path_s)
                            .map(|b| sha256_hex(&b) == db_sha)
                            .unwrap_or(false);
                        let stop_intact = std::fs::read(&stop_path_s)
                            .map(|b| sha256_hex(&b) == stop_sha)
                            .unwrap_or(false);
                        if !db_intact || !stop_intact {
                            reasons.push("pre_cutover_backup_missing_or_corrupted".into());
                        }
                        match engine.oms.storage().load_all() {
                            Ok(loaded) => {
                                let live_digest =
                                    compute_post_cutover_ledger_digest(&loaded, cutover_ts);
                                let ledger_changed = if !baseline_digest.trim().is_empty() {
                                    live_digest != baseline_digest
                                } else {
                                    loaded.fills.iter().any(|f| f.settle_ts_ms > cutover_ts)
                                        || loaded
                                            .funding_settlements
                                            .iter()
                                            .any(|f| f.settle_ts_ms > cutover_ts)
                                        || loaded
                                            .account_ledger_entries
                                            .iter()
                                            .any(|e| e.event_ts_ms > cutover_ts)
                                };
                                if ledger_changed {
                                    if delta_ok != 1 || delta_digest.trim().is_empty() {
                                        reasons.push(
                                            "post_cutover_delta_not_verified_for_rollback".into(),
                                        );
                                    } else if delta_digest != live_digest {
                                        reasons.push(format!(
                                            "post_cutover_delta_stale_ledger_changed:verified={delta_digest}:current={live_digest}"
                                        ));
                                    }
                                } else if delta_ok == 1
                                    && !delta_digest.trim().is_empty()
                                    && delta_digest != live_digest
                                {
                                    reasons.push(format!(
                                        "post_cutover_delta_stale_ledger_changed:verified={delta_digest}:current={live_digest}"
                                    ));
                                }
                            }
                            Err(e) => {
                                reasons.push(format!("rollback_storage_check_failed:{e}"));
                            }
                        }
                    }
                    (true, None) => {
                        reasons.push("missing_cutover_backup_binding_for_promoted_core".into());
                    }
                    (false, None) => {}
                }
            }
            Err(e) => {
                reasons.push(format!("rollback_backup_binding_check_failed:{e}"));
            }
        }
        reasons
    }

    /// Reconciled, symmetric, fail-closed reverse rollback to `WriterOwner::Legacy`.
    pub fn attempt_rollback_to_legacy(
        &mut self,
        engine: &TradingEngine,
        input: &RollbackPreflightInput,
        reason: &str,
        now_ms: i64,
    ) -> Result<CutoverDecision, CoreError> {
        let mut reasons = self.evaluate_rollback_preflight(engine, input, now_ms);
        if reason.trim().is_empty() {
            reasons.push("rollback_missing_audit_reason".into());
        }
        let cur = self.current_lease();
        if !reasons.is_empty() {
            let _ = self.record_audit(
                cur.owner,
                WriterOwner::Legacy,
                cur.epoch,
                "ROLLBACK_REFUSED",
                &reasons.join("; "),
                now_ms,
            );
            return Ok(CutoverDecision::Refused { reasons });
        }

        match self.commit_transition(
            cur.owner,
            input.expected_current_epoch,
            WriterOwner::Legacy,
            input.external_isolation.external_fencing_token,
            &input.live_snapshots,
            &input.external_isolation.stopped_instance_ids,
            "ROLLBACK_TO_LEGACY",
            &format!(
                "{reason} receipt={}",
                input.external_isolation.revocation_receipt_id
            ),
            now_ms,
        ) {
            Ok(lease) => Ok(CutoverDecision::Promoted {
                new_owner: lease.owner,
                new_epoch: lease.epoch,
            }),
            Err(e) => Ok(CutoverDecision::Refused {
                reasons: vec![format!("db_commit_failed:{e}")],
            }),
        }
    }

    /// Strict atomic SQLite CAS transition checking `owner`, `epoch`, `external_fence_token`, and
    /// zero persistent `inflight_write_leases`, incrementing `epoch = epoch + 1` in SQLite.
    #[allow(clippy::too_many_arguments)]
    fn commit_transition(
        &mut self,
        expected_from: WriterOwner,
        expected_epoch: u64,
        to: WriterOwner,
        new_external_fence_token: u64,
        snapshots: &[AccountSnapshot],
        revoked_instance_ids: &[String],
        outcome: &str,
        reason: &str,
        now_ms: i64,
    ) -> Result<WriterLease, CoreError> {
        self.commit_transition_with_bindings(
            expected_from,
            expected_epoch,
            to,
            new_external_fence_token,
            snapshots,
            revoked_instance_ids,
            outcome,
            reason,
            now_ms,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_transition_with_bindings(
        &mut self,
        expected_from: WriterOwner,
        expected_epoch: u64,
        to: WriterOwner,
        new_external_fence_token: u64,
        snapshots: &[AccountSnapshot],
        revoked_instance_ids: &[String],
        outcome: &str,
        reason: &str,
        now_ms: i64,
        promotion_artifacts: Option<(&MainnetPromotionBinding, &CutoverBackupBinding)>,
    ) -> Result<WriterLease, CoreError> {
        // Validate mainnet promotion binding BEFORE opening the DB transaction!
        let prepared_binding = if let Some((binding, backup)) = promotion_artifacts {
            if binding.environment.trim() != "mainnet_live" {
                return Err(CoreError::InvariantViolation(format!(
                    "promotion_binding_non_mainnet: '{}'",
                    binding.environment
                )));
            }
            if !binding.readiness_verified
                || binding.readiness_digest.trim().is_empty()
                || binding.migration_run_id.trim().is_empty()
                || binding.state_db_identity.trim().is_empty()
            {
                return Err(CoreError::InvariantViolation(
                    "promotion_binding_incomplete_readiness_or_identity".into(),
                ));
            }
            if binding.accounts.is_empty() {
                return Err(CoreError::InvariantViolation(
                    "promotion_binding_empty_accounts".into(),
                ));
            }
            let mut sorted = binding.accounts.clone();
            sorted.sort();
            for w in sorted.windows(2) {
                if w[0] == w[1] {
                    return Err(CoreError::InvariantViolation(format!(
                        "promotion_binding_duplicate_account:{}",
                        w[0]
                    )));
                }
            }
            for ak in &sorted {
                if ak.environment != "mainnet_live"
                    || ak.account_id.trim().is_empty()
                    || ak.account_id == DEFAULT_ACCOUNT_ID
                {
                    return Err(CoreError::InvariantViolation(format!(
                        "promotion_binding_invalid_account:{ak}"
                    )));
                }
            }
            let accts_json = serde_json::to_string(&sorted)
                .map_err(|e| CoreError::Storage(format!("serialize promotion accounts: {e}")))?;
            Some((binding, accts_json, backup))
        } else {
            None
        };

        if self.fault_hook.should_fail_commit() {
            return Err(CoreError::Storage("injected_cutover_db_failure".into()));
        }
        self.backend.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| CoreError::Storage(format!("cutover begin immediate: {e}")))?;

            let inflight: i64 = tx
                .query_row("SELECT COUNT(*) FROM inflight_write_leases", [], |r| {
                    r.get(0)
                })
                .map_err(|e| CoreError::Storage(format!("count inflight: {e}")))?;
            if inflight > 0 {
                return Err(CoreError::InvariantViolation(format!(
                    "cannot transition writer lease while {inflight} in-flight write(s) active"
                )));
            }
            let uncertain: i64 = tx
                .query_row("SELECT COUNT(*) FROM pending_uncertain_writes", [], |r| {
                    r.get(0)
                })
                .map_err(|e| CoreError::Storage(format!("count uncertain: {e}")))?;
            if uncertain > 0 {
                return Err(CoreError::InvariantViolation(format!(
                    "cannot transition writer lease while {uncertain} uncertain write(s) pending reconciliation"
                )));
            }

            let (cur_last_write_ts, cur_holder_id): (i64, String) = tx
                .query_row(
                    "SELECT last_confirmed_write_ts_ms, holder_instance_id FROM writer_lease WHERE id = 1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            if snapshots.iter().any(|snap| snap.ts_ms < cur_last_write_ts) {
                return Err(CoreError::InvariantViolation(
                    "snapshot_predates_last_write".into(),
                ));
            }
            if expected_from == WriterOwner::TradingCore && to == WriterOwner::Legacy {
                let bound_holder = cur_holder_id
                    .strip_prefix("__REVOKED__:")
                    .unwrap_or(&cur_holder_id);
                if !bound_holder.trim().is_empty()
                    && !revoked_instance_ids.iter().any(|id| id == bound_holder)
                {
                    return Err(CoreError::InvariantViolation(format!(
                        "rollback_isolation_missing_bound_holder:{bound_holder}"
                    )));
                }
            }

            let updated = tx
                .execute(
                    "UPDATE writer_lease
                     SET owner = ?1,
                         epoch = epoch + 1,
                         cancel_only = 0,
                         holder_generation = holder_generation + 1,
                         holder_instance_id = '',
                         external_fence_token = ?2,
                         updated_ms = ?3,
                         reason = ?4
                     WHERE id = 1 AND owner = ?5 AND epoch = ?6 AND external_fence_token <= ?2",
                    params![
                        to.as_str(),
                        new_external_fence_token as i64,
                        now_ms,
                        reason,
                        expected_from.as_str(),
                        expected_epoch as i64
                    ],
                )
                .map_err(|e| CoreError::Storage(format!("update writer_lease: {e}")))?;
            if updated != 1 {
                let (cur_o, cur_e, cur_ext): (String, i64, i64) = tx
                    .query_row(
                        "SELECT owner, epoch, external_fence_token FROM writer_lease WHERE id = 1",
                        [],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .unwrap_or(("unknown".into(), -1, -1));
                return Err(CoreError::InvariantViolation(format!(
                    "writer_lease CAS failed: expected=({expected_from:?}, epoch={expected_epoch}, ext<={new_external_fence_token}) actual=({cur_o}, epoch={cur_e}, ext={cur_ext})"
                )));
            }
            for rev_id in revoked_instance_ids {
                if !rev_id.trim().is_empty() {
                    tx.execute(
                        "INSERT OR IGNORE INTO revoked_instances (instance_id, owner, epoch, external_fence_token, revoked_ms, reason)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                        params![
                            rev_id,
                            expected_from.as_str(),
                            expected_epoch as i64,
                            new_external_fence_token as i64,
                            now_ms,
                            outcome
                        ],
                    )
                    .map_err(|e| CoreError::Storage(format!("insert revoked_instances on transition: {e}")))?;
                }
            }

            let next_epoch = expected_epoch.saturating_add(1);
            tx.execute(
                "INSERT INTO cutover_audit (from_owner, to_owner, epoch, outcome, detail, ts_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    expected_from.as_str(),
                    to.as_str(),
                    next_epoch as i64,
                    outcome,
                    reason,
                    now_ms
                ],
            )
            .map_err(|e| CoreError::Storage(format!("insert cutover_audit: {e}")))?;

            if let Some((binding, accts_json, backup)) = prepared_binding {
                // P1-03: Re-verify pre-cutover backup files on disk immediately before committing promotion!
                let db_intact = std::fs::read(&backup.backup_legacy_db_path)
                    .map(|b| sha256_hex(&b) == backup.legacy_db_sha256)
                    .unwrap_or(false);
                let stop_intact = std::fs::read(&backup.backup_stop_loss_path)
                    .map(|b| sha256_hex(&b) == backup.legacy_stop_loss_sha256)
                    .unwrap_or(false);
                if !db_intact || !stop_intact {
                    return Err(CoreError::InvariantViolation(
                        "pre_cutover_backup_missing_or_corrupted".into(),
                    ));
                }
                // P0-01: INSERT (never INSERT OR REPLACE) so an existing epoch's binding cannot be overwritten!
                tx.execute(
                    "INSERT INTO promotion_bindings
                     (epoch, environment, accounts_json, migration_run_id, state_db_identity,
                      readiness_verified, readiness_digest, recorded_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6, ?7)",
                    params![
                        next_epoch as i64,
                        &binding.environment,
                        &accts_json,
                        &binding.migration_run_id,
                        &binding.state_db_identity,
                        &binding.readiness_digest,
                        now_ms
                    ],
                )
                .map_err(|e| CoreError::Storage(format!("insert promotion_bindings: {e}")))?;
                tx.execute(
                    "INSERT INTO cutover_backup_bindings
                     (epoch, cutover_ts_ms, backup_legacy_db_path, legacy_db_sha256,
                      backup_stop_loss_path, legacy_stop_loss_sha256,
                      baseline_ledger_digest, delta_verified, delta_digest, updated_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, '', ?8)",
                    params![
                        next_epoch as i64,
                        backup.cutover_ts_ms,
                        backup.backup_legacy_db_path.to_string_lossy().as_ref(),
                        &backup.legacy_db_sha256,
                        backup.backup_stop_loss_path.to_string_lossy().as_ref(),
                        &backup.legacy_stop_loss_sha256,
                        &backup.baseline_ledger_digest,
                        now_ms
                    ],
                )
                .map_err(|e| CoreError::Storage(format!("insert cutover_backup_bindings: {e}")))?;
            }

            tx.commit()
                .map_err(|e| CoreError::Storage(format!("commit cutover tx: {e}")))?;

            Ok(WriterLease {
                owner: to,
                epoch: next_epoch,
                holder_instance_id: None,
                external_fence_token: new_external_fence_token,
                last_confirmed_write_ts_ms: cur_last_write_ts.max(0),
                updated_ms: now_ms,
                reason: reason.to_string(),
            })
        })
    }

    fn record_audit(
        &mut self,
        from: WriterOwner,
        to: WriterOwner,
        epoch: u64,
        outcome: &str,
        detail: &str,
        now_ms: i64,
    ) -> Result<(), CoreError> {
        if self.fault_hook.should_fail_commit() {
            return Err(CoreError::Storage("injected_audit_db_failure".into()));
        }
        self.backend.with_conn(|conn| {
            conn.execute(
                "INSERT INTO cutover_audit (from_owner, to_owner, epoch, outcome, detail, ts_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    from.as_str(),
                    to.as_str(),
                    epoch as i64,
                    outcome,
                    detail,
                    now_ms
                ],
            )
            .map_err(|e| CoreError::Storage(format!("record audit: {e}")))?;
            Ok(())
        })
    }

    pub fn audit_log(&self) -> Result<Vec<(String, String, u64, String, String, i64)>, CoreError> {
        self.backend.with_conn(|conn| {
            let mut stmt = conn
                .prepare("SELECT from_owner, to_owner, epoch, outcome, detail, ts_ms FROM cutover_audit ORDER BY seq ASC")
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)? as u64,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, i64>(5)?,
                    ))
                })
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r.map_err(|e| CoreError::Storage(e.to_string()))?);
            }
            Ok(out)
        })
    }
}

/// Replay a batch of events across a handover boundary TWICE to assert exact idempotency
/// (zero double-booked fills, zero double-deducted fees/funding).
pub fn verify_handover_duplicate_event_idempotency(
    engine: &mut TradingEngine,
    events: &[CoreEvent],
) -> Result<(), CoreError> {
    for ev in events {
        engine.on_event(ev.clone())?;
    }
    let fill_count_1 = engine.ledger.fill_count();
    let fees_1 = engine.ledger.total_fees();
    let funding_1 = engine.ledger.total_funding();
    let realized_1 = engine.ledger.realized_net_pnl();

    for ev in events {
        engine.on_event(ev.clone())?;
    }
    if engine.ledger.fill_count() != fill_count_1
        || engine.ledger.total_fees() != fees_1
        || engine.ledger.total_funding() != funding_1
        || engine.ledger.realized_net_pnl() != realized_1
    {
        return Err(CoreError::InvariantViolation(
            "handover duplicate event replay caused ledger drift".into(),
        ));
    }
    Ok(())
}

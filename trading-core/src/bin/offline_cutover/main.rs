//! Synthetic only. No supplied paths, network, signing, or production gateway.
use rusqlite::{params, Connection};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Arc,
};
use trading_core::{
    cutover::*,
    engine::{EngineConfig, TradingEngine},
    fixed::{Bps, Price, Qty},
    model::{
        AccountSnapshot, AssetCategory, OrderRole, OrderStatus, OrderType, PlaceOrderRequest, Side,
        StrategyIntent, Venue, VenueGateway,
    },
    oms::{PairPosition, PairState},
    path_guard::{file_identity_from_handle, file_identity_if_exists},
    sim::SimExchange,
    storage::{AtomicWriteBatch, Storage, VenueWatermark},
    strategies::{EvidenceStatus, Strategy, StrategyContext, StrategyMetadata},
};
use WriterOwner::{Legacy, TradingCore};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const T: i64 = 1_700_000_000_000;
macro_rules! require {
    ($test:expr,$msg:literal) => {
        if !($test) {
            return Err($msg.into());
        }
    };
}
mod import;
#[cfg(test)]
mod tests;

struct Observer;
impl Strategy for Observer {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "offline_cutover",
            version: "1",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "simulation",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _: &StrategyContext<'_>, _: &mut Vec<StrategyIntent>) {}
}

// All cooperating processes serialize on a separate OS lock, including during
// the SQLite preflight/commit interval. No automatic bootstrap on reopen.
struct Gate {
    root: PathBuf,
    lock: File,
    lease: File,
    coord: CutoverCoordinator,
}
impl Gate {
    fn bootstrap(root: &Path) -> Result<Self> {
        File::create_new(root.join("writer.lock"))?;
        File::create_new(root.join("lease.db"))?;
        Self::acquire(root, true)
    }
    fn acquire(root: &Path, initial: bool) -> Result<Self> {
        let lock = File::options()
            .read(true)
            .write(true)
            .open(root.join("writer.lock"))?;
        lock.try_lock()?;
        let path = root.join("lease.db");
        let lease = File::open(&path)?;
        if !initial {
            let db =
                Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            let valid: bool = db.query_row(
                "SELECT epoch > 0 AND external_fence_token >= 0
                 AND owner IN ('legacy','none','trading_core') FROM writer_lease WHERE id=1",
                [],
                |r| r.get(0),
            )?;
            require!(valid, "invalid persisted lease");
            for table in [
                "inflight_write_leases",
                "pending_uncertain_writes",
                "submitted_write_ops",
            ] {
                db.query_row(&format!("SELECT count(*) FROM {table}"), [], |_| Ok(()))?;
            }
        }
        let coord = CutoverCoordinator::open_file(&path, Legacy, T)?;
        fs::write(root.join("session"), coord.fence().instance_id())?;
        Ok(Self {
            root: root.to_owned(),
            lock,
            lease,
            coord,
        })
    }
    fn check(&self, owner: WriterOwner, epoch: u64) -> Result<WriterLease> {
        for (handle, name) in [(&self.lock, "writer.lock"), (&self.lease, "lease.db")] {
            require!(
                Some(file_identity_from_handle(handle)?)
                    == file_identity_if_exists(&self.root.join(name)),
                "lock or database replaced"
            );
        }
        // A separate open must still contend. An unexpectedly released lock is fatal.
        let probe = File::options()
            .read(true)
            .write(true)
            .open(self.root.join("writer.lock"))?;
        require!(
            matches!(probe.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
            "external lock lost"
        );
        let fence = self.coord.fence();
        require!(
            fs::read_to_string(self.root.join("session"))? == fence.instance_id(),
            "external session changed"
        );
        let lease = fence.current_lease()?;
        require!(lease.owner == owner && lease.epoch == epoch, "stale lease");
        require!(
            fence.uncertain_write_count()? == 0 && fence.inflight_write_count()? == 0,
            "unresolved write"
        );
        Ok(lease)
    }
    fn place(
        &mut self,
        sim: &SimExchange,
        owner: WriterOwner,
        epoch: u64,
        req: &PlaceOrderRequest,
    ) -> Result<String> {
        self.check(owner, epoch)?;
        let f = self.coord.fence();
        f.claim_lease(owner, epoch)?;
        let receipt = FencedGateway::new(sim.clone(), owner, epoch, f).place_order(req)?;
        self.check(owner, epoch)?;
        Ok(receipt.exchange_order_id.ok_or("missing receipt")?)
    }
    fn switch(
        &mut self,
        engine: &TradingEngine,
        source: &import::Frozen,
        reverse: bool,
    ) -> Result<()> {
        let (from, to, epoch, token) = if reverse {
            (TradingCore, Legacy, 3, 2)
        } else {
            (Legacy, TradingCore, 1, 1)
        };
        let lease = self.check(from, epoch)?;
        let holder = lease.holder_instance_id.clone().ok_or("no holder")?;
        require!(
            holder == self.coord.fence().instance_id(),
            "different holder"
        );
        let mut snaps = Vec::new();
        for venue in [Venue::Bulk, Venue::Lighter] {
            let gateway = engine.ems.gateway(venue).ok_or("missing simulator")?;
            require!(gateway.is_simulated(), "simulation required");
            snaps.push(gateway.query_account_snapshot()?);
        }
        source.verify(&self.root, engine, &snaps)?;
        let proof = ExternalHardIsolationProof {
            isolated_owner: from,
            stopped_instance_ids: vec![holder],
            process_stopped_and_restart_disabled: true,
            write_credentials_revoked_or_egress_blocked: true,
            revocation_receipt_id: format!("SIMULATION-ONLY-{token}"),
            external_fencing_token: token,
            legacy_stop_loss_checked: true,
            legacy_stop_loss_tripped: false,
        };
        let accounts = vec![
            (Venue::Bulk, "sim:bulk".into()),
            (Venue::Lighter, "sim:lighter".into()),
        ];
        let venues = vec![Venue::Bulk, Venue::Lighter];
        require!(
            lease.external_fence_token == token - 1,
            "fence token changed"
        );
        // Check once more after all snapshot and disk reads.
        require!(
            self.check(from, epoch)? == lease,
            "lease changed during preflight"
        );
        let decision = if reverse {
            let input = RollbackPreflightInput {
                core_new_risk_stopped: true,
                expected_current_epoch: epoch,
                live_snapshots: snaps,
                required_venues: venues,
                expected_venue_accounts: accounts,
                external_isolation: proof,
                max_snapshot_age_ms: 5000,
            };
            self.coord.attempt_rollback_to_legacy(
                engine,
                &input,
                "synthetic no-drift rollback",
                T + 2000,
            )?
        } else {
            let input = CutoverPreflightInput {
                legacy_drain: LegacyDrainStatus {
                    drain_mode_enabled: true,
                    new_risk_stopped: true,
                    active_writer_released: true,
                    last_legacy_epoch: epoch,
                },
                expected_positions: vec![],
                handover_orders: source.manifest(),
                live_snapshots: snaps,
                required_venues: venues,
                expected_venue_accounts: accounts,
                external_isolation: proof,
                max_snapshot_age_ms: 5000,
            };
            self.coord
                .legacy_release_lease(epoch, "simulation drain", T + 1000)?;
            self.check(WriterOwner::None, epoch + 1)?;
            source.verify(&self.root, engine, &input.live_snapshots)?;
            self.coord
                .attempt_cutover_to_core(engine, &input, T + 1000)?
        };
        let next = if reverse { 4 } else { 3 };
        require!(
            decision
                == (CutoverDecision::Promoted {
                    new_owner: to,
                    new_epoch: next
                }),
            "transition refused"
        );
        // The isolated old instance is now permanently revoked; the promoted owner starts
        // with a fresh CutoverCoordinator/WriterFence instance identity and session file.
        self.coord = CutoverCoordinator::open_file(&self.root.join("lease.db"), to, T)?;
        fs::write(self.root.join("session"), self.coord.fence().instance_id())?;
        self.coord.fence().claim_lease(to, next)?;
        self.check(to, next)?;
        Ok(())
    }
}

fn request(cid: &str) -> PlaceOrderRequest {
    PlaceOrderRequest {
        client_order_id: cid.into(),
        venue: Venue::Bulk,
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Alo,
        role: OrderRole::EntryMaker,
        price: Price::from_int(100).unwrap(),
        qty: Qty::from_int(2).unwrap(),
        reduce_only: false,
    }
}
fn exchange(venue: Venue) -> SimExchange {
    let sim = SimExchange::new(venue, Bps::ZERO, Bps::ZERO);
    sim.set_time(T);
    sim.set_book(
        "SOL",
        Price::from_int(100).unwrap(),
        Price::from_int(101).unwrap(),
        Qty::from_int(50).unwrap(),
    );
    sim
}
fn seed(gate: &mut Gate, bulk: &SimExchange) -> Result<()> {
    let oid = gate.place(bulk, Legacy, 1, &request("cid"))?;
    let db = Connection::open(gate.root.join("legacy.db"))?;
    db.execute_batch(include_str!("schema.sql"))?;
    db.execute_batch("INSERT INTO engine_meta VALUES ('ledger_identity','sim:bulk'),('realized_pnl_usd','0');
 INSERT INTO positions VALUES ('pair','SOL:bulk:lighter','SOL','bulk','lighter','MakerResting',0,0,0,0,0,0,'{}',1700000000000);")?;
    db.execute("INSERT INTO orders VALUES ('cid',?1,'bulk','SOL','buy','Alo',100,2,'Resting',0,0,0,'confirmed_zero',NULL,?2)",params![oid,T])?;
    let payload = serde_json::json!({"client_order_id":"cid","exchange_order_id":oid,"pair_id":"pair","venue":"bulk","symbol":"SOL","side":"buy","order_type":"alo","role":"entry_maker","status":"resting","price":100.0,"qty":2.0,"cum_filled_qty":0.0,"reduce_only":false,"strategy_owned":true,"cancel_requested":false,"cancel_attempts":0});
    db.execute(
        "INSERT INTO tracked_orders VALUES ('cid','pair','bulk','Resting',?1,?2)",
        params![payload.to_string(), T],
    )?;
    fs::write(gate.root.join("stop.json"),br#"{"tripped":false,"last_ts_secs":1700000000,"samples":[{"ts_secs":1699999999,"equity_usd":101},{"ts_secs":1700000000,"equity_usd":100}]}"#)?;
    Ok(())
}
fn main() -> Result<()> {
    require!(
        std::env::args_os().len() == 1,
        "synthetic only, no arguments allowed"
    );
    let dir = tempfile::tempdir()?;
    let mut gate = Gate::bootstrap(dir.path())?;
    let bulk = exchange(Venue::Bulk);
    seed(&mut gate, &bulk)?;
    let source = import::Frozen::read(dir.path())?;
    let engine = source.recover(dir.path(), bulk)?;
    gate.switch(&engine, &source, false)?;
    gate.switch(&engine, &source, true)?;
    println!(
        "{}",
        serde_json::json!({"simulation_only":true,"epochs":[1,2,3,4],"legacy_sha256":source.db_hash,"stop_sha256":source.stop.file_sha256_hex,"active_orders":engine.oms.active_orders().len(),"audit_rows":gate.coord.audit_log()?.len()})
    );
    Ok(())
}

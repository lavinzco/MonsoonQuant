//! Narrow rehearsal profile: one unfilled maker order, no trades or funding.
//! Never open the original with SQLite, even in read-only mode.
use super::*;
use trading_core::{
    model::TrackedOrder,
    path_guard::{sha256_hex, sqlite_sidecar_paths},
    shadow::{
        inspect_legacy_arb5_sqlite_readonly, load_legacy_stop_loss_report, LegacyStopLossReport,
    },
};

pub(super) struct Frozen {
    pub db_hash: String,
    pub stop: LegacyStopLossReport,
    order: TrackedOrder,
}
fn frozen_bytes(root: &Path) -> Result<(Vec<u8>, Vec<u8>)> {
    let db = root.join("legacy.db");
    for path in sqlite_sidecar_paths(&db)
        .into_iter()
        .chain([root.join("stop.json.pending")])
    {
        require!(!path.try_exists()?, "pending checkpoint or unfrozen SQLite");
    }
    Ok((fs::read(db)?, fs::read(root.join("stop.json"))?))
}
impl Frozen {
    pub fn read(root: &Path) -> Result<Self> {
        let bytes = frozen_bytes(root)?;
        let copy = tempfile::tempdir()?;
        let path = copy.path().join("snapshot.db");
        let json = copy.path().join("stop.json");
        fs::write(&path, &bytes.0)?;
        fs::write(&json, &bytes.1)?;
        let stop = load_legacy_stop_loss_report(&json)?;
        let samples = &stop.persisted.mtm_samples;
        require!(
            !stop.tripped
                && !stop.persisted.latched
                && stop.last_ts_ms == T
                && samples.last().map(|s| s.0) == Some(T)
                && samples.windows(2).all(|w| w[0].0 < w[1].0),
            "halted or invalid stop history"
        );
        let r = inspect_legacy_arb5_sqlite_readonly(&path)?;
        require!(
            r.missing_tables.is_empty()
                && r.schema_warnings.is_empty()
                && r.ledger_identity.as_deref() == Some("sim:bulk")
                && r.stop_loss_risk_events_count == 0
                && r.protective_cancel_risk_events_count == 0
                && r.execution_fills_count == 0
                && r.funding_settlements_count == 0
                && r.realized_pnl_raw == 0
                && r.active_tracked_orders_count == 1
                && r.orders_total == 1
                && r.positions_total == 1
                && r.max_state_ts_ms == Some(T),
            "unsupported or unsafe source state"
        );
        let db = Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        // Do not infer an active order from a fallback row or lose a cancellation in progress.
        let valid:bool=db.query_row("SELECT
      (SELECT count(*) FROM tracked_orders)=1 AND
      (SELECT count(*) FROM risk_events)=0 AND
      (SELECT count(*) FROM engine_meta WHERE key='realized_pnl_usd' AND value='0')=1 AND
      EXISTS(SELECT 1 FROM tracked_orders t JOIN orders o USING(client_order_id) JOIN positions p ON p.pair_id=t.pair_id
      WHERE t.status='Resting' AND o.status=t.status AND o.venue=t.venue AND t.venue='bulk'
      AND p.state='MakerResting' AND p.long_qty=0 AND p.short_qty=0 AND p.accrued_funding_usd=0 AND p.realized_fees_usd=0
      AND p.long_venue='bulk' AND p.short_venue='lighter' AND p.symbol=o.symbol AND o.symbol='SOL'
      AND o.side='buy' AND o.order_type='Alo' AND o.price>0 AND o.qty>0 AND o.filled_qty=0
      AND o.fee_usd=0 AND o.fee_status='confirmed_zero' AND o.ts_ms=?1 AND t.updated_ms=?1
      AND json_extract(t.payload_json,'$.price')=o.price AND json_extract(t.payload_json,'$.qty')=o.qty
      AND json_extract(t.payload_json,'$.exchange_order_id')=o.exchange_order_id)",[T],|row|row.get(0))?;
        require!(valid, "inconsistent legacy tables");
        let row = &r.active_tracked_orders[0];
        let payload: serde_json::Value = serde_json::from_str(&row.payload_json)?;
        let order = row.reconstructed.clone().ok_or("unrecoverable order")?;
        require!(
            !order.is_receiptless()
                && order.status == OrderStatus::Resting
                && !order.client_order_id.trim().is_empty()
                && !order.pair_id.trim().is_empty()
                && payload["client_order_id"] == row.client_order_id
                && payload["pair_id"] == row.pair_id
                && payload["status"] == "resting"
                && payload["symbol"] == "SOL"
                && payload["venue"] == "bulk"
                && payload["order_type"] == "alo"
                && payload["role"] == "entry_maker"
                && payload["side"] == "buy"
                && payload["strategy_owned"] == true
                && payload["cancel_requested"] == false
                && payload["cancel_attempts"] == 0
                && payload["reduce_only"] == false
                && payload["cum_filled_qty"].as_f64() == Some(0.0)
                && payload["price"].as_f64() == Some(order.price.to_f64())
                && payload["qty"].as_f64() == Some(order.qty.to_f64()),
            "ambiguous legacy order"
        );
        require!(bytes == frozen_bytes(root)?, "source changed during read");
        Ok(Self {
            db_hash: sha256_hex(&bytes.0),
            stop,
            order,
        })
    }
    pub fn manifest(&self) -> Vec<HandoverOrderEntry> {
        let o = &self.order;
        vec![HandoverOrderEntry {
            venue: o.venue,
            symbol: o.symbol.clone(),
            client_order_id: o.client_order_id.clone(),
            exchange_order_id: o.exchange_order_id.clone(),
            status: o.status,
            remaining_qty: o.remaining_qty(),
        }]
    }
    pub fn recover(&self, root: &Path, bulk: SimExchange) -> Result<TradingEngine> {
        let path = root.join("core.db");
        File::create_new(&path)?;
        let mut pair = PairPosition::new(
            self.order.pair_id.clone(),
            self.order.symbol.clone(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            self.order.price.mul_qty(self.order.qty),
            Bps::ZERO,
            T,
        );
        pair.state = PairState::MakerResting;
        let mut store = Storage::open_file(&path)?;
        let mut batch = AtomicWriteBatch {
            stop_loss: Some(&self.stop.persisted),
            ..Default::default()
        };
        batch.orders.push(&self.order);
        batch.positions.push(&pair);
        store.commit_batch(&batch)?;
        // Simulated empty fill histories only. No inferred production cursor.
        for venue in [Venue::Bulk, Venue::Lighter] {
            let wm = VenueWatermark {
                environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
                venue,
                account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
                cursor: Some("synthetic-empty".into()),
                last_settle_ts_ms: T,
                updated_ms: T,
            };
            store.commit_batch(&AtomicWriteBatch {
                watermark: Some(&wm),
                ..Default::default()
            })?;
        }
        drop(store);
        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_file(&path)?,
            Box::new(Observer),
            T,
        )?;
        engine.register_gateway(Arc::new(bulk))?;
        engine.register_gateway(Arc::new(exchange(Venue::Lighter)))?;
        Ok(engine)
    }
    pub fn verify(
        &self,
        root: &Path,
        engine: &TradingEngine,
        snaps: &[AccountSnapshot],
    ) -> Result<()> {
        let bytes = frozen_bytes(root)?;
        require!(
            sha256_hex(&bytes.0) == self.db_hash
                && sha256_hex(&bytes.1) == self.stop.file_sha256_hex,
            "frozen inputs changed"
        );
        let loaded = engine.oms.storage().load_all()?;
        require!(
            loaded.stop_loss.as_ref() == Some(&self.stop.persisted)
                && !engine.risk.is_halted()
                && loaded.orders == [self.order.clone()]
                && loaded.fills.is_empty()
                && loaded.funding_settlements.is_empty()
                && loaded.intents.is_empty()
                && loaded.reconcile_locks.is_empty()
                && loaded.positions.len() == 1
                && loaded.positions[0].state == PairState::MakerResting
                && loaded.positions[0].pair_id == self.order.pair_id
                && loaded.positions[0].long_qty.is_zero()
                && loaded.positions[0].short_qty.is_zero()
                && engine.oms.active_orders() == [&self.order],
            "core checkpoint drift"
        );
        let o = &self.order;
        require!(
            snaps.len() == 2
                && snaps.iter().all(|s| s.positions.is_empty() && s.ts_ms >= T)
                && snaps.iter().map(|s| s.open_orders.len()).sum::<usize>() == 1
                && snaps.iter().any(|s| s.venue == o.venue
                    && s.open_orders
                        .iter()
                        .any(|live| Some(live.exchange_order_id.as_str())
                            == o.exchange_order_id.as_deref()
                            && live.client_order_id.as_ref() == Some(&o.client_order_id)
                            && live.symbol == o.symbol
                            && live.side == o.side
                            && live.remaining_qty == o.remaining_qty())),
            "snapshot order mismatch"
        );
        Ok(())
    }
}

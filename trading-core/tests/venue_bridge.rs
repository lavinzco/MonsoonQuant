use trading_core::{
    engine::{EngineConfig, TradingEngine},
    fixed::*,
    model::*,
    storage::Storage,
    strategies::*,
    venue_bridge::*,
};
const T: i64 = 1700000000000;
const GOLD: &[u8] = include_bytes!("../../go-marketdata/internal/accountstream/testdata/batch.txt");
struct Idle;
impl Strategy for Idle {
    fn metadata(&self) -> StrategyMetadata {
        StrategyMetadata {
            id: "capture",
            version: "1",
            evidence_status: EvidenceStatus::ObservationOnly,
            edge_hypothesis: "offline",
            min_live_trades_required: 50,
            evidence_bundle: None,
        }
    }
    fn on_tick(&mut self, _: &StrategyContext<'_>, _: &mut Vec<StrategyIntent>) {}
}
fn setup(scripts: [std::collections::VecDeque<Fixture>; 4]) -> (TradingEngine, AccountBridge) {
    let cfg = EngineConfig::try_from_arb5_toml_str(include_str!("../../config/arb5_funding.toml"))
        .unwrap();
    assert_eq!(cfg.configured_venues, ENABLED);
    let mut e =
        TradingEngine::recover(cfg, Storage::open_in_memory().unwrap(), Box::new(Idle), T).unwrap();
    let b = AccountBridge::attach(
        &mut e,
        ENABLED.map(|v| format!("paper-{}", v.as_str())),
        scripts,
    )
    .unwrap();
    (e, b)
}
fn batch() -> AccountBatch {
    serde_json::from_slice(GOLD).unwrap()
}
fn wire(b: &AccountBatch) -> Vec<u8> {
    serde_json::to_vec(b).unwrap()
}
fn next(epoch: u64) -> AccountBatch {
    let mut b = batch();
    b.epoch = epoch;
    for a in &mut b.accounts {
        a.pages[0].after = Some("a".into());
        a.pages[0].page.next_cursor = Some("b".into())
    }
    b
}
fn req(v: Venue) -> PlaceOrderRequest {
    PlaceOrderRequest {
        client_order_id: "test".into(),
        venue: v,
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Ioc,
        role: OrderRole::EntryTaker,
        price: Price::from_f64_lossy(10.).unwrap(),
        qty: Qty::from_int(1).unwrap(),
        reduce_only: false,
    }
}
fn ack() -> PlaceOrderReceipt {
    PlaceOrderReceipt {
        client_order_id: "test".into(),
        exchange_order_id: None,
        status: OrderStatus::Submitted,
        cum_filled_qty: Qty::ZERO,
        avg_fill_px: Price::ZERO,
        fee_status: FeeStatus::Missing,
        ts_ms: T,
        reason: None,
    }
}
#[test]
fn go_capture_gap_reconnect_and_stale() {
    let (mut e, mut b) = setup(Default::default());
    b.ingest(&mut e, GOLD, T).unwrap();
    assert!(ENABLED.iter().all(|v| e.ems.gateway(*v).unwrap().ready()));
    assert!(e.ems.gateway(Venue::Arcus).is_none() && e.ems.gateway(Venue::Risex).is_none());
    let mut gap = next(1);
    gap.seq = 3;
    assert!(b.ingest(&mut e, &wire(&gap), T).is_err());
    assert!(e.has_reconcile_barrier());
    assert!(ENABLED.iter().all(|v| !e.ems.gateway(*v).unwrap().ready()));
    assert!(b.ingest(&mut e, GOLD, T).is_err());
    b.ingest(&mut e, &wire(&next(2)), T + 1).unwrap();
    for v in ENABLED {
        assert_eq!(e.ledger.watermark(v).unwrap().cursor.as_deref(), Some("b"))
    }
    e.ems
        .gateway(Venue::Bulk)
        .unwrap()
        .advance_sim_clock(T + 5001);
    assert!(!e.ems.gateway(Venue::Ondo).unwrap().ready());
}
#[test]
fn preflight_is_all_or_closed() {
    for i in 0..9 {
        let (mut e, mut b) = setup(Default::default());
        let mut input = batch();
        let a = &mut input.accounts[3];
        match i {
            0 => a.snapshot.account_id = Some("wrong".into()),
            1 => a.snapshot.ts_ms = T + 1,
            2 => a.snapshot.ts_ms = T - 5001,
            3 => a.pages[0].page.has_more = true,
            4 => a.pages[0].page.has_missing_fields = true,
            5 => a.pages[0].page.next_cursor = None,
            6 => a.snapshot.available_margin_usd = None,
            7 => a.pages[0].after = Some("forged".into()),
            _ => a.snapshot.venue = Venue::Arcus,
        }
        assert!(b.ingest(&mut e, &wire(&input), T).is_err());
        for v in ENABLED {
            assert!(e.ledger.watermark(v).is_none());
            assert!(!e.ems.gateway(v).unwrap().ready())
        }
    }
}
#[test]
fn all_four_exact_ack_duplicate_block_cancel_still_available() {
    for v in ENABLED {
        let cancel = CancelOrderRequest {
            venue: v,
            client_order_id: "test".into(),
            symbol: "SOL".into(),
            exchange_order_id: None,
        };
        let mut scripts: [std::collections::VecDeque<Fixture>; 4] = Default::default();
        scripts[v.idx()].extend([
            Fixture::Place(req(v), ack()),
            Fixture::Cancel(
                cancel.clone(),
                CancelOrderReceipt::PendingCancel { reason: None },
            ),
        ]);
        let (mut e, mut b) = setup(scripts);
        b.ingest(&mut e, GOLD, T).unwrap();
        let g = e.ems.gateway(v).unwrap().clone();
        assert_eq!(g.place_order(&req(v)).unwrap(), ack());
        assert!(matches!(
            g.place_order(&req(v)),
            Err(GatewayError::TimeoutUnknown(_))
        ));
        b.disconnect(&mut e, T).unwrap();
        assert!(!g.cancel_order(&cancel).unwrap().is_confirmed_cancelled());
        assert!(b.ingest(&mut e, &wire(&next(2)), T).is_err());
        assert!(!g.ready());
    }
}
#[test]
fn lighter_never_treats_sendtx_as_filled() {
    let v = Venue::Lighter;
    let mut scripts: [std::collections::VecDeque<Fixture>; 4] = Default::default();
    let mut a = ack();
    a.status = OrderStatus::Filled;
    a.avg_fill_px = req(v).price;
    a.cum_filled_qty = req(v).qty;
    scripts[1].push_back(Fixture::Place(req(v), a));
    let (mut e, mut b) = setup(scripts);
    b.ingest(&mut e, GOLD, T).unwrap();
    assert!(matches!(
        e.ems.gateway(v).unwrap().place_order(&req(v)),
        Err(GatewayError::TimeoutUnknown(_))
    ));
    assert!(ENABLED.iter().all(|v| !e.ems.gateway(*v).unwrap().ready()));
}
#[test]
fn reconnect_blocks_ambiguous_trade() {
    replay(true)
}
#[test]
fn reconnect_replays_external_trade_once() {
    replay(false)
}
fn replay(ambiguous: bool) {
    let (mut e, mut b) = setup(Default::default());
    let mut input = batch();
    let f = FundingSettlement {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        settlement_id: "fund".into(),
        pair_id: None,
        symbol: "SOL".into(),
        amount_usd: Usd::from_f64_lossy(1.).unwrap(),
        settle_ts_ms: T,
    };
    input.accounts[0].funding.push(f.clone());
    b.ingest(&mut e, &wire(&input), T).unwrap();
    assert!(e.ledger.has_funding_settlement(Venue::Bulk, "fund"));
    b.disconnect(&mut e, T).unwrap();
    input = next(2);
    input.accounts[0].funding.push(f);
    let h = &mut input.accounts[0].pages;
    h[0].page.has_more = true;
    h[0].page.fills.push(FillRecord {
        environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
        account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
        venue: Venue::Bulk,
        fill_id: "orphan".into(),
        client_order_id: None,
        exchange_order_id: None,
        pair_id: None,
        symbol: "SOL".into(),
        side: Side::Buy,
        qty: req(Venue::Bulk).qty,
        price: req(Venue::Bulk).price,
        fee_status: FeeStatus::Missing,
        settle_ts_ms: T,
        backfill_ts_ms: T,
    });
    let mut last = next(2).accounts[0].pages[0].clone();
    last.after = Some("b".into());
    last.page.next_cursor = Some("c".into());
    h.push(last);
    if !ambiguous {
        b.ingest(&mut e, &wire(&input), T).unwrap();
        assert_eq!(
            e.ledger.watermark(Venue::Bulk).unwrap().cursor.as_deref(),
            Some("c")
        );
        let fill = e.ledger.get_fill(Venue::Bulk, "orphan").unwrap().clone();
        let mut again = next(3);
        for a in &mut again.accounts {
            a.pages[0].after = Some(
                if a.snapshot.venue == Venue::Bulk {
                    "c"
                } else {
                    "b"
                }
                .into(),
            );
            a.pages[0].page.next_cursor = Some("d".into())
        }
        again.accounts[0].pages[0].page.fills.push(fill.clone());
        b.ingest(&mut e, &wire(&again), T).unwrap();
        assert_eq!(e.ledger.get_fill(Venue::Bulk, "orphan"), Some(&fill));
        return;
    }
    let r = req(Venue::Bulk);
    let order = TrackedOrder::new_pending(
        r.client_order_id,
        "pair".into(),
        r.venue,
        r.symbol,
        r.side,
        r.order_type,
        r.role,
        r.reduce_only,
        r.price,
        r.qty,
        T,
    )
    .unwrap();
    e.oms.register_presubmit_order(None, order, T).unwrap();
    assert!(b.ingest(&mut e, &wire(&input), T).is_err());
    assert_eq!(
        e.ledger.watermark(Venue::Bulk).unwrap().cursor.as_deref(),
        Some("a")
    );
    assert_eq!(e.ledger.pending_count(), 1);
}

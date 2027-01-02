//! Stage 7 Reproducible Single-Machine Offline Microbenchmark Harness (P2 hardened).
//!
//! Honest scope: measures single-machine offline CPU/SQLite latency & throughput.
//! Does NOT represent live network/exchange end-to-end latency.
//!
//! Run with:
//! `cargo run --manifest-path trading-core/Cargo.toml --offline --release --bin bench_hotpath`

use smallvec::smallvec;
use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;
use trading_core::ems::{Ems, EmsConfig};
use trading_core::engine::{EngineConfig, TradingEngine};
use trading_core::fixed::{Bps, Price, Qty, Rate, Usd};
use trading_core::ledger::Ledger;
use trading_core::market::{MarketConfig, MarketState};
use trading_core::model::{
    AssetCategory, BookLevel, BookSnapshot, FeeStatus, FillRecord, FundingSnapshot, OrderReport,
    OrderRole, OrderStatus, OrderType, PairExecutionMode, Side, StrategyIntent, TrackedOrder,
    Venue,
};
use trading_core::oms::{PairPosition, PairState, SingleWriterOms};
use trading_core::risk::{RiskConfig, RiskManager};
use trading_core::sim::SimExchange;
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use trading_core::strategies::{Strategy, StrategyContext};

// Instrument Rust allocator calls only. SQLite's internal C allocations are outside this count.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
static ALLOCS: AtomicU64 = AtomicU64::new(0);
struct Counter;
#[global_allocator]
static COUNTER: Counter = Counter;
// SAFETY: all pointers and layouts pass through unchanged to the same system allocator.
// A relaxed atomic counter requires no memory allocation or recursive allocator calls.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { System.dealloc(p, layout) }
    }
    unsafe fn realloc(&self, p: *mut u8, layout: Layout, n: usize) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.realloc(p, layout, n) }
    }
}
struct BenchStats {
    allocs: f64,
    name: &'static str,
    samples: usize,
    batch_size: usize,
    p50_ns: f64,
    p95_ns: f64,
    p99_ns: f64,
    mean_ns: f64,
    ops_per_sec: f64,
}

/// Measure with configurable `batch_size` per sample so sub-100ns operations are resolved accurately
/// above Windows' ~100ns `Instant` timer quantum (never reporting misleading 0ns!).
fn measure_batched<F: FnMut(usize)>(
    name: &'static str,
    warmup: usize,
    samples: usize,
    batch_size: usize,
    mut f: F,
) -> BenchStats {
    for i in 0..warmup {
        f(i);
    }
    let mut per_op_ns = Vec::with_capacity(samples);
    let initial = ALLOCS.load(Ordering::Relaxed);
    let total_start = Instant::now();
    let mut iter_idx = warmup;
    for _ in 0..samples {
        let t0 = Instant::now();
        for _ in 0..batch_size {
            f(iter_idx);
            iter_idx += 1;
        }
        let ns = (t0.elapsed().as_nanos() as f64) / (batch_size as f64);
        per_op_ns.push(ns);
    }
    let total_secs = total_start.elapsed().as_secs_f64();
    per_op_ns.sort_by(|a, b| a.total_cmp(b));
    let sum: f64 = per_op_ns.iter().sum();
    let p50_ns = per_op_ns[samples * 50 / 100];
    let p95_ns = per_op_ns[samples * 95 / 100];
    let p99_ns = per_op_ns[samples * 99 / 100];
    let mean_ns = sum / (samples as f64);
    let total_ops = (samples * batch_size) as f64;
    let ops_per_sec = total_ops / total_secs.max(1e-9);
    BenchStats {
        allocs: (ALLOCS.load(Ordering::Relaxed) - initial) as f64 / total_ops,
        name,
        samples,
        batch_size,
        p50_ns,
        p95_ns,
        p99_ns,
        mean_ns,
        ops_per_sec,
    }
}

fn build_populated_market(now_ms: i64) -> MarketState {
    let mut mkt = MarketState::new(MarketConfig::default());
    let symbols = [
        "BTC", "ETH", "SOL", "ARB", "OP", "AVAX", "DOGE", "LINK", "SUI", "APT", "MON", "CL",
    ];
    let venues = [Venue::Bulk, Venue::Lighter, Venue::EntropyHl, Venue::Ondo];
    for (si, sym) in symbols.iter().enumerate() {
        let base_mid = 50.0 + (si as f64) * 25.0;
        for (vi, &v) in venues.iter().enumerate() {
            let rate = if vi == 0 {
                -0.00005
            } else if vi == 1 {
                0.00025 + (si as f64) * 0.00001
            } else {
                0.00005
            };
            mkt.on_funding(FundingSnapshot {
                venue: v,
                symbol: (*sym).to_string(),
                category: AssetCategory::Crypto,
                rate_1h: Rate::from_f64_lossy(rate).unwrap(),
                mark_px: Price::from_f64_lossy(base_mid).unwrap(),
                index_px: Price::from_f64_lossy(base_mid).unwrap(),
                tick_size: Price::from_f64_lossy(0.01).unwrap(),
                step_size: Qty::from_f64_lossy(0.1).unwrap(),
                min_qty: Qty::from_f64_lossy(0.1).unwrap(),
                min_notional: Usd::from_dollars(10),
                recv_ms: now_ms,
                seq: 1,
            });
            mkt.on_book(BookSnapshot {
                venue: v,
                symbol: (*sym).to_string(),
                bids: smallvec![
                    BookLevel {
                        price: Price::from_f64_lossy(base_mid - 0.01).unwrap(),
                        qty: Qty::from_int(200).unwrap(),
                    },
                    BookLevel {
                        price: Price::from_f64_lossy(base_mid - 0.02).unwrap(),
                        qty: Qty::from_int(300).unwrap(),
                    },
                ],
                asks: smallvec![
                    BookLevel {
                        price: Price::from_f64_lossy(base_mid + 0.01).unwrap(),
                        qty: Qty::from_int(200).unwrap(),
                    },
                    BookLevel {
                        price: Price::from_f64_lossy(base_mid + 0.02).unwrap(),
                        qty: Qty::from_int(300).unwrap(),
                    },
                ],
                recv_ms: now_ms,
                seq: 1,
            });
        }
    }
    mkt
}

fn seed_two_active_pairs(oms: &mut SingleWriterOms, now_ms: i64) {
    for (pid, sym, qty, notional) in [
        ("BTC:bulk:lighter", "BTC", 5, 250),
        ("ETH:bulk:lighter", "ETH", 4, 300),
    ] {
        let mut p = PairPosition::new(
            pid.into(),
            sym.into(),
            AssetCategory::Crypto,
            Venue::Bulk,
            Venue::Lighter,
            Usd::from_dollars(500),
            Bps::ZERO,
            now_ms,
        );
        p.long_qty = Qty::from_int(qty).unwrap();
        p.long_notional = Usd::from_dollars(notional);
        p.short_qty = Qty::from_int(qty).unwrap();
        p.short_notional = Usd::from_dollars(notional);
        p.state = PairState::PairedActive;
        let ord = TrackedOrder::new_pending(
            format!("seed-{sym}"),
            pid.into(),
            Venue::Bulk,
            sym.into(),
            Side::Buy,
            OrderType::Alo,
            OrderRole::EntryMaker,
            false,
            Price::from_int(50).unwrap(),
            Qty::from_int(1).unwrap(),
            now_ms,
        )
        .unwrap();
        oms.register_presubmit_order(Some(p), ord, now_ms).unwrap();
        oms.apply_order_report(
            &OrderReport {
                venue: Venue::Bulk,
                client_order_id: format!("seed-{sym}"),
                exchange_order_id: Some(format!("oid-{sym}")),
                status: OrderStatus::Cancelled,
                cum_filled_qty: Qty::ZERO,
                avg_fill_px: Price::ZERO,
                fee_status: FeeStatus::ConfirmedZero,
                ts_ms: now_ms,
                ts_precision: Default::default(),
                reason: None,
            },
            now_ms,
        )
        .unwrap();
    }
}

fn main() {
    let now_ms = 1_700_000_000_000i64;
    let mut results = Vec::new();
    results.push(measure_batched(
        "0_black_box_baseline",
        1000,
        1000,
        1024,
        |i| {
            black_box(i);
        },
    ));

    // 1. Book update + anomaly detection (monotonic seq & timestamp)
    {
        let mut mkt = build_populated_market(now_ms);
        let template = BookSnapshot {
            venue: Venue::Bulk,
            symbol: "SOL".into(),
            bids: smallvec![
                BookLevel {
                    price: Price::from_f64_lossy(99.99).unwrap(),
                    qty: Qty::from_int(200).unwrap(),
                },
                BookLevel {
                    price: Price::from_f64_lossy(99.98).unwrap(),
                    qty: Qty::from_int(300).unwrap(),
                },
            ],
            asks: smallvec![
                BookLevel {
                    price: Price::from_f64_lossy(100.01).unwrap(),
                    qty: Qty::from_int(200).unwrap(),
                },
                BookLevel {
                    price: Price::from_f64_lossy(100.02).unwrap(),
                    qty: Qty::from_int(300).unwrap(),
                },
            ],
            recv_ms: now_ms,
            seq: 2,
        };
        results.push(measure_batched(
            "1_book_update_and_anomaly",
            1_000,
            2_000,
            32,
            |i| {
                let mut b = template.clone();
                b.seq = i as u64 + 2;
                b.recv_ms = now_ms + i as i64;
                black_box(mkt.on_book(b));
            },
        ));
    }

    // 2. OMS order state machine transition
    {
        let base_ord = TrackedOrder::new_pending(
            "cid-bench".into(),
            "SOL:bulk:lighter".into(),
            Venue::Bulk,
            "SOL".into(),
            Side::Buy,
            OrderType::Alo,
            OrderRole::EntryMaker,
            false,
            Price::from_int(100).unwrap(),
            Qty::from_int(10).unwrap(),
            now_ms,
        )
        .unwrap();
        let report = OrderReport {
            venue: Venue::Bulk,
            client_order_id: "cid-bench".into(),
            exchange_order_id: Some("oid-1".into()),
            status: OrderStatus::PartiallyFilled,
            cum_filled_qty: Qty::from_int(5).unwrap(),
            avg_fill_px: Price::from_int(100).unwrap(),
            fee_status: FeeStatus::ConfirmedZero,
            ts_ms: now_ms + 10,
            ts_precision: Default::default(),
            reason: None,
        };
        results.push(measure_batched(
            "2_oms_order_state_machine",
            1_000,
            2_000,
            32,
            |_| {
                let mut ord = base_ord.clone();
                black_box(ord.apply_report(&report));
            },
        ));
    }

    // 3. Risk veto + stop-loss evaluation with monotonic clock across populated pairs
    {
        let mut mkt = build_populated_market(now_ms);
        mkt.cfg.stale_book_ms = i64::MAX / 4;
        mkt.cfg.stale_funding_ms = i64::MAX / 4;
        let mut oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), now_ms).unwrap();
        seed_two_active_pairs(&mut oms, now_ms);
        let mut risk = RiskManager::new(RiskConfig::default(), None);
        let sample_intent = StrategyIntent::OpenPair {
            pair_id: "SOL:bulk:lighter".into(),
            symbol: "SOL".into(),
            category: AssetCategory::Crypto,
            long_venue: Venue::Bulk,
            short_venue: Venue::Lighter,
            maker_venue: Venue::Bulk,
            maker_side: Side::Buy,
            taker_venue: Venue::Lighter,
            taker_side: Side::Sell,
            mode: PairExecutionMode::MakerTaker,
            qty: Qty::from_int(2).unwrap(),
            maker_limit_px: Price::from_int(100).unwrap(),
            taker_limit_px: Price::from_int(100).unwrap(),
            target_notional: Usd::from_dollars(200),
            entry_basis_bps: Bps::ZERO,
            reason: "bench".into(),
        };
        results.push(measure_batched(
            "3_risk_veto_and_stoploss_mono",
            500,
            2_000,
            16,
            |i| {
                let ts = now_ms + (i as i64) * 50; // strictly monotonic!
                black_box(risk.check_intent(&sample_intent, &oms, &mkt, ts));
                black_box(risk.evaluate_tick(Usd::from_dollars(10), &oms, &mkt, ts));
            },
        ));
    }

    // 4. EMS routing checks against POPULATED OMS (2 active pairs, batched for accurate ns resolution)
    {
        let mkt = build_populated_market(now_ms);
        let mut oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), now_ms).unwrap();
        seed_two_active_pairs(&mut oms, now_ms);
        let mut ems = Ems::new(EmsConfig::default());
        ems.register_gateway(Arc::new(SimExchange::new(
            Venue::Bulk,
            Bps::ZERO,
            Bps::from_tenths(35),
        )))
        .unwrap();
        ems.register_gateway(Arc::new(SimExchange::new(
            Venue::Lighter,
            Bps::ZERO,
            Bps::ZERO,
        )))
        .unwrap();
        results.push(measure_batched(
            "4_ems_populated_routing_check",
            1_000,
            2_000,
            64,
            |_| {
                ems.drive_pending_hedges(&mut oms, &mkt, false, now_ms)
                    .unwrap();
                ems.drive_closing_pairs(&mut oms, &mkt, now_ms).unwrap();
                black_box(oms.positions().len());
            },
        ));
    }

    // 5a. Ledger duplicate dedup (in-memory hot path, 1000-fill table)
    {
        let mut storage = Storage::open_in_memory().unwrap();
        let mut ledger = Ledger::new();
        for i in 0..1_000 {
            let side = if i % 2 == 0 { Side::Buy } else { Side::Sell };
            let _ = ledger.ingest_fill(
                &mut storage,
                FillRecord {
                    environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
                    venue: Venue::Bulk,
                    account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
                    fill_id: format!("seed-{i}"),
                    client_order_id: Some("cid-s".into()),
                    exchange_order_id: Some("oid-s".into()),
                    pair_id: Some("SOL:bulk:lighter".into()),
                    symbol: "SOL".into(),
                    side,
                    qty: Qty::from_int(1).unwrap(),
                    price: Price::from_int(100).unwrap(),
                    fee_status: FeeStatus::ConfirmedZero,
                    settle_ts_ms: now_ms + i,
                    backfill_ts_ms: now_ms + i,
                },
            );
        }
        let dup_fill = FillRecord {
            environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
            venue: Venue::Bulk,
            account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
            fill_id: "seed-500".into(),
            client_order_id: Some("cid-s".into()),
            exchange_order_id: Some("oid-s".into()),
            pair_id: Some("SOL:bulk:lighter".into()),
            symbol: "SOL".into(),
            side: Side::Buy,
            qty: Qty::from_int(1).unwrap(),
            price: Price::from_int(100).unwrap(),
            fee_status: FeeStatus::ConfirmedZero,
            settle_ts_ms: now_ms + 500,
            backfill_ts_ms: now_ms + 500,
        };
        results.push(measure_batched(
            "5a_ledger_dup_dedup_inmem",
            500,
            2_000,
            16,
            |_| {
                black_box(ledger.ingest_fill(&mut storage, dup_fill.clone()).unwrap());
            },
        ));

        // 5b. Ledger NEW unique fill + FIFO match + SQLite transaction commit!
        results.push(measure_batched(
            "5b_ledger_new_fill_fifo_sqlite",
            100,
            1_000,
            1,
            |i| {
                let side = if i % 2 == 0 { Side::Buy } else { Side::Sell };
                black_box(
                    ledger
                        .ingest_fill(
                            &mut storage,
                            FillRecord {
                                environment: trading_core::model::DEFAULT_ACCOUNT_ENV.to_string(),
                                venue: Venue::Bulk,
                                account_id: trading_core::model::DEFAULT_ACCOUNT_ID.to_string(),
                                fill_id: format!("new-fill-{i}"),
                                client_order_id: Some("cid-n".into()),
                                exchange_order_id: Some("oid-n".into()),
                                pair_id: Some("SOL:bulk:lighter".into()),
                                symbol: "SOL".into(),
                                side,
                                qty: Qty::from_int(1).unwrap(),
                                price: Price::from_int(100 + (i % 3) as i64).unwrap(),
                                fee_status: FeeStatus::Reported(Usd::from_cents(5)),
                                settle_ts_ms: now_ms + 10_000 + i as i64,
                                backfill_ts_ms: now_ms + 10_000 + i as i64,
                            },
                        )
                        .unwrap(),
                );
            },
        ));
    }

    // 6. Strategy scan -> non-empty intent -> Risk check (asserts intents.len() > 0!)
    {
        let mkt = build_populated_market(now_ms);
        let oms = SingleWriterOms::recover(Storage::open_in_memory().unwrap(), now_ms).unwrap();
        let ledger = Ledger::new();
        let risk = RiskManager::new(RiskConfig::default(), None);
        let mut strat = FundingArbStrategy::new(FundingArbConfig::synthetic_fixture());
        let mut intents = Vec::with_capacity(16);
        results.push(measure_batched(
            "6_scan_to_intent_12sym_4ven",
            500,
            2_000,
            4,
            |_| {
                intents.clear();
                let ctx = StrategyContext {
                    now_ms,
                    market: &mkt,
                    oms: &oms,
                    ledger: &ledger,
                    risk: &risk,
                };
                strat.on_tick(&ctx, &mut intents);
                assert!(
                    !intents.is_empty(),
                    "benchmark MUST verify strategy actually emits an OpenPair intent!"
                );
                for intent in &intents {
                    black_box(risk.check_intent(intent, &oms, &mkt, now_ms));
                }
            },
        ));
    }

    // 7. Full TradingEngine::on_tick with in-memory SQLite + SimExchange (realistic tick cycle)
    {
        let bulk = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::from_tenths(35));
        let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
        bulk.set_auto_fill_maker(true);
        let mkt = build_populated_market(now_ms);
        for ex in [&bulk, &lighter] {
            for sym in mkt.known_symbols() {
                let book = mkt.check_book_usable(Venue::Bulk, sym, now_ms).unwrap();
                ex.set_book(
                    sym,
                    book.best_bid().unwrap(),
                    book.best_ask().unwrap(),
                    Qty::from_int(500).unwrap(),
                );
            }
        }
        let mut engine = TradingEngine::recover(
            EngineConfig::default(),
            Storage::open_in_memory().unwrap(),
            Box::new(FundingArbStrategy::new(
                FundingArbConfig::synthetic_fixture(),
            )),
            now_ms,
        )
        .unwrap();
        engine.register_gateway(Arc::new(bulk)).unwrap();
        engine.register_gateway(Arc::new(lighter)).unwrap();
        engine.market = mkt;
        engine.market.cfg.stale_book_ms = i64::MAX / 4;
        engine.market.cfg.stale_funding_ms = i64::MAX / 4;
        // First tick opens a real paired position through SimExchange + SQLite + Ledger!
        engine.on_tick(now_ms).unwrap();
        assert!(!engine.oms.positions().is_empty());
        assert_eq!(engine.ledger.fill_count(), 2);
        assert!(engine
            .oms
            .positions()
            .values()
            .all(|p| p.state == PairState::PairedActive));

        results.push(measure_batched(
            "7_engine_full_tick_sqlite_sim",
            100,
            1_000,
            1,
            |i| {
                engine.on_tick(now_ms + (i as i64) * 50).unwrap();
            },
        ));
    }

    // Bounded input queue under pressure. Measure an explicit full response, never drop silently.
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    tx.send(0usize).unwrap();
    results.push(measure_batched(
        "8_queue_full_try_send",
        100,
        500,
        64,
        |i| {
            assert!(matches!(
                tx.try_send(i),
                Err(std::sync::mpsc::TrySendError::Full(_))
            ));
        },
    ));
    assert_eq!(rx.recv().unwrap(), 0);

    // File WAL, real simulator matching and all four opening/closing deltas per sample.
    let dir = tempfile::tempdir().unwrap();
    let mut oms = SingleWriterOms::recover(
        Storage::open_file(&dir.path().join("bench.db")).unwrap(),
        now_ms,
    )
    .unwrap();
    let mut ems = Ems::new(Default::default());
    let mut ledger = Ledger::new();
    let mkt = build_populated_market(now_ms);
    for venue in [Venue::Bulk, Venue::Lighter] {
        let ex = SimExchange::new(venue, Bps::ZERO, Bps::ZERO);
        ex.set_auto_fill_maker(true);
        ex.set_book(
            "SOL",
            Price::from_f64_lossy(99.99).unwrap(),
            Price::from_f64_lossy(100.01).unwrap(),
            Qty::from_int(100).unwrap(),
        );
        ems.register_gateway(Arc::new(ex)).unwrap();
    }
    results.push(measure_batched(
        "9_file_wal_sim_roundtrip",
        10,
        100,
        1,
        |i| {
            let ts = now_ms + i as i64;
            let id = format!("round-{i}");
            let intent = StrategyIntent::OpenPair {
                pair_id: id.clone(),
                symbol: "SOL".into(),
                category: AssetCategory::Crypto,
                long_venue: Venue::Bulk,
                short_venue: Venue::Lighter,
                maker_venue: Venue::Bulk,
                maker_side: Side::Buy,
                taker_venue: Venue::Lighter,
                taker_side: Side::Sell,
                mode: PairExecutionMode::MakerTaker,
                qty: Qty::from_int(1).unwrap(),
                maker_limit_px: Price::from_f64_lossy(99.99).unwrap(),
                taker_limit_px: Price::from_f64_lossy(99.9).unwrap(),
                target_notional: Usd::from_dollars(100),
                entry_basis_bps: Bps::ZERO,
                reason: "benchmark".into(),
            };
            ems.execute_open_pair(&mut oms, &mkt, intent, false, ts)
                .unwrap();
            assert_eq!(oms.position(&id).unwrap().state, PairState::PairedActive);
            ems.execute_close_pair(&mut oms, &mkt, &id, true, "benchmark".into(), ts)
                .unwrap();
            assert_eq!(oms.position(&id).unwrap().state, PairState::Flat);
            assert_eq!(ems.drain_execution_fills().len(), 4);
        },
    ));
    let state = oms.storage().load_all().unwrap();
    assert_eq!(state.fills.len(), 440);
    results.push(measure_batched("10_wal_load_rebuild_440", 2, 30, 1, |_| {
        ledger = Ledger::rebuild_from_storage(&oms.storage().load_all().unwrap());
        assert_eq!(ledger.fill_count(), 440);
    }));
    println!("=== trading-core Single-Machine Offline Microbenchmark (release, offline) ===");
    println!(
        "{:<32} | {:>5}x{:<2} | {:>8} | {:>8} | {:>8} | {:>9} | {:>11} | alloc/op",
        "Benchmark", "Smpl", "B", "p50 (ns)", "p95 (ns)", "p99 (ns)", "mean (ns)", "ops/sec"
    );
    println!("{}", "-".repeat(102));
    for r in results {
        println!(
            "{:<32} | {:>5}x{:<2} | {:>8.1} | {:>8.1} | {:>8.1} | {:>9.1} | {:>11.0} | {:.2}",
            r.name,
            r.samples,
            r.batch_size,
            r.p50_ns,
            r.p95_ns,
            r.p99_ns,
            r.mean_ns,
            r.ops_per_sec,
            r.allocs
        );
    }
}

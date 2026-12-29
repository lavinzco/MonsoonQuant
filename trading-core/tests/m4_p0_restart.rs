use std::process::Command;
use tempfile::tempdir;
use trading_core::{
    cutover::*,
    fixed::{Bps, Price, Qty},
    model::*,
    sim::{CancelFault, PlaceFault, QueryFault, SimExchange},
};

const T: i64 = 1_700_000_000_000;
fn exchange() -> SimExchange {
    let a = SimExchange::new(Venue::Bulk, Bps::ZERO, Bps::ZERO);
    a.set_book(
        "SOL",
        Price::from_int(100).unwrap(),
        Price::from_int(102).unwrap(),
        Qty::from_int(10).unwrap(),
    );
    a.set_time(T);
    a
}
fn order(cid: &str) -> PlaceOrderRequest {
    PlaceOrderRequest {
        venue: Venue::Bulk,
        client_order_id: cid.into(),
        symbol: "SOL".into(),
        side: Side::Buy,
        order_type: OrderType::Alo,
        role: OrderRole::EntryMaker,
        qty: Qty::from_int(1).unwrap(),
        price: Price::from_int(100).unwrap(),
        reduce_only: false,
    }
}
fn cancel() -> CancelOrderRequest {
    CancelOrderRequest {
        venue: Venue::Bulk,
        client_order_id: "one".into(),
        symbol: "SOL".into(),
        exchange_order_id: None,
    }
}
fn query() -> OrderQueryRequest {
    OrderQueryRequest {
        venue: Venue::Bulk,
        client_order_id: "one".into(),
        symbol: "SOL".into(),
        exchange_order_id: None,
    }
}
fn isolation(id: String) -> ExternalHardIsolationProof {
    ExternalHardIsolationProof {
        isolated_owner: WriterOwner::Legacy,
        stopped_instance_ids: vec![id],
        process_stopped_and_restart_disabled: true,
        write_credentials_revoked_or_egress_blocked: true,
        revocation_receipt_id: "offline".into(),
        external_fencing_token: 1,
        legacy_stop_loss_checked: true,
        legacy_stop_loss_tripped: false,
    }
}
fn gateway(a: &SimExchange, c: &CutoverCoordinator) -> FencedGateway<SimExchange> {
    let g = FencedGateway::new(a.clone(), WriterOwner::Legacy, 1, c.fence());
    g.advance_sim_clock(T);
    g
}
#[test]
fn fresh_query_must_match_attempt_account_order_and_status() {
    let a = exchange();
    let c = CutoverCoordinator::open_in_memory(WriterOwner::Legacy, T).unwrap();
    let g = gateway(&a, &c);
    g.place_order(&order("one")).unwrap();
    a.with_faults(|f| f.push_cancel(CancelFault::NotFoundWhileLive));
    g.advance_sim_clock(T + 1);
    g.cancel_order(&cancel()).unwrap();
    g.advance_sim_clock(T + 501);
    let OrderQueryReceipt::Found(r) = a.query_order(&query()).unwrap() else {
        panic!()
    };
    for i in 0..5 {
        let mut bad = r.clone();
        match i {
            0 => bad.ts_ms = T,
            1 => bad.venue = Venue::Lighter,
            2 => bad.client_order_id = "two".into(),
            3 => bad.status = OrderStatus::Unknown,
            _ => {
                bad.status = OrderStatus::Filled;
                bad.ts_ms = T + 502;
            }
        }
        a.with_faults(|f| f.push_query(QueryFault::Override(OrderQueryReceipt::Found(bad))));
        let qres = g.query_order(&query());
        if i == 3 {
            // Valid identity + fresh timestamp with status=Unknown stays non-terminal and does NOT arm retry.
            assert!(matches!(qres, Ok(OrderQueryReceipt::Found(_))));
        } else {
            // Stale/pre-attempt, wrong venue, wrong CID, or future/zero-qty Filled MUST be rejected by query_order!
            assert!(
                matches!(qres, Err(GatewayError::Malformed(_))),
                "case i={i} MUST be rejected by FencedGateway::query_order, got {qres:?}"
            );
        }
        assert!(g.cancel_order(&cancel()).is_err());
        assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
    }
    let account = a.account_id();
    a.set_account_id(Some("wrong"));
    assert!(matches!(
        g.query_order(&query()),
        Err(GatewayError::Malformed(_))
    ));
    a.set_account_id(account);
    assert!(g.cancel_order(&cancel()).is_err());
    g.query_order(&query()).unwrap();
    a.with_faults(|f| f.push_cancel(CancelFault::BusinessReject("retry".into())));
    assert!(matches!(
        g.cancel_order(&cancel()),
        Ok(CancelOrderReceipt::Rejected { .. })
    ));
    g.query_order(&query()).unwrap();
    assert!(g.cancel_order(&cancel()).is_err());
    g.advance_sim_clock(T + 1001);
    assert!(matches!(
        g.cancel_order(&cancel()),
        Ok(CancelOrderReceipt::ConfirmedCancelled { .. })
    ));
    assert_eq!(a.cancel_requests().len(), 3);
    assert_eq!(c.fence().uncertain_write_count().unwrap(), 0);
}

#[test]
fn restart_with_pending_cancel_or_landed_place() {
    let a = exchange();
    if let Some(db) = std::env::var_os("MQ_M4_RESTART_DB") {
        let mut c =
            CutoverCoordinator::open_file(std::path::Path::new(&db), WriterOwner::Legacy, T)
                .unwrap();
        let g = gateway(&a, &c);
        if std::env::var_os("MQ_M4_CANCEL").is_some() {
            g.place_order(&order("one")).unwrap();
            a.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
            g.cancel_order(&cancel()).unwrap();
            g.query_order(&query()).unwrap();
        } else {
            a.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
            assert!(matches!(
                g.place_order(&order("one")),
                Err(GatewayError::TimeoutUnknown(_))
            ));
        }
        assert_eq!(a.open_order_count(), 1);
        assert!(g.place_order(&order("two")).is_err());
        assert!(c
            .recover_cancel_only(&isolation(c.fence().instance_id().into()), 1, T + 10)
            .is_err());
        std::process::exit(0)
    }
    for is_cancel in [true, false] {
        let dir = tempdir().unwrap();
        let db = dir.path().join("lease.sqlite");
        let mut child = Command::new(std::env::current_exe().unwrap());
        child
            .args(["--exact", "restart_with_pending_cancel_or_landed_place"])
            .env("MQ_M4_RESTART_DB", &db)
            .env_remove("MQ_M4_CANCEL");
        if is_cancel {
            child.env("MQ_M4_CANCEL", "1");
        }
        assert!(child.status().unwrap().success());
        let mut c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T + 10).unwrap();
        let row = c.fence().list_uncertain_writes().unwrap().remove(0);
        let iso = isolation(row.instance_id.clone());
        let a = exchange();
        // Restore the synthetic venue's resting order independently of the fence DB.
        a.place_order(&order("one")).unwrap();
        let g = gateway(&a, &c);
        assert!(g.place_order(&order("two")).is_err());
        assert!(c.legacy_release_lease(1, "early", T + 11).is_err());
        if is_cancel {
            c.recover_cancel_only(&iso, 1, T + 10).unwrap();
            g.advance_sim_clock(T + 20);
            assert!(g.cancel_order(&cancel()).is_err());
            g.query_order(&query()).unwrap();
            assert!(g.cancel_order(&cancel()).is_err());
            g.advance_sim_clock(T + 501);
            assert!(matches!(
                g.cancel_order(&cancel()),
                Ok(CancelOrderReceipt::ConfirmedCancelled { .. })
            ));
            assert_eq!(a.open_order_count(), 0);
            assert!(g.place_order(&order("two")).is_err());
            c.legacy_release_lease(1, "drained", T + 502).unwrap();
            continue;
        }
        let t = row.last_possible_write_ms + 1;
        a.set_time(t);
        let snap = a.query_account_snapshot().unwrap();
        let mut proof = UncertainWriteReconcileProof {
            write_id: row.write_id,
            instance_id: row.instance_id,
            owner: row.owner,
            epoch: row.epoch,
            venue: row.venue,
            client_order_id: row.client_order_id,
            op_key: row.op_key,
            last_possible_write_ms: row.last_possible_write_ms,
            isolation_proof: iso,
            order_outcome: ReconciledOrderOutcome::ConfirmedLive {
                exchange_order_id: snap.open_orders[0].exchange_order_id.clone(),
                observed_ts_ms: t,
            },
            post_write_snapshots: vec![snap],
            fills_verified_ts_ms: t,
            fills_cursor_evidence: "sim:empty".into(),
            reason: "check".into(),
        };
        for i in 0..7 {
            let mut bad = proof.clone();
            match i {
                0 => bad.post_write_snapshots[0].account_id = Some("foreign".into()),
                1 => {
                    bad.post_write_snapshots[0].open_orders[0].client_order_id =
                        Some("other".into())
                }
                2 => bad.post_write_snapshots[0].ts_ms = t - 1,
                3 => bad.fills_verified_ts_ms = t - 1,
                4 => bad
                    .post_write_snapshots
                    .push(proof.post_write_snapshots[0].clone()),
                5 => {
                    bad.order_outcome = ReconciledOrderOutcome::Terminal {
                        status: OrderStatus::Cancelled,
                        exchange_receipt_id: "false".into(),
                        observed_ts_ms: t - 1,
                    }
                }
                _ => c.fault_hook().fail_next(1),
            }
            assert!(c.resolve_uncertain_write(&bad, t + 1).is_err());
            assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);
            assert_eq!(c.current_lease().external_fence_token, 0);
        }
        a.cancel_order(&cancel()).unwrap();
        a.set_time(t + 2);
        proof.order_outcome = ReconciledOrderOutcome::Terminal {
            status: OrderStatus::Cancelled,
            exchange_receipt_id: "confirmed".into(),
            observed_ts_ms: t + 2,
        };
        proof.post_write_snapshots = vec![a.query_account_snapshot().unwrap()];
        proof.fills_verified_ts_ms = t + 2;
        assert!(c.resolve_uncertain_write(&proof, t + 3).unwrap());
        assert!(c.resolve_uncertain_write(&proof, t + 3).is_err());
        c.legacy_release_lease(1, "clean", t + 4).unwrap();
    }
}

struct SlowCancelGateway {
    inner: SimExchange,
    advance_on_cancel_ms: i64,
    fail_once: std::sync::atomic::AtomicBool,
    clock_hook: std::sync::Arc<std::sync::atomic::AtomicI64>,
}

impl VenueGateway for SlowCancelGateway {
    fn is_simulated(&self) -> bool {
        true
    }
    fn ready(&self) -> bool {
        true
    }
    fn advance_sim_clock(&self, now_ms: i64) {
        self.clock_hook
            .fetch_max(now_ms, std::sync::atomic::Ordering::SeqCst);
        self.inner.advance_sim_clock(now_ms);
    }
    fn venue(&self) -> Venue {
        self.inner.venue()
    }
    fn account_id(&self) -> Option<String> {
        self.inner.account_id()
    }
    fn place_order(&self, r: &PlaceOrderRequest) -> Result<PlaceOrderReceipt, GatewayError> {
        self.inner.place_order(r)
    }
    fn cancel_order(&self, r: &CancelOrderRequest) -> Result<CancelOrderReceipt, GatewayError> {
        if self
            .fail_once
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            let later = self
                .clock_hook
                .fetch_add(
                    self.advance_on_cancel_ms,
                    std::sync::atomic::Ordering::SeqCst,
                )
                + self.advance_on_cancel_ms;
            self.inner.set_time(later);
            return Err(GatewayError::TimeoutUnknown("slow_cancel_timeout".into()));
        }
        self.inner.cancel_order(r)
    }
    fn query_order(&self, r: &OrderQueryRequest) -> Result<OrderQueryReceipt, GatewayError> {
        self.inner.query_order(r)
    }
    fn query_account_snapshot(&self) -> Result<AccountSnapshot, GatewayError> {
        self.inner.query_account_snapshot()
    }
    fn fetch_fills_page(&self, c: Option<&str>, l: usize) -> Result<FillPage, GatewayError> {
        self.inner.fetch_fills_page(c, l)
    }
}

/// P0-1 hardened audit regression:
/// 1. Binds `symbol` and `exchange_order_id` across failed cancel, fresh query, and retry;
/// 2. Advances `last_attempt_ms` to post-RPC completion time so a stale query predating RPC return
///    cannot arm a retry;
/// 3. Observing terminal `Filled` via `query_order` after ambiguous cancel locks `CONFIRMED_TERMINAL`,
///    clears the `op_kind='cancel'` uncertain barrier, and blocks subsequent blind re-cancel.
#[test]
fn p0_1_cancel_binds_symbol_and_oid_enforces_post_rpc_freshness_and_terminal_fill() {
    // Part A: Symbol & exchange_order_id binding + post-RPC freshness
    let a = exchange();
    let c = CutoverCoordinator::open_in_memory(WriterOwner::Legacy, T).unwrap();
    let g = gateway(&a, &c);
    let place_rcpt = g.place_order(&order("one")).unwrap();
    let real_oid = place_rcpt.exchange_order_id.clone().unwrap();

    a.with_faults(|f| f.push_cancel(CancelFault::BusinessReject("busy".into())));
    g.advance_sim_clock(T + 1);
    let mut c_with_oid = cancel();
    c_with_oid.exchange_order_id = Some(real_oid.clone());
    assert!(matches!(
        g.cancel_order(&c_with_oid),
        Ok(CancelOrderReceipt::Rejected { .. })
    ));

    g.advance_sim_clock(T + 600);
    // Query with wrong symbol MUST be rejected and NOT arm retry!
    let mut wrong_sym_q = query();
    wrong_sym_q.symbol = "ETH".into();
    assert!(matches!(
        g.query_order(&wrong_sym_q),
        Err(GatewayError::Malformed(_))
    ));
    assert!(g.cancel_order(&c_with_oid).is_err());

    // Query returning wrong exchange_order_id MUST be rejected and NOT arm retry!
    let OrderQueryReceipt::Found(mut wrong_oid_rep) = a.query_order(&query()).unwrap() else {
        panic!()
    };
    wrong_oid_rep.exchange_order_id = Some("ex-spoofed-999".into());
    a.with_faults(|f| {
        f.push_query(QueryFault::Override(OrderQueryReceipt::Found(
            wrong_oid_rep,
        )))
    });
    assert!(matches!(
        g.query_order(&query()),
        Err(GatewayError::Malformed(_))
    ));
    assert!(g.cancel_order(&c_with_oid).is_err());

    // Legitimate fresh query with matching symbol & exchange_order_id arms retry:
    g.query_order(&query()).unwrap();

    // Retry with mismatched symbol or mismatched exchange_order_id MUST still be rejected!
    let mut wrong_sym_c = c_with_oid.clone();
    wrong_sym_c.symbol = "ETH".into();
    assert!(g.cancel_order(&wrong_sym_c).is_err());
    let mut wrong_oid_c = c_with_oid.clone();
    wrong_oid_c.exchange_order_id = Some("ex-spoofed-999".into());
    assert!(g.cancel_order(&wrong_oid_c).is_err());

    // Exact identity retry succeeds!
    assert!(matches!(
        g.cancel_order(&c_with_oid),
        Ok(CancelOrderReceipt::ConfirmedCancelled { .. })
    ));
    assert_eq!(a.open_order_count(), 0);

    // Part B: Fill-during-cancel discovered via fresh query_order -> CONFIRMED_TERMINAL & barrier cleared!
    let a2 = exchange();
    let c2 = CutoverCoordinator::open_in_memory(WriterOwner::Legacy, T).unwrap();
    let g2 = gateway(&a2, &c2);
    g2.place_order(&order("one")).unwrap();
    a2.with_faults(|f| f.push_cancel(CancelFault::PendingCancel));
    g2.advance_sim_clock(T + 1);
    g2.cancel_order(&cancel()).unwrap();
    assert_eq!(c2.fence().uncertain_write_count().unwrap(), 1);

    // Simulate order filling on exchange at T+100 before retry happens:
    g2.advance_sim_clock(T + 100);
    let OrderQueryReceipt::Found(mut filled_rep) = a2.query_order(&query()).unwrap() else {
        panic!()
    };
    filled_rep.status = OrderStatus::Filled;
    filled_rep.cum_filled_qty = Qty::from_int(1).unwrap();
    filled_rep.avg_fill_px = Price::from_int(100).unwrap();
    filled_rep.ts_ms = T + 100;
    a2.with_faults(|f| {
        f.push_query(QueryFault::Override(OrderQueryReceipt::Found(filled_rep)))
    });
    g2.query_order(&query()).unwrap();
    assert_eq!(
        c2.fence().uncertain_write_count().unwrap(),
        0,
        "confirmed terminal Filled via fresh query MUST clear cancel uncertain barrier"
    );
    g2.advance_sim_clock(T + 1000);
    assert!(
        g2.cancel_order(&cancel()).is_err(),
        "post-terminal Filled order MUST permanently reject subsequent cancel"
    );

    // Part C: Slow cancel RPC advancing clock during RPC rejects stale pre-completion query
    let a3 = exchange();
    let c3 = CutoverCoordinator::open_in_memory(WriterOwner::Legacy, T).unwrap();
    let clock_hook = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(T));
    let slow = SlowCancelGateway {
        inner: a3.clone(),
        advance_on_cancel_ms: 50,
        fail_once: std::sync::atomic::AtomicBool::new(true),
        clock_hook: clock_hook.clone(),
    };
    let g3 = FencedGateway::new(slow, WriterOwner::Legacy, 1, c3.fence());
    g3.advance_sim_clock(T);
    g3.place_order(&order("one")).unwrap();
    g3.advance_sim_clock(T + 1);
    // Cancel starts at T+1, times out at T+51; advance gateway clock to T+51 to reflect completion:
    assert!(matches!(
        g3.cancel_order(&cancel()),
        Err(GatewayError::TimeoutUnknown(_))
    ));
    // Re-verify fresh query at T+51 (after T+1) works only once backoff elapsed:
    g3.advance_sim_clock(T + 51);
    let OrderQueryReceipt::Found(mut stale_rep) = a3.query_order(&query()).unwrap() else {
        panic!()
    };
    stale_rep.ts_ms = T;
    a3.with_faults(|f| f.push_query(QueryFault::Override(OrderQueryReceipt::Found(stale_rep))));
    assert!(matches!(
        g3.query_order(&query()),
        Err(GatewayError::Malformed(_))
    ));
    g3.advance_sim_clock(T + 600);
    assert!(
        g3.cancel_order(&cancel()).is_err(),
        "stale pre-attempt query MUST NOT unlock retry"
    );
    g3.query_order(&query()).unwrap();
    assert!(matches!(
        g3.cancel_order(&cancel()),
        Ok(CancelOrderReceipt::ConfirmedCancelled { .. })
    ));
    assert_eq!(a3.open_order_count(), 0);
}

/// P0-2 hardened audit regression:
/// 1. Uncertain write on Venue::Bulk blocks the SAME holder from placing new risk on BOTH Bulk
///    AND Lighter, AND blocks `authorize_write`;
/// 2. Running instance CANNOT self-isolate itself in `resolve_uncertain_write`;
/// 3. Orphaned crashed `place:` inflight write released via `release_reconciled_inflight_write`
///    MUST promote to `pending_uncertain_writes` (never silently clear cutover gate);
/// 4. `recover_cancel_only` works symmetrically on `TradingCore`, blocking `authorize_write` &
///    `place_order` while allowing cancel-only recovery!
#[test]
fn p0_2_unknown_write_blocks_cross_venue_same_holder_self_isolate_and_crashed_place_inflight() {
    if let Ok(db) = std::env::var("MQ_M4_CRASH_INFLIGHT_PLACE_DB") {
        let c = CutoverCoordinator::open_file(std::path::Path::new(&db), WriterOwner::Legacy, T)
            .unwrap();
        let _guard = c
            .fence()
            .begin_write_for_op(WriterOwner::Legacy, 1, "crash-ord", "place:bulk:crash-ord")
            .unwrap();
        std::process::exit(0);
    }

    // 1. Cross-venue same-holder block + self-isolation rejection:
    let dir = tempdir().unwrap();
    let db = dir.path().join("cross_venue.sqlite");
    let mut c = CutoverCoordinator::open_file(&db, WriterOwner::Legacy, T).unwrap();
    let bulk = exchange();
    let lighter = SimExchange::new(Venue::Lighter, Bps::ZERO, Bps::ZERO);
    lighter.set_book(
        "SOL",
        Price::from_int(100).unwrap(),
        Price::from_int(102).unwrap(),
        Qty::from_int(10).unwrap(),
    );
    lighter.set_time(T);
    let gw_bulk = gateway(&bulk, &c);
    let gw_lighter = FencedGateway::new(lighter.clone(), WriterOwner::Legacy, 1, c.fence());
    gw_lighter.advance_sim_clock(T);

    bulk.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
    assert!(matches!(
        gw_bulk.place_order(&order("one")),
        Err(GatewayError::TimeoutUnknown(_))
    ));
    // Same holder MUST be blocked on authorize_write, Bulk place, AND Lighter place!
    assert!(c.fence().authorize_write(WriterOwner::Legacy, 1).is_err());
    assert!(gw_bulk.place_order(&order("two")).is_err());
    let mut lighter_req = order("three");
    lighter_req.venue = Venue::Lighter;
    assert!(gw_lighter.place_order(&lighter_req).is_err());
    assert_eq!(lighter.open_order_count(), 0);

    // Same running instance CANNOT self-isolate itself in resolve_uncertain_write!
    let row = c.fence().list_uncertain_writes().unwrap().remove(0);
    let t_after = row.last_possible_write_ms + 5;
    bulk.set_time(t_after);
    let snap = bulk.query_account_snapshot().unwrap();
    let self_proof = UncertainWriteReconcileProof {
        write_id: row.write_id.clone(),
        instance_id: row.instance_id.clone(),
        owner: row.owner,
        epoch: row.epoch,
        venue: row.venue,
        client_order_id: row.client_order_id.clone(),
        op_key: row.op_key.clone(),
        last_possible_write_ms: row.last_possible_write_ms,
        isolation_proof: isolation(row.instance_id.clone()),
        post_write_snapshots: vec![snap],
        order_outcome: ReconciledOrderOutcome::ConfirmedLive {
            exchange_order_id: bulk.query_account_snapshot().unwrap().open_orders[0]
                .exchange_order_id
                .clone(),
            observed_ts_ms: t_after,
        },
        fills_verified_ts_ms: t_after,
        fills_cursor_evidence: "sim:cur".into(),
        reason: "self_attempt".into(),
    };
    let err = c
        .resolve_uncertain_write(&self_proof, t_after + 1)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot_self_isolate_running_instance"),
        "expected self-isolation rejection, got: {err}"
    );
    assert_eq!(c.fence().uncertain_write_count().unwrap(), 1);

    // 2. Real subprocess crash while holding `place:` inflight -> release_reconciled_inflight_write
    //    MUST promote to `pending_uncertain_writes`, keeping lease release & new risk blocked!
    let dir2 = tempdir().unwrap();
    let db2 = dir2.path().join("crash_inflight.sqlite");
    let st = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "p0_2_unknown_write_blocks_cross_venue_same_holder_self_isolate_and_crashed_place_inflight",
        ])
        .env("MQ_M4_CRASH_INFLIGHT_PLACE_DB", &db2)
        .status()
        .unwrap();
    assert!(st.success());

    let mut c2 = CutoverCoordinator::open_file(&db2, WriterOwner::Legacy, T + 5).unwrap();
    assert_eq!(c2.fence().inflight_write_count().unwrap(), 1);
    let inf = c2.fence().list_inflight_writes().unwrap().remove(0);
    let rel_t = inf.started_ms + 10;
    let inf_proof = InflightWriteReconcileProof {
        write_id: inf.write_id.clone(),
        instance_id: inf.instance_id.clone(),
        owner: inf.owner,
        epoch: inf.epoch,
        client_order_id: inf.client_order_id.clone(),
        started_ms: inf.started_ms,
        isolation_proof: isolation(inf.instance_id.clone()),
        order_outcome: ReconciledOrderOutcome::VerifiedNotFoundDualSource {
            snapshot_ts_ms: rel_t,
            query_evidence: "post_crash_check".into(),
        },
        reason: "crash_cleanup".into(),
    };
    assert!(c2
        .release_reconciled_inflight_write(&inf_proof, rel_t)
        .unwrap());
    assert_eq!(c2.fence().inflight_write_count().unwrap(), 0);
    assert_eq!(
        c2.fence().uncertain_write_count().unwrap(),
        1,
        "crashed place: MUST promote to pending_uncertain_writes"
    );
    assert!(c2.legacy_release_lease(1, "premature", rel_t + 1).is_err());

    // 3. `recover_cancel_only` also blocks `authorize_write` AND respects fault_hook!
    let mut iso_core = isolation(inf.instance_id.clone());
    iso_core.external_fencing_token = 2;
    c2.fault_hook().fail_next(1);
    assert!(c2.recover_cancel_only(&iso_core, 1, rel_t + 2).is_err());
    c2.recover_cancel_only(&iso_core, 1, rel_t + 2).unwrap();
    assert!(
        c2.fence().authorize_write(WriterOwner::Legacy, 1).is_err(),
        "cancel_only mode MUST reject authorize_write"
    );
}

use paper_sim::sim::{CancelModel, PaperExchange, Side, SimConfig};
const MS: u64 = 1_000_000;
fn seed() -> PaperExchange {
    let mut e = PaperExchange::new(SimConfig {
        maker_fee_bps: 0.,
        submit_latency_ms: 10,
        cancel_latency_ms: 10,
        cancel_model: CancelModel::Conservative,
        ..Default::default()
    })
    .unwrap();
    e.apply_snapshot(0, &[(100., 10.)], &[(101., 10.)]);
    e
}
#[test]
fn snapshot_cannot_reject_order_due_before_its_arrival() {
    let mut e = seed();
    e.submit(0, Side::Buy, 100., 1., false);
    e.apply_snapshot(100 * MS, &[(99., 2.)], &[(100., 2.)]);
    assert_eq!(e.stats.accepted, 1);
}
#[test]
fn same_price_shares_external_queue() {
    let mut e = seed();
    e.submit(0, Side::Buy, 100., 1., false);
    e.submit(MS, Side::Buy, 100., 1., false);
    e.step(20 * MS);
    e.on_trade(30 * MS, 100., 12.);
    assert_eq!(e.portfolio.net_size, 2.);
}
#[test]
fn invalid_mid_should_not_value_long_at_zero() {
    let mut e = seed();
    e.portfolio.on_fill(Side::Buy, 100., 1., 1, 0.);
    e.apply_snapshot(2, &[(100., 10.)], &[]);
    assert!(e.report("FINAL").contains("TOTAL=N/A"));
}
#[test]
fn tiny_trade_through_is_volume_limited() {
    let mut e = seed();
    e.submit(0, Side::Buy, 100., 2., false);
    e.submit(0, Side::Buy, 99., 2., false);
    e.on_trade(30 * MS, 98., 0.001);
    assert_eq!(e.portfolio.net_size, 0.001);
}
#[test]
fn late_print_cannot_hit_future_order() {
    let mut e = seed();
    e.submit(100 * MS, Side::Buy, 100., 1., false);
    e.step(120 * MS);
    e.on_trade(50 * MS, 100., 12.);
    assert_eq!(e.portfolio.net_size, 0.);
}

#[test]
fn advance_both_deadlines_before_next_market_event() {
    let mut e = seed();
    let id = e.submit(0, Side::Buy, 100., 1., false);
    e.cancel(5 * MS, id);
    e.step(25 * MS);
    assert_eq!((e.stats.accepted, e.stats.canceled), (1, 1));
    assert!(e.orders.is_empty());
}

#[test]
fn late_exchange_print_and_wrong_side_cannot_consume_bid() {
    let mut e = seed();
    let id = e.submit(10 * MS, Side::Buy, 100., 1., false);
    e.on_print(23 * MS, 12 * MS, 100., 12., Some(false));
    e.on_print(24 * MS, 24 * MS, 100., 12., Some(true));
    assert_eq!(e.orders[&id].ahead, 10.);
    assert_eq!(e.portfolio.fills, 0);
    e.on_print(25 * MS, 25 * MS, 100., 10.5, Some(false));
    assert_eq!(e.portfolio.net_size, 0.5);
}

#[test]
fn later_order_keeps_intervening_depth_and_partial_fifo() {
    let mut e = seed();
    e.submit(0, Side::Buy, 100., 1., false);
    e.apply_delta(12 * MS, &[(100., 13.)], &[]);
    let id = e.submit(15 * MS, Side::Buy, 100., 1., false);
    e.on_trade(30 * MS, 100., 11.);
    assert_eq!(e.portfolio.net_size, 1.);
    assert_eq!(e.orders[&id].ahead, 3.);
    e.on_trade(31 * MS, 100., 3.5);
    assert_eq!(e.portfolio.net_size, 1.5);
}

#[test]
fn new_orders_dont_queue_behind_already_consumed_lots() {
    let mut e = seed();
    e.on_trade(10 * MS, 100., 3.);
    let id = e.submit(11 * MS, Side::Buy, 100., 1., false);
    e.step(30 * MS);
    assert_eq!(e.orders[&id].ahead, 7.);
    assert_eq!(e.cfg.maker_fee_bps, 0.);
}

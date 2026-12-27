//! Public WS only. Persist raw payloads before strategy decoding. Use the same
//! monotonic clock for paper-live and replay, independent of playback speed.
use super::*;
use anyhow::{bail, ensure};
use guard::{RiskGuard, RiskVerdict};
use marketdata::{hl_ref::HlBboSample, lighter_ref::*};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    fs::File,
    io::{BufRead, BufReader, BufWriter, Write},
};
const SEC: u64 = 1_000_000_000;

#[derive(Serialize, Deserialize, Debug)]
struct Frame {
    seq: u64,
    mono_ns: u64,
    recv_ns: u64,
    venue: String,
    kind: String,
    data: Value,
}
struct Packet {
    mono_ns: u64,
    recv_ns: u64,
    venue: &'static str,
    kind: &'static str,
    data: Value,
}
type Tx = mpsc::Sender<Packet>;

async fn connect_feed(
    url: &str,
    venue: &'static str,
    subs: &[Value],
    start: Instant,
    tx: &Tx,
) -> Result<()> {
    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Error};
    let mut request = url.into_client_request()?;
    request
        .headers_mut()
        .insert("User-Agent", "fHFT-paper-recorder/1".parse()?);
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(12), connect_async(request))
        .await?
        .map_err(|err| {
            if let Error::Http(response) = &err {
                if let Some(body) = response.body() {
                    eprintln!(
                        "public WS handshake: {}",
                        String::from_utf8_lossy(&body[..body.len().min(200)])
                    );
                }
            }
            err
        })?;
    for sub in subs {
        ws.send(Message::Text(sub.to_string())).await?;
    }
    let mut reference = LighterRefBook::default();
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(45), ws.next())
            .await?
            .context("WS EOF")??;
        let Message::Text(raw) = msg else {
            if msg.is_close() {
                bail!("closed")
            }
            continue;
        };
        let received = now_ns();
        let mono = start.elapsed().as_nanos() as u64;
        let data: Value = serde_json::from_str(&raw)?;
        if data["type"] == "ping" {
            ws.send(Message::Text(json!({"type":"pong"}).to_string()))
                .await?;
            continue;
        }
        ensure!(
            data["error"].is_null() && data["type"] != "error",
            "subscription error"
        );
        if venue == "lighter" {
            if data["type"] == "subscribed/order_book" {
                reference.apply_snapshot(&data["order_book"]);
            }
            if data["type"] == "update/order_book" {
                ensure!(
                    reference.apply_delta(&data["order_book"]),
                    "Lighter nonce gap"
                );
            }
        }
        tx.try_send(Packet {
            mono_ns: mono,
            recv_ns: received,
            venue,
            kind: "frame",
            data,
        })
        .map_err(|_| anyhow::anyhow!("recorder queue full or closed"))?;
    }
}
async fn feed(
    url: String,
    venue: &'static str,
    subs: Vec<Value>,
    start: Instant,
    tx: Tx,
    mut reset: tokio::sync::watch::Receiver<()>,
) {
    let mut delay = 1;
    while !tx.is_closed() {
        let since = Instant::now();
        let err = tokio::select! {
            result = connect_feed(&url, venue, &subs, start, &tx) => match result {
                Ok(()) => return,
                Err(err) => err,
            },
            changed = reset.changed(), if venue=="lighter" => {
                if changed.is_err() {return;}
                // Re-subscribe for an independent reference snapshot after a BULK gap.
                continue;
            }
        };
        eprintln!("{venue} gap: {err}");
        if tx
            .send(Packet {
                mono_ns: start.elapsed().as_nanos() as u64,
                recv_ns: now_ns(),
                venue,
                kind: "gap",
                data: json!(err.to_string()),
            })
            .await
            .is_err()
        {
            break;
        }
        if let Some(tokio_tungstenite::tungstenite::Error::Http(response)) = err.downcast_ref() {
            if response.status().is_client_error() && response.status().as_u16() != 429 {
                // Keep the other feed recording, without retrying a permanent refusal.
                tx.closed().await;
                return;
            }
        }
        if since.elapsed().as_secs() >= 30 {
            delay = 1
        }
        tokio::time::sleep(Duration::from_secs(delay)).await;
        delay = (delay * 2).min(30);
    }
}

async fn stream<F: FnMut(Frame) -> Result<()>>(
    cli: &Cli,
    cfg: &AppConfig,
    mut emit: F,
) -> Result<()> {
    let c = &cfg.exchange;
    let symbol = &c.symbol;
    let asset = symbol
        .strip_suffix("-USD")
        .context("expected BASE-USD symbol")?;
    let id = if cli.bulk_only {
        None
    } else {
        let raw: Value = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?
            .get(&c.lighter_rest_details_url)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Some(parse_lighter_market_id(&raw, asset)?)
    };
    let start = Instant::now();
    let (tx, mut rx) = mpsc::channel(8192);
    let subs =
        ["l2Snapshot", "l2Delta", "trades", "ticker"].map(|ty| json!({"type":ty,"symbol":symbol}));
    let (refresh, reset) = tokio::sync::watch::channel(());
    let mut bulk = tokio::spawn(feed(
        c.ws_url.clone(),
        "bulk",
        vec![json!({"method":"subscribe","subscription":subs})],
        start,
        tx.clone(),
        reset.clone(),
    ));
    let url = c.lighter_ws_url.clone();
    let mut light = tokio::spawn(async move {
        if let Some(id) = id {
            feed(
                url,
                "lighter",
                ["order_book", "trade"]
                    .map(|k| json!({"type":"subscribe","channel":format!("{k}/{id}")}))
                    .to_vec(),
                start,
                tx,
                reset,
            )
            .await;
        } else {
            tx.closed().await;
        }
    });
    let mut seq = 0;
    let mut last = 0;
    let mut send = |p: Packet| {
        if p.venue == "bulk" && p.kind == "gap" {
            let _ = refresh.send(());
        }
        seq += 1;
        // Sequence follows arrival at the merger. Per-feed wall time is preserved.
        // Clamp only the replay clock when independent readers run concurrently.
        last = last.max(p.mono_ns);
        emit(Frame {
            seq,
            mono_ns: last,
            recv_ns: p.recv_ns,
            venue: p.venue.into(),
            kind: p.kind.into(),
            data: p.data,
        })
    };
    let control = |kind, data| Packet {
        venue: "control",
        kind,
        mono_ns: start.elapsed().as_nanos() as u64,
        recv_ns: now_ns(),
        data,
    };
    send(Packet {
        mono_ns: 0,
        ..control(
            "start",
            json!({"version":1,"symbol":symbol,"lighter_id":id,"bulk_only":cli.bulk_only}),
        )
    })?;
    let mut timer = tokio::time::interval(Duration::from_secs(1));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let stop = async {
        #[cfg(unix)]
        if let Ok(mut term) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            tokio::select! { _ = term.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
            return;
        }
        let _ = tokio::signal::ctrl_c().await;
    };
    tokio::pin!(stop);
    let duration = tokio::time::sleep(Duration::from_secs(cli.duration_secs));
    tokio::pin!(duration);
    loop {
        tokio::select! {
         _=&mut stop=>break,
         _=&mut duration=>break,
         _=&mut bulk=>bail!("BULK reader stopped"),
         _=&mut light=>bail!("Lighter reader stopped"),
         _=timer.tick()=>send(control("clock",Value::Null))?,
         p=rx.recv()=>send(p.context("all readers closed")?)?,
        }
    }
    rx.close();
    bulk.abort();
    light.abort();
    while let Some(p) = rx.recv().await {
        send(p)?;
    }
    send(control("end", Value::Null))
}

pub(super) async fn record(cli: &Cli, cfg: &AppConfig) -> Result<()> {
    let path = cli.tape.as_ref().context("--tape required")?;
    if let Some(p) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(p)?;
    }
    let mut out = BufWriter::new(File::options().create_new(true).write(true).open(path)?);
    let mut counts = std::collections::BTreeMap::new();
    let mut gaps = 0;
    let mut subscribed = false;
    stream(cli, cfg, |row| {
        if row.kind == "gap" {
            gaps += 1;
        }
        if row.kind == "frame" {
            let ty = row.data["type"].as_str().unwrap_or("other");
            if row.venue == "bulk" && ty == "subscriptionResponse" {
                let expected = format!("trades.{}", cfg.exchange.symbol);
                subscribed |= row.data["topics"].as_array().is_some_and(|a| {
                    a.iter().any(|topic| {
                        topic
                            .as_str()
                            .is_some_and(|t| t.eq_ignore_ascii_case(&expected))
                    })
                });
            }
            *counts
                .entry(format!("{}/{}", row.venue, ty))
                .or_insert(0u64) += 1;
        }
        let mut row = row;
        if row.kind == "end" {
            row.data = json!({"bulk_trades_ack":subscribed,"gaps":gaps,"counts":counts});
        }
        serde_json::to_writer(&mut out, &row)?;
        writeln!(out)?;
        if row.kind != "frame" {
            out.flush()?;
        }
        Ok(())
    })
    .await?;
    out.flush()?;
    println!("recorded {counts:?}, gaps={gaps}");
    ensure!(gaps == 0, "recording has gaps; split with prepare_tape.py");
    ensure!(
        subscribed,
        "missing BULK trades subscription acknowledgement"
    );
    ensure!(
        counts.contains_key("bulk/l2Snapshot")
            && counts.contains_key("bulk/l2Delta")
            && (cli.bulk_only || counts.contains_key("lighter/subscribed/order_book")),
        "incomplete recording: check subscriptions"
    );
    Ok(())
}

#[cfg(test)]
mod cancel_tests {
    use super::*;

    #[test]
    fn event_cancel_waits_for_latency_and_only_targets_live_side() {
        let mut e = PaperExchange::new(SimConfig {
            submit_latency_ms: 10, cancel_latency_ms: 15, ..Default::default()
        }).unwrap();
        e.apply_snapshot(0, &[(99., 1.)], &[(102., 1.)]);
        let bid = e.submit(0, Side::Buy, 100., 1., false);
        let ask = e.submit(0, Side::Sell, 101., 1., false);
        assert!(!Session::cancel_live(&mut e, 1, Side::Buy, "test"));
        e.step(10_000_000);
        assert!(Session::cancel_live(&mut e, 10_000_000, Side::Buy, "test"));
        assert!(!Session::cancel_live(&mut e, 11_000_000, Side::Buy, "test"));
        e.step(24_999_999);
        assert!(e.orders.contains_key(&bid));
        e.step(25_000_000);
        assert!(!e.orders.contains_key(&bid));
        assert!(!e.orders[&ask].is_cancelling());
    }
}

struct Session {
    origin: Instant,
    start: u64,
    prev: u64,
    next: u64,
    last_book: u64,
    book: LocalOrderBook,
    reference: LighterRefBook,
    sample: Option<HlBboSample>,
    basis: RefBasisGuardTracker,
    momentum: LighterMomentumGuard,
    guard: RiskGuard,
    hourly: f64,
    daily: f64,
    hour: u64,
    day: u64,
    flow: marketdata::orderbook::TradeFlowTracker,
    streak: [std::collections::VecDeque<u64>; 2],
    ids: HashSet<String>,
    prints: u64,
    duplicates: u64,
    negative: u64,
    ignored: u64,
    deltas: u64,
    snapshots: u64,
    refs: u64,
    stale: u64,
    last_fast: [Option<u64>; 2],
    fast_cancels: u64,
}
impl Session {
    fn new(start: u64, cfg: &AppConfig) -> Self {
        let r = &cfg.risk;
        let mut guard = RiskGuard::new(r.clone(), cfg.inventory.clone());
        guard.set_account_reconciled(true);
        Self {
            origin: Instant::now(),
            start,
            prev: start,
            next: start,
            last_book: 0,
            book: LocalOrderBook::new(),
            reference: Default::default(),
            sample: None,
            basis: RefBasisGuardTracker::new(
                r.ref_basis_ema_secs,
                Duration::from_secs(r.ref_basis_warmup_secs),
                r.ref_basis_deadband_bps,
                r.ref_basis_retreat_trigger_bps,
                r.ref_basis_retreat_bps,
            ),
            momentum: LighterMomentumGuard::new(
                Duration::from_millis(r.lighter_fast_window_ms),
                r.lighter_fast_cancel_bps,
                Duration::from_millis(r.lighter_slow_window_ms),
                r.lighter_slow_retreat_bps,
                r.lighter_slow_retreat_edge_bps,
                r.lighter_slow_cancel_bps,
                Duration::from_millis(r.lighter_one_sided_cooldown_ms),
            ),
            guard,
            flow: marketdata::orderbook::TradeFlowTracker::new(
                Duration::from_millis(r.trade_sweep_window_ms),
                Duration::from_secs(r.twap_window_secs),
            ),
            streak: Default::default(),
            hourly: 0.,
            daily: 0.,
            hour: start,
            day: start,
            ids: HashSet::new(),
            prints: 0,
            duplicates: 0,
            negative: 0,
            ignored: 0,
            deltas: 0,
            snapshots: 0,
            refs: 0,
            stale: 0,
            last_fast: [None; 2],
            fast_cancels: 0,
        }
    }
    fn instant(&self, now: u64) -> Instant {
        self.origin + Duration::from_nanos(now - self.start)
    }
    fn fresh(&self, now: u64, s: &Strategy) -> bool {
        let t = self.instant(now);
        !self
            .book
            .is_stale(t, Duration::from_millis(s.cfg.risk.ws_stale_timeout_ms))
            && !self
                .book
                .l2_stale(t, Duration::from_millis(s.cfg.risk.l2_stale_timeout_ms))
    }
    fn cancel_live(e: &mut PaperExchange, now: u64, side: Side, reason: &str) -> bool {
        let ids: Vec<_> = e
            .active_orders(side)
            .into_iter()
            .filter(|o| o.live)
            .map(|o| o.id)
            .collect();
        if ids.is_empty() {
            return false;
        }
        e.log(
            json!({"ev":"fast_cancel","ts_ns":now,"reason":reason,"side":side.as_str(),"ids":ids}),
        );
        for id in ids {
            e.cancel(now, id);
        }
        true
    }

    fn lighter_cancel(&mut self, now: u64, s: &mut Strategy, e: &mut PaperExchange) {
        if s.flatten {
            return;
        }
        let m = s.momentum;
        for (side, cancel, reason) in [
            (Side::Buy, m.cancel_bid, m.bid_cancel_reason),
            (Side::Sell, m.cancel_ask, m.ask_cancel_reason),
        ] {
            if cancel && Self::cancel_live(e, now, side, reason) {
                self.momentum
                    .mark_cancel(side == Side::Buy, self.instant(now));
                s.budget.emergency(now, &s.cfg.risk, 1);
                self.fast_cancels += 1;
            }
        }
    }

    // Historical depth is external to the simulated orders. Removing their size
    // from the tape would erase real queue volume.
    fn bulk_cancel(&mut self, now: u64, s: &mut Strategy, e: &mut PaperExchange) {
        if s.flatten || !e.orders.values().any(|o| o.live && !o.is_cancelling()) {
            return;
        }
        let Some(top) = self.book.top_of_book() else {
            return;
        };
        let r = &s.cfg.risk;
        let t = self.instant(now);
        let jump = r.vol_jump_halt_bps > 0.
            && self
                .book
                .max_jump_bps(t, Duration::from_millis(r.vol_jump_window_ms))
                >= r.vol_jump_halt_bps;
        let flow = self.flow.evaluate(t);
        let obi = self
            .book
            .weighted_obi_excluding(r.obi_levels, std::iter::empty());
        let limit = if r.event_naked_expose_bps > 0. {
            r.event_naked_expose_bps
        } else {
            0.22
        };
        for (idx, side, px) in [(0, Side::Buy, top.bid_px), (1, Side::Sell, top.ask_px)] {
            if !jump && self.last_fast[idx].is_some_and(|last| now - last < 300_000_000) {
                continue;
            }
            let direction = side.sign();
            let reducing = e.portfolio.net_size * direction < -1e-12;
            let exposed = e.active_orders(side).iter().any(|o| {
                let lead = (o.px - px) * direction;
                o.live
                    && lead * 10000. / top.mid_px > limit
                    && !(reducing && lead <= s.rules.tick_size * 1.5)
            });
            let reason = if jump {
                "jump"
            } else if exposed {
                "exposed"
            } else if r.trade_sweep_pause_notional_usd > 0.
                && -direction * flow.burst_net_usd >= r.trade_sweep_pause_notional_usd
            {
                "sweep"
            } else if !reducing && -direction * obi >= r.obi_pause_trigger.max(0.92) {
                "obi"
            } else {
                continue;
            };
            if Self::cancel_live(e, now, side, reason) {
                self.last_fast[idx] = Some(now);
                s.budget.emergency(now, &s.cfg.risk, 1);
                self.fast_cancels += 1;
            }
        }
    }

    fn tick(&mut self, now: u64, s: &mut Strategy, e: &mut PaperExchange, approx: bool) {
        let t = self.instant(now);
        e.step(now);
        let p = &e.portfolio;
        let mark = e.mid();
        if s.probe.mode.is_some() {
            let reference = self
                .sample
                .filter(|x| t.saturating_duration_since(x.recv_at) <= Duration::from_millis(1500));
            let pair = mark.filter(|_| self.fresh(now, s)).zip(reference);
            s.probe.sample(now, pair.map(|(m, x)| (m, x.mid_px)));
        }
        let pnl = mark.map_or(p.realized_pnl - p.fees, |m| p.total_pnl(m));
        let inv = InventoryState {
            net_size: p.net_size,
            avg_entry_px: p.avg_entry_px,
            snapshot_synced: true,
            snapshot_net_size: Some(p.net_size),
            snapshot_margin_notional_usd: mark.map(|m| p.net_size.abs() * m),
            ..Default::default()
        };
        if now - self.hour >= 3600 * SEC {
            self.hour = now;
            self.hourly = pnl;
        }
        if now - self.day >= 86400 * SEC {
            self.day = now;
            self.daily = pnl;
        }
        if let Some(m) = mark.filter(|_| self.fresh(now, s)) {
            e.poll_markouts(now, m);
            s.basis = self.basis.update(m, self.sample, t);
        }
        s.momentum = self.momentum.observe(self.sample, t);
        let verdict = self.guard.evaluate(
            t,
            &self.book,
            &inv,
            &s.basis,
            pnl - self.hourly,
            pnl - self.daily,
        );
        s.flatten = matches!(verdict, RiskVerdict::ReduceOnlyFlatten(_));
        let missing_feed = !approx
            && (self.refs == 0
                || self.deltas == 0
                || self.sample.is_none_or(|sample| {
                    t.saturating_duration_since(sample.recv_at) > Duration::from_secs(10)
                }));
        if missing_feed
            || matches!(
                verdict,
                RiskVerdict::CancelAllHardHalt(_) | RiskVerdict::CancelAllCooldown(_)
            )
            || mark.is_none()
        {
            self.stale += 1;
            if !e.orders.is_empty() {
                for id in e.orders.keys().copied().collect::<Vec<_>>() {
                    e.cancel(now, id)
                }
            }
            s.hyst = Default::default();
            return;
        }
        self.lighter_cancel(now, s, e);
        let r = &s.cfg.risk;
        let inv = &s.cfg.inventory;
        let flow = self.flow.evaluate(t);
        // Historical public depth never contains our simulated orders.
        let obi = self
            .book
            .weighted_obi_excluding(r.obi_levels, std::iter::empty());
        let jump = self
            .book
            .max_jump_bps(t, Duration::from_millis(r.vol_jump_window_ms));
        let vol = ((jump - r.local_vol_widen_start_bps)
            / (r.vol_jump_halt_bps - r.local_vol_widen_start_bps).max(0.20))
        .clamp(0., 1.)
            * r.local_vol_widen_max_bps;
        for (idx, sign) in [(0, -1.), (1, 1.)] {
            let fills = &mut self.streak[idx];
            fills.retain(|ts| now - *ts <= inv.post_fill_window_secs.max(1) * SEC);
            let pause = fills
                .back()
                .is_some_and(|ts| now - *ts < inv.post_fill_same_side_cooldown_ms * 1_000_000)
                || (r.obi_pause_trigger > 0. && sign * obi >= r.obi_pause_trigger)
                || (r.trade_sweep_pause_notional_usd > 0.
                    && sign * flow.burst_net_usd >= r.trade_sweep_pause_notional_usd);
            let mut edge = vol
                + (fills.len().saturating_sub(1) as f64 * inv.post_fill_step_back_bps)
                    .min(inv.post_fill_max_step_back_bps);
            edge += ((sign * obi - r.obi_retreat_trigger) / (1. - r.obi_retreat_trigger).max(0.05))
                .clamp(0., 1.)
                * r.obi_max_retreat_bps;
            if flow.twap_gross_usd >= r.twap_min_notional_usd
                && sign * flow.twap_imbalance >= r.twap_imbalance_trigger
            {
                edge += r.twap_retreat_bps;
            }
            s.local[idx] = (pause, edge);
        }
        s.cycle(e, &self.book, now);
    }
    fn event(
        &mut self,
        row: &Frame,
        s: &mut Strategy,
        e: &mut PaperExchange,
        approx: bool,
    ) -> Result<()> {
        let now = self
            .start
            .checked_add(row.mono_ns)
            .context("clock overflow")?;
        ensure!(
            now <= i64::MAX as u64 && now >= self.prev && now - self.prev <= 60 * SEC,
            "clock reversal or >60s unmarked gap"
        );
        self.prev = now;
        while self.next < now {
            self.tick(self.next, s, e, approx);
            self.next += s.requote_ns;
            e.drain_events();
        }
        if row.kind == "gap" {
            bail!(
                "recording gap at seq {}. Replay continuous segments separately",
                row.seq
            )
        }
        if row.kind == "clock" || row.kind == "end" {
            e.step(now);
            e.drain_events();
            return Ok(());
        }
        ensure!(row.kind == "frame", "unknown record kind");
        let v = &row.data;
        let ty = v["type"].as_str().context("missing type")?;
        ensure!(v["error"].is_null() && ty != "error", "feed error");
        let instant = self.instant(now);
        if row.venue == "lighter" {
            match ty {
                "subscribed/order_book" => self.reference.apply_snapshot(&v["order_book"]),
                "update/order_book" => ensure!(
                    self.reference.apply_delta(&v["order_book"]),
                    "Lighter nonce gap"
                ),
                _ => return Ok(()),
            }
            let mid = self.reference.mid_px().context("invalid Lighter BBO")?;
            self.sample = Some(HlBboSample {
                mid_px: mid,
                recv_at: instant,
            });
            self.refs += 1;
            if !approx {
                e.step(now);
                if let Some(mid) = e.mid().filter(|_| self.fresh(now, s)) {
                    s.basis = self.basis.update(mid, self.sample, instant);
                }
                s.momentum = self.momentum.observe(self.sample, instant);
                self.lighter_cancel(now, s, e);
            }
            return Ok(());
        }
        ensure!(row.venue == "bulk", "invalid venue");
        self.book.mark_ws_heartbeat(instant);
        let symbol = &s.cfg.exchange.symbol;
        match ty {
            "l2Snapshot" | "l2Delta" => {
                let raw = &v["data"]["book"];
                let p: BookPayload = serde_json::from_value(raw.clone())?;
                if !approx {
                    ensure!(
                        p.timestamp <= row.recv_ns.saturating_add(5_000_000),
                        "book timestamp ahead by >5ms; check clock or use --approximate"
                    );
                }
                ensure!(
                    p.symbol.as_ref().is_none_or(|x| x == symbol)
                        && p.timestamp >= 1_000_000_000_000_000_000,
                    "invalid symbol or book timestamp"
                );
                let snap = ty == "l2Snapshot"
                    || protocol::types::is_l2_delta_snapshot_frame(v, v.get("data"), raw);
                if p.timestamp < self.last_book || (!snap && !self.book.is_initialized()) {
                    self.ignored += 1;
                    return Ok(());
                }
                let [b, a] = p
                    .levels
                    .each_ref()
                    .map(|ls| ls.iter().map(|x| x.px_sz()).collect::<Vec<_>>());
                ensure!(
                    b.iter()
                        .chain(&a)
                        .all(|&(px, sz)| px.is_finite() && px > 0. && sz.is_finite() && sz >= 0.),
                    "invalid book level"
                );
                if snap {
                    if !self.book.apply_snapshot(&p, instant) {
                        self.ignored += 1;
                        return Ok(());
                    }
                    e.apply_snapshot(now, &b, &a);
                    self.snapshots += 1;
                } else {
                    self.book.apply_delta(&p, instant);
                    e.apply_delta(now, &b, &a);
                    self.deltas += 1;
                }
                self.last_book = p.timestamp;
            }
            "trades" => {
                if let Some(topic) = v["topic"].as_str() {
                    ensure!(
                        topic.eq_ignore_ascii_case(&format!("trades.{symbol}")),
                        "wrong trades topic"
                    );
                }
                for raw in v["data"]["trades"].as_array().context("missing trades")? {
                    if let Some(asset) = raw
                        .get("symbol")
                        .or_else(|| raw.get("s"))
                        .and_then(Value::as_str)
                    {
                        ensure!(asset == symbol, "wrong print symbol");
                    }
                    let tr: PublicTrade = serde_json::from_value(raw.clone())?;
                    ensure!(
                        tr.px > 0.
                            && tr.sz > 0.
                            && (1_000_000_000_000..10_000_000_000_000).contains(&tr.time),
                        "invalid print"
                    );
                    if let Some(id) = raw
                        .get("tradeId")
                        .or_else(|| raw.get("trade_id"))
                        .filter(|x| x.is_number() || x.as_str().is_some_and(|v| !v.is_empty()))
                    {
                        if !self.ids.insert(id.to_string()) {
                            self.duplicates += 1;
                            continue;
                        }
                    }
                    let source = tr.time * 1_000_000;
                    if source > row.recv_ns {
                        self.negative += 1;
                    }
                    // Compare elapsed times in the same clock domain. A negative transit
                    // time cannot be used to confirm fills without explicit approximation.
                    if !approx {
                        ensure!(
                            source <= row.recv_ns.saturating_add(5_000_000),
                            "exchange clock ahead by >5ms; check clock or use --approximate"
                        );
                    }
                    let cutoff = if approx {
                        now
                    } else {
                        now.saturating_sub(row.recv_ns.saturating_sub(source))
                    };
                    self.flow
                        .record_trade(instant, tr.px, tr.sz, self.book.top_of_book().as_ref());
                    e.on_print(now, cutoff, tr.px, tr.sz, Some(tr.side));
                    self.prints += 1;
                }
            }
            _ => {}
        }
        if !approx && matches!(ty, "l2Snapshot" | "l2Delta" | "trades") {
            self.bulk_cancel(now, s, e);
        }
        for event in e.drain_events() {
            if let SimEvent::Fill(f) = event {
                let idx = usize::from(f.side == Side::Sell);
                self.streak[1 - idx].clear();
                self.streak[idx].push_back(f.ts_ns);
            }
        }
        Ok(())
    }

    fn report(
        &self,
        s: &Strategy,
        e: &mut PaperExchange,
        complete: bool,
        approx: bool,
    ) -> Result<()> {
        let mid = e.mid().filter(|_| self.fresh(self.prev, s));
        let p = &e.portfolio;
        let total = if p.net_size == 0. {
            Some(p.realized_pnl - p.fees)
        } else {
            mid.map(|m| p.total_pnl(m))
        };
        let result = json!({"ev":"summary","complete":complete,"approximate":approx,"snapshots":self.snapshots,"deltas":self.deltas,"prints":self.prints,
    "duplicates":self.duplicates,"negative_lag":self.negative,"ignored_books":self.ignored,"reference_updates":self.refs,
    "blocked_ticks":self.stale,"cycles":s.cycles,"fills":p.fills,"turnover":p.volume_notional,"net_size":p.net_size,
    "pending_orders":e.orders.len(),"filled_while_cancelling":e.stats.filled_while_cancelling,
    "unrealized":mid.map(|m|p.unrealized(m)),"duration_s":(self.prev-self.start) as f64/SEC as f64,
    "realized":p.realized_pnl,"fees":p.fees,"valuation_mid":mid,"total":total,"fee_bps":e.cfg.maker_fee_bps,"sweep_all":e.sweep_all});
        let mut result = result;
        result["throttled_ticks"] = json!(s.budget.throttled);
        result["fast_cancels"] = json!(self.fast_cancels);
        if let Some(mode) = s.probe.mode {
            result["probe"] = json!(format!("{mode:?}"));
        }
        e.log(result.clone());
        e.finish_log()?;
        println!("{result}");
        print!(
            "{}",
            e.report_at(if complete { "FINAL" } else { "INCOMPLETE" }, mid)
        );
        Ok(())
    }
}

pub(super) async fn run(cli: &Cli, s: &mut Strategy, e: &mut PaperExchange) -> Result<()> {
    let mut session = None;
    let mut seq = 0;
    let mut ended = false;
    let mut market_id = None;
    let mut status_ns = 0;
    let mut end_reason = Value::Null;
    let cfg = s.cfg.clone();
    let mut handle = |row: Frame| -> Result<()> {
        ensure!(
            !ended && row.seq == seq + 1,
            "missing or trailing sequence at {}",
            row.seq
        );
        seq = row.seq;
        if seq == 1 {
            ensure!(
                row.kind == "start"
                    && row.data["version"] == 1
                    && row.data["symbol"] == cfg.exchange.symbol
                    && row.mono_ns == 0
                    && row.recv_ns > 1_000_000_000_000_000_000,
                "invalid tape header"
            );
            ensure!(
                cli.approximate
                    || (row.data["snapshot_only"] != true && row.data["bulk_only"] != true),
                "single-source or snapshot-only history requires --approximate"
            );
            market_id = row.data["lighter_id"].as_u64();
            ensure!(row.recv_ns <= i64::MAX as u64, "start out of range");
            session = Some(Session::new(row.recv_ns, &cfg));
            e.log(json!({"ev":"run","tick":s.rules.tick_size,"step":s.rules.step_size,"min_notional":s.rules.min_notional,
       "config":format!("{:?} {:?} {:?}",cfg.risk,cfg.inventory,cfg.quote),"symbol":cfg.exchange.symbol,"start":row.recv_ns,"requote_ns":s.requote_ns,
       "submit_ms":e.cfg.submit_latency_ms,"cancel_ms":e.cfg.cancel_latency_ms,"cancel_model":format!("{:?}",e.cfg.cancel_model),
       "maker_fee_bps":e.cfg.maker_fee_bps,"sweep_all":e.sweep_all,"approximate":cli.approximate}));
            return Ok(());
        }
        if !cli.approximate {
            let session = session.as_ref().context("missing header")?;
            let expected = session
                .start
                .checked_add(row.mono_ns)
                .context("clock overflow")?;
            ensure!(
                row.recv_ns.abs_diff(expected) < 100_000_000,
                "wall and monotonic clocks differ by >=100ms"
            );
        }
        if row.venue == "lighter" && row.data.get("order_book").is_some() {
            let id = market_id.context("missing Lighter market id")?;
            ensure!(
                row.data["channel"] == format!("order_book:{id}")
                    || row.data["channel"] == format!("order_book/{id}"),
                "wrong reference market"
            );
        }
        session
            .as_mut()
            .unwrap()
            .event(&row, s, e, cli.approximate)?;
        if matches!(cli.mode, Mode::Live) && row.mono_ns >= status_ns {
            println!("[queue] {}", e.queue_snapshot_json());
            let active = session.as_ref().unwrap();
            print!(
                "{}",
                e.report_at("LIVE", e.mid().filter(|_| active.fresh(active.prev, s)))
            );
            status_ns = row.mono_ns + SEC;
        }
        ended = row.kind == "end";
        if ended {
            ensure!(
                row.data["bulk_trades_ack"] != false,
                "missing BULK trades acknowledgement"
            );
            end_reason = row.data["reason"].clone();
        }
        Ok(())
    };
    let result = if matches!(cli.mode, Mode::Live) {
        stream(cli, &cfg, &mut handle).await
    } else {
        let path = cli.tape.as_ref().context("replay requires --tape")?;
        let reader: Box<dyn BufRead> = if path.as_os_str() == "-" {
            Box::new(std::io::stdin().lock())
        } else {
            Box::new(BufReader::new(File::open(path)?))
        };
        reader
            .lines()
            .enumerate()
            .try_for_each(|(i, line)| -> Result<()> {
                handle(serde_json::from_str(&line?)?)
                    .with_context(|| format!("tape line {}", i + 1))
            })
    };
    let Some(session) = session else {
        result?;
        bail!("no tape header")
    };
    e.log(json!({"ev":"boundary","last_seq":seq,"reason":end_reason}));
    let complete = result.is_ok()
        && ended
        && session.snapshots > 0
        && (cli.approximate || (session.refs > 0 && session.deltas > 0));
    session.report(s, e, complete, cli.approximate)?;
    result?;
    ensure!(complete, "truncated tape or incomplete feed coverage");
    Ok(())
}

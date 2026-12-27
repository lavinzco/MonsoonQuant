use crate::marketdata::{now_ms, MarketWake};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, RwLock};
use tokio::time::sleep;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

pub const LIGHTER_MAINNET_REST_DETAILS_URL: &str =
    "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails";
pub const LIGHTER_MAINNET_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";

const MID_HISTORY_MAX_AGE_MS: u64 = 2_000;
const RET_WINDOW_MS: u64 = 150;
const RET_MIN_WARMUP_MS: u64 = 50;
const RET_MAX_LOOKBACK_MS: u64 = 1_000;

/// 快锚实时信号（供报价引擎做跳价撤单、基差偏离防御与连续参考 mid）
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct FastAnchorSignal {
    pub mid: Decimal,
    pub spread_bps: Decimal,
    /// 带符号 150ms 收益率（bps）：(mid_now - mid_150ms_ago) / mid_150ms_ago * 10_000
    pub ret_150ms_bps: Decimal,
    /// 该标的最后一次盘口更新距今毫秒数（盘口安静时会自然增长，不代表断线）
    pub age_ms: u64,
    /// 整条 Lighter WS 连接最后一次收到任意消息/心跳距今毫秒数（真正判定断流）
    pub ws_age_ms: u64,
}

/// 单个 Lighter 标的的本地自愈订单簿（带 begin_nonce 连续性校验与 150ms 收益率滑窗）
#[derive(Debug, Default, Clone)]
pub struct LighterLocalBook {
    pub bids: BTreeMap<Decimal, Decimal>,
    pub asks: BTreeMap<Decimal, Decimal>,
    pub last_nonce: Option<i64>,
    pub last_recv_ms: u64,
    pub initialized: bool,
    mid_history: VecDeque<(u64, Decimal, Decimal)>,
}

impl LighterLocalBook {
    pub fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_nonce = None;
        self.last_recv_ms = 0;
        self.initialized = false;
        self.mid_history.clear();
    }

    pub fn apply_snapshot(&mut self, ob: &Value, recv_ms: u64) -> bool {
        self.bids.clear();
        self.asks.clear();
        Self::apply_side(&mut self.bids, ob.get("bids"), true);
        Self::apply_side(&mut self.asks, ob.get("asks"), true);
        self.last_nonce = parse_i64(ob.get("nonce"));
        self.last_recv_ms = recv_ms;
        self.initialized = self.last_nonce.is_some();
        if self.initialized {
            self.record_mid(recv_ms);
        }
        self.initialized
    }

    /// 增量更新：校验 begin_nonce == last_nonce；断层时清空并返回 false 触发重订快照
    pub fn apply_delta(&mut self, ob: &Value, recv_ms: u64) -> bool {
        if !self.initialized {
            return false;
        }
        let begin_nonce = parse_i64(ob.get("begin_nonce"));
        let next_nonce = parse_i64(ob.get("nonce"));
        let (Some(prev), Some(begin), Some(next)) = (self.last_nonce, begin_nonce, next_nonce)
        else {
            self.reset();
            return false;
        };
        if begin != prev || next < begin {
            self.reset();
            return false;
        }

        Self::apply_side(&mut self.bids, ob.get("bids"), false);
        Self::apply_side(&mut self.asks, ob.get("asks"), false);
        self.last_nonce = Some(next);
        self.last_recv_ms = recv_ms;
        self.record_mid(recv_ms);
        true
    }

    fn apply_side(side: &mut BTreeMap<Decimal, Decimal>, levels: Option<&Value>, is_snapshot: bool) {
        let Some(arr) = levels.and_then(Value::as_array) else {
            return;
        };
        for lvl in arr {
            let (Some(px), Some(sz)) = (parse_dec(lvl.get("price")), parse_dec(lvl.get("size")))
            else {
                continue;
            };
            if px <= Decimal::ZERO {
                continue;
            }
            if sz <= Decimal::ZERO {
                if !is_snapshot {
                    side.remove(&px);
                }
            } else {
                side.insert(px, sz);
            }
        }
    }

    pub fn best_bid(&self) -> Option<(Decimal, Decimal)> {
        self.bids.iter().next_back().map(|(&p, &s)| (p, s))
    }

    pub fn best_ask(&self) -> Option<(Decimal, Decimal)> {
        self.asks.iter().next().map(|(&p, &s)| (p, s))
    }

    fn record_mid(&mut self, recv_ms: u64) {
        if let (Some((bb, _)), Some((ba, _))) = (self.best_bid(), self.best_ask()) {
            if bb > Decimal::ZERO && ba > bb {
                let mid = (bb + ba) / Decimal::TWO;
                self.mid_history.push_back((recv_ms, mid, ba - bb));
                // 保留至少 1 条早于窗口的样本作为分段常数锚点，避免静默 >1s 后跳价丢失前序中价
                while self.mid_history.len() > 2 {
                    let next_old = self
                        .mid_history
                        .get(1)
                        .is_some_and(|&(t, _, _)| recv_ms.saturating_sub(t) > MID_HISTORY_MAX_AGE_MS);
                    if next_old {
                        self.mid_history.pop_front();
                    } else {
                        break;
                    }
                }
            }
        }
    }

    pub fn to_signal(&self, now_ms: u64, ws_age_ms: u64) -> Option<FastAnchorSignal> {
        if !self.initialized || self.last_recv_ms == 0 {
            return None;
        }
        let (bb, _) = self.best_bid()?;
        let (ba, _) = self.best_ask()?;
        if bb <= Decimal::ZERO || ba <= bb {
            return None;
        }
        let mid = (bb + ba) / Decimal::TWO;
        let spread_bps = ((ba - bb) / mid) * Decimal::from(10_000);
        let age_ms = now_ms.saturating_sub(self.last_recv_ms);

        // 若该标的过去 150ms 内完全无盘口变动，150ms 收益率应归零，避免旧跳价残留导致反复误撤单
        let ret_150ms_bps = if age_ms > RET_WINDOW_MS {
            Decimal::ZERO
        } else {
            let target_ts = now_ms.saturating_sub(RET_WINDOW_MS);
            let mut ref_mid: Option<Decimal> = None;
            for &(t, m, _) in self.mid_history.iter().rev() {
                if t <= target_ts {
                    // 分段常数：t <= target_ts 的最新样本即为 150ms 前的真实中价，无论此前安静了多久
                    ref_mid = Some(m);
                    break;
                }
                let dt = now_ms.saturating_sub(t);
                if dt >= RET_MIN_WARMUP_MS && dt <= RET_MAX_LOOKBACK_MS {
                    ref_mid = Some(m);
                }
            }
            match ref_mid {
                Some(m0) if m0 > Decimal::ZERO => ((mid - m0) / m0) * Decimal::from(10_000),
                _ => Decimal::ZERO,
            }
        };

        Some(FastAnchorSignal {
            mid,
            spread_bps,
            ret_150ms_bps,
            age_ms,
            ws_age_ms,
        })
    }
}

/// 并发安全的 Lighter 多标的快锚存储
#[derive(Debug, Default)]
pub struct LighterMarketStore {
    books: RwLock<HashMap<String, LighterLocalBook>>,
    last_ws_recv_ms: AtomicU64,
}

impl LighterMarketStore {
    pub fn new(symbols: &[String]) -> Arc<Self> {
        let mut map = HashMap::new();
        for s in symbols {
            map.insert(s.clone(), LighterLocalBook::default());
        }
        Arc::new(Self {
            books: RwLock::new(map),
            last_ws_recv_ms: AtomicU64::new(0),
        })
    }

    pub fn touch_ws(&self, recv_ms: u64) {
        self.last_ws_recv_ms.store(recv_ms, Ordering::Relaxed);
    }

    pub async fn reset_all(&self) {
        self.last_ws_recv_ms.store(0, Ordering::Relaxed);
        let mut guard = self.books.write().await;
        for book in guard.values_mut() {
            book.reset();
        }
    }

    pub async fn reset_symbol(&self, symbol: &str) {
        let mut guard = self.books.write().await;
        if let Some(book) = guard.get_mut(symbol) {
            book.reset();
        }
    }

    /// 供外部 Go 行情网关（UDS 客户端）直接写入归一化后的 Lighter 盘口顶档，
    /// 保留与原生 WS 完全一致的滑窗 mid_history、150ms 收益率及成交回看能力。
    pub async fn apply_external_book(
        &self,
        symbol: &str,
        best_bid: Decimal,
        best_bid_qty: Decimal,
        best_ask: Decimal,
        best_ask_qty: Decimal,
        recv_ms: u64,
        ws_recv_ms: u64,
    ) -> bool {
        if best_bid <= Decimal::ZERO || best_ask <= best_bid {
            return false;
        }
        self.touch_ws(ws_recv_ms);
        let mut guard = self.books.write().await;
        let book = guard.entry(symbol.to_string()).or_default();
        book.bids.clear();
        book.asks.clear();
        book.bids.insert(best_bid, best_bid_qty.max(Decimal::ZERO));
        book.asks.insert(best_ask, best_ask_qty.max(Decimal::ZERO));
        book.last_recv_ms = recv_ms;
        book.initialized = true;
        book.record_mid(recv_ms);
        true
    }

    /// 检测半边频道掉订阅（如 Lighter 1012 重启后部分频道未回快照，或单频道静默超时），
    /// 返回需要主动 unsubscribe + subscribe 刷新快照的 `(market_id, symbol, reason)` 列表。
    pub async fn stale_or_uninitialized_markets(
        &self,
        id_to_symbol: &HashMap<u64, String>,
        now_ms: u64,
        connected_ms: u64,
        uninit_grace_ms: u64,
        silent_ms: u64,
    ) -> Vec<(u64, String, &'static str)> {
        let guard = self.books.read().await;
        let mut out = Vec::new();
        for (&mid, sym) in id_to_symbol {
            match guard.get(sym) {
                Some(book) if book.initialized => {
                    if now_ms.saturating_sub(book.last_recv_ms) >= silent_ms {
                        out.push((mid, sym.clone(), "SILENT_CHANNEL"));
                    }
                }
                _ => {
                    if now_ms.saturating_sub(connected_ms) >= uninit_grace_ms {
                        out.push((mid, sym.clone(), "UNINITIALIZED_SUBSCRIPTION"));
                    }
                }
            }
        }
        out
    }

    pub async fn at_fill(
        &self,
        symbol: &str,
        received: u64,
        max_age: u64,
    ) -> Option<(Decimal, Decimal, u64)> {
        let books = self.books.read().await;
        let book = books.get(symbol)?;
        let &(ts, mid, spread) = book
            .mid_history
            .iter()
            .rev()
            .find(|(ts, _, _)| *ts <= received)?;
        let age = received - ts;
        (book.initialized && age <= max_age && mid > Decimal::ZERO)
            .then(|| (mid, spread / mid * Decimal::from(10_000), age))
    }

    /// Called only at fill time. Do not use an observation newer than the requested horizon.
    pub async fn fill_returns(&self, symbol: &str, now: u64) -> [Option<Decimal>; 3] {
        let books = self.books.read().await;
        let Some(book) = books.get(symbol) else {
            return [None; 3];
        };
        let history = &book.mid_history;
        let at = |t: u64| {
            history
                .iter()
                .rev()
                .find(|(ts, _, _)| *ts <= t)
                .filter(|(ts, mid, _)| t - ts <= RET_MAX_LOOKBACK_MS && *mid > Decimal::ZERO)
                .map(|(_, mid, _)| *mid)
        };
        [50, 150, 500].map(|ms| {
            let previous = at(now.saturating_sub(ms))?;
            Some((at(now)? - previous) / previous * Decimal::from(10_000))
        })
    }

    pub async fn get_signal(&self, symbol: &str, now_ms: u64) -> Option<FastAnchorSignal> {
        let last_ws = self.last_ws_recv_ms.load(Ordering::Relaxed);
        if last_ws == 0 {
            return None;
        }
        let ws_age_ms = now_ms.saturating_sub(last_ws);
        let guard = self.books.read().await;
        guard.get(symbol)?.to_signal(now_ms, ws_age_ms)
    }

    pub async fn apply_ws_message(
        &self,
        val: &Value,
        id_to_symbol: &HashMap<u64, String>,
        recv_ms: u64,
    ) -> (Option<MarketWake>, Option<u64>) {
        let msg_type = val.get("type").and_then(Value::as_str).unwrap_or("");
        let channel = val.get("channel").and_then(Value::as_str).unwrap_or("");
        let Some(market_id) = parse_order_book_channel_id(channel) else {
            return (None, None);
        };
        let Some(symbol) = id_to_symbol.get(&market_id) else {
            return (None, None);
        };
        let Some(ob) = val.get("order_book") else {
            return (None, None);
        };

        let mut guard = self.books.write().await;
        let book = guard.entry(symbol.clone()).or_default();

        if msg_type.starts_with("subscribed") {
            if book.apply_snapshot(ob, recv_ms) {
                return (
                    Some(MarketWake::LighterTick {
                        symbol: symbol.clone(),
                    }),
                    None,
                );
            }
            return (None, None);
        }

        if msg_type.starts_with("update") {
            if book.apply_delta(ob, recv_ms) {
                return (
                    Some(MarketWake::LighterTick {
                        symbol: symbol.clone(),
                    }),
                    None,
                );
            }
            warn!(
                symbol = %symbol,
                market_id,
                "Lighter order_book nonce gap detected; requesting snapshot resubscribe"
            );
            return (None, Some(market_id));
        }

        (None, None)
    }
}

/// 从 Lighter `/api/v1/orderBookDetails` 动态映射活跃 market_id -> QFEX symbol（如 122 -> "MSTR-USD", 189 -> "NBIS-USD"）
pub fn resolve_lighter_market_ids(
    raw: &Value,
    qfex_symbols: &[String],
    fallback_ids: &HashMap<String, u64>,
) -> HashMap<u64, String> {
    let mut active_by_upper: HashMap<String, u64> = HashMap::new();
    let mut inactive_by_upper: std::collections::HashSet<String> = std::collections::HashSet::new();
    if let Some(arr) = raw.get("order_book_details").and_then(Value::as_array) {
        for item in arr {
            let Some(sym) = item.get("symbol").and_then(Value::as_str) else {
                continue;
            };
            let upper = sym.trim().to_ascii_uppercase();
            if upper.is_empty() {
                continue;
            }
            let status = item
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("active");
            if !status.eq_ignore_ascii_case("active") {
                inactive_by_upper.insert(upper);
                continue;
            }
            if let Some(mid) = item.get("market_id").and_then(Value::as_u64) {
                active_by_upper.insert(upper, mid);
            }
        }
    }

    let mut out = HashMap::new();
    for sym in qfex_symbols {
        let upper = sym.trim().to_ascii_uppercase();
        let stripped = upper.strip_suffix("-USD").unwrap_or(&upper);
        let alias = match stripped {
            "SILVER" => Some("XAG"),
            "GOLD" => Some("XAU"),
            "CL" => Some("WTI"),
            "BRENT" => Some("BRENTOIL"),
            _ => None,
        };
        if let Some(&mid) = active_by_upper
            .get(&upper)
            .or_else(|| active_by_upper.get(stripped))
            .or_else(|| alias.and_then(|a| active_by_upper.get(a)))
        {
            out.insert(mid, sym.clone());
        } else if inactive_by_upper.contains(&upper)
            || inactive_by_upper.contains(stripped)
            || alias.is_some_and(|a| inactive_by_upper.contains(a))
        {
            warn!(
                symbol = %sym,
                "Lighter market explicitly inactive; skipping fallback subscription"
            );
        } else if let Some(&mid) = fallback_ids.get(sym) {
            out.insert(mid, sym.clone());
        }
    }
    out
}

fn parse_order_book_channel_id(channel: &str) -> Option<u64> {
    if let Some(rest) = channel.strip_prefix("order_book:") {
        return rest.parse::<u64>().ok();
    }
    if let Some(rest) = channel.strip_prefix("order_book/") {
        return rest.parse::<u64>().ok();
    }
    None
}

fn parse_dec(v: Option<&Value>) -> Option<Decimal> {
    let v = v?;
    if let Some(s) = v.as_str() {
        Decimal::from_str(s).ok()
    } else if let Some(f) = v.as_f64() {
        Decimal::from_str(&f.to_string()).ok()
    } else if let Some(i) = v.as_i64() {
        Some(Decimal::from(i))
    } else {
        None
    }
}

fn parse_i64(v: Option<&Value>) -> Option<i64> {
    let v = v?;
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
}

/// 启动只读 Lighter 主网 WS 快锚协程（自动解析 market_id、断层自愈、22h 轮换与退避重连）
pub fn spawn_lighter_ws_task(
    rest_details_url: String,
    ws_url: String,
    symbols: Vec<String>,
    fallback_ids: HashMap<String, u64>,
    store: Arc<LighterMarketStore>,
    wake_tx: broadcast::Sender<MarketWake>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .expect("reqwest client build");
        let mut backoff_ms: u64 = 500;

        loop {
            let id_to_symbol = match http
                .get(&rest_details_url)
                .header("User-Agent", "qfex-rwa-mm/0.1")
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => match resp.json::<Value>().await {
                    Ok(raw) => resolve_lighter_market_ids(&raw, &symbols, &fallback_ids),
                    Err(e) => {
                        warn!(err = %e, "Lighter orderBookDetails JSON parse failed; using fallback ids");
                        fallback_ids
                            .iter()
                            .map(|(s, &id)| (id, s.clone()))
                            .collect()
                    }
                },
                Ok(resp) => {
                    warn!(status = %resp.status(), "Lighter orderBookDetails non-200; using fallback ids");
                    fallback_ids
                        .iter()
                        .map(|(s, &id)| (id, s.clone()))
                        .collect()
                }
                Err(e) => {
                    warn!(err = %e, "Lighter orderBookDetails request error; using fallback ids");
                    fallback_ids
                        .iter()
                        .map(|(s, &id)| (id, s.clone()))
                        .collect()
                }
            };

            if id_to_symbol.is_empty() {
                warn!(symbols = ?symbols, backoff_ms, "no active Lighter markets matched; retrying");
                sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(15_000);
                continue;
            }

            store.reset_all().await;
            info!(
                url = %ws_url,
                markets = ?id_to_symbol,
                "connecting Lighter 2.84ms fast-anchor WS"
            );

            match connect_async(&ws_url).await {
                Ok((mut ws, _)) => {
                    backoff_ms = 500;
                    let mut sub_ok = true;
                    for &mid in id_to_symbol.keys() {
                        let sub = json!({
                            "type": "subscribe",
                            "channel": format!("order_book/{mid}")
                        });
                        if let Err(e) = ws.send(Message::Text(sub.to_string())).await {
                            warn!(err = %e, market_id = mid, "Lighter WS subscribe failed");
                            sub_ok = false;
                            break;
                        }
                    }
                    if !sub_ok {
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                    info!(markets = ?id_to_symbol, "Lighter fast-anchor WS subscribed");

                    let rotate_sleep = tokio::time::sleep(Duration::from_secs(22 * 3600));
                    tokio::pin!(rotate_sleep);
                    // 每 2s 主动发一次应用层 ping，确保盘口安静时 ws_age_ms 依然精确反映连接活性
                    let mut ping_interval = tokio::time::interval(Duration::from_secs(2));
                    ping_interval.tick().await;
                    // 每 10s 巡检单频道订阅健康度，防止 Lighter 1012 重启后部分频道静默断流
                    let mut sub_health_interval = tokio::time::interval(Duration::from_secs(10));
                    sub_health_interval.tick().await;
                    let connected_ms = now_ms();
                    let mut last_resub_ms: HashMap<u64, u64> = HashMap::new();
                    let idle = tokio::time::sleep(Duration::from_secs(15));
                    tokio::pin!(idle);

                    loop {
                        tokio::select! {
                            _ = &mut rotate_sleep => {
                                info!("Lighter WS reached 22h proactive rotation; reconnecting");
                                let _ = ws.close(None).await;
                                break;
                            }
                            _ = ping_interval.tick() => {
                                let hb = json!({"type": "ping"});
                                if let Err(e) = ws.send(Message::Text(hb.to_string())).await {
                                    warn!(err = %e, "Lighter WS app ping failed");
                                    break;
                                }
                            }
                            _ = sub_health_interval.tick() => {
                                let now = now_ms();
                                let stale = store
                                    .stale_or_uninitialized_markets(
                                        &id_to_symbol,
                                        now,
                                        connected_ms,
                                        10_000,
                                        90_000,
                                    )
                                    .await;
                                let mut send_failed = false;
                                for (mid, sym, reason) in stale {
                                    let cooldown = if reason == "UNINITIALIZED_SUBSCRIPTION" {
                                        10_000
                                    } else {
                                        90_000
                                    };
                                    if last_resub_ms
                                        .get(&mid)
                                        .is_some_and(|&prev| now.saturating_sub(prev) < cooldown)
                                    {
                                        continue;
                                    }
                                    last_resub_ms.insert(mid, now);
                                    warn!(
                                        symbol = %sym,
                                        market_id = mid,
                                        reason,
                                        "Lighter channel stale/uninitialized; resetting book & resubscribing"
                                    );
                                    store.reset_symbol(&sym).await;
                                    let _ = wake_tx.send(MarketWake::LighterTick { symbol: sym });
                                    let unsub = json!({"type":"unsubscribe","channel":format!("order_book/{mid}")});
                                    let resub = json!({"type":"subscribe","channel":format!("order_book/{mid}")});
                                    if ws.send(Message::Text(unsub.to_string())).await.is_err()
                                        || ws.send(Message::Text(resub.to_string())).await.is_err()
                                    {
                                        send_failed = true;
                                        break;
                                    }
                                }
                                if send_failed {
                                    warn!("Lighter WS resubscribe send failed; reconnecting");
                                    break;
                                }
                            }
                            _ = &mut idle => {
                                warn!("Lighter WS idle timeout (15s); reconnecting");
                                let _ = ws.close(None).await;
                                break;
                            }
                            msg = ws.next() => {
                                idle.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(15));
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        let recv_ms = now_ms();
                                        store.touch_ws(recv_ms);
                                        if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                            if val.get("type").and_then(Value::as_str) == Some("ping") {
                                                let _ = ws.send(Message::Text(json!({"type":"pong"}).to_string())).await;
                                                continue;
                                            }
                                            let (wake, resub_id) = store
                                                .apply_ws_message(&val, &id_to_symbol, recv_ms)
                                                .await;
                                            if let Some(w) = wake {
                                                let _ = wake_tx.send(w);
                                            }
                                            if let Some(mid) = resub_id {
                                                let unsub = json!({"type":"unsubscribe","channel":format!("order_book/{mid}")});
                                                let resub = json!({"type":"subscribe","channel":format!("order_book/{mid}")});
                                                let _ = ws.send(Message::Text(unsub.to_string())).await;
                                                let _ = ws.send(Message::Text(resub.to_string())).await;
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Ping(p))) => {
                                        store.touch_ws(now_ms());
                                        let _ = ws.send(Message::Pong(p)).await;
                                    }
                                    Some(Ok(Message::Pong(_))) => {
                                        store.touch_ws(now_ms());
                                        debug!("Lighter WS pong");
                                    }
                                    Some(Ok(Message::Close(f))) => {
                                        warn!(frame = ?f, "Lighter WS closed by server");
                                        break;
                                    }
                                    Some(Err(e)) => {
                                        warn!(err = %e, "Lighter WS read error");
                                        break;
                                    }
                                    None => {
                                        warn!("Lighter WS stream ended");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!(err = %e, backoff_ms, "Lighter WS connect failed");
                }
            }

            store.reset_all().await;
            for symbol in &symbols {
                let _ = wake_tx.send(MarketWake::LighterTick { symbol: symbol.clone() });
            }
            sleep(Duration::from_millis(backoff_ms)).await;
            backoff_ms = (backoff_ms * 2).min(10_000);
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lighter_book_detects_nonce_gap_and_computes_150ms_return() {
        let mut book = LighterLocalBook::default();
        let snap = json!({
            "nonce": 100,
            "bids": [{"price": "100.00", "size": "5"}],
            "asks": [{"price": "100.04", "size": "5"}]
        });
        assert!(book.apply_snapshot(&snap, 1_000));

        // 连续 delta：价格上涨 10 bps
        let d1 = json!({
            "begin_nonce": 100,
            "nonce": 101,
            "bids": [{"price": "100.00", "size": "0"}, {"price": "100.10", "size": "5"}],
            "asks": [{"price": "100.04", "size": "0"}, {"price": "100.14", "size": "5"}]
        });
        assert!(book.apply_delta(&d1, 1_160));
        let sig = book.to_signal(1_170, 5).unwrap();
        assert_eq!(sig.age_ms, 10);
        assert_eq!(sig.ws_age_ms, 5);
        assert!(sig.ret_150ms_bps > Decimal::from(9) && sig.ret_150ms_bps < Decimal::from(11));

        // 盘口安静超过 150ms 后（但 WS 连接仍活），ret_150ms_bps 必须归零，不再重复触发旧跳价
        let quiet_sig = book.to_signal(1_500, 10).unwrap();
        assert_eq!(quiet_sig.age_ms, 340);
        assert_eq!(quiet_sig.ret_150ms_bps, Decimal::ZERO);

        // 断层 delta：begin_nonce != 101 -> 重置并返回 false
        let bad = json!({
            "begin_nonce": 105,
            "nonce": 106,
            "bids": [],
            "asks": []
        });
        assert!(!book.apply_delta(&bad, 1_200));
        assert!(!book.initialized);
    }

    #[tokio::test]
    async fn fill_returns_ignore_later_prices_and_missing_history() {
        let store = LighterMarketStore::new(&["X".to_owned()]);
        {
            let mut books = store.books.write().await;
            let book = books.get_mut("X").unwrap();
            book.initialized = true;
            for (ts, px) in [(500, 100), (850, 125), (950, 160), (1000, 200), (1001, 300)] {
                book.mid_history
                    .push_back((ts, Decimal::from(px), Decimal::ONE));
            }
        }
        assert_eq!(
            store.at_fill("X", 1000, 500).await.unwrap().0,
            Decimal::from(200)
        );
        assert!(store.at_fill("X", 3000, 500).await.is_none());
        assert_eq!(
            store.fill_returns("X", 1000).await,
            [Some(2500.into()), Some(6000.into()), Some(10000.into())]
        );
        assert_eq!(store.fill_returns("X", 3000).await, [None; 3]);
        store.reset_all().await;
        assert_eq!(store.fill_returns("X", 1000).await, [None; 3]);
    }

    #[test]
    fn resolve_lighter_market_ids_handles_commodity_aliases() {
        let raw = json!({
            "order_book_details": [
                {"symbol": "XAG", "market_id": 93, "status": "active"},
                {"symbol": "AMD", "market_id": 138, "status": "active"},
                {"symbol": "NBIS", "market_id": 189, "status": "active"},
                {"symbol": "MSTR", "market_id": 122, "status": "inactive"}
            ]
        });
        let syms = vec![
            "SILVER-USD".to_string(),
            "AMD-USD".to_string(),
            "NBIS-USD".to_string(),
            "MSTR-USD".to_string(),
            "COIN-USD".to_string(),
        ];
        let fallbacks = HashMap::from([
            ("MSTR-USD".to_string(), 122_u64),
            ("COIN-USD".to_string(), 109_u64),
        ]);
        let map = resolve_lighter_market_ids(&raw, &syms, &fallbacks);
        assert_eq!(map.get(&93).map(String::as_str), Some("SILVER-USD"));
        assert_eq!(map.get(&138).map(String::as_str), Some("AMD-USD"));
        assert_eq!(map.get(&189).map(String::as_str), Some("NBIS-USD"));
        assert!(!map.contains_key(&122));
        assert_eq!(map.get(&109).map(String::as_str), Some("COIN-USD"));
    }

    #[tokio::test]
    async fn detects_uninitialized_and_silent_single_channels() {
        let syms = vec![
            "AMD-USD".to_string(),
            "NBIS-USD".to_string(),
            "SILVER-USD".to_string(),
        ];
        let store = LighterMarketStore::new(&syms);
        let id_map = HashMap::from([
            (138_u64, "AMD-USD".to_string()),
            (189_u64, "NBIS-USD".to_string()),
            (93_u64, "SILVER-USD".to_string()),
        ]);
        {
            let mut books = store.books.write().await;
            // AMD 正常刷新
            let amd = books.get_mut("AMD-USD").unwrap();
            amd.initialized = true;
            amd.last_recv_ms = 100_000;
            // NBIS 静默超过 90s（模拟 Lighter 1012 重启后半边频道卡死）
            let nbis = books.get_mut("NBIS-USD").unwrap();
            nbis.initialized = true;
            nbis.last_recv_ms = 5_000;
            // SILVER 从未初始化
        }
        let stale = store
            .stale_or_uninitialized_markets(&id_map, 100_500, 1_000, 10_000, 90_000)
            .await;
        assert_eq!(stale.len(), 2);
        assert!(stale.iter().any(|(id, s, r)| *id == 189 && s == "NBIS-USD" && *r == "SILENT_CHANNEL"));
        assert!(stale.iter().any(|(id, s, r)| *id == 93 && s == "SILVER-USD" && *r == "UNINITIALIZED_SUBSCRIPTION"));
    }
}

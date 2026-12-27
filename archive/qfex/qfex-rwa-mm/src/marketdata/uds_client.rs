use crate::marketdata::lighter_ws::LighterMarketStore;
use crate::marketdata::qfex_mds_ws::QfexMarketStore;
use crate::marketdata::{now_ms, MarketWake};
use crate::protocol::{parse_decimal_value, BboSnapshot};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(unix)]
use std::time::Duration;
#[cfg(unix)]
use tokio::io::{AsyncBufReadExt, BufReader};
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::sync::broadcast;
#[cfg(unix)]
use tokio::time::sleep;
#[cfg(unix)]
use tracing::{debug, info, warn};
#[cfg(not(unix))]
use tracing::{debug, warn};

/// 解析单行 Go 行情网关（go-marketdata）发布的 NDJSON 消息并更新本地行情存储。
/// 返回触发策略重算的 MarketWake 列表（断流或单标的盘口失效时会立即唤醒撤单）。
pub async fn apply_gateway_line(
    line: &str,
    tracked_symbols: &HashSet<String>,
    qfex_store: &QfexMarketStore,
    lighter_store: &LighterMarketStore,
) -> Vec<MarketWake> {
    let Ok(val) = serde_json::from_str::<Value>(line) else {
        return Vec::new();
    };
    let Some(msg_type) = val.get("type").and_then(Value::as_str) else {
        return Vec::new();
    };
    let local_now = now_ms();

    match msg_type {
        "qfex_bbo" => {
            let Some(sym) = val.get("symbol").and_then(Value::as_str).map(str::to_string) else {
                return Vec::new();
            };
            if !tracked_symbols.is_empty() && !tracked_symbols.contains(&sym.to_ascii_uppercase()) {
                return Vec::new();
            }
            let (Some(best_bid), Some(best_bid_qty), Some(best_ask), Some(best_ask_qty)) = (
                val.get("best_bid").and_then(parse_decimal_value),
                val.get("best_bid_qty").and_then(parse_decimal_value),
                val.get("best_ask").and_then(parse_decimal_value),
                val.get("best_ask_qty").and_then(parse_decimal_value),
            ) else {
                return Vec::new();
            };
            if best_bid <= Decimal::ZERO || best_ask <= best_bid {
                return Vec::new();
            }
            let recv_ms = val
                .get("recv_ms")
                .and_then(Value::as_u64)
                .unwrap_or(local_now)
                .min(local_now);
            qfex_store
                .update(
                    BboSnapshot {
                        symbol: sym.clone(),
                        best_bid,
                        best_bid_qty,
                        best_ask,
                        best_ask_qty,
                    },
                    recv_ms,
                )
                .await;
            vec![MarketWake::QfexBbo { symbol: sym }]
        }
        "lighter_book" => {
            let Some(sym) = val.get("symbol").and_then(Value::as_str).map(str::to_string) else {
                return Vec::new();
            };
            if !tracked_symbols.is_empty() && !tracked_symbols.contains(&sym.to_ascii_uppercase()) {
                return Vec::new();
            }
            let (Some(best_bid), Some(best_bid_qty), Some(best_ask), Some(best_ask_qty)) = (
                val.get("best_bid").and_then(parse_decimal_value),
                val.get("best_bid_qty").and_then(parse_decimal_value),
                val.get("best_ask").and_then(parse_decimal_value),
                val.get("best_ask_qty").and_then(parse_decimal_value),
            ) else {
                return Vec::new();
            };
            let recv_ms = val
                .get("recv_ms")
                .and_then(Value::as_u64)
                .unwrap_or(local_now)
                .min(local_now);
            let ws_recv_ms = val
                .get("ws_recv_ms")
                .and_then(Value::as_u64)
                .unwrap_or(recv_ms)
                .min(local_now);
            if lighter_store
                .apply_external_book(
                    &sym,
                    best_bid,
                    best_bid_qty,
                    best_ask,
                    best_ask_qty,
                    recv_ms,
                    ws_recv_ms,
                )
                .await
            {
                vec![MarketWake::LighterTick { symbol: sym }]
            } else {
                Vec::new()
            }
        }
        "feed_status" => {
            let venue = val.get("venue").and_then(Value::as_str).unwrap_or("");
            let connected = val.get("connected").and_then(Value::as_bool).unwrap_or(false);
            let ws_recv_ms = val
                .get("ws_recv_ms")
                .and_then(Value::as_u64)
                .unwrap_or(local_now)
                .min(local_now);
            let sym_opt = val
                .get("symbol")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            let reason = val.get("reason").and_then(Value::as_str).unwrap_or("");

            match venue {
                "qfex_mds" => {
                    if !connected {
                        warn!(reason, "Go gateway reported QFEX MDS disconnected; clearing books");
                        qfex_store.clear_all().await;
                        return tracked_symbols
                            .iter()
                            .map(|s| MarketWake::QfexBbo { symbol: s.clone() })
                            .collect();
                    } else if let Some(sym) = sym_opt {
                        warn!(symbol = sym, reason, "Go gateway invalidated QFEX book; removing symbol");
                        qfex_store.remove(sym).await;
                        return vec![MarketWake::QfexBbo {
                            symbol: sym.to_string(),
                        }];
                    }
                }
                "lighter" => {
                    if !connected {
                        warn!(reason, "Go gateway reported Lighter disconnected; resetting books");
                        lighter_store.reset_all().await;
                        return tracked_symbols
                            .iter()
                            .map(|s| MarketWake::LighterTick { symbol: s.clone() })
                            .collect();
                    } else if let Some(sym) = sym_opt {
                        warn!(symbol = sym, reason, "Go gateway resetting Lighter channel");
                        lighter_store.reset_symbol(sym).await;
                        return vec![MarketWake::LighterTick {
                            symbol: sym.to_string(),
                        }];
                    } else {
                        lighter_store.touch_ws(ws_recv_ms);
                    }
                }
                _ => {
                    debug!(venue, connected, reason, "ignored unknown feed_status venue");
                }
            }
            Vec::new()
        }
        _ => Vec::new(),
    }
}

/// 启动 Unix Domain Socket 客户端协程，订阅 Go 行情网关 (`go-marketdata`) 的归一化行情流。
/// 断线时立即清空本地盘口并唤醒策略撤单，带指数退避自动重连。
#[cfg(unix)]
pub fn spawn_uds_marketdata_task(
    uds_path: PathBuf,
    symbols: Vec<String>,
    qfex_store: Arc<QfexMarketStore>,
    lighter_store: Arc<LighterMarketStore>,
    wake_tx: broadcast::Sender<MarketWake>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let tracked: HashSet<String> = symbols.iter().map(|s| s.to_ascii_uppercase()).collect();
        let mut backoff_ms: u64 = 200;

        loop {
            info!(uds = %uds_path.display(), symbols = ?symbols, "connecting Go marketdata UDS gateway");
            match UnixStream::connect(&uds_path).await {
                Ok(stream) => {
                    // 安全校验：确认 UDS 对端进程 UID 与当前交易进程一致，防止本地非授权进程注入伪造行情
                    #[cfg(unix)]
                    {
                        let my_uid = std::fs::metadata("/proc/self")
                            .map(|m| std::os::unix::fs::MetadataExt::uid(&m))
                            .ok();
                        if let (Ok(cred), Some(expected_uid)) = (stream.peer_cred(), my_uid) {
                            if cred.uid() != expected_uid {
                                warn!(
                                    uds = %uds_path.display(),
                                    peer_uid = cred.uid(),
                                    expected_uid,
                                    "refusing UDS marketdata connection from mismatched UID"
                                );
                                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                                backoff_ms = (backoff_ms * 2).min(5_000);
                                continue;
                            }
                        }
                    }
                    backoff_ms = 200;
                    info!(uds = %uds_path.display(), "connected to Go marketdata UDS gateway");
                    let mut lines = BufReader::new(stream).lines();
                    loop {
                        match lines.next_line().await {
                            Ok(Some(line)) => {
                                let trimmed = line.trim();
                                if trimmed.is_empty() {
                                    continue;
                                }
                                for wake in apply_gateway_line(
                                    trimmed,
                                    &tracked,
                                    &qfex_store,
                                    &lighter_store,
                                )
                                .await
                                {
                                    let _ = wake_tx.send(wake);
                                }
                            }
                            Ok(None) => {
                                warn!("Go marketdata UDS stream closed (EOF); clearing books");
                                break;
                            }
                            Err(e) => {
                                warn!(err = %e, "Go marketdata UDS read error; clearing books");
                                break;
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!(
                        uds = %uds_path.display(),
                        err = %e,
                        backoff_ms,
                        "failed to connect Go marketdata UDS gateway; retrying"
                    );
                }
            }

            qfex_store.clear_all().await;
            lighter_store.reset_all().await;
            for sym in &symbols {
                let _ = wake_tx.send(MarketWake::QfexBbo {
                    symbol: sym.clone(),
                });
            }
            sleep(Duration::from_millis(backoff_ms)).await;
            backoff_ms = (backoff_ms * 2).min(3_000);
        }
    })
}

#[cfg(not(unix))]
pub fn spawn_uds_marketdata_task(
    uds_path: PathBuf,
    _symbols: Vec<String>,
    _qfex_store: Arc<QfexMarketStore>,
    _lighter_store: Arc<LighterMarketStore>,
    _wake_tx: broadcast::Sender<MarketWake>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        warn!(uds = %uds_path.display(), "UDS marketdata client requires Unix");
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[tokio::test]
    async fn applies_go_gateway_qfex_and_lighter_events() {
        let symbols = vec!["NBIS-USD".to_string()];
        let tracked: HashSet<String> = symbols.iter().map(|s| s.to_ascii_uppercase()).collect();
        let qfex_store = QfexMarketStore::new();
        let lighter_store = LighterMarketStore::new(&symbols);
        let now = now_ms();

        let q_line = serde_json::json!({
            "type": "qfex_bbo",
            "symbol": "NBIS-USD",
            "best_bid": "35.10",
            "best_bid_qty": "20",
            "best_ask": "35.14",
            "best_ask_qty": "15",
            "mid": "35.12",
            "spread_bps": "11.3895",
            "recv_ms": now,
            "seq": 1
        })
        .to_string();

        let wake1 = apply_gateway_line(&q_line, &tracked, &qfex_store, &lighter_store).await;
        assert!(matches!(wake1.as_slice(), [MarketWake::QfexBbo { symbol }] if symbol == "NBIS-USD"));
        let book = qfex_store.get("NBIS-USD").await.unwrap();
        assert_eq!(book.best_bid, Decimal::from_str("35.10").unwrap());
        assert_eq!(book.best_ask, Decimal::from_str("35.14").unwrap());

        let l_line = serde_json::json!({
            "type": "lighter_book",
            "symbol": "NBIS-USD",
            "market_id": 189,
            "best_bid": "35.11",
            "best_bid_qty": "50",
            "best_ask": "35.13",
            "best_ask_qty": "60",
            "mid": "35.12",
            "spread_bps": "5.6948",
            "recv_ms": now,
            "ws_recv_ms": now,
            "seq": 2
        })
        .to_string();

        let wake2 = apply_gateway_line(&l_line, &tracked, &qfex_store, &lighter_store).await;
        assert!(matches!(wake2.as_slice(), [MarketWake::LighterTick { symbol }] if symbol == "NBIS-USD"));
        let sig = lighter_store.get_signal("NBIS-USD", now).await.unwrap();
        assert_eq!(sig.mid, Decimal::from_str("35.12").unwrap());

        // Per-symbol QFEX book invalidation clears that symbol and wakes strategy immediately.
        let sym_inv = serde_json::json!({
            "type": "feed_status",
            "venue": "qfex_mds",
            "connected": true,
            "ws_recv_ms": now,
            "symbol": "NBIS-USD",
            "reason": "book_invalid"
        })
        .to_string();
        let wake3 = apply_gateway_line(&sym_inv, &tracked, &qfex_store, &lighter_store).await;
        assert!(matches!(wake3.as_slice(), [MarketWake::QfexBbo { symbol }] if symbol == "NBIS-USD"));
        assert!(qfex_store.get("NBIS-USD").await.is_none());

        // Re-populate and verify venue disconnect clears books & wakes all tracked symbols.
        apply_gateway_line(&q_line, &tracked, &qfex_store, &lighter_store).await;
        let disc = serde_json::json!({
            "type": "feed_status",
            "venue": "qfex_mds",
            "connected": false,
            "ws_recv_ms": now,
            "reason": "eof"
        })
        .to_string();
        let wake4 = apply_gateway_line(&disc, &tracked, &qfex_store, &lighter_store).await;
        assert_eq!(wake4.len(), 1);
        assert!(qfex_store.get("NBIS-USD").await.is_none());
    }
}

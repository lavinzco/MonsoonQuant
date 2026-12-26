use crate::marketdata::hl_ref::HlBboSample;
use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::env;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_tungstenite::{
    client_async_tls, connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream,
};

async fn connect_ws_maybe_proxy(
    url: &str,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    if let Ok(proxy) = env::var("WS_PROXY") {
        let proxy = proxy
            .trim()
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        if !proxy.is_empty() {
            let without = url
                .trim_start_matches("wss://")
                .trim_start_matches("ws://");
            let hp = without.split('/').next().unwrap_or("");
            let target = if hp.contains(':') {
                hp.to_string()
            } else {
                format!("{hp}:443")
            };
            let mut stream = TcpStream::connect(proxy).await?;
            let req = format!(
                "CONNECT {target} HTTP/1.1\r\nHost: {target}\r\nProxy-Connection: Keep-Alive\r\n\r\n"
            );
            stream.write_all(req.as_bytes()).await?;
            let mut buf = [0u8; 1024];
            let n = stream.read(&mut buf).await?;
            let resp = String::from_utf8_lossy(&buf[..n]);
            if !resp.starts_with("HTTP/1.1 200") && !resp.starts_with("HTTP/1.0 200") {
                anyhow::bail!(
                    "proxy CONNECT failed: {}",
                    resp.lines().next().unwrap_or("")
                );
            }
            let (ws, _) = client_async_tls(url, stream).await?;
            return Ok(ws);
        }
    }
    let (ws, _) = connect_async(url).await?;
    Ok(ws)
}

/// 启动只读 Binance Futures `bookTicker` 领先价格源协程（复用 HlBboSample 与既有 BasisTracker / MomentumGuard）
pub fn spawn_binance_ref_task(
    ws_base_url: String,
    symbol: String,
) -> watch::Receiver<Option<HlBboSample>> {
    let (tx, rx) = watch::channel(None);
    let sym_lower = symbol.trim().to_ascii_lowercase();
    let full_url = if ws_base_url.contains("@bookTicker") {
        ws_base_url
    } else {
        format!("{}/{}@bookTicker", ws_base_url.trim_end_matches('/'), sym_lower)
    };

    tokio::spawn(async move {
        let mut disconnected_at: Option<Instant> = None;
        loop {
            match connect_ws_maybe_proxy(&full_url).await {
                Ok(ws) => {
                    let (mut write, mut read) = ws.split();
                    if let Some(t_disc) = disconnected_at.take() {
                        tracing::warn!(
                            symbol = %sym_lower,
                            reconnect_ms = t_disc.elapsed().as_secs_f64() * 1000.0,
                            "Binance leading ref WS reconnected after disconnect"
                        );
                    } else {
                        tracing::info!(
                            symbol = %sym_lower,
                            url = %full_url,
                            "connected read-only Binance Futures leading reference feed"
                        );
                    }

                    loop {
                        match tokio::time::timeout(Duration::from_secs(15), read.next()).await {
                            Ok(Some(Ok(Message::Text(txt)))) => {
                                if let Some(mid) = parse_binance_book_ticker_mid(&txt) {
                                    let _ = tx.send(Some(HlBboSample {
                                        mid_px: mid,
                                        recv_at: Instant::now(),
                                    }));
                                }
                            }
                            Ok(Some(Ok(Message::Ping(p)))) => {
                                if let Err(e) = write.send(Message::Pong(p)).await {
                                    tracing::warn!(
                                        error = %e,
                                        symbol = %sym_lower,
                                        "Binance ref WS pong failed; reconnecting"
                                    );
                                    break;
                                }
                            }
                            Ok(Some(Ok(Message::Close(frame)))) => {
                                tracing::warn!(
                                    ?frame,
                                    symbol = %sym_lower,
                                    "Binance ref WS closed; reconnecting"
                                );
                                break;
                            }
                            Ok(Some(Err(e))) => {
                                tracing::warn!(
                                    error = %e,
                                    symbol = %sym_lower,
                                    "Binance ref WS read error; reconnecting"
                                );
                                break;
                            }
                            Ok(None) => {
                                tracing::warn!(
                                    symbol = %sym_lower,
                                    "Binance ref WS EOF; reconnecting"
                                );
                                break;
                            }
                            Err(_) => {
                                tracing::warn!(
                                    symbol = %sym_lower,
                                    "Binance ref WS 15s idle timeout; reconnecting"
                                );
                                break;
                            }
                            _ => {}
                        }
                    }
                    disconnected_at = Some(Instant::now());
                }
                Err(e) => {
                    disconnected_at.get_or_insert_with(Instant::now);
                    tracing::warn!(
                        error = %e,
                        symbol = %sym_lower,
                        "Binance ref WS connect failed, retrying in 2s"
                    );
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });

    rx
}

pub fn parse_binance_book_ticker_mid(txt: &str) -> Option<f64> {
    let v: Value = serde_json::from_str(txt).ok()?;
    let data = v.get("data").unwrap_or(&v);
    let bid: f64 = data
        .get("b")
        .and_then(|x| x.as_str().and_then(|s| s.parse().ok()).or_else(|| x.as_f64()))?;
    let ask: f64 = data
        .get("a")
        .and_then(|x| x.as_str().and_then(|s| s.parse().ok()).or_else(|| x.as_f64()))?;
    if bid.is_finite() && ask.is_finite() && bid > 0.0 && ask >= bid {
        Some(0.5 * (bid + ask))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_direct_and_combined_book_ticker() {
        let raw = r#"{"e":"bookTicker","s":"BTCUSDT","b":"48200.10","B":"1.2","a":"48200.30","A":"0.8"}"#;
        let mid = parse_binance_book_ticker_mid(raw).expect("valid mid");
        assert!((mid - 48200.20).abs() < 1e-8);

        let wrapped = r#"{"stream":"btcusdt@bookTicker","data":{"b":"48201.0","a":"48202.0"}}"#;
        let mid2 = parse_binance_book_ticker_mid(wrapped).expect("valid wrapped mid");
        assert!((mid2 - 48201.5).abs() < 1e-8);

        assert!(parse_binance_book_ticker_mid(r#"{"b":"0","a":"100"}"#).is_none());
    }
}

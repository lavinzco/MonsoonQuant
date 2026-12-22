use crate::marketdata::WireEvent;
use anyhow::{Context, Result};
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::mpsc;
use tracing::{info, warn};

#[derive(Debug, Clone)]
pub enum FeedEvent {
    Wire(WireEvent),
    TransportConnected,
    TransportDisconnected(String),
}

#[derive(Debug, Clone)]
pub enum FeedSource {
    Uds(PathBuf),
    Tcp(String),
    Tape(PathBuf),
}

/// Spawns a background task reading NDJSON WireEvents from UDS (Linux), localhost TCP, or a recorded tape file.
pub fn spawn_feed_reader(source: FeedSource, tx: mpsc::Sender<FeedEvent>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        match source {
            FeedSource::Tape(path) => {
                if let Err(e) = read_tape(&path, &tx).await {
                    warn!(error = %e, path = %path.display(), "tape replay ended with error");
                }
            }
            FeedSource::Tcp(addr) => {
                run_tcp_loop(&addr, &tx).await;
            }
            FeedSource::Uds(path) => {
                run_uds_loop(&path, &tx).await;
            }
        }
    })
}

async fn read_tape(path: &PathBuf, tx: &mpsc::Sender<FeedEvent>) -> Result<()> {
    let file = tokio::fs::File::open(path)
        .await
        .with_context(|| format!("open tape {}", path.display()))?;
    let mut lines = BufReader::new(file).lines();
    let _ = tx.send(FeedEvent::TransportConnected).await;
    while let Some(line) = lines.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(ev) = serde_json::from_str::<WireEvent>(trimmed) {
            if tx.send(FeedEvent::Wire(ev)).await.is_err() {
                break;
            }
        }
    }
    Ok(())
}

async fn run_tcp_loop(addr: &str, tx: &mpsc::Sender<FeedEvent>) {
    let mut backoff = Duration::from_secs(1);
    loop {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(stream) => {
                info!(addr, "connected to Go arb5-gateway over TCP");
                backoff = Duration::from_secs(1);
                let _ = tx.send(FeedEvent::TransportConnected).await;
                let mut lines = BufReader::new(stream).lines();
                loop {
                    match lines.next_line().await {
                        Ok(Some(line)) => {
                            if let Ok(ev) = serde_json::from_str::<WireEvent>(line.trim()) {
                                if tx.send(FeedEvent::Wire(ev)).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Ok(None) => {
                            let _ = tx
                                .send(FeedEvent::TransportDisconnected("tcp_eof".into()))
                                .await;
                            break;
                        }
                        Err(e) => {
                            let _ = tx
                                .send(FeedEvent::TransportDisconnected(format!("tcp_err: {e}")))
                                .await;
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                warn!(addr, error = %e, "failed to connect to TCP gateway; retrying");
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(15));
    }
}

#[cfg(unix)]
async fn run_uds_loop(path: &PathBuf, tx: &mpsc::Sender<FeedEvent>) {
    use tokio::net::UnixStream;
    let mut backoff = Duration::from_secs(1);
    loop {
        match UnixStream::connect(path).await {
            Ok(stream) => {
                info!(path = %path.display(), "connected to Go arb5-gateway over UDS");
                backoff = Duration::from_secs(1);
                let _ = tx.send(FeedEvent::TransportConnected).await;
                let mut lines = BufReader::new(stream).lines();
                loop {
                    match lines.next_line().await {
                        Ok(Some(line)) => {
                            if let Ok(ev) = serde_json::from_str::<WireEvent>(line.trim()) {
                                if tx.send(FeedEvent::Wire(ev)).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Ok(None) => {
                            let _ = tx
                                .send(FeedEvent::TransportDisconnected("uds_eof".into()))
                                .await;
                            break;
                        }
                        Err(e) => {
                            let _ = tx
                                .send(FeedEvent::TransportDisconnected(format!("uds_err: {e}")))
                                .await;
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                warn!(path = %path.display(), error = %e, "failed to connect to UDS gateway; retrying");
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(15));
    }
}

#[cfg(not(unix))]
async fn run_uds_loop(path: &PathBuf, tx: &mpsc::Sender<FeedEvent>) {
    warn!(
        path = %path.display(),
        "Unix Domain Sockets are unavailable on Windows; use --tcp 127.0.0.1:19500 or --tape <file> on Windows"
    );
    let _ = tx
        .send(FeedEvent::TransportDisconnected(
            "uds_unsupported_on_windows".into(),
        ))
        .await;
}

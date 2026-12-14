//! End-to-end test with loopback-only public market fixtures.
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    fs,
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

async fn feed(listener: TcpListener, bulk: bool) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut ws = accept_async(stream).await.unwrap();
    let mut rows = Vec::new();
    for _ in 0..if bulk { 1 } else { 2 } {
        let frame = ws.next().await.unwrap().unwrap();
        let sub: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        if bulk {
            assert_eq!(sub["method"], "subscribe");
            assert_eq!(sub["subscription"][1]["type"], "l2Delta");
        } else {
            assert_eq!(sub["type"], "subscribe");
        }
    }
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    if bulk {
        rows.push(json!({"type":"subscriptionResponse","topics":["trades.US500-USD"]}));
        for (i, ty) in ["l2Snapshot", "l2Delta"].iter().enumerate() {
            rows.push(json!({"type":ty,"data":{"book":{"symbol":"US500-USD","timestamp":ts+i as u64,"levels":[[[7099.,1.]],[[7101.,1.]]]}}}));
        }
        rows.push(json!({"type":"trades","data":{"trades":[{"price":7101.,"px":7101.,"sz":0.01,"side":true,"time":ts/1_000_000,"tradeId":"1"}]}}));
    } else {
        rows.push(json!({"type":"subscribed/order_book","channel":"order_book:180","order_book":{"nonce":9,"bids":[{"price":7099.,"size":1.}],"asks":[{"price":7101.,"size":1.}]}}));
    }
    for row in rows {
        ws.send(Message::Text(row.to_string())).await.unwrap();
    }
    let _ = ws.next().await;
}

#[tokio::test]
async fn record_then_replay() {
    let rest = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bulk = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lighter = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = include_str!("../../bulk-us500-mm/config.example.toml")
        .replace(
            "https://mainnet.zklighter.elliot.ai",
            &format!("http://{}", rest.local_addr().unwrap()),
        )
        .replace(
            "wss://mainnet-ws1.bulk.trade",
            &format!("ws://{}", bulk.local_addr().unwrap()),
        )
        .replace(
            "wss://mainnet.zklighter.elliot.ai",
            &format!("ws://{}", lighter.local_addr().unwrap()),
        );
    let dir = std::env::temp_dir().join(format!(
        "paper-record-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&dir).unwrap();
    fs::write(dir.join("local.toml"), cfg).unwrap();
    let api = tokio::spawn(async move {
        let (mut s, _) = rest.accept().await.unwrap();
        s.read(&mut [0; 4096]).await.unwrap();
        let body =
            json!({"order_book_details":[{"market_id":180,"symbol":"US500","status":"active"}]})
                .to_string();
        s.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    });
    let a = tokio::spawn(feed(bulk, true));
    let b = tokio::spawn(feed(lighter, false));
    for mode in ["record", "replay"] {
        let cwd = dir.clone();
        let output = tokio::task::spawn_blocking(move || {
            Command::new(env!("CARGO_BIN_EXE_paper_bulk"))
                .current_dir(cwd)
                .args([
                    "--mode",
                    mode,
                    "--config",
                    "local.toml",
                    "--duration-secs",
                    "1",
                    "--tape",
                    "raw.jsonl",
                    "--log",
                    "audit.log",
                ])
                .output()
                .unwrap()
        })
        .await
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    api.await.unwrap();
    a.await.unwrap();
    b.await.unwrap();
    let log = fs::read_to_string(dir.join("audit.log")).unwrap();
    let summary: Value = serde_json::from_str(log.lines().last().unwrap()).unwrap();
    assert_eq!(summary["complete"], true);
    assert_eq!(summary["prints"], 1);
    assert_eq!(summary["reference_updates"], 1);
    for name in ["audit.log", "raw.jsonl", "local.toml"] {
        fs::remove_file(dir.join(name)).unwrap();
    }
    fs::remove_dir(dir).unwrap();
}

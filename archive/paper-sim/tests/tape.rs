use serde_json::{json, Value};
use std::{
    io::Write,
    process::{Command, Stdio},
};

fn tape() -> Vec<Value> {
    let start = 1_797_248_472_000_000_000u64;
    let mut rows = Vec::new();
    let mut add = |ms: u64, venue: &str, kind: &str, data: Value| {
        rows.push(
            json!({"seq":rows.len()+1,"recv_ns":start+ms*1_000_000,"mono_ns":ms*1_000_000,
          "venue":venue,"kind":kind,"data":data}),
        );
    };
    add(
        0,
        "control",
        "start",
        json!({"version":1,"symbol":"US500-USD","lighter_id":180}),
    );
    add(
        20,
        "lighter",
        "frame",
        json!({"type":"subscribed/order_book","channel":"order_book:180",
        "order_book":{"nonce":12,"bids":[{"price":"7099","size":"1"}],"asks":[{"price":"7101","size":"1"}]}}),
    );
    add(
        30,
        "bulk",
        "frame",
        json!({"type":"l2Snapshot","data":{"book":{"symbol":"US500-USD",
        "timestamp":start,"levels":[[[7099.0,1.0]],[[7101.0,1.0]]]}}}),
    );
    add(
        40,
        "lighter",
        "frame",
        json!({"type":"update/order_book","channel":"order_book:180",
        "order_book":{"begin_nonce":12,"nonce":13,"bids":[],"asks":[]}}),
    );
    add(
        50,
        "bulk",
        "frame",
        json!({"type":"l2Delta","data":{"book":{
        "timestamp":start+50_000_000,"levels":[[[7099.0,0.5]],[]]}}}),
    );
    for ms in [800, 801] {
        add(
            ms,
            "bulk",
            "frame",
            json!({"type":"trades","data":{"trades":[{
            "time":start/1_000_000+800,"tradeId":"7:1","px":7099.0,"sz":0.75,"side":false}]}}),
        );
    }
    add(3000, "control", "end", Value::Null);
    rows
}

fn run(rows: Vec<Value>, id: &str) -> (bool, String, String) {
    let path = std::env::temp_dir().join(format!("paper-bulk-{}-{}.jsonl", std::process::id(), id));
    let mut child = Command::new(env!("CARGO_BIN_EXE_paper_bulk"))
        .args(["--mode", "replay", "--tape", "-", "--log"])
        .arg(&path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut pipe = child.stdin.take().unwrap();
    for row in rows {
        if writeln!(pipe, "{row}").is_err() {
            break;
        }
    }
    drop(pipe);
    let result = child.wait_with_output().unwrap();
    let log = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_file(path).unwrap();
    (
        result.status.success(),
        log,
        String::from_utf8_lossy(&result.stderr).into_owned(),
    )
}
#[test]
fn replay_is_deterministic_and_deduplicates_ids() {
    let (ok, log, msg) = run(tape(), "a");
    assert!(ok, "{msg}");
    assert_eq!(log, run(tape(), "b").1);
    let summary: Value = serde_json::from_str(log.lines().last().unwrap()).unwrap();
    assert_eq!(summary["duplicates"], 1);
    assert_eq!(summary["reference_updates"], 2);
    assert_eq!(summary["prints"], 1);
    assert_eq!(summary["fee_bps"], 0.0);
    assert!(summary["blocked_ticks"].as_u64().unwrap() > 1);
    assert!(summary["valuation_mid"].is_null());
}
#[test]
fn discontinuities_never_produce_a_complete_run() {
    for case in [
        "gap",
        "nonce",
        "missing",
        "truncated",
        "clock",
        "source",
        "symbol",
        "legacy",
    ] {
        let mut rows = tape();
        match case {
            "gap" => rows[4]["kind"] = json!("gap"),
            "nonce" => rows[3]["data"]["order_book"]["begin_nonce"] = json!(9),
            "missing" => {
                rows.remove(4);
            }
            "truncated" => {
                rows.pop();
            }
            "clock" => rows[3]["mono_ns"] = json!(1),
            "source" => rows[5]["data"]["data"]["trades"][0]["time"] = json!(1797248478000u64),
            "symbol" => rows[2]["data"]["data"]["book"]["symbol"] = json!("WRONG"),
            "legacy" => rows[0]["data"]["snapshot_only"] = json!(true),
            _ => unreachable!(),
        }
        let (ok, log, _) = run(rows, case);
        assert!(!ok && !log.contains("\"complete\":true"), "{case}");
    }
}

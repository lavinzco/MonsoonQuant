use super::*;
use std::process::Command;
use trading_core::sim::PlaceFault;

fn child(root: &Path, mode: &str, code: i32) -> Result<()> {
    let result = Command::new(std::env::current_exe()?)
        .args(["--exact", "tests::process_fencing_and_crash"])
        .env("CUTOVER_SYNTHETIC_MODE", mode)
        .current_dir(root)
        .status()?;
    assert_eq!(result.code(), Some(code));
    Ok(())
}

#[test]
fn process_fencing_and_crash() -> Result<()> {
    if let Ok(mode) = std::env::var("CUTOVER_SYNTHETIC_MODE") {
        let gate = Gate::acquire(Path::new("."), false);
        if mode == "busy" {
            assert!(gate.is_err());
            std::process::exit(41)
        }
        let mut gate = gate?;
        if mode == "crash" {
            let _held = gate
                .coord
                .fence()
                .begin_write_for_order(Legacy, 1, "lost")?;
            std::process::exit(42)
        }
        if mode == "neutral" {
            gate.check(WriterOwner::None, 2)?;
            for (owner, epoch) in [(Legacy, 1), (TradingCore, 3)] {
                assert!(gate
                    .place(&exchange(Venue::Bulk), owner, epoch, &request("blocked"))
                    .is_err());
            }
            std::process::exit(45)
        }
        if mode == "stale" {
            assert!(gate
                .place(&exchange(Venue::Bulk), TradingCore, 3, &request("stale"))
                .is_err());
            gate.check(Legacy, 4)?;
            std::process::exit(43)
        }
        assert_eq!(gate.coord.fence().uncertain_write_count()?, 1);
        assert!(gate.check(Legacy, 1).is_err());
        std::process::exit(44)
    }
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut gate = Gate::bootstrap(root)?;
    child(root, "busy", 41)?;
    let sim = exchange(Venue::Bulk);
    gate.lock.unlock()?;
    assert!(gate.place(&sim, Legacy, 1, &request("lost")).is_err());
    child(root, "crash", 42)?;
    assert_eq!(gate.coord.fence().inflight_write_count()?, 1);
    let mut next = Gate::acquire(root, false)?;
    assert!(gate.check(Legacy, 1).is_err());
    assert!(next.place(&sim, Legacy, 1, &request("new")).is_err());
    assert!(next.coord.legacy_release_lease(1, "unsafe", T).is_err());
    assert_eq!(sim.open_order_count(), 0);
    Ok(())
}

#[test]
fn landed_timeout_blocks_even_same_holder_and_other_cid() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut gate = Gate::bootstrap(dir.path())?;
    let sim = exchange(Venue::Bulk);
    sim.with_faults(|f| f.push_place(PlaceFault::TimeoutLanded));
    assert!(gate.place(&sim, Legacy, 1, &request("first")).is_err());
    assert_eq!(gate.coord.fence().uncertain_write_count()?, 1);
    assert!(gate.place(&sim, Legacy, 1, &request("second")).is_err());
    assert_eq!(sim.open_order_count(), 1);
    drop(gate);
    child(dir.path(), "unknown", 44)
}

#[test]
fn round_trip_commit_faults_and_stale_process() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut gate = Gate::bootstrap(root)?;
    let bulk = exchange(Venue::Bulk);
    seed(&mut gate, &bulk)?;
    let before = fs::read(root.join("legacy.db"))?;
    let frozen = import::Frozen::read(root)?;
    let engine = frozen.recover(root, bulk.clone())?;
    gate.coord.fault_hook().fail_next(1);
    assert!(gate.switch(&engine, &frozen, false).is_err());
    gate.check(Legacy, 1)?;
    gate.switch(&engine, &frozen, false)?;
    assert!(gate.place(&bulk, Legacy, 1, &request("stale")).is_err());
    gate.coord.fault_hook().fail_next(1);
    assert!(gate.switch(&engine, &frozen, true).is_err());
    gate.check(TradingCore, 3)?;
    gate.switch(&engine, &frozen, true)?;
    assert_eq!(gate.check(Legacy, 4)?.external_fence_token, 2);
    assert_eq!(bulk.open_order_count(), 1);
    assert_eq!(fs::read(root.join("legacy.db"))?, before);
    drop(gate);
    child(root, "stale", 43)
}

#[test]
fn reject_ambiguous_import_and_stop_conflicts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut gate = Gate::bootstrap(root)?;
    seed(&mut gate, &exchange(Venue::Bulk))?;
    for name in [
        "stop.json.pending",
        "legacy.db-wal",
        "legacy.db-journal",
        "legacy.db-shm",
    ] {
        let path = root.join(name);
        File::create_new(&path)?;
        assert!(import::Frozen::read(root).is_err());
        fs::remove_file(path)?;
    }
    let db = root.join("legacy.db");
    let before = fs::read(&db)?;
    for sql in [
        "UPDATE orders SET status='Unknown'",
        "UPDATE tracked_orders SET status='Submitted'",
        "UPDATE tracked_orders SET payload_json=json_set(payload_json,'$.cancel_requested',1)",
        "UPDATE tracked_orders SET payload_json='{}'",
        "INSERT INTO risk_events VALUES(1,1700000000000,'STOP_LOSS','tripped')",
        "DROP TABLE execution_fills",
    ] {
        Connection::open(&db)?.execute_batch(sql)?;
        assert!(import::Frozen::read(root).is_err(), "{sql}");
        fs::write(&db, &before)?;
    }
    import::Frozen::read(root)?;
    for bad in [
        "{",
        r#"{"tripped":false,"last_ts_secs":1700000000}"#,
        r#"{"tripped":true,"last_ts_secs":1700000000,"trip_reason":"halt","tripped_at_secs":1700000000,"samples":[{"ts_secs":1700000000,"equity_usd":100}]}"#,
    ] {
        fs::write(root.join("stop.json"), bad)?;
        assert!(import::Frozen::read(root).is_err());
    }
    Ok(())
}

#[test]
fn same_oid_wrong_details_or_checkpoint_drift_block_rollback() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut gate = Gate::bootstrap(root)?;
    let sim = exchange(Venue::Bulk);
    seed(&mut gate, &sim)?;
    let frozen = import::Frozen::read(root)?;
    let engine = frozen.recover(root, sim.clone())?;
    gate.switch(&engine, &frozen, false)?;
    let snaps = [
        sim.query_account_snapshot()?,
        exchange(Venue::Lighter).query_account_snapshot()?,
    ];
    frozen.verify(root, &engine, &snaps)?;
    for i in 0..5 {
        let mut wrong = snaps.clone();
        let o = &mut wrong[0].open_orders[0];
        match i {
            0 => o.side = Side::Sell,
            1 => o.remaining_qty = Qty::ZERO,
            2 => o.symbol = "OTHER".into(),
            3 => o.client_order_id = None,
            _ => wrong[0].open_orders.push(snaps[0].open_orders[0].clone()),
        }
        assert!(frozen.verify(root, &engine, &wrong).is_err());
    }
    fs::write(root.join("stop.json.pending"), b"halt")?;
    assert!(gate.switch(&engine, &frozen, true).is_err());
    gate.check(TradingCore, 3)?;
    Ok(())
}

#[test]
fn promotion_failure_after_release_stays_neutral_across_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut gate = Gate::bootstrap(root)?;
    let bulk = exchange(Venue::Bulk);
    seed(&mut gate, &bulk)?;
    let frozen = import::Frozen::read(root)?;
    let engine = frozen.recover(root, bulk.clone())?;
    bulk.set_account_id(Some("wrong-account"));
    assert!(gate.switch(&engine, &frozen, false).is_err());
    gate.check(WriterOwner::None, 2)?;
    drop(gate);
    child(root, "neutral", 45)
}

#[test]
fn missing_or_replaced_lease_does_not_rebootstrap() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut gate = Gate::bootstrap(root)?;
    let db = root.join("lease.db");
    fs::rename(&db, root.join("original.db"))?;
    let sim = exchange(Venue::Bulk);
    assert!(gate.place(&sim, Legacy, 1, &request("missing")).is_err());
    assert!(!db.exists());
    File::create_new(&db)?;
    assert!(gate.place(&sim, Legacy, 1, &request("replaced")).is_err());
    drop(gate);
    assert!(Gate::acquire(root, false).is_err());
    assert_eq!(fs::metadata(db)?.len(), 0);
    assert_eq!(sim.open_order_count(), 0);
    Ok(())
}

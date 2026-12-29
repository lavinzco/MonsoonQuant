//! Integration tests for live real-protocol gateway wiring, dual-switch authorization,
//! `TradingEngine::register_live_fenced_gateway` / `register_readonly_gateway`, and
//! (under `--features live-gateway`) production cryptographic signers & HTTPS endpoint policy.

use rustc_hash::FxHashMap;
use std::sync::Arc;
use std::time::Duration;
use trading_core::cutover::{CutoverCoordinator, FencedGateway, WriterOwner};
use trading_core::engine::{EngineConfig, LiveGraduationAuthorization, TradingEngine};
use trading_core::fixed::{Price, Qty};
use trading_core::model::{GatewayError, Venue};
#[cfg(feature = "live-gateway")]
use trading_core::model::{OrderType, Side};
use trading_core::readonly_reconcile::{
    ReadOnlyCredentials, ReadOnlyEndpointPolicy, ReadOnlyVenueGateway,
};
use trading_core::storage::Storage;
use trading_core::strategies::funding_arb::{FundingArbConfig, FundingArbStrategy};
use trading_core::strategies::{ExecutionEnvironment, VerifiedEvidenceBundle};
use trading_core::venue_write::{
    MainnetWriteAuthorization, RealOndoHmacSigner, RealProtocolWriteGateway, VenueMarketSpec,
    WriteEndpointPolicy, WriteGatewayConfig, WriteVenueSigner, MAINNET_WRITE_CONFIRMATION_TOKEN,
};

const T: i64 = 1_700_000_000_000;

fn valid_graduation_auth() -> LiveGraduationAuthorization {
    LiveGraduationAuthorization {
        strategy_id: "funding_arb".into(),
        strategy_version: "2.1.0".into(),
        bundle: VerifiedEvidenceBundle {
            live_trade_count: 120,
            net_markout_bps_x10: 15,
            realized_net_pnl_cents: 45_000,
            audit_artifact_ref: "audit/live_graduation_manifest_v1.json".into(),
        },
        audit_artifact_sha256: "a".repeat(64),
        operator_approval_token: MAINNET_WRITE_CONFIRMATION_TOKEN.into(),
    }
}

fn valid_mainnet_auth() -> MainnetWriteAuthorization {
    MainnetWriteAuthorization {
        allow_mainnet_write: true,
        confirmation_token: MAINNET_WRITE_CONFIRMATION_TOKEN.into(),
    }
}

fn sample_ondo_markets() -> FxHashMap<String, VenueMarketSpec> {
    let mut m = FxHashMap::default();
    m.insert(
        "NVDA".into(),
        VenueMarketSpec {
            raw_symbol: "NVDA-USD".into(),
            market_id: "NVDA-USD".into(),
            tick_size: Price::from_f64_lossy(0.01).unwrap(),
            step_size: Qty::from_f64_lossy(0.01).unwrap(),
            sz_decimals: 2,
        },
    );
    m
}

#[test]
fn engine_live_fenced_and_readonly_registration_enforce_all_safety_gates() {
    // 1. Without external LiveGraduationAuthorization, MainnetLive is STILL refused!
    let mut cfg_no_grad = EngineConfig::default();
    cfg_no_grad.execution_env = ExecutionEnvironment::MainnetLive {
        confirm_mainnet: true,
    };
    assert!(TradingEngine::recover(
        cfg_no_grad,
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(FundingArbConfig::default())),
        T,
    )
    .is_err());

    // 2. With valid external LiveGraduationAuthorization + MainnetLive(true), engine boots!
    let mut cfg_live = EngineConfig::default();
    cfg_live.execution_env = ExecutionEnvironment::MainnetLive {
        confirm_mainnet: true,
    };
    cfg_live.live_graduation = Some(valid_graduation_auth());
    let mut engine = TradingEngine::recover(
        cfg_live,
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(FundingArbConfig::default())),
        T,
    )
    .unwrap();

    // Build a loopback RealProtocolWriteGateway (non-simulated!) wrapped in FencedGateway
    let ro = Arc::new(
        ReadOnlyVenueGateway::new(
            "http://127.0.0.1:18080",
            ReadOnlyCredentials::Ondo {
                api_key_id: "ondoKeyId_test".into(),
                api_secret: "ondo_secret_test".into(),
                account_id_label: "ondo-acct-1".into(),
            },
            ReadOnlyEndpointPolicy {
                allow_mainnet: false,
            },
            Duration::from_secs(2),
            T,
        )
        .unwrap(),
    );
    let wr = RealProtocolWriteGateway::new(WriteGatewayConfig {
        rest_url: "http://127.0.0.1:18080".into(),
        policy: WriteEndpointPolicy::loopback_only(),
        signer: WriteVenueSigner::Ondo {
            signer: Arc::new(RealOndoHmacSigner::new("ondoKeyId_test", "ondo_secret_test").unwrap()),
            account_id_label: "ondo-acct-1".into(),
        },
        readonly: ro.clone(),
        markets: sample_ondo_markets(),
        native_reduce_only_verified: false,
        timeout: Duration::from_secs(2),
        initial_now_ms: T,
    })
    .unwrap();

    // 3. Default `register_gateway` MUST STILL reject non-simulated gateways!
    let coord = CutoverCoordinator::open_in_memory(WriterOwner::TradingCore, T).unwrap();
    let fenced = Arc::new(FencedGateway::new(
        wr,
        WriterOwner::TradingCore,
        1,
        coord.fence(),
    ));
    assert!(engine.register_gateway(fenced.clone()).is_err());

    // 4. `register_live_fenced_gateway` MUST reject missing/wrong dual-switch token!
    let bad_auth = MainnetWriteAuthorization {
        allow_mainnet_write: true,
        confirmation_token: "WRONG".into(),
    };
    assert!(engine
        .register_live_fenced_gateway(fenced.clone(), &bad_auth)
        .is_err());

    // 5. `register_readonly_gateway` MUST reject in MainnetLive mode!
    assert!(engine.register_readonly_gateway(ro.clone()).is_err());

    // 6. With valid dual-switch + active TradingCore lease, `register_live_fenced_gateway` succeeds!
    engine
        .register_live_fenced_gateway(fenced, &valid_mainnet_auth())
        .unwrap();
    assert!(engine.ems.gateway(Venue::Ondo).is_some());

    // 7. In Paper mode, `register_readonly_gateway` succeeds!
    let mut cfg_paper = EngineConfig::default();
    cfg_paper.execution_env = ExecutionEnvironment::Paper;
    let mut paper_engine = TradingEngine::recover(
        cfg_paper,
        Storage::open_in_memory().unwrap(),
        Box::new(FundingArbStrategy::new(FundingArbConfig::default())),
        T,
    )
    .unwrap();
    paper_engine.register_readonly_gateway(ro).unwrap();
    assert!(paper_engine.ems.gateway(Venue::Ondo).is_some());
}

#[test]
fn endpoint_policies_fail_closed_without_dual_switch() {
    let ro_default = ReadOnlyEndpointPolicy {
        allow_mainnet: false,
    };
    assert!(matches!(
        ro_default.parse_endpoint("https://api.ondoperps.xyz"),
        Err(GatewayError::BusinessError(ref m)) if m.contains("READONLY_MAINNET_ENDPOINT_FORBIDDEN")
    ));

    let wr_default = WriteEndpointPolicy::loopback_only();
    assert!(matches!(
        wr_default.parse_write_host_port("https://api.ondoperps.xyz"),
        Err(GatewayError::BusinessError(ref m)) if m.contains("WRITE_MAINNET_DUAL_SWITCH_REQUIRED")
    ));

    // Plaintext remote HTTP is ALWAYS refused even with dual-switch!
    let wr_auth = WriteEndpointPolicy {
        mainnet_auth: Some(valid_mainnet_auth()),
    };
    assert!(matches!(
        wr_auth.parse_write_host_port("http://api.ondoperps.xyz:80"),
        Err(GatewayError::Transport(ref m)) if m.contains("WRITE_MAINNET_UNENCRYPTED_REFUSED")
    ));
}

#[cfg(feature = "live-gateway")]
mod live_feature_tests {
    use super::*;
    use trading_core::live_signers::{
        RealBulkKeychainSigner, RealEntropyEip712Signer, RealLighterFfiSigner,
    };
    use trading_core::venue_write::{BulkOrderSigner, EntropyEip712Signer};

    #[test]
    fn https_endpoints_authorized_when_live_gateway_feature_and_dual_switch_enabled() {
        let ro_policy = ReadOnlyEndpointPolicy {
            allow_mainnet: true,
        };
        let (h, p, bp, tls) = ro_policy
            .parse_endpoint("https://exchange-api.bulk.trade")
            .unwrap();
        assert_eq!((h.as_str(), p, bp.as_str(), tls), ("exchange-api.bulk.trade", 443, "", true));

        let wr_policy = WriteEndpointPolicy {
            mainnet_auth: Some(valid_mainnet_auth()),
        };
        for (url, exp_host) in [
            ("https://exchange-api.bulk.trade", "exchange-api.bulk.trade"),
            ("https://mainnet.zklighter.elliot.ai", "mainnet.zklighter.elliot.ai"),
            ("https://api.hyperliquid.xyz", "api.hyperliquid.xyz"),
            ("https://api.ondoperps.xyz", "api.ondoperps.xyz"),
        ] {
            let (host, port, base_path, is_mainnet) = wr_policy.parse_write_host_port(url).unwrap();
            assert_eq!((host.as_str(), port, base_path.as_str(), is_mainnet), (exp_host, 443, "", true));
        }
    }

    #[test]
    fn real_bulk_keychain_signer_signs_order_and_cancel() {
        // Synthetic deterministic 32-byte Ed25519 keypair (never used on mainnet)
        let kp = bulk_keychain::Keypair::generate();
        let pk_b58 = kp.to_base58();
        let expected_pub = kp.pubkey().to_base58();
        let signer = RealBulkKeychainSigner::new(&pk_b58, None, false).unwrap();
        assert_eq!(signer.account_pubkey(), expected_pub);

        let signed_order = signer
            .sign_live_order_payload(
                "SOL-USD",
                Side::Buy,
                OrderType::Alo,
                Price::from_f64_lossy(185.25).unwrap(),
                Qty::from_f64_lossy(1.5).unwrap(),
                false,
            )
            .unwrap()
            .unwrap();
        assert!(signed_order.get("signature").is_some());
        assert!(signed_order.get("account").is_some());

        let fake_hash = bs58::encode([7u8; 32]).into_string();
        let signed_cancel = signer
            .sign_live_cancel_payload("SOL-USD", Some(&fake_hash))
            .unwrap()
            .unwrap();
        assert!(signed_cancel.get("signature").is_some());
    }

    #[test]
    fn real_entropy_eip712_signer_signs_typed_order_and_cancel() {
        // Well-known test private key (Anvil/Hardhat #0 — NEVER holds real funds)
        let test_pk = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
        let signer = RealEntropyEip712Signer::new(test_pk, None, None).unwrap();
        assert_eq!(
            signer.user_address(),
            "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266"
        );

        let order_payload = signer
            .sign_live_order_payload(110001, true, "185.25", "1.5", false, "Alo", 1_700_000_000_000, true)
            .unwrap()
            .unwrap();
        assert_eq!(order_payload["action"]["type"], "order");
        let sig_r = order_payload["signature"]["r"].as_str().unwrap();
        let sig_s = order_payload["signature"]["s"].as_str().unwrap();
        let sig_v = order_payload["signature"]["v"].as_u64().unwrap();
        assert!(sig_r.starts_with("0x") && sig_r.len() == 66);
        assert!(sig_s.starts_with("0x") && sig_s.len() == 66);
        assert!(sig_v == 27 || sig_v == 28);

        let cancel_payload = signer
            .sign_live_cancel_payload(110001, 987654321, 1_700_000_000_001, true)
            .unwrap()
            .unwrap();
        assert_eq!(cancel_payload["action"]["type"], "cancel");
    }

    #[test]
    fn real_lighter_ffi_signer_fails_closed_on_missing_library() {
        let res = RealLighterFfiSigner::new(
            "https://mainnet.zklighter.elliot.ai",
            "/nonexistent/path/liblighter_signer_missing.so",
            "0x1111111111111111111111111111111111111111111111111111111111111111",
            304,
            0,
            1,
        );
        assert!(res.is_err());
    }
}

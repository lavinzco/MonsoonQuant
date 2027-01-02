//! `trading-core` — MonsoonQuant deterministic single-writer Rust modular monolith.

pub mod bootstrap;
pub mod cutover;
pub mod cutover_migration;
pub mod ems;
pub mod engine;
pub mod fixed;
pub mod ledger;
pub mod legacy_parity;
#[cfg(feature = "live-gateway")]
pub mod live_signers;
pub mod market;
pub mod model;
pub mod oms;
pub mod path_guard;
pub mod protocol_adapters;
pub mod readonly_reconcile;
pub mod replay;
pub mod risk;
pub mod shadow;
pub mod shadow_feed;
pub mod sim;
pub mod storage;
pub mod strategies;
pub mod venue_bridge;
pub mod venue_write;

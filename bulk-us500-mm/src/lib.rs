pub mod config;
pub mod execution;
pub mod marketdata;
pub mod protocol;
pub mod risk;
pub mod strategy;
pub mod telemetry;

pub fn now_unix_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

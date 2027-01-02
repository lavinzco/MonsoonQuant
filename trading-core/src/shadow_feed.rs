//! Credential-Free Read-Only Shadow Market-Feed Recorder, Attested v2 Protocol,
//! Local Mock Attested Publisher, and Single-Pass Immutable Stream Verifier for `shadow_runner`.
//!
//! # Hard Safety & Isolation Invariants
//! - **Compile-time read-only & zero trading credentials**: Physically contains NO imports or
//!   references to `VenueGateway`, `TradingEngine`, `Oms`, `Ems`, `Storage`, order placement or
//!   cancellation requests, API keys, secrets, or signers.
//! - **Strict transport & permission boundaries**:
//!   - Linux/Unix UDS (`#[cfg(unix)]`): rejects symlinks (`symlink_metadata`), non-socket files,
//!     any group/other permission bits (`mode & 0o077 != 0` or `mode & 0o777 != 0o600`), owner UID
//!     mismatches against `geteuid()`, and on Linux also verifies peer UID via `SO_PEERCRED`.
//!     The pure permission validator [`validate_unix_socket_metadata`] is cross-platform.
//!   - Local TCP (`127.0.0.1`, `[::1]`, or `localhost` only): strictly rejects any non-loopback IP,
//!     remote hostname, or port `0` before making any network call.
//! - **Stateful timeout-safe framing (`BoundedLineReader`)**:
//!   - Preserves partial frame buffers and `draining_oversized` state across `WouldBlock`/`TimedOut`
//!     socket polls, enforces a frame-completion deadline (`frame_timeout_ms`), and strictly rejects
//!     any unterminated trailing frame at EOF (no `\n` -> never silently accepted or dropped).
//! - **Honest protocol provenance & completeness**:
//!   - Legacy Go `arb5-gateway` v1 wire streams (`arb5_book`/`arb5_funding`/`feed_status`) lack
//!     publisher instance identity, snapshot boundaries, status-frame sequence numbers, and
//!     per-subscriber drop attestation. They are recorded faithfully for diagnosis ONLY
//!     (`diagnostic_only == true`, `complete_for_comparison == false`).
//!   - Optional attested v2 envelope streams ([`AttestedV2Envelope`]) carry serialized contiguous
//!     `stream_seq` covering every frame (including `feed_status`, `snapshot_begin`/`snapshot_end`,
//!     `heartbeat`, and `stream_end`), `publisher_instance_id`, and `publisher_drop_count`. Only
//!     verified, drop-free, gap-free, single-instance attested streams with usable book coverage
//!     and a terminal StreamEnd can attain structural completeness. External stops fail closed.
//!     Publisher assertions are unauthenticated. Bind independently trusted digests before comparison.
//! - **Single-pass immutable admission (`load_and_verify_recorded_market_stream_from_bytes`)**:
//!   - Reads stream + manifest bytes once (no TOCTOU re-open), verifies SHA-256 and byte length,
//!     independently re-parses every line and recomputes all sequence/time/count/venue/symbol
//!     invariants (defeating manifest tampering such as erased `seq_gaps`), and emits `CoreEvent`s
//!     with strict symbol-level `CoreEvent::SymbolFeedDisconnected` isolation.

use crate::fixed::{Price, Qty, Rate, Usd};
use crate::model::{
    AssetCategory, BookLevel, BookSnapshot, CoreEvent, FundingSnapshot, Venue, INLINE_BOOK_LEVELS,
};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::collections::{BTreeSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;

/// Default maximum single NDJSON wire line length (256 KiB) to prevent single-line OOM attacks.
pub const DEFAULT_MAX_LINE_BYTES: usize = 256 * 1024;
/// Default bounded `sync_channel` capacity between collector and disk writer.
pub const DEFAULT_CHANNEL_CAPACITY: usize = 2048;
/// Default socket read stall timeout before triggering disconnect + reconnect.
pub const DEFAULT_READ_TIMEOUT_MS: u64 = 15_000;
/// Default deadline for completing a partially-received wire frame before flagging a stall.
pub const DEFAULT_FRAME_TIMEOUT_MS: u64 = 5_000;
/// Default socket connect timeout.
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 5_000;
/// Default initial reconnect backoff.
pub const DEFAULT_RECONNECT_INITIAL_BACKOFF_MS: u64 = 250;
/// Default maximum reconnect backoff.
pub const DEFAULT_RECONNECT_MAX_BACKOFF_MS: u64 = 5_000;
/// Default maximum consecutive reconnect attempts.
pub const DEFAULT_MAX_RECONNECT_ATTEMPTS: u32 = 10;
/// Cap stored diagnostic sample vectors to prevent unbounded heap growth during long sessions.
pub const MAX_DIAGNOSTIC_SAMPLES: usize = 1024;
/// Protocol version tag for attested v2 envelopes.
pub const ATTESTED_PROTOCOL_VERSION: u32 = 2;
/// Schema version embedded in every emitted [`ShadowFeedManifest`].
pub const MANIFEST_SCHEMA_VERSION: u32 = 2;

/// Errors returned by the read-only shadow feed recorder, verifier, and admission gate.
#[derive(Debug, Error)]
pub enum ShadowFeedError {
    #[error("UDS permission or path check failed: {0}")]
    UdsPermissionViolation(String),
    #[error("non-loopback or invalid local TCP endpoint rejected: {0}")]
    NonLoopbackTcpRejected(String),
    #[error("unsupported platform for transport: {0}")]
    UnsupportedPlatform(String),
    #[error("output path isolation violation: {0}")]
    OutputPathViolation(String),
    #[error("invalid recorder configuration: {0}")]
    InvalidConfig(String),
    #[error("transport connect failed: {0}")]
    ConnectFailed(String),
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("JSON serialization/deserialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("manifest integrity or comparison admission check failed: {0}")]
    ManifestIntegrityFailed(String),
}

/// Supported read-only market-feed transport sources matching Go `arb5-gateway`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FeedSource {
    /// Linux/Unix Domain Socket (e.g. `/tmp/fhft_arb5_md.sock`, mode `0600`).
    UnixSocket { path: PathBuf },
    /// Local loopback TCP NDJSON endpoint (`127.0.0.1`, `[::1]`, or `localhost` only).
    LocalTcp { addr: String },
}

impl FeedSource {
    #[inline]
    pub const fn kind_str(&self) -> &'static str {
        match self {
            FeedSource::UnixSocket { .. } => "unix_socket",
            FeedSource::LocalTcp { .. } => "local_tcp",
        }
    }

    pub fn endpoint_string(&self) -> String {
        match self {
            FeedSource::UnixSocket { path } => path.to_string_lossy().to_string(),
            FeedSource::LocalTcp { addr } => addr.trim().to_string(),
        }
    }
}

/// Behavior when the peer closes the stream (EOF).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EofBehavior {
    /// Treat EOF as a transport disconnect and attempt bounded exponential backoff reconnect.
    Reconnect,
    /// Stop on EOF (still classifies as `PrematureEof` if a `planned_duration_ms` window was cut
    /// short or an attested v2 stream ended without an explicit `StreamEnd` frame).
    FinishCleanly,
}

impl Default for EofBehavior {
    fn default() -> Self {
        EofBehavior::Reconnect
    }
}

/// Expected wire protocol mode for recording.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProtocolMode {
    /// Auto-detect from the first valid frame (legacy v1 vs attested v2; mixed streams fail closed).
    Auto,
    /// Legacy unattested Go `arb5-gateway` v1 NDJSON (always `diagnostic_only = true`).
    LegacyArb5V1,
    /// Attested v2 envelope stream with publisher instance ID, snapshot boundaries, all-frame
    /// contiguous `stream_seq`, and per-subscriber `publisher_drop_count`.
    AttestedV2,
}

impl Default for ProtocolMode {
    fn default() -> Self {
        ProtocolMode::Auto
    }
}

/// Detected wire protocol of a recorded stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DetectedProtocol {
    Unknown,
    LegacyArb5V1,
    AttestedV2,
    MixedInvalid,
}

/// Sequence continuity checking mode (applies to payload-level legacy sequences; attested v2 always
/// enforces strict contiguous `stream_seq` across every frame regardless of this mode).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SequenceMode {
    /// Matches Go `arb5-gateway` `UDSPublisher::NextSeq()` global sequence counter plus per-stream
    /// strict monotonicity and timestamp monotonicity.
    GatewayGlobalContiguous,
    /// Checks per-`(venue, symbol, stream_kind)` contiguity AND still audits cross-stream missing
    /// global sequence numbers for diagnostic visibility.
    PerStreamContiguous,
}

impl Default for SequenceMode {
    fn default() -> Self {
        SequenceMode::GatewayGlobalContiguous
    }
}

/// Explicit, unambiguous reason a recording session stopped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RecordingStopReason {
    /// Reached `planned_duration_ms` cleanly while live with no premature EOF or resource cap.
    PlannedWindowCompleted {
        target_duration_ms: u64,
        actual_duration_ms: u64,
    },
    /// Controlled finite stream ended at a valid clean EOF (with `StreamEnd` for attested v2).
    CleanEof,
    /// Stopped gracefully by an external `stop_handle`.
    ExternalStopSignal,
    /// Peer closed stream prematurely (before `planned_duration_ms` elapsed, or attested v2 ended
    /// without `StreamEnd`, or EOF occurred while waiting for a configured duration window).
    PrematureEof {
        target_duration_ms: Option<u64>,
        actual_duration_ms: u64,
        detail: String,
    },
    /// Stopped by a hard safety resource cap (`max_events`, `max_bytes`, or `max_duration_ms`).
    ResourceLimitReached { limit: String },
    /// Stopped due to an abnormal transport, protocol, or I/O failure.
    AbnormalTermination { detail: String },
}

impl RecordingStopReason {
    pub fn is_clean_stop(&self) -> bool {
        matches!(
            self,
            RecordingStopReason::PlannedWindowCompleted { .. }
                | RecordingStopReason::CleanEof

        )
    }
}

/// Phase discriminator for attested v2 wire envelopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttestedPhase {
    SnapshotBegin,
    SnapshotItem,
    SnapshotEnd,
    Delta,
    Heartbeat,
    StreamEnd,
}

/// Optional attested v2 NDJSON wire envelope carrying full publish-side completeness proof.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttestedV2Envelope {
    pub protocol_version: u32,
    pub publisher_instance_id: String,
    pub stream_seq: u64,
    pub phase: AttestedPhase,
    pub publisher_drop_count: u64,
    pub emit_ts_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_watermark_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

/// Configuration for [`ShadowFeedRecorder`].
/// Strictly read-only transport, framing, window, resource-cap, and output settings (zero credentials).
#[derive(Debug, Clone)]
pub struct ShadowFeedRecorderConfig {
    pub source: FeedSource,
    pub output_ndjson_path: PathBuf,
    pub output_manifest_path: PathBuf,
    /// Optional planned live capture window. Completing this window cleanly yields
    /// `RecordingStopReason::PlannedWindowCompleted`; EOF before it elapses yields `PrematureEof`.
    pub planned_duration_ms: Option<u64>,
    /// Hard safety event cap (hitting this sets `ResourceLimitReached` -> incomplete).
    pub max_events: Option<u64>,
    /// Hard safety byte cap (hitting this sets `ResourceLimitReached` -> incomplete).
    pub max_bytes: Option<u64>,
    /// Hard safety wall-duration cap (hitting this sets `ResourceLimitReached` -> incomplete).
    pub max_duration_ms: Option<u64>,
    pub max_line_bytes: usize,
    pub channel_capacity: usize,
    pub read_timeout_ms: u64,
    pub frame_timeout_ms: u64,
    pub connect_timeout_ms: u64,
    pub reconnect_initial_backoff_ms: u64,
    pub reconnect_max_backoff_ms: u64,
    pub max_reconnect_attempts: u32,
    pub eof_behavior: EofBehavior,
    pub protocol_mode: ProtocolMode,
    pub sequence_mode: SequenceMode,
    /// Optional artificial writer delay (ms) used solely by tests to deterministically exercise
    /// bounded-channel backpressure (`0` in production).
    pub writer_delay_ms_for_test: u64,
}

impl ShadowFeedRecorderConfig {
    pub fn new(
        source: FeedSource,
        output_ndjson_path: PathBuf,
        output_manifest_path: PathBuf,
    ) -> Self {
        Self {
            source,
            output_ndjson_path,
            output_manifest_path,
            planned_duration_ms: None,
            max_events: None,
            max_bytes: None,
            max_duration_ms: None,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            read_timeout_ms: DEFAULT_READ_TIMEOUT_MS,
            frame_timeout_ms: DEFAULT_FRAME_TIMEOUT_MS,
            connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
            reconnect_initial_backoff_ms: DEFAULT_RECONNECT_INITIAL_BACKOFF_MS,
            reconnect_max_backoff_ms: DEFAULT_RECONNECT_MAX_BACKOFF_MS,
            max_reconnect_attempts: DEFAULT_MAX_RECONNECT_ATTEMPTS,
            eof_behavior: EofBehavior::Reconnect,
            protocol_mode: ProtocolMode::Auto,
            sequence_mode: SequenceMode::GatewayGlobalContiguous,
            writer_delay_ms_for_test: 0,
        }
    }

    pub fn validate(&self) -> Result<(), ShadowFeedError> {
        if self.max_line_bytes < 64 {
            return Err(ShadowFeedError::InvalidConfig(
                "max_line_bytes must be >= 64".into(),
            ));
        }
        if self.channel_capacity == 0 {
            return Err(ShadowFeedError::InvalidConfig(
                "channel_capacity must be >= 1".into(),
            ));
        }
        if self.read_timeout_ms == 0 {
            return Err(ShadowFeedError::InvalidConfig(
                "read_timeout_ms must be >= 1".into(),
            ));
        }
        if self.frame_timeout_ms == 0 {
            return Err(ShadowFeedError::InvalidConfig(
                "frame_timeout_ms must be >= 1".into(),
            ));
        }
        if self.connect_timeout_ms == 0 {
            return Err(ShadowFeedError::InvalidConfig(
                "connect_timeout_ms must be >= 1".into(),
            ));
        }
        if self.reconnect_initial_backoff_ms == 0
            || self.reconnect_max_backoff_ms < self.reconnect_initial_backoff_ms
        {
            return Err(ShadowFeedError::InvalidConfig(
                "reconnect backoff bounds must satisfy 0 < initial <= max".into(),
            ));
        }
        if let Some(0) = self.planned_duration_ms {
            return Err(ShadowFeedError::InvalidConfig(
                "planned_duration_ms must be >= 1 when specified".into(),
            ));
        }
        if let Some(0) = self.max_events {
            return Err(ShadowFeedError::InvalidConfig(
                "max_events must be >= 1 when specified".into(),
            ));
        }
        if let Some(0) = self.max_bytes {
            return Err(ShadowFeedError::InvalidConfig(
                "max_bytes must be >= 1 when specified".into(),
            ));
        }
        if let Some(0) = self.max_duration_ms {
            return Err(ShadowFeedError::InvalidConfig(
                "max_duration_ms must be >= 1 when specified".into(),
            ));
        }
        if let (Some(planned), Some(cap)) = (self.planned_duration_ms, self.max_duration_ms) {
            if cap < planned {
                return Err(ShadowFeedError::InvalidConfig(format!(
                    "max_duration_ms ({cap}) must be >= planned_duration_ms ({planned})"
                )));
            }
        }
        Ok(())
    }
}

/// Platform-independent snapshot of Unix socket file metadata used by [`validate_unix_socket_metadata`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnixSocketMetadata {
    pub is_symlink: bool,
    pub is_socket: bool,
    pub mode: u32,
    pub uid: u32,
}

/// Pure cross-platform permission & ownership validator for Go `arb5-gateway` Unix Domain Sockets.
pub fn validate_unix_socket_metadata(
    meta: &UnixSocketMetadata,
    current_uid: u32,
) -> Result<(), ShadowFeedError> {
    if meta.is_symlink {
        return Err(ShadowFeedError::UdsPermissionViolation(
            "UDS path is a symlink (symlinks are strictly rejected)".into(),
        ));
    }
    if !meta.is_socket {
        return Err(ShadowFeedError::UdsPermissionViolation(
            "UDS path is not a Unix domain socket".into(),
        ));
    }
    let perms = meta.mode & 0o777;
    if (meta.mode & 0o077) != 0 || perms != 0o600 {
        return Err(ShadowFeedError::UdsPermissionViolation(format!(
            "UDS mode 0{perms:04o} rejected: strictly requires 0600 (group/other bits must be 0)"
        )));
    }
    if meta.uid != current_uid {
        return Err(ShadowFeedError::UdsPermissionViolation(format!(
            "UDS owner uid {} does not match current effective uid {current_uid}",
            meta.uid
        )));
    }
    Ok(())
}

/// Strict local-loopback TCP endpoint validator.
pub fn validate_local_tcp_addr(addr: &str) -> Result<Vec<SocketAddr>, ShadowFeedError> {
    let trimmed = addr.trim();
    if trimmed.is_empty() {
        return Err(ShadowFeedError::NonLoopbackTcpRejected(
            "empty TCP address".into(),
        ));
    }

    if let Ok(sa) = trimmed.parse::<SocketAddr>() {
        if sa.port() == 0 {
            return Err(ShadowFeedError::NonLoopbackTcpRejected(format!(
                "TCP port 0 is not allowed in '{trimmed}'"
            )));
        }
        if !sa.ip().is_loopback() {
            return Err(ShadowFeedError::NonLoopbackTcpRejected(format!(
                "non-loopback IP '{}' rejected; only 127.0.0.1 / [::1] / localhost allowed",
                sa.ip()
            )));
        }
        return Ok(vec![sa]);
    }

    let (host, port_str) = trimmed.rsplit_once(':').ok_or_else(|| {
        ShadowFeedError::NonLoopbackTcpRejected(format!(
            "TCP address '{trimmed}' must be formatted as <loopback_host>:<port>"
        ))
    })?;
    let host_clean = host.trim();
    if !host_clean.eq_ignore_ascii_case("localhost") {
        let unbracketed = host_clean.trim_start_matches('[').trim_end_matches(']');
        if let Ok(ip) = unbracketed.parse::<IpAddr>() {
            if !ip.is_loopback() {
                return Err(ShadowFeedError::NonLoopbackTcpRejected(format!(
                    "non-loopback IP '{ip}' rejected; only 127.0.0.1 / [::1] / localhost allowed"
                )));
            }
        }
        return Err(ShadowFeedError::NonLoopbackTcpRejected(format!(
            "remote or non-loopback host '{host_clean}' rejected; only 127.0.0.1 / [::1] / localhost allowed"
        )));
    }

    let port: u16 = port_str.parse().map_err(|_| {
        ShadowFeedError::NonLoopbackTcpRejected(format!(
            "invalid TCP port '{port_str}' in '{trimmed}'"
        ))
    })?;
    if port == 0 {
        return Err(ShadowFeedError::NonLoopbackTcpRejected(format!(
            "TCP port 0 is not allowed in '{trimmed}'"
        )));
    }

    let addrs: Vec<SocketAddr> = ("localhost", port)
        .to_socket_addrs()
        .map_err(|e| {
            ShadowFeedError::NonLoopbackTcpRejected(format!("failed to resolve localhost: {e}"))
        })?
        .collect();
    if addrs.is_empty() {
        return Err(ShadowFeedError::NonLoopbackTcpRejected(
            "localhost resolved to 0 addresses".into(),
        ));
    }
    for sa in &addrs {
        if !sa.ip().is_loopback() || sa.port() == 0 {
            return Err(ShadowFeedError::NonLoopbackTcpRejected(format!(
                "localhost resolved to non-loopback address {sa}"
            )));
        }
    }
    Ok(addrs)
}

#[cfg(unix)]
fn current_effective_uid() -> u32 {
    extern "C" {
        fn geteuid() -> u32;
    }
    // SAFETY: POSIX `geteuid()` is always safe to call and has no preconditions.
    unsafe { geteuid() }
}

#[cfg(target_os = "linux")]
fn verify_linux_uds_peer_uid(stream: &std::os::unix::net::UnixStream) -> Result<(), ShadowFeedError> {
    use std::os::unix::io::AsRawFd;

    #[repr(C)]
    struct UCred {
        pid: i32,
        uid: u32,
        gid: u32,
    }

    const SOL_SOCKET: i32 = 1;
    const SO_PEERCRED: i32 = 17;

    extern "C" {
        fn getsockopt(
            sockfd: i32,
            level: i32,
            optname: i32,
            optval: *mut std::ffi::c_void,
            optlen: *mut u32,
        ) -> i32;
    }

    let mut cred = UCred {
        pid: 0,
        uid: u32::MAX,
        gid: u32::MAX,
    };
    let mut len = std::mem::size_of::<UCred>() as u32;
    // SAFETY: `cred` and `len` are valid aligned writable buffers matching `SO_PEERCRED`.
    let rc = unsafe {
        getsockopt(
            stream.as_raw_fd(),
            SOL_SOCKET,
            SO_PEERCRED,
            (&mut cred as *mut UCred).cast::<std::ffi::c_void>(),
            &mut len,
        )
    };
    if rc != 0 {
        return Err(ShadowFeedError::UdsPermissionViolation(format!(
            "SO_PEERCRED inspection failed: {}",
            io::Error::last_os_error()
        )));
    }
    let expected = current_effective_uid();
    if cred.uid != expected {
        return Err(ShadowFeedError::UdsPermissionViolation(format!(
            "UDS peer uid {} does not match current effective uid {expected}",
            cred.uid
        )));
    }
    Ok(())
}

/// Validate a [`FeedSource`] on the host OS before connecting.
pub fn validate_feed_source(source: &FeedSource) -> Result<(), ShadowFeedError> {
    match source {
        FeedSource::LocalTcp { addr } => {
            let _ = validate_local_tcp_addr(addr)?;
            Ok(())
        }
        FeedSource::UnixSocket { path } => validate_uds_source_path(path),
    }
}

/// Validate a Unix Domain Socket path against host filesystem metadata.
pub fn validate_uds_source_path(path: &Path) -> Result<(), ShadowFeedError> {
    if path.as_os_str().is_empty() {
        return Err(ShadowFeedError::UdsPermissionViolation(
            "UDS socket path must not be empty".into(),
        ));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        let meta = std::fs::symlink_metadata(path).map_err(|e| {
            ShadowFeedError::UdsPermissionViolation(format!(
                "stat UDS path '{}': {e}",
                path.display()
            ))
        })?;
        let sock_meta = UnixSocketMetadata {
            is_symlink: meta.file_type().is_symlink(),
            is_socket: meta.file_type().is_socket(),
            mode: meta.mode(),
            uid: meta.uid(),
        };
        validate_unix_socket_metadata(&sock_meta, current_effective_uid())
    }

    #[cfg(not(unix))]
    {
        if is_symlink_or_reparse(path) {
            return Err(ShadowFeedError::UdsPermissionViolation(format!(
                "UDS path '{}' is a symlink/reparse point",
                path.display()
            )));
        }
        Err(ShadowFeedError::UnsupportedPlatform(format!(
            "Linux/Unix Domain Socket '{}' cannot be dialed on this OS; use LocalTcp on Windows or run on Linux",
            path.display()
        )))
    }
}

/// Pure-Rust streaming FIPS 180-4 SHA-256 hasher (zero external crate dependencies; `--offline` safe).
#[derive(Debug, Clone)]
pub struct Sha256Hasher {
    state: [u32; 8],
    buffer: [u8; 64],
    buffer_len: usize,
    total_bytes: u64,
}

impl Default for Sha256Hasher {
    fn default() -> Self {
        Self::new()
    }
}

impl Sha256Hasher {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    pub fn new() -> Self {
        Self {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buffer: [0u8; 64],
            buffer_len: 0,
            total_bytes: 0,
        }
    }

    pub fn update(&mut self, mut data: &[u8]) {
        self.total_bytes = self.total_bytes.wrapping_add(data.len() as u64);

        if self.buffer_len > 0 {
            let take = (64 - self.buffer_len).min(data.len());
            self.buffer[self.buffer_len..self.buffer_len + take].copy_from_slice(&data[..take]);
            self.buffer_len += take;
            data = &data[take..];
            if self.buffer_len == 64 {
                let block = self.buffer;
                self.compress(&block);
                self.buffer_len = 0;
            }
        }

        while data.len() >= 64 {
            let mut block = [0u8; 64];
            block.copy_from_slice(&data[..64]);
            self.compress(&block);
            data = &data[64..];
        }

        if !data.is_empty() {
            self.buffer[..data.len()].copy_from_slice(data);
            self.buffer_len = data.len();
        }
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.state;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(Self::K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
        self.state[4] = self.state[4].wrapping_add(e);
        self.state[5] = self.state[5].wrapping_add(f);
        self.state[6] = self.state[6].wrapping_add(g);
        self.state[7] = self.state[7].wrapping_add(h);
    }

    pub fn finalize_hex(mut self) -> String {
        let bit_len = self.total_bytes.wrapping_mul(8);
        self.buffer[self.buffer_len] = 0x80;
        self.buffer_len += 1;

        if self.buffer_len > 56 {
            for b in &mut self.buffer[self.buffer_len..64] {
                *b = 0;
            }
            let block = self.buffer;
            self.compress(&block);
            self.buffer_len = 0;
        }
        for b in &mut self.buffer[self.buffer_len..56] {
            *b = 0;
        }
        self.buffer[56..64].copy_from_slice(&bit_len.to_be_bytes());
        let block = self.buffer;
        self.compress(&block);

        let mut hex = String::with_capacity(64);
        for word in self.state {
            use std::fmt::Write as _;
            let _ = write!(&mut hex, "{word:08x}");
        }
        hex
    }
}

/// Compute lowercase hex SHA-256 digest of a byte slice.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256Hasher::new();
    h.update(bytes);
    h.finalize_hex()
}

/// Compute lowercase hex SHA-256 digest of a file using streaming 64 KiB reads.
pub fn sha256_file_hex(path: &Path) -> Result<String, ShadowFeedError> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256Hasher::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize_hex())
}

/// Outcome of reading one `\n`-terminated wire frame with strict bounded memory and timeout safety.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundedLineRead {
    /// Clean EOF with zero buffered bytes and not draining an oversized frame.
    Eof,
    /// Complete `\n`-terminated line (with trailing `\r\n` / `\n` stripped).
    Line(Vec<u8>),
    /// Line exceeded `max_line_bytes` and was safely drained through its terminating `\n`.
    Oversized { bytes_seen: usize },
    /// EOF occurred mid-frame without a terminating `\n` (MUST be rejected, never treated as valid).
    UnterminatedFrameAtEof {
        bytes_seen: usize,
        was_oversized: bool,
    },
}

/// Stateful newline-delimited wire frame reader that preserves partial frame bytes and
/// `draining_oversized` state across `WouldBlock`/`TimedOut` socket timeouts.
#[derive(Debug, Clone)]
pub struct BoundedLineReader {
    max_line_bytes: usize,
    max_drain_bytes: usize,
    buf: Vec<u8>,
    draining_oversized: bool,
    oversized_bytes_seen: usize,
    frame_started_at: Option<Instant>,
}

impl BoundedLineReader {
    pub fn new(max_line_bytes: usize) -> Self {
        Self {
            max_line_bytes,
            max_drain_bytes: max_line_bytes.saturating_mul(8).max(64 * 1024),
            buf: Vec::with_capacity(max_line_bytes.min(4096)),
            draining_oversized: false,
            oversized_bytes_seen: 0,
            frame_started_at: None,
        }
    }

    /// True if partial bytes of an incomplete frame (or oversized drain) are currently buffered.
    #[inline]
    pub fn has_pending_frame(&self) -> bool {
        self.draining_oversized || !self.buf.is_empty()
    }

    /// Elapsed time since the first byte of the currently incomplete frame arrived.
    #[inline]
    pub fn pending_frame_age(&self) -> Option<Duration> {
        self.frame_started_at.map(|t| t.elapsed())
    }

    /// Clear buffered state (called only when discarding a broken socket connection on disconnect).
    pub fn reset(&mut self) {
        self.buf.clear();
        self.draining_oversized = false;
        self.oversized_bytes_seen = 0;
        self.frame_started_at = None;
    }

    /// Read the next frame. On `WouldBlock`/`TimedOut`, ALL partially accumulated bytes and
    /// `draining_oversized` state are strictly preserved for the next call.
    pub fn read_next<R: BufRead>(&mut self, reader: &mut R) -> io::Result<BoundedLineRead> {
        self.read_until(reader, Duration::MAX, None)
    }

    fn read_until<R: BufRead>(&mut self, reader: &mut R, timeout:Duration, end:Option<Instant>) -> io::Result<BoundedLineRead> {
        loop {
            let chunk = match reader.fill_buf() {
                Ok(c) => c,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                // Preserve `self.buf`, `self.draining_oversized`, and `self.frame_started_at`!
                Err(e) => return Err(e),
            };

            if self.pending_frame_age().is_some_and(|age| age >= timeout) || end.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(io::ErrorKind::TimedOut.into());
            }
            if chunk.is_empty() {
                if self.draining_oversized {
                    let bytes_seen = self.oversized_bytes_seen;
                    self.reset();
                    return Ok(BoundedLineRead::UnterminatedFrameAtEof {
                        bytes_seen,
                        was_oversized: true,
                    });
                }
                if !self.buf.is_empty() {
                    let bytes_seen = self.buf.len();
                    self.reset();
                    return Ok(BoundedLineRead::UnterminatedFrameAtEof {
                        bytes_seen,
                        was_oversized: false,
                    });
                }
                return Ok(BoundedLineRead::Eof);
            }

            if self.frame_started_at.is_none() {
                self.frame_started_at = Some(Instant::now());
            }

            if let Some(nl_pos) = chunk.iter().position(|&b| b == b'\n') {
                let line_part = &chunk[..nl_pos];
                let consume_len = nl_pos + 1;
                if self.draining_oversized {
                    self.oversized_bytes_seen =
                        self.oversized_bytes_seen.saturating_add(consume_len);
                    let bytes_seen = self.oversized_bytes_seen;
                    reader.consume(consume_len);
                    self.reset();
                    return Ok(BoundedLineRead::Oversized { bytes_seen });
                }

                if self.buf.len().saturating_add(line_part.len()) > self.max_line_bytes {
                    let bytes_seen = self.buf.len().saturating_add(consume_len);
                    reader.consume(consume_len);
                    self.reset();
                    return Ok(BoundedLineRead::Oversized { bytes_seen });
                }

                self.buf.extend_from_slice(line_part);
                reader.consume(consume_len);
                if self.buf.ends_with(b"\r") {
                    self.buf.pop();
                }
                let completed = std::mem::take(&mut self.buf);
                self.frame_started_at = None;
                return Ok(BoundedLineRead::Line(completed));
            }

            // No `\n` in current chunk: accumulate or continue draining oversized frame.
            let len = chunk.len();
            if self.draining_oversized {
                self.oversized_bytes_seen = self.oversized_bytes_seen.saturating_add(len);
                reader.consume(len);
                if self.oversized_bytes_seen >= self.max_drain_bytes {
                    let seen = self.oversized_bytes_seen;
                    self.reset();
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "unterminated oversized wire frame exceeded drain limit ({seen} bytes)"
                        ),
                    ));
                }
            } else if self.buf.len().saturating_add(len) > self.max_line_bytes {
                self.oversized_bytes_seen = self.buf.len().saturating_add(len);
                self.buf.clear();
                self.draining_oversized = true;
                reader.consume(len);
                if self.oversized_bytes_seen >= self.max_drain_bytes {
                    let seen = self.oversized_bytes_seen;
                    self.reset();
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "unterminated oversized wire frame exceeded drain limit ({seen} bytes)"
                        ),
                    ));
                }
            } else {
                self.buf.extend_from_slice(chunk);
                reader.consume(len);
            }
        }
    }
}

/// Recorded transport disconnect / reconnect window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DisconnectWindow {
    pub disconnected_wall_ms: i64,
    pub reconnected_wall_ms: Option<i64>,
    pub reason: String,
}

/// Recorded symbol-level invalidation (from `feed_status` with `symbol` or bad/empty/crossed `arb5_book`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SymbolInvalidationRecord {
    pub venue: String,
    pub symbol: String,
    pub ts_ms: i64,
    pub reason: String,
}

/// Recorded sequence jump / gap.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeqGapRecord {
    pub venue: String,
    pub symbol: String,
    pub stream_kind: String,
    pub prev_seq: u64,
    pub got_seq: u64,
    pub missing_count: u64,
    pub ts_ms: i64,
}

/// Recorded sequence regression or duplicate sequence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeqRegressionRecord {
    pub venue: String,
    pub symbol: String,
    pub stream_kind: String,
    pub prev_seq: u64,
    pub got_seq: u64,
    pub ts_ms: i64,
}

/// Recorded backward timestamp jump (either per-stream or global stream-order).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeRegressionRecord {
    pub venue: String,
    pub symbol: String,
    pub stream_kind: String,
    pub prev_ts_ms: i64,
    pub got_ts_ms: i64,
}

/// Boundary watermarks and attested publisher provenance captured for a recording.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundaryWatermarks {
    pub publisher_instance_id: Option<String>,
    pub publisher_instance_changes: u64,
    pub first_stream_seq: Option<u64>,
    pub last_stream_seq: Option<u64>,
    pub snapshot_begin_seen: bool,
    pub snapshot_end_seen: bool,
    pub snapshot_end_seq: Option<u64>,
    pub snapshot_watermark_seq: Option<u64>,
    pub stream_end_seen: bool,
    pub stream_end_seq: Option<u64>,
    pub publisher_drop_count: u64,
    pub first_live_ts_ms: Option<i64>,
    pub last_live_ts_ms: Option<i64>,
    pub live_books: u64,
    pub end_emit_ms: Option<i64>,
    pub snapshot_emit_ms: Option<i64>,
}

impl BoundaryWatermarks {
    // Subscription-local sequence covers controls, status, cache and live data alike.
    // SnapshotEnd names the last preceding envelope (Begin for an empty cache).
    fn observe(&mut self, e: &AttestedV2Envelope) -> bool {
        use AttestedPhase::*;
        if self.stream_end_seen || e.protocol_version != ATTESTED_PROTOCOL_VERSION
            || e.publisher_instance_id.trim().is_empty() || e.stream_seq == 0 || e.emit_ts_ms <= 0
            || e.payload.is_some() != matches!(e.phase, SnapshotItem | Delta)
            || e.snapshot_watermark_seq.is_some() != (e.phase == SnapshotEnd)
        { return false; }
        match e.phase {
            SnapshotBegin if self.first_stream_seq.is_none() && e.stream_seq == 1 => self.snapshot_begin_seen = true,
            SnapshotItem if self.snapshot_begin_seen && !self.snapshot_end_seen && e.stream_seq <= 2049 => {
                let ts = match parse_market_payload_value(e.payload.as_ref().unwrap()) {
                  ParsedMarketPayload::Book {recv_ms,invalidation_reason:None,..} | ParsedMarketPayload::Funding{recv_ms,..} => recv_ms,
                  ParsedMarketPayload::Status{ws_recv_ms,..} => ws_recv_ms,
                  _=>return false,
                };
                if ts > e.emit_ts_ms {return false;}
            },
            SnapshotEnd if self.snapshot_begin_seen && !self.snapshot_end_seen
                && e.snapshot_watermark_seq == self.last_stream_seq
                && e.snapshot_watermark_seq == Some(e.stream_seq - 1) => {
                self.snapshot_end_seen = true;
                self.snapshot_end_seq = Some(e.stream_seq);
                self.snapshot_watermark_seq = e.snapshot_watermark_seq;
                self.snapshot_emit_ms = Some(e.emit_ts_ms);
            }
            Delta if self.snapshot_end_seen => {
                let payload = e.payload.as_ref().unwrap();
                let ts = match parse_market_payload_value(payload) {
                    ParsedMarketPayload::Status {ws_recv_ms,..} => ws_recv_ms,
                    ParsedMarketPayload::Book {recv_ms, invalidation_reason:None,..} => {
                        self.live_books += 1;
                        recv_ms
                    }
                    ParsedMarketPayload::Funding {recv_ms,..} => recv_ms,
                    _ => return false,
                };
                if self.last_live_ts_ms.is_some_and(|prev| ts < prev) || ts > e.emit_ts_ms {return false;}
                self.first_live_ts_ms.get_or_insert(ts);
                self.last_live_ts_ms = Some(ts);
            }
            Heartbeat if self.snapshot_end_seen => (),
            StreamEnd if self.snapshot_end_seen => {
                self.stream_end_seen = true;
                self.stream_end_seq = Some(e.stream_seq);
                self.end_emit_ms = Some(e.emit_ts_ms);
            }
            _ => return false,
        }
        if self.publisher_instance_id.get_or_insert_with(|| e.publisher_instance_id.clone()) != &e.publisher_instance_id {
            self.publisher_instance_changes += 1;
        }
        self.publisher_drop_count = self.publisher_drop_count.max(e.publisher_drop_count);
        self.first_stream_seq.get_or_insert(e.stream_seq);
        self.last_stream_seq = Some(e.stream_seq);
        true
    }
}

/// Counts of valid recorded events by wire category.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventCounts {
    pub arb5_book: u64,
    pub arb5_funding: u64,
    pub feed_status: u64,
    pub feed_status_connected: u64,
    pub feed_status_disconnected: u64,
    pub attested_control_frames: u64,
    pub synthetic_transport_status: u64,
    pub total_written: u64,
    pub total_written_bytes: u64,
}

/// Structured integrity, provenance, and completeness manifest emitted alongside every recorded NDJSON stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowFeedManifest {
    pub schema_version: u32,
    pub read_only_credential_free: bool,
    pub source_kind: String,
    pub source_endpoint: String,
    pub protocol_mode: ProtocolMode,
    pub protocol_detected: DetectedProtocol,
    pub diagnostic_only: bool,
    pub sequence_mode: SequenceMode,
    pub output_ndjson_path: String,
    pub permission_check_passed: bool,
    pub stream_sha256: String,
    pub record_start_wall_ms: i64,
    pub record_end_wall_ms: i64,
    pub planned_duration_ms: Option<u64>,
    pub actual_duration_ms: u64,
    pub stop_reason: RecordingStopReason,
    pub first_event_ts_ms: Option<i64>,
    pub last_event_ts_ms: Option<i64>,
    pub boundary_watermarks: BoundaryWatermarks,
    pub venues_seen: Vec<String>,
    pub symbols_seen: Vec<String>,
    pub event_counts: EventCounts,
    pub disconnect_count: u64,
    pub reconnect_count: u64,
    pub disconnect_windows: Vec<DisconnectWindow>,
    pub symbol_invalidations_total: u64,
    pub symbol_invalidations: Vec<SymbolInvalidationRecord>,
    pub seq_gaps_total: u64,
    pub seq_gaps: Vec<SeqGapRecord>,
    pub seq_regressions_total: u64,
    pub seq_regressions: Vec<SeqRegressionRecord>,
    pub reordered_seqs_total: u64,
    pub time_regressions_total: u64,
    pub time_regressions: Vec<TimeRegressionRecord>,
    pub global_time_regressions_total: u64,
    pub global_time_regressions: Vec<TimeRegressionRecord>,
    pub malformed_lines: u64,
    pub oversized_lines: u64,
    pub unterminated_frames: u64,
    pub unknown_message_types: Vec<String>,
    pub backpressure_drops: u64,
    pub truncated_by_limit: Option<String>,
    pub abnormally_terminated: bool,
    pub termination_error: Option<String>,
    pub complete_for_comparison: bool,
    pub incompleteness_reasons: Vec<String>,
}

impl ShadowFeedManifest {
    /// Deterministic hard-invariant evaluation of `complete_for_comparison` and `incompleteness_reasons`.
    pub fn evaluate_incompleteness_reasons(&self) -> Vec<String> {
        let mut reasons = Vec::new();
        if self.schema_version != MANIFEST_SCHEMA_VERSION {
            reasons.push(format!("unsupported_schema_version({})", self.schema_version));
        }
        if !self.read_only_credential_free {
            reasons.push("not_marked_read_only_credential_free".into());
        }
        if !self.permission_check_passed {
            reasons.push("source_permission_check_failed".into());
        }
        match self.protocol_detected {
            DetectedProtocol::AttestedV2 => {
                let w = &self.boundary_watermarks;
                if self.protocol_mode == ProtocolMode::LegacyArb5V1 || self.sequence_mode != SequenceMode::GatewayGlobalContiguous
                    || !matches!(self.source_kind.as_str(),"unix_socket"|"local_tcp") || self.source_endpoint.trim().is_empty() {
                    reasons.push("invalid_attested_source_or_mode".into());
                }
                if !w.snapshot_begin_seen || !w.snapshot_end_seen || w.first_stream_seq != Some(1)
                    || w.snapshot_watermark_seq.is_none() || w.snapshot_watermark_seq.and_then(|s|s.checked_add(1)) != w.snapshot_end_seq
                    || !w.stream_end_seen || w.stream_end_seq != w.last_stream_seq || w.last_stream_seq != Some(self.event_counts.total_written)
                    || w.live_books == 0 {
                    reasons.push("missing_or_inconsistent_subscription_boundaries_or_live_book".into());
                }
                if let Some(target) = self.planned_duration_ms {
                    let coverage = w.end_emit_ms.zip(w.snapshot_emit_ms).map(|(b,a)|b.saturating_sub(a)).unwrap_or(0);
                    if target == 0 || self.actual_duration_ms < target || coverage < 0 || (coverage as u64) < target {
                        reasons.push("insufficient_planned_window".into());
                    }
                }
                
                if self.boundary_watermarks.publisher_instance_id.is_none() {
                    reasons.push("attested_missing_publisher_instance_id".into());
                }
                if self.boundary_watermarks.publisher_instance_changes > 0 {
                    reasons.push(format!(
                        "publisher_instance_changed({})",
                        self.boundary_watermarks.publisher_instance_changes
                    ));
                }
                if self.boundary_watermarks.publisher_drop_count > 0 {
                    reasons.push(format!(
                        "publisher_drops_reported({})",
                        self.boundary_watermarks.publisher_drop_count
                    ));
                }
                if self.boundary_watermarks.snapshot_begin_seen
                    && !self.boundary_watermarks.snapshot_end_seen
                {
                    reasons.push("unclosed_snapshot_phase".into());
                }
            }
            DetectedProtocol::LegacyArb5V1 => {
                reasons.push(
                    "legacy_v1_protocol_diagnostic_only:unattested_status_and_drop_proof_missing"
                        .into(),
                );
            }
            DetectedProtocol::MixedInvalid => {
                reasons.push("mixed_protocol_frames_rejected".into());
            }
            DetectedProtocol::Unknown => {
                reasons.push("unknown_wire_protocol".into());
            }
        }
        if self.event_counts.total_written == 0 {
            reasons.push("no_valid_events_recorded".into());
        } else if self.event_counts.arb5_book == 0 {
            reasons.push("no_book_events_recorded".into());
            if self.event_counts.arb5_funding == 0
                && self.event_counts.feed_status_disconnected > 0
                && self.event_counts.feed_status_connected == 0
            {
                reasons.push("only_disconnected_status_recorded".into());
            }
        }
        if self.malformed_lines > 0 {
            reasons.push(format!("malformed_lines_detected({})", self.malformed_lines));
        }
        if self.oversized_lines > 0 {
            reasons.push(format!("oversized_lines_detected({})", self.oversized_lines));
        }
        if self.unterminated_frames > 0 {
            reasons.push(format!(
                "unterminated_frames_detected({})",
                self.unterminated_frames
            ));
        }
        if !self.unknown_message_types.is_empty() {
            reasons.push(format!(
                "unknown_message_types_detected({})",
                self.unknown_message_types.join(",")
            ));
        }
        if self.seq_gaps_total > 0 || !self.seq_gaps.is_empty() {
            reasons.push(format!(
                "seq_gaps_detected({})",
                self.seq_gaps_total.max(self.seq_gaps.len() as u64)
            ));
        }
        if self.seq_regressions_total > 0 || !self.seq_regressions.is_empty() {
            reasons.push(format!(
                "seq_regressions_detected({})",
                self.seq_regressions_total
                    .max(self.seq_regressions.len() as u64)
            ));
        }
        if self.time_regressions_total > 0 || !self.time_regressions.is_empty() {
            reasons.push(format!(
                "time_regressions_detected({})",
                self.time_regressions_total
                    .max(self.time_regressions.len() as u64)
            ));
        }
        if self.global_time_regressions_total > 0 || !self.global_time_regressions.is_empty() {
            reasons.push(format!(
                "global_time_regressions_detected({})",
                self.global_time_regressions_total
                    .max(self.global_time_regressions.len() as u64)
            ));
        }
        if self.backpressure_drops > 0 {
            reasons.push(format!(
                "backpressure_drops_detected({})",
                self.backpressure_drops
            ));
        }
        if self.event_counts.synthetic_transport_status > 0 || self.disconnect_count > 0 || self.reconnect_count > 0 || !self.disconnect_windows.is_empty() {
            reasons.push(format!(
                "transport_disconnects_detected(disconnects={},reconnects={})",
                self.disconnect_count, self.reconnect_count
            ));
        }
        match &self.stop_reason {
            RecordingStopReason::PlannedWindowCompleted { target_duration_ms, actual_duration_ms } => {
                if self.planned_duration_ms != Some(*target_duration_ms) || actual_duration_ms < target_duration_ms || *actual_duration_ms > self.actual_duration_ms {
                    reasons.push("inconsistent_planned_stop".into());
                }
            }
            RecordingStopReason::CleanEof => {}
            RecordingStopReason::ExternalStopSignal => reasons.push("external_stop".into()),
            RecordingStopReason::PrematureEof {
                target_duration_ms,
                actual_duration_ms,
                detail,
            } => {
                reasons.push(format!(
                    "premature_eof(target_ms={target_duration_ms:?},actual_ms={actual_duration_ms},detail={detail})"
                ));
            }
            RecordingStopReason::ResourceLimitReached { limit } => {
                reasons.push(format!("truncated_by_limit:{limit}"));
            }
            RecordingStopReason::AbnormalTermination { detail } => {
                reasons.push(format!("abnormal_termination:{detail}"));
            }
        }
        if let Some(ref limit) = self.truncated_by_limit {
            let tag = format!("truncated_by_limit:{limit}");
            if !reasons.contains(&tag) {
                reasons.push(tag);
            }
        }
        if self.abnormally_terminated || self.termination_error.is_some() {
            let detail = self
                .termination_error
                .as_deref()
                .unwrap_or("unknown_error");
            let tag = format!("abnormal_termination:{detail}");
            if !reasons.contains(&tag) {
                reasons.push(tag);
            }
        }
        match (self.first_event_ts_ms, self.last_event_ts_ms) {
            (Some(a), Some(b)) if a > 0 && b > 0 && a <= b => {}
            (None, None) if self.event_counts.total_written == 0 => {}
            _ => {
                reasons.push("invalid_event_timestamp_window".into());
            }
        }
        reasons
    }

    pub fn recompute_completeness(&mut self) {
        self.incompleteness_reasons = self.evaluate_incompleteness_reasons();
        self.complete_for_comparison = self.incompleteness_reasons.is_empty();
        self.diagnostic_only = !self.complete_for_comparison;
    }

    pub fn to_json_pretty(&self) -> Result<String, ShadowFeedError> {
        Ok(serde_json::to_string_pretty(self)?)
    }
}

/// Comparison admission policy enforced by [`load_and_verify_recorded_market_stream_from_bytes`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComparisonAdmissionPolicy {
    /// Required canonical venues that must have at least one valid `arb5_book` event.
    pub required_venues: Vec<Venue>,
    /// Required symbols that must have at least one valid `arb5_book` event.
    pub required_symbols: Vec<String>,
    /// Optional minimum event timestamp span (`last_event_ts_ms - first_event_ts_ms`).
    pub min_window_span_ms: Option<i64>,
    /// Optional maximum allowed inter-event timestamp gap between consecutive live deltas.
    pub max_live_inter_event_gap_ms: Option<i64>,
    /// Optional whitelist of allowed `source_kind` values (e.g. `["unix_socket"]`).
    pub allowed_source_kinds: Vec<String>,
}

/// Single-pass verified, immutable market stream ready for forced `shadow_runner` ingestion.
#[derive(Debug, Clone)]
pub struct VerifiedShadowMarketStream {
    pub manifest: ShadowFeedManifest,
    pub stream_sha256: String,
    pub manifest_sha256: String,
    pub raw_byte_len: u64,
    pub events: Vec<CoreEvent>,
    pub book_events: usize,
    pub funding_events: usize,
    pub status_events: usize,
    pub symbol_disconnect_events: usize,
    pub venues_with_books: Vec<Venue>,
    pub symbols_with_books: Vec<String>,
    pub first_event_ts_ms: i64,
    pub last_event_ts_ms: i64,
}

// --- Internal wire parsing & conversion helpers ---

#[derive(Debug, Deserialize)]
struct Arb5BookWire {
    venue: String,
    symbol: String,
    #[serde(default)]
    bids: Vec<[f64; 2]>,
    #[serde(default)]
    asks: Vec<[f64; 2]>,
    #[serde(default)]
    mid: Option<f64>,
    #[serde(default)]
    spread_bps: Option<f64>,
    #[serde(default)]
    exchange_ts_ms: Option<i64>,
    recv_ms: i64,
    seq: u64,
}

#[derive(Debug, Deserialize)]
struct Arb5FundingWire {
    venue: String,
    symbol: String,
    #[serde(default)]
    category: String,
    #[serde(default)]
    contract_multiplier: Option<f64>,
    rate_1h_dec: f64,
    mark_px: f64,
    #[serde(default)]
    index_px: Option<f64>,
    #[serde(default)]
    funding_interval_h: Option<f64>,
    #[serde(default)]
    funding_interval_sec: Option<i64>,
    #[serde(default)]
    next_funding_ms: Option<i64>,
    #[serde(default)]
    tick_size: Option<f64>,
    #[serde(default)]
    step_size: Option<f64>,
    #[serde(default)]
    price_decimals: Option<u32>,
    #[serde(default)]
    qty_decimals: Option<u32>,
    #[serde(default)]
    min_qty: Option<f64>,
    #[serde(default)]
    min_notional: Option<f64>,
    #[serde(default)]
    exchange_ts_ms: Option<i64>,
    recv_ms: i64,
    seq: u64,
}

#[derive(Debug, Deserialize)]
struct FeedStatusWire {
    venue: String,
    connected: bool,
    #[serde(default)]
    symbol: Option<String>,
    #[serde(default)]
    reason: String,
    ws_recv_ms: i64,
}

fn is_healthy_symbol_status_reason(reason: &str) -> bool {
    matches!(
        reason.trim().to_ascii_lowercase().as_str(),
        "" | "ok" | "healthy" | "recovered" | "book_recovered"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum StreamKind {
    Book,
    Funding,
}

impl StreamKind {
    const fn as_str(self) -> &'static str {
        match self {
            StreamKind::Book => "arb5_book",
            StreamKind::Funding => "arb5_funding",
        }
    }
}

enum ParsedMarketPayload {
    Book {
        venue: Venue,
        symbol: String,
        recv_ms: i64,
        seq: u64,
        invalidation_reason: Option<&'static str>,
        event: CoreEvent,
    },
    Funding {
        venue: Venue,
        symbol: String,
        recv_ms: i64,
        seq: u64,
        event: CoreEvent,
    },
    Status {
        venue: Venue,
        connected: bool,
        symbol: Option<String>,
        reason: String,
        ws_recv_ms: i64,
        is_symbol_invalidation: bool,
        /// `None` only for healthy no-op symbol status lines.
        event: Option<CoreEvent>,
    },
    NegativeOrNonFiniteBook {
        venue: Venue,
        symbol: String,
        recv_ms: i64,
    },
    UnknownType(String),
    Malformed,
}

fn parse_market_payload_value(val: &serde_json::Value) -> ParsedMarketPayload {
    let Some(msg_type) = val.get("type").and_then(serde_json::Value::as_str) else {
        return ParsedMarketPayload::Malformed;
    };
    match msg_type {
        "arb5_book" => {
            let Ok(parsed) = serde_json::from_value::<Arb5BookWire>(val.clone()) else {
                return ParsedMarketPayload::Malformed;
            };
            let Some(venue) = Venue::from_str_opt(&parsed.venue) else {
                return ParsedMarketPayload::Malformed;
            };
            let sym = parsed.symbol.trim();
            if sym.is_empty()
                || parsed.recv_ms <= 0
                || parsed.exchange_ts_ms.is_some_and(|t| t < 0)
            {
                return ParsedMarketPayload::Malformed;
            }
            let has_non_finite_or_neg = parsed
                .bids
                .iter()
                .chain(parsed.asks.iter())
                .any(|[px, q]| !px.is_finite() || !q.is_finite() || *px < 0.0 || *q < 0.0)
                || parsed.mid.is_some_and(|m| !m.is_finite())
                || parsed.spread_bps.is_some_and(|s| !s.is_finite());
            if has_non_finite_or_neg {
                return ParsedMarketPayload::NegativeOrNonFiniteBook {
                    venue,
                    symbol: sym.to_string(),
                    recv_ms: parsed.recv_ms,
                };
            }

            let invalidation_reason = if parsed.bids.is_empty() || parsed.asks.is_empty() {
                Some("book_empty_side")
            } else {
                let best_bid = parsed.bids[0][0];
                let best_bid_q = parsed.bids[0][1];
                let best_ask = parsed.asks[0][0];
                let best_ask_q = parsed.asks[0][1];
                if best_bid <= 0.0
                    || best_ask <= 0.0
                    || best_bid_q <= 0.0
                    || best_ask_q <= 0.0
                    || best_ask <= best_bid
                {
                    Some("book_invalid_or_crossed")
                } else {
                    None
                }
            };

            let mut b_lvls: SmallVec<[BookLevel; INLINE_BOOK_LEVELS]> = SmallVec::new();
            for [px, q] in parsed.bids {
                if b_lvls.len() >= INLINE_BOOK_LEVELS {
                    break;
                }
                if let (Some(price), Some(qty)) =
                    (Price::from_f64_lossy(px), Qty::from_f64_lossy(q))
                {
                    if price.is_positive() && qty.is_positive() {
                        b_lvls.push(BookLevel { price, qty });
                    }
                }
            }
            let mut a_lvls: SmallVec<[BookLevel; INLINE_BOOK_LEVELS]> = SmallVec::new();
            for [px, q] in parsed.asks {
                if a_lvls.len() >= INLINE_BOOK_LEVELS {
                    break;
                }
                if let (Some(price), Some(qty)) =
                    (Price::from_f64_lossy(px), Qty::from_f64_lossy(q))
                {
                    if price.is_positive() && qty.is_positive() {
                        a_lvls.push(BookLevel { price, qty });
                    }
                }
            }

            let invalidation_reason = if b_lvls.is_empty() || a_lvls.is_empty()
                || b_lvls[0].price >= a_lvls[0].price
                || b_lvls.windows(2).any(|p|p[0].price<=p[1].price)
                || a_lvls.windows(2).any(|p|p[0].price>=p[1].price) {
                invalidation_reason.or(Some("book_invalid_fixed_levels"))
            } else {invalidation_reason};
            ParsedMarketPayload::Book {
                venue,
                symbol: sym.to_string(),
                recv_ms: parsed.recv_ms,
                seq: parsed.seq,
                invalidation_reason,
                event: CoreEvent::Book(BookSnapshot {
                    venue,
                    symbol: sym.to_string(),
                    bids: b_lvls,
                    asks: a_lvls,
                    recv_ms: parsed.recv_ms,
                    seq: parsed.seq,
                }),
            }
        }
        "arb5_funding" => {
            let Ok(parsed) = serde_json::from_value::<Arb5FundingWire>(val.clone()) else {
                return ParsedMarketPayload::Malformed;
            };
            let Some(venue) = Venue::from_str_opt(&parsed.venue) else {
                return ParsedMarketPayload::Malformed;
            };
            let sym = parsed.symbol.trim();
            let bad_optional = [
                parsed.index_px,
                parsed.tick_size,
                parsed.step_size,
                parsed.min_qty,
                parsed.min_notional,
            ]
            .into_iter()
            .flatten()
            .any(|v| !v.is_finite() || v < 0.0);
            let bad_contract = parsed
                .contract_multiplier
                .is_some_and(|m| !m.is_finite() || m <= 0.0)
                || parsed
                    .funding_interval_h
                    .is_some_and(|h| !h.is_finite() || h <= 0.0)
                || parsed.funding_interval_sec.is_some_and(|s| s <= 0)
                || parsed.next_funding_ms.is_some_and(|t| t < 0)
                || parsed.exchange_ts_ms.is_some_and(|t| t < 0)
                || parsed.price_decimals.is_some_and(|d| d > 18)
                || parsed.qty_decimals.is_some_and(|d| d > 18);
            if sym.is_empty()
                || parsed.recv_ms <= 0
                || !parsed.rate_1h_dec.is_finite()
                || !parsed.mark_px.is_finite()
                || parsed.mark_px <= 0.0
                || bad_optional
                || bad_contract
            {
                return ParsedMarketPayload::Malformed;
            }
            let Some(rate_1h) = Rate::from_f64_lossy(parsed.rate_1h_dec) else {
                return ParsedMarketPayload::Malformed;
            };
            let Some(mark_px) = Price::from_f64_lossy(parsed.mark_px) else {
                return ParsedMarketPayload::Malformed;
            };
            if !mark_px.is_positive() {
                return ParsedMarketPayload::Malformed;
            }
            let cat = match parsed.category.trim().to_ascii_lowercase().as_str() {
                "rwa" => AssetCategory::Rwa,
                "crypto" => AssetCategory::Crypto,
                _ => AssetCategory::Unknown,
            };
            let index_px = parsed
                .index_px
                .and_then(Price::from_f64_lossy)
                .filter(|p| p.is_positive())
                .unwrap_or(mark_px);
            let tick_size = parsed
                .tick_size
                .and_then(Price::from_f64_lossy)
                .unwrap_or(Price::ZERO);
            let step_size = parsed
                .step_size
                .and_then(Qty::from_f64_lossy)
                .unwrap_or(Qty::ZERO);
            let min_qty = parsed
                .min_qty
                .and_then(Qty::from_f64_lossy)
                .unwrap_or(Qty::ZERO);
            let min_notional = parsed
                .min_notional
                .and_then(Usd::from_f64_lossy)
                .filter(|n| !n.is_negative())
                .unwrap_or(Usd::ZERO);

            ParsedMarketPayload::Funding {
                venue,
                symbol: sym.to_string(),
                recv_ms: parsed.recv_ms,
                seq: parsed.seq,
                event: CoreEvent::Funding(FundingSnapshot {
                    venue,
                    symbol: sym.to_string(),
                    category: cat,
                    rate_1h,
                    mark_px,
                    index_px,
                    tick_size,
                    step_size,
                    min_qty,
                    min_notional,
                    recv_ms: parsed.recv_ms,
                    seq: parsed.seq,
                }),
            }
        }
        "feed_status" => {
            let Ok(parsed) = serde_json::from_value::<FeedStatusWire>(val.clone()) else {
                return ParsedMarketPayload::Malformed;
            };
            let Some(venue) = Venue::from_str_opt(&parsed.venue) else {
                return ParsedMarketPayload::Malformed;
            };
            if parsed.ws_recv_ms <= 0 {
                return ParsedMarketPayload::Malformed;
            }
            let sym_opt = parsed
                .symbol
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);

            // Strict symbol-level isolation matching migration `replay.rs:233-256`:
            // `connected: true` with non-empty `symbol` and non-healthy reason emits
            // `CoreEvent::SymbolFeedDisconnected` — NEVER `VenueFeedReconnected`!
            if let Some(ref sym) = sym_opt {
                if !parsed.connected || !is_healthy_symbol_status_reason(&parsed.reason) {
                    let reason = if parsed.reason.trim().is_empty() {
                        "symbol_disconnected".into()
                    } else {
                        parsed.reason.clone()
                    };
                    ParsedMarketPayload::Status {
                        venue,
                        connected: parsed.connected,
                        symbol: sym_opt.clone(),
                        reason: reason.clone(),
                        ws_recv_ms: parsed.ws_recv_ms,
                        is_symbol_invalidation: true,
                        event: Some(CoreEvent::SymbolFeedDisconnected {
                            venue,
                            symbol: sym.clone(),
                            reason,
                            ts_ms: parsed.ws_recv_ms,
                        }),
                    }
                } else {
                    ParsedMarketPayload::Status {
                        venue,
                        connected: parsed.connected,
                        symbol: sym_opt,
                        reason: parsed.reason,
                        ws_recv_ms: parsed.ws_recv_ms,
                        is_symbol_invalidation: false,
                        event: None,
                    }
                }
            } else {
                let ev = if parsed.connected {
                    CoreEvent::VenueFeedReconnected {
                        venue,
                        ts_ms: parsed.ws_recv_ms,
                    }
                } else {
                    CoreEvent::VenueFeedDisconnected {
                        venue,
                        reason: parsed.reason.clone(),
                        ts_ms: parsed.ws_recv_ms,
                    }
                };
                ParsedMarketPayload::Status {
                    venue,
                    connected: parsed.connected,
                    symbol: None,
                    reason: parsed.reason,
                    ws_recv_ms: parsed.ws_recv_ms,
                    is_symbol_invalidation: false,
                    event: Some(ev),
                }
            }
        }
        other => ParsedMarketPayload::UnknownType(other.to_string()),
    }
}

fn push_capped<T>(vec: &mut Vec<T>, total: &mut u64, item: T) {
    *total = total.saturating_add(1);
    if vec.len() < MAX_DIAGNOSTIC_SAMPLES {
        vec.push(item);
    }
}

/// Sequence & timestamp tracker supporting both:
/// - Legacy Go v1 diagnostic tracking (with bounded reorder set so concurrent `1, 3, 2` is
///   distinguished from permanently missing `1, 3`, plus cross-stream global gap & time checks), and
/// - Attested v2 serialized `stream_seq` + snapshot-vs-delta separation.
#[derive(Debug, Default)]
struct StreamContinuityTracker {
    mode: SequenceMode,
    // Legacy v1 / payload-level trackers
    per_stream_seq: FxHashMap<(Venue, String, StreamKind), u64>,
    per_stream_ts: FxHashMap<(Venue, String, StreamKind), i64>,
    last_global_live_ts: Option<i64>,
    // Track global legacy seqs with a small pending-missing set to distinguish reorder vs true gap
    legacy_global_high: Option<u64>,
    legacy_pending_missing: BTreeSet<u64>,
    legacy_seen_recent: VecDeque<u64>,
    legacy_seen_set: BTreeSet<u64>,
    // Attested v2 serialized stream_seq tracker (strict `prev + 1` across ALL frames)
    attested_last_stream_seq: Option<u64>,
    attested_last_emit_ts: Option<i64>,
}

impl StreamContinuityTracker {
    fn new(mode: SequenceMode) -> Self {
        Self {
            mode,
            ..Self::default()
        }
    }

    fn observe_attested_envelope(
        &mut self,
        env: &AttestedV2Envelope,
        seq_gaps_total: &mut u64,
        seq_gaps: &mut Vec<SeqGapRecord>,
        seq_regressions_total: &mut u64,
        seq_regressions: &mut Vec<SeqRegressionRecord>,
        global_time_regressions_total: &mut u64,
        global_time_regressions: &mut Vec<TimeRegressionRecord>,
    ) {
        if let Some(prev_seq) = self.attested_last_stream_seq {
            if env.stream_seq <= prev_seq {
                push_capped(
                    seq_regressions,
                    seq_regressions_total,
                    SeqRegressionRecord {
                        venue: "attested_stream".into(),
                        symbol: "*".into(),
                        stream_kind: format!("attested_v2:{:?}", env.phase),
                        prev_seq,
                        got_seq: env.stream_seq,
                        ts_ms: env.emit_ts_ms,
                    },
                );
            } else if env.stream_seq > prev_seq.saturating_add(1) {
                push_capped(
                    seq_gaps,
                    seq_gaps_total,
                    SeqGapRecord {
                        venue: "attested_stream".into(),
                        symbol: "*".into(),
                        stream_kind: format!("attested_v2:{:?}", env.phase),
                        prev_seq,
                        got_seq: env.stream_seq,
                        missing_count: env.stream_seq - prev_seq - 1,
                        ts_ms: env.emit_ts_ms,
                    },
                );
                self.attested_last_stream_seq = Some(env.stream_seq);
            } else {
                self.attested_last_stream_seq = Some(env.stream_seq);
            }
        } else {
            self.attested_last_stream_seq = Some(env.stream_seq);
        }

        if let Some(prev_emit) = self.attested_last_emit_ts {
            if env.emit_ts_ms < prev_emit {
                push_capped(
                    global_time_regressions,
                    global_time_regressions_total,
                    TimeRegressionRecord {
                        venue: "attested_stream".into(),
                        symbol: "*".into(),
                        stream_kind: format!("attested_v2:{:?}", env.phase),
                        prev_ts_ms: prev_emit,
                        got_ts_ms: env.emit_ts_ms,
                    },
                );
            } else {
                self.attested_last_emit_ts = Some(env.emit_ts_ms);
            }
        } else {
            self.attested_last_emit_ts = Some(env.emit_ts_ms);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn observe_market_payload(
        &mut self,
        is_snapshot_phase: bool,
        is_attested: bool,
        venue: Venue,
        symbol: &str,
        kind: StreamKind,
        seq: u64,
        ts_ms: i64,
        seq_gaps_total: &mut u64,
        seq_gaps: &mut Vec<SeqGapRecord>,
        seq_regressions_total: &mut u64,
        seq_regressions: &mut Vec<SeqRegressionRecord>,
        reordered_seqs_total: &mut u64,
        time_regressions_total: &mut u64,
        time_regressions: &mut Vec<TimeRegressionRecord>,
        global_time_regressions_total: &mut u64,
        global_time_regressions: &mut Vec<TimeRegressionRecord>,
    ) {
        let key = (venue, symbol.to_string(), kind);
        let venue_s = venue.as_str().to_string();
        let kind_s = kind.as_str().to_string();

        // Snapshot bootstrap items in attested v2 are map-iterated point-in-time state;
        // seed per-stream high-water marks without falsely flagging bootstrap order differences.
        if is_snapshot_phase {
            self.per_stream_seq
                .entry(key.clone())
                .and_modify(|p| *p = (*p).max(seq))
                .or_insert(seq);
            self.per_stream_ts
                .entry(key)
                .and_modify(|p| *p = (*p).max(ts_ms))
                .or_insert(ts_ms);
            return;
        }

        // 1. Per-stream timestamp monotonicity.
        if let Some(&prev_ts) = self.per_stream_ts.get(&key) {
            if ts_ms < prev_ts {
                push_capped(
                    time_regressions,
                    time_regressions_total,
                    TimeRegressionRecord {
                        venue: venue_s.clone(),
                        symbol: symbol.to_string(),
                        stream_kind: kind_s.clone(),
                        prev_ts_ms: prev_ts,
                        got_ts_ms: ts_ms,
                    },
                );
            }
        }
        self.per_stream_ts
            .entry(key.clone())
            .and_modify(|prev| {
                if ts_ms > *prev {
                    *prev = ts_ms;
                }
            })
            .or_insert(ts_ms);

        // 2. Global live timestamp monotonicity (catches cross-symbol regressions like 1001 -> 999).
        if let Some(prev_global_ts) = self.last_global_live_ts {
            if ts_ms < prev_global_ts {
                push_capped(
                    global_time_regressions,
                    global_time_regressions_total,
                    TimeRegressionRecord {
                        venue: venue_s.clone(),
                        symbol: symbol.to_string(),
                        stream_kind: kind_s.clone(),
                        prev_ts_ms: prev_global_ts,
                        got_ts_ms: ts_ms,
                    },
                );
            } else {
                self.last_global_live_ts = Some(ts_ms);
            }
        } else {
            self.last_global_live_ts = Some(ts_ms);
        }

        // 3. Per-stream sequence check.
        if let Some(&prev_seq) = self.per_stream_seq.get(&key) {
            if seq <= prev_seq && (is_attested || self.mode == SequenceMode::PerStreamContiguous) {
                push_capped(
                    seq_regressions,
                    seq_regressions_total,
                    SeqRegressionRecord {
                        venue: venue_s.clone(),
                        symbol: symbol.to_string(),
                        stream_kind: kind_s.clone(),
                        prev_seq,
                        got_seq: seq,
                        ts_ms,
                    },
                );
            } else {
                if !is_attested
                    && self.mode == SequenceMode::PerStreamContiguous
                    && seq > prev_seq.saturating_add(1)
                {
                    push_capped(
                        seq_gaps,
                        seq_gaps_total,
                        SeqGapRecord {
                            venue: venue_s.clone(),
                            symbol: symbol.to_string(),
                            stream_kind: kind_s.clone(),
                            prev_seq,
                            got_seq: seq,
                            missing_count: seq - prev_seq - 1,
                            ts_ms,
                        },
                    );
                }
                self.per_stream_seq.insert(key, seq.max(prev_seq));
            }
        } else {
            self.per_stream_seq.insert(key, seq);
        }

        // 4. For legacy v1 streams, also track global Go `NextSeq()` reorder vs true unresolved gap.
        if !is_attested && seq > 0 && self.mode == SequenceMode::GatewayGlobalContiguous {
            if let Some(high) = self.legacy_global_high {
                if seq == high.saturating_add(1) {
                    self.legacy_global_high = Some(seq);
                } else if seq > high.saturating_add(1) {
                    let gap_len = seq - high - 1;
                    // Track bounded missing seqs so late concurrent arrivals (1, 3, 2) resolve as reordered.
                    let track_limit = gap_len.min(4096_u64.saturating_sub(self.legacy_pending_missing.len() as u64));
                    for missing in (high + 1)..=(high + track_limit) {
                        self.legacy_pending_missing.insert(missing);
                    }
                    if gap_len > track_limit {
                        push_capped(
                            seq_gaps,
                            seq_gaps_total,
                            SeqGapRecord {
                                venue: venue_s,
                                symbol: symbol.to_string(),
                                stream_kind: kind_s,
                                prev_seq: high,
                                got_seq: seq,
                                missing_count: gap_len - track_limit,
                                ts_ms,
                            },
                        );
                    }
                    self.legacy_global_high = Some(seq);
                } else if self.legacy_pending_missing.remove(&seq) {
                    // Arrived out-of-order from concurrent Go publisher goroutines (e.g. 1, 3, 2).
                    *reordered_seqs_total = reordered_seqs_total.saturating_add(1);
                } else if self.legacy_seen_set.contains(&seq) {
                    push_capped(
                        seq_regressions,
                        seq_regressions_total,
                        SeqRegressionRecord {
                            venue: venue_s,
                            symbol: symbol.to_string(),
                            stream_kind: kind_s,
                            prev_seq: high,
                            got_seq: seq,
                            ts_ms,
                        },
                    );
                } else {
                    // Older seq from map-ordered Go SnapshotFrames (e.g. book9 -> funding2).
                    *reordered_seqs_total = reordered_seqs_total.saturating_add(1);
                }
            } else {
                self.legacy_global_high = Some(seq);
            }

            if self.legacy_seen_set.insert(seq) {
                self.legacy_seen_recent.push_back(seq);
                if self.legacy_seen_recent.len() > 8192 {
                    if let Some(old) = self.legacy_seen_recent.pop_front() {
                        self.legacy_seen_set.remove(&old);
                    }
                }
            }
        }
    }

    /// Flush any unresolved global legacy sequence gaps at end-of-stream.
    fn finalize_unresolved_legacy_gaps(
        &mut self,
        last_ts_ms: i64,
        seq_gaps_total: &mut u64,
        seq_gaps: &mut Vec<SeqGapRecord>,
    ) {
        if self.legacy_pending_missing.is_empty() {
            return;
        }
        // Group consecutive missing sequences into clean gap records.
        let missing_vec: Vec<u64> = std::mem::take(&mut self.legacy_pending_missing)
            .into_iter()
            .collect();
        let mut idx = 0usize;
        while idx < missing_vec.len() {
            let start = missing_vec[idx];
            let mut end = start;
            while idx + 1 < missing_vec.len() && missing_vec[idx + 1] == end + 1 {
                idx += 1;
                end = missing_vec[idx];
            }
            push_capped(
                seq_gaps,
                seq_gaps_total,
                SeqGapRecord {
                    venue: "legacy_global".into(),
                    symbol: "*".into(),
                    stream_kind: "arb5_legacy_global".into(),
                    prev_seq: start.saturating_sub(1),
                    got_seq: end.saturating_add(1),
                    missing_count: end - start + 1,
                    ts_ms: last_ts_ms,
                },
            );
            idx += 1;
        }
    }
}

// --- Independent single-pass stream verification & admission gate ---

#[derive(Debug, Default)]
struct RecomputedStreamAudit {
    protocol_detected: DetectedProtocol,
    events: Vec<CoreEvent>,
    book_events: u64,
    funding_events: u64,
    status_events: u64,
    invalidations:Vec<SymbolInvalidationRecord>,
    invalidations_total:u64,
    status_connected: u64,
    status_disconnected: u64,
    symbol_disconnect_events: usize,
    attested_control_frames: u64,
    total_lines: u64,
    venues_seen: BTreeSet<String>,
    symbols_seen: BTreeSet<String>,
    book_pairs: BTreeSet<(Venue,String)>,
    venues_with_books: BTreeSet<Venue>,
    symbols_with_books: BTreeSet<String>,
    first_event_ts_ms: Option<i64>,
    last_event_ts_ms: Option<i64>,
    watermarks: BoundaryWatermarks,
    seq_gaps_total: u64,
    seq_gaps: Vec<SeqGapRecord>,
    seq_regressions_total: u64,
    seq_regressions: Vec<SeqRegressionRecord>,
    reordered_seqs_total: u64,
    time_regressions_total: u64,
    time_regressions: Vec<TimeRegressionRecord>,
    global_time_regressions_total: u64,
    global_time_regressions: Vec<TimeRegressionRecord>,
    malformed_lines: u64,
    unknown_types: BTreeSet<String>,
    max_live_inter_event_gap_ms: i64,
    unterminated_tail: bool,
}

impl Default for DetectedProtocol {
    fn default() -> Self {
        DetectedProtocol::Unknown
    }
}

fn audit_stream_bytes_single_pass(
    stream_bytes: &[u8],
    sequence_mode: SequenceMode,
) -> RecomputedStreamAudit {
    let mut audit = RecomputedStreamAudit::default();
    if stream_bytes.is_empty() {
        return audit;
    }
    if !stream_bytes.ends_with(b"\n") {
        audit.unterminated_tail = true;
        audit.malformed_lines += 1;
        return audit;
    }

    let mut tracker = StreamContinuityTracker::new(sequence_mode);
    let mut prev_live_delta_ts: Option<i64> = None;

    for raw_line in stream_bytes[..stream_bytes.len()-1].split(|&b| b == b'\n') {
        if raw_line.is_empty() {
            audit.malformed_lines += 1;
            continue;
        }
        let line_bytes = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        let Ok(raw_str) = std::str::from_utf8(line_bytes) else {
            audit.malformed_lines += 1;
            continue;
        };
        let trimmed = raw_str.trim();
        if trimmed.is_empty() {
            audit.malformed_lines += 1;
            continue;
        }
        let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            audit.malformed_lines += 1;
            continue;
        };

        let is_attested_line = val.get("protocol_version").is_some();
        match (audit.protocol_detected, is_attested_line) {
            (DetectedProtocol::Unknown, true) => {
                audit.protocol_detected = DetectedProtocol::AttestedV2;
            }
            (DetectedProtocol::Unknown, false) => {
                audit.protocol_detected = DetectedProtocol::LegacyArb5V1;
            }
            (DetectedProtocol::AttestedV2, false) | (DetectedProtocol::LegacyArb5V1, true) => {
                audit.protocol_detected = DetectedProtocol::MixedInvalid;
                audit.malformed_lines += 1;
                continue;
            }
            (DetectedProtocol::MixedInvalid, _) => {
                audit.malformed_lines += 1;
                continue;
            }
            _ => {}
        }

        if is_attested_line {
            let Ok(env) = serde_json::from_str::<AttestedV2Envelope>(trimmed) else {
                audit.malformed_lines += 1;
                continue;
            };
if !audit.watermarks.observe(&env) {
 audit.malformed_lines += 1;
 continue;
 }
 tracker.observe_attested_envelope(
                &env,
                &mut audit.seq_gaps_total,
                &mut audit.seq_gaps,
                &mut audit.seq_regressions_total,
                &mut audit.seq_regressions,
                &mut audit.global_time_regressions_total,
                &mut audit.global_time_regressions,
            );

            match env.phase {
 AttestedPhase::SnapshotBegin | AttestedPhase::SnapshotEnd | AttestedPhase::Heartbeat | AttestedPhase::StreamEnd => {
 audit.attested_control_frames += 1;
 audit.total_lines += 1;
 }
 AttestedPhase::SnapshotItem | AttestedPhase::Delta => {
                    let is_snap = env.phase == AttestedPhase::SnapshotItem;
                    let Some(payload) = env.payload.as_ref() else {
                        audit.malformed_lines += 1;
                        continue;
                    };
                    ingest_audited_payload(
                        payload,
                        is_snap,
                        true,
                        &mut tracker,
                        &mut prev_live_delta_ts,
                        &mut audit,
                    );
                }
            }
        } else {
            ingest_audited_payload(
                &val,
                false,
                false,
                &mut tracker,
                &mut prev_live_delta_ts,
                &mut audit,
            );
        }
    }

    if audit.protocol_detected == DetectedProtocol::LegacyArb5V1 {
        tracker.finalize_unresolved_legacy_gaps(
            audit.last_event_ts_ms.unwrap_or(0),
            &mut audit.seq_gaps_total,
            &mut audit.seq_gaps,
        );
    }

    audit
}

fn ingest_audited_payload(
    val: &serde_json::Value,
    is_snapshot: bool,
    is_attested: bool,
    tracker: &mut StreamContinuityTracker,
    prev_live_delta_ts: &mut Option<i64>,
    audit: &mut RecomputedStreamAudit,
) {
    match parse_market_payload_value(val) {
        ParsedMarketPayload::Book {
            venue,
            symbol,
            recv_ms,
            seq,
            event,
            invalidation_reason
        } => {
            if let Some(reason)=invalidation_reason {
                push_capped(&mut audit.invalidations,&mut audit.invalidations_total,SymbolInvalidationRecord{venue:venue.as_str().to_string(),symbol:symbol.clone(),ts_ms:recv_ms,reason:reason.into()});
                audit.symbol_disconnect_events+=1;
            } else if !is_snapshot {
                audit.book_pairs.insert((venue,symbol.clone()));
                audit.venues_with_books.insert(venue);
                audit.symbols_with_books.insert(symbol.clone());
            }
            tracker.observe_market_payload(
                is_snapshot,
                is_attested,
                venue,
                &symbol,
                StreamKind::Book,
                seq,
                recv_ms,
                &mut audit.seq_gaps_total,
                &mut audit.seq_gaps,
                &mut audit.seq_regressions_total,
                &mut audit.seq_regressions,
                &mut audit.reordered_seqs_total,
                &mut audit.time_regressions_total,
                &mut audit.time_regressions,
                &mut audit.global_time_regressions_total,
                &mut audit.global_time_regressions,
            );
            if !is_snapshot {
                if let Some(prev) = *prev_live_delta_ts {
                    let gap = recv_ms.saturating_sub(prev);
                    if gap > audit.max_live_inter_event_gap_ms {
                        audit.max_live_inter_event_gap_ms = gap;
                    }
                }
                *prev_live_delta_ts = Some(recv_ms);
            }
            audit.venues_seen.insert(venue.as_str().to_string());
            audit.symbols_seen.insert(symbol.clone());
            audit.book_events += 1;
            audit.total_lines += 1;
            audit.first_event_ts_ms = Some(audit.first_event_ts_ms.map_or(recv_ms, |t| t.min(recv_ms)));
            audit.last_event_ts_ms = Some(audit.last_event_ts_ms.map_or(recv_ms, |t| t.max(recv_ms)));
            audit.events.push(event);
        }
        ParsedMarketPayload::Funding {
            venue,
            symbol,
            recv_ms,
            seq,
            event,
        } => {
            tracker.observe_market_payload(
                is_snapshot,
                is_attested,
                venue,
                &symbol,
                StreamKind::Funding,
                seq,
                recv_ms,
                &mut audit.seq_gaps_total,
                &mut audit.seq_gaps,
                &mut audit.seq_regressions_total,
                &mut audit.seq_regressions,
                &mut audit.reordered_seqs_total,
                &mut audit.time_regressions_total,
                &mut audit.time_regressions,
                &mut audit.global_time_regressions_total,
                &mut audit.global_time_regressions,
            );
            if !is_snapshot {
                if let Some(prev) = *prev_live_delta_ts {
                    let gap = recv_ms.saturating_sub(prev);
                    if gap > audit.max_live_inter_event_gap_ms {
                        audit.max_live_inter_event_gap_ms = gap;
                    }
                }
                *prev_live_delta_ts = Some(recv_ms);
            }
            audit.venues_seen.insert(venue.as_str().to_string());
            audit.symbols_seen.insert(symbol);
            audit.funding_events += 1;
            audit.total_lines += 1;
            audit.first_event_ts_ms = Some(audit.first_event_ts_ms.map_or(recv_ms, |t| t.min(recv_ms)));
            audit.last_event_ts_ms = Some(audit.last_event_ts_ms.map_or(recv_ms, |t| t.max(recv_ms)));
            audit.events.push(event);
        }
        ParsedMarketPayload::Status {
            venue,
            connected,
            symbol,
            ws_recv_ms,
            is_symbol_invalidation,
            event,
            reason
        } => {
            audit.venues_seen.insert(venue.as_str().to_string());
            if let Some(sym) = symbol {
                if is_symbol_invalidation {
                    push_capped(&mut audit.invalidations,&mut audit.invalidations_total,SymbolInvalidationRecord{venue:venue.as_str().to_string(),symbol:sym.clone(),ts_ms:ws_recv_ms,reason});
                }
                audit.symbols_seen.insert(sym);
            }
            if connected {
                audit.status_connected += 1;
            } else {
                audit.status_disconnected += 1;
            }
            if is_symbol_invalidation {
                audit.symbol_disconnect_events += 1;
            }
            audit.status_events += 1;
            audit.total_lines += 1;
            audit.first_event_ts_ms = Some(
                audit
                    .first_event_ts_ms
                    .map_or(ws_recv_ms, |t| t.min(ws_recv_ms)),
            );
            audit.last_event_ts_ms = Some(
                audit
                    .last_event_ts_ms
                    .map_or(ws_recv_ms, |t| t.max(ws_recv_ms)),
            );
            if let Some(ev) = event {
                audit.events.push(ev);
            }
        }
        ParsedMarketPayload::NegativeOrNonFiniteBook { .. } | ParsedMarketPayload::Malformed => {
            audit.malformed_lines += 1;
        }
        ParsedMarketPayload::UnknownType(other) => {
            audit.malformed_lines += 1;
            audit.unknown_types.insert(other);
        }
    }
}

/// Cross-check a parsed [`ShadowFeedManifest`] against an independently recomputed stream audit
/// performed on the EXACT SAME immutable `stream_bytes` (defeats manifest tampering such as
/// clearing `seq_gaps`, altering counts, or lying about `complete_for_comparison`).
fn verify_manifest_matches_recomputed_audit(
    manifest: &ShadowFeedManifest,
    stream_bytes: &[u8],
    audit: &RecomputedStreamAudit,
) -> Result<(), ShadowFeedError> {
    if manifest.schema_version != MANIFEST_SCHEMA_VERSION {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "unsupported manifest schema_version={} (expected {MANIFEST_SCHEMA_VERSION})",
            manifest.schema_version
        )));
    }
    let actual_sha = sha256_hex(stream_bytes);
    if actual_sha != manifest.stream_sha256 {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "stream SHA-256 mismatch: manifest={} actual={actual_sha}",
            manifest.stream_sha256
        )));
    }
    if stream_bytes.len() as u64 != manifest.event_counts.total_written_bytes {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "stream byte length mismatch: manifest={} actual={}",
            manifest.event_counts.total_written_bytes,
            stream_bytes.len()
        )));
    }
    if audit.unterminated_tail {
        return Err(ShadowFeedError::ManifestIntegrityFailed(
            "recorded stream bytes do not end with a newline terminator".into(),
        ));
    }
    if audit.malformed_lines > 0 {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "recorded stream contains {} malformed/unsupported lines",
            audit.malformed_lines
        )));
    }
    if audit.total_lines != manifest.event_counts.total_written {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "event count mismatch: manifest total_written={} recomputed={}",
            manifest.event_counts.total_written, audit.total_lines
        )));
    }
    if audit.book_events != manifest.event_counts.arb5_book
        || audit.funding_events != manifest.event_counts.arb5_funding
        || audit.status_events != manifest.event_counts.feed_status
        || audit.attested_control_frames != manifest.event_counts.attested_control_frames
    {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "per-type event counts mismatch: manifest=({},{},{},{}) recomputed=({},{},{},{})",
            manifest.event_counts.arb5_book,
            manifest.event_counts.arb5_funding,
            manifest.event_counts.feed_status,
            manifest.event_counts.attested_control_frames,
            audit.book_events,
            audit.funding_events,
            audit.status_events,
            audit.attested_control_frames
        )));
    }
    if audit.protocol_detected != manifest.protocol_detected
        && !(audit.total_lines == 0 && manifest.protocol_detected == DetectedProtocol::Unknown)
    {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "protocol mismatch: manifest={:?} recomputed={:?}",
            manifest.protocol_detected, audit.protocol_detected
        )));
    }
    if audit.watermarks != manifest.boundary_watermarks
        || audit.status_connected != manifest.event_counts.feed_status_connected
        || audit.status_disconnected != manifest.event_counts.feed_status_disconnected
        || audit.seq_gaps_total != manifest.seq_gaps_total || audit.seq_gaps != manifest.seq_gaps
        || audit.seq_regressions_total != manifest.seq_regressions_total || audit.seq_regressions != manifest.seq_regressions
        || audit.reordered_seqs_total != manifest.reordered_seqs_total
        || audit.time_regressions_total != manifest.time_regressions_total || audit.time_regressions != manifest.time_regressions
        || audit.global_time_regressions_total != manifest.global_time_regressions_total || audit.global_time_regressions != manifest.global_time_regressions
        || audit.invalidations_total != manifest.symbol_invalidations_total || audit.invalidations != manifest.symbol_invalidations
        || manifest.diagnostic_only == manifest.complete_for_comparison
        || manifest.record_start_wall_ms <= 0 || manifest.record_end_wall_ms < manifest.record_start_wall_ms
    {
        return Err(ShadowFeedError::ManifestIntegrityFailed("manifest provenance, status, sequence or time mismatch".into()));
    }
    if audit.first_event_ts_ms != manifest.first_event_ts_ms
        || audit.last_event_ts_ms != manifest.last_event_ts_ms
    {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "event timestamp window mismatch: manifest=({:?},{:?}) recomputed=({:?},{:?})",
            manifest.first_event_ts_ms,
            manifest.last_event_ts_ms,
            audit.first_event_ts_ms,
            audit.last_event_ts_ms
        )));
    }
    let recomputed_venues: Vec<String> = audit.venues_seen.iter().cloned().collect();
    let recomputed_symbols: Vec<String> = audit.symbols_seen.iter().cloned().collect();
    if recomputed_venues != manifest.venues_seen || recomputed_symbols != manifest.symbols_seen {
        return Err(ShadowFeedError::ManifestIntegrityFailed("market coverage mismatch".into()));
    }
    let expected_reasons = manifest.evaluate_incompleteness_reasons();
    let expected_complete = expected_reasons.is_empty();
    if manifest.complete_for_comparison != expected_complete {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "tampered completeness flag: manifest claims complete_for_comparison={} but invariants require {} (reasons={:?})",
            manifest.complete_for_comparison, expected_complete, expected_reasons
        )));
    }
    if expected_reasons != manifest.incompleteness_reasons {
        return Err(ShadowFeedError::ManifestIntegrityFailed(
            "incompleteness_reasons mismatch".into(),
        ));
    }

    Ok(())
}

/// Verify a recorded NDJSON stream and its Manifest JSON in a single immutable read (no TOCTOU
/// re-open), independently recomputing SHA-256, event counts, sequence gaps/regressions, time
/// regressions, and completeness invariants directly from the raw stream bytes.
pub fn verify_recorded_stream_manifest(
    ndjson_path: &Path,
    manifest_path: &Path,
) -> Result<ShadowFeedManifest, ShadowFeedError> {
    let stream_bytes = std::fs::read(ndjson_path)?;
    let manifest_bytes = std::fs::read(manifest_path)?;
    verify_recorded_stream_manifest_bytes(&stream_bytes, &manifest_bytes)
}

/// Same-bytes variant of [`verify_recorded_stream_manifest`].
pub fn verify_recorded_stream_manifest_bytes(
    stream_bytes: &[u8],
    manifest_bytes: &[u8],
) -> Result<ShadowFeedManifest, ShadowFeedError> {
    let manifest: ShadowFeedManifest = serde_json::from_slice(manifest_bytes)?;
    let audit = audit_stream_bytes_single_pass(stream_bytes, manifest.sequence_mode);
    verify_manifest_matches_recomputed_audit(&manifest, stream_bytes, &audit)?;
    Ok(manifest)
}

/// Fail-closed comparison gate: returns `Ok(())` ONLY when `manifest.complete_for_comparison == true`
/// AND all hard invariants pass.
pub fn require_complete_for_comparison(
    manifest: &ShadowFeedManifest,
) -> Result<(), ShadowFeedError> {
    let reasons = manifest.evaluate_incompleteness_reasons();
    if manifest.diagnostic_only || !manifest.complete_for_comparison || !reasons.is_empty() {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "stream is NOT complete_for_comparison: {:?}",
            if !reasons.is_empty() {
                reasons
            } else {
                manifest.incompleteness_reasons.clone()
            }
        )));
    }
    Ok(())
}

/// Require a trusted, separately stored capture receipt. Never obtain these expected digests
/// from the files being verified. Transport failures omitted from the stream cannot be inferred.
pub fn load_bound_market_stream_from_bytes(stream_bytes:&[u8],manifest_bytes:&[u8],expected_stream_sha256:&str,expected_manifest_sha256:&str,policy:&ComparisonAdmissionPolicy)->Result<VerifiedShadowMarketStream,ShadowFeedError>{
    if sha256_hex(manifest_bytes)!=expected_manifest_sha256 || sha256_hex(stream_bytes)!=expected_stream_sha256 {
        return Err(ShadowFeedError::ManifestIntegrityFailed("missing or mismatched independent capture receipt".into()));
    }
    load_and_verify_recorded_market_stream_from_bytes(stream_bytes,manifest_bytes,policy)
}

/// Structural verification only. Callers must independently bind both hashes before comparison.
///
/// Operates on the EXACT SAME immutable `stream_bytes` and `manifest_bytes` (eliminating TOCTOU
/// path re-open):
/// 1. Validates manifest schema, source kind, read-only & permission flags, and completeness gate.
/// 2. Recomputes SHA-256, byte length, line counts, sequence continuity, drop count, publisher
///    instance stability, and timestamp monotonicity directly from `stream_bytes`.
/// 3. Enforces attested v2 protocol (rejects legacy v1 diagnostic-only streams), clean stop
///    boundary (`StreamEnd` required on `CleanEof`), usable book coverage, and `policy` checks.
/// 4. Emits parsed `CoreEvent`s with strict symbol-level `CoreEvent::SymbolFeedDisconnected`
///    isolation (never turns a `connected=true` symbol invalidation into `VenueFeedReconnected`).
pub fn load_and_verify_recorded_market_stream_from_bytes(
    stream_bytes: &[u8],
    manifest_bytes: &[u8],
    policy: &ComparisonAdmissionPolicy,
) -> Result<VerifiedShadowMarketStream, ShadowFeedError> {
    let manifest: ShadowFeedManifest = serde_json::from_slice(manifest_bytes)?;
    let audit = audit_stream_bytes_single_pass(stream_bytes, manifest.sequence_mode);

    // 1. Cross-check manifest vs independent recomputation from the exact same bytes.
    verify_manifest_matches_recomputed_audit(&manifest, stream_bytes, &audit)?;

    // 2. Enforce hard completeness gate (rejects legacy v1 diagnostic-only, gaps, drops, premature EOF, etc.).
    require_complete_for_comparison(&manifest)?;

    // 3. Enforce attested v2 boundaries on the recomputed audit itself.
    if audit.protocol_detected != DetectedProtocol::AttestedV2 {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "comparison admission requires AttestedV2 protocol; got {:?}",
            audit.protocol_detected
        )));
    }
    if matches!(manifest.stop_reason, RecordingStopReason::CleanEof)
        && !audit.watermarks.stream_end_seen
    {
        return Err(ShadowFeedError::ManifestIntegrityFailed(
            "CleanEof attested stream missing explicit StreamEnd boundary frame".into(),
        ));
    }
    if audit.watermarks.snapshot_begin_seen && !audit.watermarks.snapshot_end_seen {
        return Err(ShadowFeedError::ManifestIntegrityFailed(
            "attested stream has unclosed snapshot phase".into(),
        ));
    }

    // 4. Enforce source kind & market coverage policy.
    if !policy.allowed_source_kinds.is_empty()
        && !policy
            .allowed_source_kinds
            .iter()
            .any(|k| k == &manifest.source_kind)
    {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "source_kind '{}' not in allowed_source_kinds {:?}",
            manifest.source_kind, policy.allowed_source_kinds
        )));
    }
    if audit.book_events == 0 {
        return Err(ShadowFeedError::ManifestIntegrityFailed(
            "stream contains 0 arb5_book events".into(),
        ));
    }
    for req_v in &policy.required_venues {
        if !audit.venues_with_books.contains(req_v) || policy.required_symbols.iter().any(|s| !audit.book_pairs.contains(&(*req_v,s.clone()))) {
            return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
                "missing required venue book coverage for '{req_v}'"
            )));
        }
    }
    for req_s in &policy.required_symbols {
        if !audit.symbols_with_books.contains(req_s) {
            return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
                "missing required symbol book coverage for '{req_s}'"
            )));
        }
    }
    let (Some(first_ts), Some(last_ts)) = (audit.watermarks.first_live_ts_ms, audit.watermarks.last_live_ts_ms) else {
        return Err(ShadowFeedError::ManifestIntegrityFailed(
            "missing valid event timestamps".into(),
        ));
    };
    if let Some(min_span) = policy.min_window_span_ms {
        let actual_span = last_ts.saturating_sub(first_ts);
        if actual_span < min_span {
            return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
                "event window span {actual_span}ms < required min_window_span_ms {min_span}ms"
            )));
        }
    }
    if let Some(max_gap) = policy.max_live_inter_event_gap_ms {
        if audit.max_live_inter_event_gap_ms > max_gap {
            return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
                "live inter-event gap {}ms exceeds max_live_inter_event_gap_ms {max_gap}ms",
                audit.max_live_inter_event_gap_ms
            )));
        }
    }

    Ok(VerifiedShadowMarketStream {
        manifest,
        stream_sha256: sha256_hex(stream_bytes),
        manifest_sha256: sha256_hex(manifest_bytes),
        raw_byte_len: stream_bytes.len() as u64,
        events: audit.events,
        book_events: audit.book_events as usize,
        funding_events: audit.funding_events as usize,
        status_events: audit.status_events as usize,
        symbol_disconnect_events: audit.symbol_disconnect_events,
        venues_with_books: audit.venues_with_books.into_iter().collect(),
        symbols_with_books: audit.symbols_with_books.into_iter().collect(),
        first_event_ts_ms: first_ts,
        last_event_ts_ms: last_ts,
    })
}

/// File-path wrapper around [`load_and_verify_recorded_market_stream_from_bytes`] that reads BOTH
/// files once into immutable buffers (zero TOCTOU re-open) and enforces the full admission gate.
pub fn load_and_verify_recorded_market_stream(
    ndjson_path: &Path,
    manifest_path: &Path,
    policy: &ComparisonAdmissionPolicy,
) -> Result<VerifiedShadowMarketStream, ShadowFeedError> {
    if !manifest_path.exists() {
        return Err(ShadowFeedError::ManifestIntegrityFailed(format!(
            "missing required recording manifest '{}'",
            manifest_path.display()
        )));
    }
    let stream_bytes = std::fs::read(ndjson_path)?;
    let manifest_bytes = std::fs::read(manifest_path)?;
    load_and_verify_recorded_market_stream_from_bytes(&stream_bytes, &manifest_bytes, policy)
}

// --- Exclusive output path isolation helpers ---

#[cfg(windows)]
fn is_symlink_or_reparse(path: &Path) -> bool {
    use std::os::windows::fs::MetadataExt;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            meta.file_type().is_symlink()
                || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
        }
        Err(_) => false,
    }
}

#[cfg(not(windows))]
fn is_symlink_or_reparse(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .map(|m| m.file_type().is_symlink())
        .unwrap_or(false)
}

fn normalize_path_key(path: &Path) -> Result<String, ShadowFeedError> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut cleaned = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                cleaned.pop();
            }
            other => cleaned.push(other.as_os_str()),
        }
    }
    let resolved = if cleaned.exists() {
        std::fs::canonicalize(&cleaned).unwrap_or(cleaned)
    } else {
        let mut tail: Vec<std::ffi::OsString> = Vec::new();
        let mut cur = cleaned.as_path();
        loop {
            if cur.exists() {
                let mut base = std::fs::canonicalize(cur).unwrap_or_else(|_| cur.to_path_buf());
                for seg in tail.into_iter().rev() {
                    base.push(seg);
                }
                break base;
            }
            match (cur.file_name(), cur.parent()) {
                (Some(name), Some(parent)) => {
                    tail.push(name.to_os_string());
                    cur = parent;
                }
                _ => break cleaned,
            }
        }
    };

    let s = resolved.to_string_lossy().to_string();
    #[cfg(windows)]
    let s = {
        let mut s=s;
        if let Some(stripped) = s.strip_prefix(r"\\?\") {
            s = stripped.to_string();
        }
        s.replace('/', "\\").to_ascii_lowercase()
    };
    Ok(s)
}

fn prevalidate_exclusive_output(path: &Path, label: &str) -> Result<String, ShadowFeedError> {
    if path.as_os_str().is_empty() {
        return Err(ShadowFeedError::OutputPathViolation(format!(
            "{label} path must not be empty"
        )));
    }
    if is_symlink_or_reparse(path) {
        return Err(ShadowFeedError::OutputPathViolation(format!(
            "{label} '{}' is a symlink or reparse point",
            path.display()
        )));
    }
    if path.exists() {
        return Err(ShadowFeedError::OutputPathViolation(format!(
            "{label} '{}' already exists (exclusive create_new required)",
            path.display()
        )));
    }
    normalize_path_key(path)
}

fn open_exclusive_new_file(path: &Path, label: &str) -> Result<File, ShadowFeedError> {
    if is_symlink_or_reparse(path) {
        return Err(ShadowFeedError::OutputPathViolation(format!(
            "{label} '{}' is a symlink or reparse point",
            path.display()
        )));
    }
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() && !parent.exists() {
            std::fs::create_dir_all(parent)?;
        }
    }
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|e| {
            ShadowFeedError::OutputPathViolation(format!(
                "{label} '{}' failed exclusive create_new: {e}",
                path.display()
            ))
        })
}

fn wall_clock_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(1)
}

// --- Transport stream abstraction (Unix UDS + Local TCP) ---

enum FeedStream {
    LocalTcp(TcpStream),
    #[cfg(unix)]
    Unix(std::os::unix::net::UnixStream),
}

impl FeedStream {
    fn set_read_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        match self {
            FeedStream::LocalTcp(s) => s.set_read_timeout(dur),
            #[cfg(unix)]
            FeedStream::Unix(s) => s.set_read_timeout(dur),
        }
    }
}

impl Read for FeedStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            FeedStream::LocalTcp(s) => s.read(buf),
            #[cfg(unix)]
            FeedStream::Unix(s) => s.read(buf),
        }
    }
}

fn connect_feed_source(
    source: &FeedSource,
    connect_timeout: Duration,
) -> Result<FeedStream, ShadowFeedError> {
    match source {
        FeedSource::LocalTcp { addr } => {
            let addrs = validate_local_tcp_addr(addr)?;
            let mut last_err: Option<io::Error> = None;
            for sa in addrs {
                match TcpStream::connect_timeout(&sa, connect_timeout) {
                    Ok(stream) => {
                        let _ = stream.set_nodelay(true);
                        return Ok(FeedStream::LocalTcp(stream));
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            Err(ShadowFeedError::ConnectFailed(format!(
                "local TCP connect to '{addr}' failed: {}",
                last_err
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "no loopback address".into())
            )))
        }
        FeedSource::UnixSocket { path } => {
            validate_uds_source_path(path)?;
            #[cfg(unix)]
            {
                let path_owned = path.to_path_buf();
                let (tx, rx) = mpsc::channel();
                thread::spawn(move || {
                    let res = std::os::unix::net::UnixStream::connect(&path_owned);
                    let _ = tx.send(res);
                });
                let stream = rx
                    .recv_timeout(connect_timeout)
                    .map_err(|_| {
                        ShadowFeedError::ConnectFailed(format!(
                            "UDS connect to '{}' timed out after {}ms",
                            path.display(),
                            connect_timeout.as_millis()
                        ))
                    })?
                    .map_err(|e| {
                        ShadowFeedError::ConnectFailed(format!(
                            "UDS connect to '{}' failed: {e}",
                            path.display()
                        ))
                    })?;
                #[cfg(target_os = "linux")]
                verify_linux_uds_peer_uid(&stream)?;
                Ok(FeedStream::Unix(stream))
            }
            #[cfg(not(unix))]
            {
                let _ = connect_timeout;
                Err(ShadowFeedError::UnsupportedPlatform(format!(
                    "Unix Domain Socket '{}' is only supported on Unix/Linux hosts",
                    path.display()
                )))
            }
        }
    }
}

// --- Bounded-channel disk writer ---

enum WriterMessage {
    Line(Vec<u8>),
}

struct WriterOutcome {
    written_events: u64,
    written_bytes: u64,
    stream_sha256: String,
    io_error: Option<String>,
}

fn spawn_writer_thread(
    file: File,
    rx: mpsc::Receiver<WriterMessage>,
    delay_ms: u64,
) -> thread::JoinHandle<WriterOutcome> {
    thread::spawn(move || {
        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        let mut hasher = Sha256Hasher::new();
        let mut written_events = 0u64;
        let mut written_bytes = 0u64;
        let mut io_error: Option<String> = None;

        for msg in rx {
            if delay_ms > 0 {
                thread::sleep(Duration::from_millis(delay_ms));
            }
            match msg {
                WriterMessage::Line(line) => {
                    if let Err(e) = writer.write_all(&line).and_then(|_| writer.write_all(b"\n")) {
                        io_error = Some(format!("write ndjson line: {e}"));
                        break;
                    }
                    hasher.update(&line);
                    hasher.update(b"\n");
                    written_events += 1;
                    written_bytes += (line.len() + 1) as u64;
                }
            }
        }

        if io_error.is_none() {
            if let Err(e) = writer.flush() {
                io_error = Some(format!("flush ndjson writer: {e}"));
            } else if let Ok(inner) = writer.into_inner() {
                if let Err(e) = inner.sync_all() {
                    io_error = Some(format!("sync ndjson file: {e}"));
                }
            }
        }

        WriterOutcome {
            written_events,
            written_bytes,
            stream_sha256: hasher.finalize_hex(),
            io_error,
        }
    })
}

enum EnqueueStatus {
    Enqueued,
    EnqueuedAndReachedCap,
    DroppedBackpressure,
    StopSession,
}

// --- Recorder ---

/// Credential-free read-only shadow feed recorder supporting both legacy Go `arb5-gateway` v1
/// streams (honestly marked `diagnostic_only`) and attested v2 streams.
pub struct ShadowFeedRecorder {
    cfg: ShadowFeedRecorderConfig,
    stop_flag: Arc<AtomicBool>,
}

impl ShadowFeedRecorder {
    pub fn new(cfg: ShadowFeedRecorderConfig) -> Result<Self, ShadowFeedError> {
        Self::with_stop_flag(cfg, Arc::new(AtomicBool::new(false)))
    }

    pub fn with_stop_flag(
        cfg: ShadowFeedRecorderConfig,
        stop_flag: Arc<AtomicBool>,
    ) -> Result<Self, ShadowFeedError> {
        cfg.validate()?;
        Ok(Self { cfg, stop_flag })
    }

    /// Obtain a handle to gracefully stop the recorder from another thread or signal handler.
    pub fn stop_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stop_flag)
    }

    /// Execute the read-only recording session, atomically creating the NDJSON stream and Manifest.
    pub fn run(self) -> Result<ShadowFeedManifest, ShadowFeedError> {
        // 1. Validate source permissions & loopback/UDS policy BEFORE touching outputs or connecting.
        validate_feed_source(&self.cfg.source)?;
        let permission_check_passed = true;

        // 2. Pre-validate BOTH output paths BEFORE opening either file (no partial leftover files).
        let ndjson_key =
            prevalidate_exclusive_output(&self.cfg.output_ndjson_path, "output_ndjson")?;
        let manifest_key =
            prevalidate_exclusive_output(&self.cfg.output_manifest_path, "output_manifest")?;
        if ndjson_key == manifest_key {
            return Err(ShadowFeedError::OutputPathViolation(
                "output_ndjson and output_manifest must not alias the same path".into(),
            ));
        }
        if let FeedSource::UnixSocket { ref path } = self.cfg.source {
            let src_key = normalize_path_key(path)?;
            if src_key == ndjson_key || src_key == manifest_key {
                return Err(ShadowFeedError::OutputPathViolation(
                    "output path must not alias the UDS socket path".into(),
                ));
            }
        }

        // 3. Connect initial stream BEFORE creating exclusive output files.
        let connect_timeout = Duration::from_millis(self.cfg.connect_timeout_ms);
        let initial_stream = connect_feed_source(&self.cfg.source, connect_timeout)?;

        // 4. Atomically reserve output files via `create_new(true)`.
        let ndjson_file = open_exclusive_new_file(&self.cfg.output_ndjson_path, "output_ndjson")?;
        let manifest_file =
            match open_exclusive_new_file(&self.cfg.output_manifest_path, "output_manifest") {
                Ok(f) => f,
                Err(e) => {
                    drop(ndjson_file);
                    let _ = std::fs::remove_file(&self.cfg.output_ndjson_path);
                    return Err(e);
                }
            };

        let (tx, rx) = mpsc::sync_channel::<WriterMessage>(self.cfg.channel_capacity);
        let writer_handle =
            spawn_writer_thread(ndjson_file, rx, self.cfg.writer_delay_ms_for_test);

        let record_start_wall_ms = wall_clock_ms();
        let started = Instant::now();
        let read_stall_timeout = Duration::from_millis(self.cfg.read_timeout_ms);
        let frame_timeout = Duration::from_millis(self.cfg.frame_timeout_ms);
        let poll_slice = read_stall_timeout
            .min(frame_timeout)
            .min(Duration::from_millis(25));

        let mut protocol_detected = DetectedProtocol::Unknown;
        let mut venues_seen: BTreeSet<String> = BTreeSet::new();
        let mut symbols_seen: BTreeSet<String> = BTreeSet::new();
        let mut unknown_types: BTreeSet<String> = BTreeSet::new();
        let mut event_counts = EventCounts::default();
        let mut watermarks = BoundaryWatermarks::default();
        let mut first_event_ts_ms: Option<i64> = None;
        let mut last_event_ts_ms: Option<i64> = None;
        let mut disconnect_count = 0u64;
        let mut reconnect_count = 0u64;
        let mut disconnect_windows: Vec<DisconnectWindow> = Vec::new();
        let mut symbol_invalidations_total = 0u64;
        let mut symbol_invalidations: Vec<SymbolInvalidationRecord> = Vec::new();
        let mut seq_gaps_total = 0u64;
        let mut seq_gaps: Vec<SeqGapRecord> = Vec::new();
        let mut seq_regressions_total = 0u64;
        let mut seq_regressions: Vec<SeqRegressionRecord> = Vec::new();
        let mut reordered_seqs_total = 0u64;
        let mut time_regressions_total = 0u64;
        let mut time_regressions: Vec<TimeRegressionRecord> = Vec::new();
        let mut global_time_regressions_total = 0u64;
        let mut global_time_regressions: Vec<TimeRegressionRecord> = Vec::new();
        let mut malformed_lines = 0u64;
        let mut oversized_lines = 0u64;
        let mut unterminated_frames = 0u64;
        let mut backpressure_drops = 0u64;
        let mut truncated_by_limit: Option<String> = None;
        let mut abnormally_terminated = false;
        let mut termination_error: Option<String> = None;
        let mut stop_reason: Option<RecordingStopReason> = None;
        let mut tracker = StreamContinuityTracker::new(self.cfg.sequence_mode);
        let mut accepted_events = 0u64;
        let mut accepted_bytes = 0u64;

        let mut current_stream: Option<FeedStream> = Some(initial_stream);

        let try_enqueue_line = |line_bytes: Vec<u8>,
                                truncated: &mut Option<String>,
                                stop_r: &mut Option<RecordingStopReason>,
                                abn: &mut bool,
                                term_err: &mut Option<String>,
                                bp_drops: &mut u64,
                                acc_events: &mut u64,
                                acc_bytes: &mut u64|
         -> EnqueueStatus {
            if let Some(max_ev) = self.cfg.max_events {
                if *acc_events >= max_ev {
                    *truncated = Some("max_events_reached".into());
                    *stop_r = Some(RecordingStopReason::ResourceLimitReached {
                        limit: "max_events_reached".into(),
                    });
                    return EnqueueStatus::StopSession;
                }
            }
            let frame_len = (line_bytes.len() + 1) as u64;
            if let Some(max_b) = self.cfg.max_bytes {
                if acc_bytes.saturating_add(frame_len) > max_b {
                    *truncated = Some("max_bytes_reached".into());
                    *stop_r = Some(RecordingStopReason::ResourceLimitReached {
                        limit: "max_bytes_reached".into(),
                    });
                    return EnqueueStatus::StopSession;
                }
            }
            match tx.try_send(WriterMessage::Line(line_bytes)) {
                Ok(()) => {
                    *acc_events += 1;
                    *acc_bytes = acc_bytes.saturating_add(frame_len);
                    if let Some(max_ev) = self.cfg.max_events {
                        if *acc_events >= max_ev {
                            *truncated = Some("max_events_reached".into());
                            *stop_r = Some(RecordingStopReason::ResourceLimitReached {
                                limit: "max_events_reached".into(),
                            });
                            return EnqueueStatus::EnqueuedAndReachedCap;
                        }
                    }
                    EnqueueStatus::Enqueued
                }
                Err(mpsc::TrySendError::Full(_)) => {
                    *bp_drops += 1;
                    EnqueueStatus::DroppedBackpressure
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    *abn = true;
                    let msg = "writer channel disconnected unexpectedly".to_string();
                    *term_err = Some(msg.clone());
                    *stop_r = Some(RecordingStopReason::AbnormalTermination { detail: msg });
                    EnqueueStatus::StopSession
                }
            }
        };

        'session: loop {
            if self.stop_flag.load(Ordering::SeqCst) {
                stop_reason.get_or_insert(RecordingStopReason::ExternalStopSignal);
                break 'session;
            }
            let elapsed_ms = started.elapsed().as_millis() as u64;
            if let Some(planned) = self.cfg.planned_duration_ms {
                if elapsed_ms >= planned {
                    stop_reason.get_or_insert(RecordingStopReason::PlannedWindowCompleted {
                        target_duration_ms: planned,
                        actual_duration_ms: elapsed_ms,
                    });
                    break 'session;
                }
            }
            if let Some(max_dur) = self.cfg.max_duration_ms {
                if elapsed_ms >= max_dur {
                    truncated_by_limit = Some("max_duration_reached".into());
                    stop_reason.get_or_insert(RecordingStopReason::ResourceLimitReached {
                        limit: "max_duration_reached".into(),
                    });
                    break 'session;
                }
            }

            let stream = match current_stream.take() {
                Some(s) => s,
                None => {
                    let mut backoff_ms = self.cfg.reconnect_initial_backoff_ms;
                    let mut attempt = 0u32;
                    let reconnected_stream = loop {
                        if self.stop_flag.load(Ordering::SeqCst) {
                            stop_reason.get_or_insert(RecordingStopReason::ExternalStopSignal);
                            break None;
                        }
                        let el = started.elapsed().as_millis() as u64;
                        if let Some(planned) = self.cfg.planned_duration_ms {
                            if el >= planned {
                                stop_reason.get_or_insert(
                                    RecordingStopReason::PlannedWindowCompleted {
                                        target_duration_ms: planned,
                                        actual_duration_ms: el,
                                    },
                                );
                                break None;
                            }
                        }
                        if let Some(max_dur) = self.cfg.max_duration_ms {
                            if el >= max_dur {
                                truncated_by_limit = Some("max_duration_reached".into());
                                stop_reason.get_or_insert(
                                    RecordingStopReason::ResourceLimitReached {
                                        limit: "max_duration_reached".into(),
                                    },
                                );
                                break None;
                            }
                        }
                        if attempt >= self.cfg.max_reconnect_attempts {
                            abnormally_terminated = true;
                            let detail = format!(
                                "reconnect budget exhausted after {} attempts",
                                self.cfg.max_reconnect_attempts
                            );
                            termination_error = Some(detail.clone());
                            stop_reason.get_or_insert(RecordingStopReason::AbnormalTermination {
                                detail,
                            });
                            break None;
                        }
                        attempt += 1;

                        let sleep_deadline = Instant::now() + Duration::from_millis(backoff_ms);
                        while Instant::now() < sleep_deadline {
                            if self.stop_flag.load(Ordering::SeqCst) {
                                stop_reason.get_or_insert(RecordingStopReason::ExternalStopSignal);
                                break;
                            }
                            let el_now = started.elapsed().as_millis() as u64;
                            if let Some(planned) = self.cfg.planned_duration_ms {
                                if el_now >= planned {
                                    stop_reason.get_or_insert(
                                        RecordingStopReason::PlannedWindowCompleted {
                                            target_duration_ms: planned,
                                            actual_duration_ms: el_now,
                                        },
                                    );
                                    break;
                                }
                            }
                            if let Some(max_dur) = self.cfg.max_duration_ms {
                                if el_now >= max_dur {
                                    truncated_by_limit = Some("max_duration_reached".into());
                                    stop_reason.get_or_insert(
                                        RecordingStopReason::ResourceLimitReached {
                                            limit: "max_duration_reached".into(),
                                        },
                                    );
                                    break;
                                }
                            }
                            let rem = sleep_deadline.saturating_duration_since(Instant::now());
                            thread::sleep(rem.min(Duration::from_millis(50)));
                        }
                        if stop_reason.is_some() {
                            break None;
                        }

                        match connect_feed_source(&self.cfg.source, connect_timeout) {
                            Ok(s) => break Some(s),
                            Err(_) => {
                                backoff_ms = backoff_ms
                                    .saturating_mul(2)
                                    .min(self.cfg.reconnect_max_backoff_ms);
                            }
                        }
                    };

                    match reconnected_stream {
                        Some(s) => {
                            reconnect_count += 1;
                            let reconn_wall = wall_clock_ms();
                            if let Some(last_win) = disconnect_windows.last_mut() {
                                if last_win.reconnected_wall_ms.is_none() {
                                    last_win.reconnected_wall_ms = Some(reconn_wall);
                                }
                            }
                            // Only emit bare legacy `feed_status` reconnect markers on legacy v1 streams
                            // (never mix bare legacy JSON into an AttestedV2 stream!).
                            if protocol_detected != DetectedProtocol::AttestedV2 {
                                let marker_ts = last_event_ts_ms
                                    .map(|t| t.saturating_add(1).max(reconn_wall))
                                    .unwrap_or(reconn_wall.max(1));
                                for v_name in &venues_seen {
                                    let marker = serde_json::json!({
                                        "type": "feed_status",
                                        "venue": v_name,
                                        "connected": true,
                                        "reason": "recorder_transport_reconnected",
                                        "ws_recv_ms": marker_ts
                                    });
                                    if let Ok(bytes) = serde_json::to_vec(&marker) {
                                        match try_enqueue_line(
                                            bytes,
                                            &mut truncated_by_limit,
                                            &mut stop_reason,
                                            &mut abnormally_terminated,
                                            &mut termination_error,
                                            &mut backpressure_drops,
                                            &mut accepted_events,
                                            &mut accepted_bytes,
                                        ) {
                                            EnqueueStatus::Enqueued => {
                                                event_counts.feed_status += 1;
                                                event_counts.feed_status_connected += 1;
                                                event_counts.synthetic_transport_status += 1;
                                                first_event_ts_ms = Some(
                                                    first_event_ts_ms
                                                        .map_or(marker_ts, |t| t.min(marker_ts)),
                                                );
                                                last_event_ts_ms = Some(
                                                    last_event_ts_ms
                                                        .map_or(marker_ts, |t| t.max(marker_ts)),
                                                );
                                            }
                                            EnqueueStatus::EnqueuedAndReachedCap => {
                                                event_counts.feed_status += 1;
                                                event_counts.feed_status_connected += 1;
                                                event_counts.synthetic_transport_status += 1;
                                                first_event_ts_ms = Some(
                                                    first_event_ts_ms
                                                        .map_or(marker_ts, |t| t.min(marker_ts)),
                                                );
                                                last_event_ts_ms = Some(
                                                    last_event_ts_ms
                                                        .map_or(marker_ts, |t| t.max(marker_ts)),
                                                );
                                                break 'session;
                                            }
                                            EnqueueStatus::DroppedBackpressure => {}
                                            EnqueueStatus::StopSession => break 'session,
                                        }
                                    }
                                }
                            }
                            s
                        }
                        None => break 'session,
                    }
                }
            };

            stream.set_read_timeout(Some(poll_slice))?;
            let mut reader = BufReader::with_capacity(64 * 1024, stream);
            let mut framer = BoundedLineReader::new(self.cfg.max_line_bytes);
            let mut last_activity = Instant::now();
            // Allow one bounded frame deadline for the publisher to seal a timed v2 window.
            // A configured resource cap always takes precedence.
            let hard_end = self.cfg.max_duration_ms.and_then(|ms|started.checked_add(Duration::from_millis(ms)));
            let planned_end = self.cfg.planned_duration_ms.and_then(|ms|started.checked_add(Duration::from_millis(ms)));

            let disconnect_reason: Option<String> = loop {
                let seal_end = if protocol_detected == DetectedProtocol::AttestedV2 {
                    planned_end.and_then(|t| t.checked_add(frame_timeout))
                } else { planned_end };
                let window_end = hard_end.into_iter().chain(seal_end).min();
                if framer.has_pending_frame() && (self.stop_flag.load(Ordering::SeqCst) || window_end.is_some_and(|end|Instant::now() >= end)) {
                    malformed_lines += 1;
                    unterminated_frames += 1;
                    framer.reset();
                }
                if self.stop_flag.load(Ordering::SeqCst) {
                    stop_reason.get_or_insert(RecordingStopReason::ExternalStopSignal);
                    break None;
                }
                let el = started.elapsed().as_millis() as u64;
                if let Some(max_dur) = self.cfg.max_duration_ms {
                    if el >= max_dur && !framer.has_pending_frame() {
                        truncated_by_limit = Some("max_duration_reached".into());
                        stop_reason.get_or_insert(RecordingStopReason::ResourceLimitReached {
                            limit: "max_duration_reached".into(),
                        });
                        break None;
                    }
                }

                if let Some(planned) = self.cfg.planned_duration_ms {
                    if el >= planned && ((watermarks.stream_end_seen && reader.buffer().is_empty()) || seal_end.is_some_and(|end| Instant::now() >= end)) {
                        if framer.has_pending_frame() {
                            malformed_lines += 1;
                            unterminated_frames += 1;
                        }
                        stop_reason = Some(if watermarks.stream_end_seen && reader.buffer().is_empty() {
                            RecordingStopReason::PlannedWindowCompleted { target_duration_ms: planned, actual_duration_ms: el }
                        } else {
                            RecordingStopReason::PrematureEof {target_duration_ms: Some(planned), actual_duration_ms: el, detail:"missing_terminal_watermark".into()}
                        });
                        break None;
                    }
                }
                match framer.read_until(&mut reader, frame_timeout, window_end) {
                    Ok(BoundedLineRead::Eof) => match self.cfg.eof_behavior {
                        EofBehavior::Reconnect if !watermarks.stream_end_seen => break Some("eof".into()),
                        _ => {
                            let el_eof = started.elapsed().as_millis() as u64;
                            if let Some(planned) = self.cfg.planned_duration_ms {
                                if el_eof < planned {
                                    stop_reason = Some(RecordingStopReason::PrematureEof {
                                        target_duration_ms: Some(planned),
                                        actual_duration_ms: el_eof,
                                        detail: "eof_before_planned_window_elapsed".into(),
                                    });
                                    break None;
                                }
                            }
                            // If user set `--max-duration-ms` (a timed window guard) and EOF
                            // arrived early without an explicit attested `StreamEnd`, treat as premature!
                            if let Some(max_dur) = self.cfg.max_duration_ms {
                                if el_eof < max_dur && !watermarks.stream_end_seen {
                                    stop_reason = Some(RecordingStopReason::PrematureEof {
                                        target_duration_ms: Some(max_dur),
                                        actual_duration_ms: el_eof,
                                        detail: "eof_before_window_without_stream_end".into(),
                                    });
                                    break None;
                                }
                            }
                            if protocol_detected == DetectedProtocol::AttestedV2
                                && !watermarks.stream_end_seen
                            {
                                stop_reason = Some(RecordingStopReason::PrematureEof {
                                    target_duration_ms: self.cfg.planned_duration_ms,
                                    actual_duration_ms: el_eof,
                                    detail: "attested_v2_eof_without_stream_end".into(),
                                });
                                break None;
                            }
                            stop_reason = Some(RecordingStopReason::CleanEof);
                            break None;
                        }
                    },
                    Ok(BoundedLineRead::UnterminatedFrameAtEof { was_oversized, .. }) => {
                        unterminated_frames += 1;
                        malformed_lines += 1;
                        if was_oversized {
                            oversized_lines += 1;
                        }
                        match self.cfg.eof_behavior {
                            EofBehavior::Reconnect => break Some("unterminated_frame_eof".into()),
                            EofBehavior::FinishCleanly => {
                                let el_eof = started.elapsed().as_millis() as u64;
                                stop_reason = Some(RecordingStopReason::PrematureEof {
                                    target_duration_ms: self
                                        .cfg
                                        .planned_duration_ms
                                        .or(self.cfg.max_duration_ms),
                                    actual_duration_ms: el_eof,
                                    detail: "unterminated_trailing_frame_at_eof".into(),
                                });
                                break None;
                            }
                        }
                    }
                    Ok(BoundedLineRead::Oversized { .. }) => {
                        last_activity = Instant::now();
                        oversized_lines += 1;
                        malformed_lines += 1;
                        continue;
                    }
                    Ok(BoundedLineRead::Line(line_bytes)) => {
                        last_activity = Instant::now();
                        let Ok(raw_str) = std::str::from_utf8(&line_bytes) else {
                            malformed_lines += 1;
                            continue;
                        };
                        let trimmed = raw_str.trim();
                        if trimmed.is_empty() {
                            malformed_lines += 1;
                            continue;
                        }
                        let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) else {
                            malformed_lines += 1;
                            continue;
                        };

                        let is_attested_line = val.get("protocol_version").is_some();
                        let protocol_ok = match (self.cfg.protocol_mode, is_attested_line) {
                            (ProtocolMode::LegacyArb5V1, true) => false,
                            (ProtocolMode::AttestedV2, false) => false,
                            _ => true,
                        };
                        if !protocol_ok {
                            protocol_detected = DetectedProtocol::MixedInvalid;
                            malformed_lines += 1;
                            continue;
                        }
                        match (protocol_detected, is_attested_line) {
                            (DetectedProtocol::Unknown, true) => {
                                protocol_detected = DetectedProtocol::AttestedV2;
                            }
                            (DetectedProtocol::Unknown, false) => {
                                protocol_detected = DetectedProtocol::LegacyArb5V1;
                            }
                            (DetectedProtocol::AttestedV2, false)
                            | (DetectedProtocol::LegacyArb5V1, true) => {
                                protocol_detected = DetectedProtocol::MixedInvalid;
                                malformed_lines += 1;
                                continue;
                            }
                            (DetectedProtocol::MixedInvalid, _) => {
                                malformed_lines += 1;
                                continue;
                            }
                            _ => {}
                        }

                        if is_attested_line {
                            let Ok(env) = serde_json::from_str::<AttestedV2Envelope>(trimmed) else {
                                malformed_lines += 1;
                                continue;
                            };
if !watermarks.observe(&env) {
 malformed_lines += 1;
 continue;
 }
 tracker.observe_attested_envelope(
                                &env,
                                &mut seq_gaps_total,
                                &mut seq_gaps,
                                &mut seq_regressions_total,
                                &mut seq_regressions,
                                &mut global_time_regressions_total,
                                &mut global_time_regressions,
                            );

                            match env.phase {
                                AttestedPhase::SnapshotBegin
                                | AttestedPhase::SnapshotEnd
                                | AttestedPhase::Heartbeat
                                | AttestedPhase::StreamEnd => {
                                    match try_enqueue_line(
                                        trimmed.as_bytes().to_vec(),
                                        &mut truncated_by_limit,
                                        &mut stop_reason,
                                        &mut abnormally_terminated,
                                        &mut termination_error,
                                        &mut backpressure_drops,
                                        &mut accepted_events,
                                        &mut accepted_bytes,
                                    ) {
                                        EnqueueStatus::Enqueued => {
                                            event_counts.attested_control_frames += 1;
                                        }
                                        EnqueueStatus::EnqueuedAndReachedCap => {
                                            event_counts.attested_control_frames += 1;
                                            break None;
                                        }
                                        EnqueueStatus::DroppedBackpressure => {}
                                        EnqueueStatus::StopSession => break None,
                                    }
                                }
                                AttestedPhase::SnapshotItem | AttestedPhase::Delta => {
                                    let is_snap = env.phase == AttestedPhase::SnapshotItem;
                                    let Some(payload) = env.payload.as_ref() else {
                                        malformed_lines += 1;
                                        continue;
                                    };
                                    match parse_market_payload_value(payload) {
                                        ParsedMarketPayload::Book {
                                            venue,
                                            symbol,
                                            recv_ms,
                                            seq,
                                            invalidation_reason,
                                            ..
                                        } => {
                                            if let Some(r) = invalidation_reason {
                                                push_capped(
                                                    &mut symbol_invalidations,
                                                    &mut symbol_invalidations_total,
                                                    SymbolInvalidationRecord {
                                                        venue: venue.as_str().to_string(),
                                                        symbol: symbol.clone(),
                                                        ts_ms: recv_ms,
                                                        reason: r.into(),
                                                    },
                                                );
                                            }
                                            tracker.observe_market_payload(
                                                is_snap,
                                                true,
                                                venue,
                                                &symbol,
                                                StreamKind::Book,
                                                seq,
                                                recv_ms,
                                                &mut seq_gaps_total,
                                                &mut seq_gaps,
                                                &mut seq_regressions_total,
                                                &mut seq_regressions,
                                                &mut reordered_seqs_total,
                                                &mut time_regressions_total,
                                                &mut time_regressions,
                                                &mut global_time_regressions_total,
                                                &mut global_time_regressions,
                                            );
                                            venues_seen.insert(venue.as_str().to_string());
                                            symbols_seen.insert(symbol);
                                            match try_enqueue_line(
                                                trimmed.as_bytes().to_vec(),
                                                &mut truncated_by_limit,
                                                &mut stop_reason,
                                                &mut abnormally_terminated,
                                                &mut termination_error,
                                                &mut backpressure_drops,
                                                &mut accepted_events,
                                                &mut accepted_bytes,
                                            ) {
                                                EnqueueStatus::Enqueued => {
                                                    event_counts.arb5_book += 1;
                                                    first_event_ts_ms = Some(
                                                        first_event_ts_ms
                                                            .map_or(recv_ms, |t| t.min(recv_ms)),
                                                    );
                                                    last_event_ts_ms = Some(
                                                        last_event_ts_ms
                                                            .map_or(recv_ms, |t| t.max(recv_ms)),
                                                    );
                                                }
                                                EnqueueStatus::EnqueuedAndReachedCap => {
                                                    event_counts.arb5_book += 1;
                                                    first_event_ts_ms = Some(
                                                        first_event_ts_ms
                                                            .map_or(recv_ms, |t| t.min(recv_ms)),
                                                    );
                                                    last_event_ts_ms = Some(
                                                        last_event_ts_ms
                                                            .map_or(recv_ms, |t| t.max(recv_ms)),
                                                    );
                                                    break None;
                                                }
                                                EnqueueStatus::DroppedBackpressure => {}
                                                EnqueueStatus::StopSession => break None,
                                            }
                                        }
                                        ParsedMarketPayload::Funding {
                                            venue,
                                            symbol,
                                            recv_ms,
                                            seq,
                                            ..
                                        } => {
                                            tracker.observe_market_payload(
                                                is_snap,
                                                true,
                                                venue,
                                                &symbol,
                                                StreamKind::Funding,
                                                seq,
                                                recv_ms,
                                                &mut seq_gaps_total,
                                                &mut seq_gaps,
                                                &mut seq_regressions_total,
                                                &mut seq_regressions,
                                                &mut reordered_seqs_total,
                                                &mut time_regressions_total,
                                                &mut time_regressions,
                                                &mut global_time_regressions_total,
                                                &mut global_time_regressions,
                                            );
                                            venues_seen.insert(venue.as_str().to_string());
                                            symbols_seen.insert(symbol);
                                            match try_enqueue_line(
                                                trimmed.as_bytes().to_vec(),
                                                &mut truncated_by_limit,
                                                &mut stop_reason,
                                                &mut abnormally_terminated,
                                                &mut termination_error,
                                                &mut backpressure_drops,
                                                &mut accepted_events,
                                                &mut accepted_bytes,
                                            ) {
                                                EnqueueStatus::Enqueued => {
                                                    event_counts.arb5_funding += 1;
                                                    first_event_ts_ms = Some(
                                                        first_event_ts_ms
                                                            .map_or(recv_ms, |t| t.min(recv_ms)),
                                                    );
                                                    last_event_ts_ms = Some(
                                                        last_event_ts_ms
                                                            .map_or(recv_ms, |t| t.max(recv_ms)),
                                                    );
                                                }
                                                EnqueueStatus::EnqueuedAndReachedCap => {
                                                    event_counts.arb5_funding += 1;
                                                    first_event_ts_ms = Some(
                                                        first_event_ts_ms
                                                            .map_or(recv_ms, |t| t.min(recv_ms)),
                                                    );
                                                    last_event_ts_ms = Some(
                                                        last_event_ts_ms
                                                            .map_or(recv_ms, |t| t.max(recv_ms)),
                                                    );
                                                    break None;
                                                }
                                                EnqueueStatus::DroppedBackpressure => {}
                                                EnqueueStatus::StopSession => break None,
                                            }
                                        }
                                        ParsedMarketPayload::Status {
                                            venue,
                                            connected,
                                            symbol,
                                            reason,
                                            ws_recv_ms,
                                            is_symbol_invalidation,
                                            ..
                                        } => {
                                            venues_seen.insert(venue.as_str().to_string());
                                            if let Some(ref sym) = symbol {
                                                symbols_seen.insert(sym.clone());
                                                if is_symbol_invalidation {
                                                    push_capped(
                                                        &mut symbol_invalidations,
                                                        &mut symbol_invalidations_total,
                                                        SymbolInvalidationRecord {
                                                            venue: venue.as_str().to_string(),
                                                            symbol: sym.clone(),
                                                            ts_ms: ws_recv_ms,
                                                            reason,
                                                        },
                                                    );
                                                }
                                            }
                                            match try_enqueue_line(
                                                trimmed.as_bytes().to_vec(),
                                                &mut truncated_by_limit,
                                                &mut stop_reason,
                                                &mut abnormally_terminated,
                                                &mut termination_error,
                                                &mut backpressure_drops,
                                                &mut accepted_events,
                                                &mut accepted_bytes,
                                            ) {
                                                EnqueueStatus::Enqueued => {
                                                    event_counts.feed_status += 1;
                                                    if connected {
                                                        event_counts.feed_status_connected += 1;
                                                    } else {
                                                        event_counts.feed_status_disconnected += 1;
                                                    }
                                                    first_event_ts_ms = Some(
                                                        first_event_ts_ms.map_or(ws_recv_ms, |t| {
                                                            t.min(ws_recv_ms)
                                                        }),
                                                    );
                                                    last_event_ts_ms = Some(
                                                        last_event_ts_ms.map_or(ws_recv_ms, |t| {
                                                            t.max(ws_recv_ms)
                                                        }),
                                                    );
                                                }
                                                EnqueueStatus::EnqueuedAndReachedCap => {
                                                    event_counts.feed_status += 1;
                                                    if connected {
                                                        event_counts.feed_status_connected += 1;
                                                    } else {
                                                        event_counts.feed_status_disconnected += 1;
                                                    }
                                                    first_event_ts_ms = Some(
                                                        first_event_ts_ms.map_or(ws_recv_ms, |t| {
                                                            t.min(ws_recv_ms)
                                                        }),
                                                    );
                                                    last_event_ts_ms = Some(
                                                        last_event_ts_ms.map_or(ws_recv_ms, |t| {
                                                            t.max(ws_recv_ms)
                                                        }),
                                                    );
                                                    break None;
                                                }
                                                EnqueueStatus::DroppedBackpressure => {}
                                                EnqueueStatus::StopSession => break None,
                                            }
                                        }
                                        ParsedMarketPayload::NegativeOrNonFiniteBook {
                                            venue,
                                            symbol,
                                            recv_ms,
                                        } => {
                                            malformed_lines += 1;
                                            venues_seen.insert(venue.as_str().to_string());
                                            symbols_seen.insert(symbol.clone());
                                            push_capped(
                                                &mut symbol_invalidations,
                                                &mut symbol_invalidations_total,
                                                SymbolInvalidationRecord {
                                                    venue: venue.as_str().to_string(),
                                                    symbol,
                                                    ts_ms: recv_ms,
                                                    reason: "book_non_finite_or_negative".into(),
                                                },
                                            );
                                        }
                                        ParsedMarketPayload::UnknownType(other) => {
                                            malformed_lines += 1;
                                            unknown_types.insert(other);
                                        }
                                        ParsedMarketPayload::Malformed => {
                                            malformed_lines += 1;
                                        }
                                    }
                                }
                            }
                        } else {
                            // Legacy Go `arb5-gateway` v1 wire frame (always diagnostic_only).
                            match parse_market_payload_value(&val) {
                                ParsedMarketPayload::Book {
                                    venue,
                                    symbol,
                                    recv_ms,
                                    seq,
                                    invalidation_reason,
                                    ..
                                } => {
                                    if let Some(r) = invalidation_reason {
                                        push_capped(
                                            &mut symbol_invalidations,
                                            &mut symbol_invalidations_total,
                                            SymbolInvalidationRecord {
                                                venue: venue.as_str().to_string(),
                                                symbol: symbol.clone(),
                                                ts_ms: recv_ms,
                                                reason: r.into(),
                                            },
                                        );
                                    }
                                    tracker.observe_market_payload(
                                        false,
                                        false,
                                        venue,
                                        &symbol,
                                        StreamKind::Book,
                                        seq,
                                        recv_ms,
                                        &mut seq_gaps_total,
                                        &mut seq_gaps,
                                        &mut seq_regressions_total,
                                        &mut seq_regressions,
                                        &mut reordered_seqs_total,
                                        &mut time_regressions_total,
                                        &mut time_regressions,
                                        &mut global_time_regressions_total,
                                        &mut global_time_regressions,
                                    );
                                    venues_seen.insert(venue.as_str().to_string());
                                    symbols_seen.insert(symbol);
                                    match try_enqueue_line(
                                        trimmed.as_bytes().to_vec(),
                                        &mut truncated_by_limit,
                                        &mut stop_reason,
                                        &mut abnormally_terminated,
                                        &mut termination_error,
                                        &mut backpressure_drops,
                                        &mut accepted_events,
                                        &mut accepted_bytes,
                                    ) {
                                        EnqueueStatus::Enqueued => {
                                            event_counts.arb5_book += 1;
                                            first_event_ts_ms = Some(
                                                first_event_ts_ms
                                                    .map_or(recv_ms, |t| t.min(recv_ms)),
                                            );
                                            last_event_ts_ms = Some(
                                                last_event_ts_ms
                                                    .map_or(recv_ms, |t| t.max(recv_ms)),
                                            );
                                        }
                                        EnqueueStatus::EnqueuedAndReachedCap => {
                                            event_counts.arb5_book += 1;
                                            first_event_ts_ms = Some(
                                                first_event_ts_ms
                                                    .map_or(recv_ms, |t| t.min(recv_ms)),
                                            );
                                            last_event_ts_ms = Some(
                                                last_event_ts_ms
                                                    .map_or(recv_ms, |t| t.max(recv_ms)),
                                            );
                                            break None;
                                        }
                                        EnqueueStatus::DroppedBackpressure => {}
                                        EnqueueStatus::StopSession => break None,
                                    }
                                }
                                ParsedMarketPayload::Funding {
                                    venue,
                                    symbol,
                                    recv_ms,
                                    seq,
                                    ..
                                } => {
                                    tracker.observe_market_payload(
                                        false,
                                        false,
                                        venue,
                                        &symbol,
                                        StreamKind::Funding,
                                        seq,
                                        recv_ms,
                                        &mut seq_gaps_total,
                                        &mut seq_gaps,
                                        &mut seq_regressions_total,
                                        &mut seq_regressions,
                                        &mut reordered_seqs_total,
                                        &mut time_regressions_total,
                                        &mut time_regressions,
                                        &mut global_time_regressions_total,
                                        &mut global_time_regressions,
                                    );
                                    venues_seen.insert(venue.as_str().to_string());
                                    symbols_seen.insert(symbol);
                                    match try_enqueue_line(
                                        trimmed.as_bytes().to_vec(),
                                        &mut truncated_by_limit,
                                        &mut stop_reason,
                                        &mut abnormally_terminated,
                                        &mut termination_error,
                                        &mut backpressure_drops,
                                        &mut accepted_events,
                                        &mut accepted_bytes,
                                    ) {
                                        EnqueueStatus::Enqueued => {
                                            event_counts.arb5_funding += 1;
                                            first_event_ts_ms = Some(
                                                first_event_ts_ms
                                                    .map_or(recv_ms, |t| t.min(recv_ms)),
                                            );
                                            last_event_ts_ms = Some(
                                                last_event_ts_ms
                                                    .map_or(recv_ms, |t| t.max(recv_ms)),
                                            );
                                        }
                                        EnqueueStatus::EnqueuedAndReachedCap => {
                                            event_counts.arb5_funding += 1;
                                            first_event_ts_ms = Some(
                                                first_event_ts_ms
                                                    .map_or(recv_ms, |t| t.min(recv_ms)),
                                            );
                                            last_event_ts_ms = Some(
                                                last_event_ts_ms
                                                    .map_or(recv_ms, |t| t.max(recv_ms)),
                                            );
                                            break None;
                                        }
                                        EnqueueStatus::DroppedBackpressure => {}
                                        EnqueueStatus::StopSession => break None,
                                    }
                                }
                                ParsedMarketPayload::Status {
                                    venue,
                                    connected,
                                    symbol,
                                    reason,
                                    ws_recv_ms,
                                    is_symbol_invalidation,
                                    event,
                                } => {
                                    venues_seen.insert(venue.as_str().to_string());
                                    if let Some(ref sym) = symbol {
                                        symbols_seen.insert(sym.clone());
                                        if is_symbol_invalidation {
                                            push_capped(
                                                &mut symbol_invalidations,
                                                &mut symbol_invalidations_total,
                                                SymbolInvalidationRecord {
                                                    venue: venue.as_str().to_string(),
                                                    symbol: sym.clone(),
                                                    ts_ms: ws_recv_ms,
                                                    reason,
                                                },
                                            );
                                        }
                                    }
                                    if event.is_none() {
                                        continue;
                                    }
                                    match try_enqueue_line(
                                        trimmed.as_bytes().to_vec(),
                                        &mut truncated_by_limit,
                                        &mut stop_reason,
                                        &mut abnormally_terminated,
                                        &mut termination_error,
                                        &mut backpressure_drops,
                                        &mut accepted_events,
                                        &mut accepted_bytes,
                                    ) {
                                        EnqueueStatus::Enqueued => {
                                            event_counts.feed_status += 1;
                                            if connected {
                                                event_counts.feed_status_connected += 1;
                                            } else {
                                                event_counts.feed_status_disconnected += 1;
                                            }
                                            first_event_ts_ms = Some(
                                                first_event_ts_ms
                                                    .map_or(ws_recv_ms, |t| t.min(ws_recv_ms)),
                                            );
                                            last_event_ts_ms = Some(
                                                last_event_ts_ms
                                                    .map_or(ws_recv_ms, |t| t.max(ws_recv_ms)),
                                            );
                                        }
                                        EnqueueStatus::EnqueuedAndReachedCap => {
                                            event_counts.feed_status += 1;
                                            if connected {
                                                event_counts.feed_status_connected += 1;
                                            } else {
                                                event_counts.feed_status_disconnected += 1;
                                            }
                                            first_event_ts_ms = Some(
                                                first_event_ts_ms
                                                    .map_or(ws_recv_ms, |t| t.min(ws_recv_ms)),
                                            );
                                            last_event_ts_ms = Some(
                                                last_event_ts_ms
                                                    .map_or(ws_recv_ms, |t| t.max(ws_recv_ms)),
                                            );
                                            break None;
                                        }
                                        EnqueueStatus::DroppedBackpressure => {}
                                        EnqueueStatus::StopSession => break None,
                                    }
                                }
                                ParsedMarketPayload::NegativeOrNonFiniteBook {
                                    venue,
                                    symbol,
                                    recv_ms,
                                } => {
                                    malformed_lines += 1;
                                    venues_seen.insert(venue.as_str().to_string());
                                    symbols_seen.insert(symbol.clone());
                                    push_capped(
                                        &mut symbol_invalidations,
                                        &mut symbol_invalidations_total,
                                        SymbolInvalidationRecord {
                                            venue: venue.as_str().to_string(),
                                            symbol: symbol.clone(),
                                            ts_ms: recv_ms,
                                            reason: "book_non_finite_or_negative".into(),
                                        },
                                    );
                                    let inv_marker = serde_json::json!({
                                        "type": "feed_status",
                                        "venue": venue.as_str(),
                                        "connected": true,
                                        "symbol": symbol,
                                        "reason": "book_non_finite",
                                        "ws_recv_ms": recv_ms
                                    });
                                    if let Ok(bytes) = serde_json::to_vec(&inv_marker) {
                                        match try_enqueue_line(
                                            bytes,
                                            &mut truncated_by_limit,
                                            &mut stop_reason,
                                            &mut abnormally_terminated,
                                            &mut termination_error,
                                            &mut backpressure_drops,
                                            &mut accepted_events,
                                            &mut accepted_bytes,
                                        ) {
                                            EnqueueStatus::Enqueued => {
                                                event_counts.feed_status += 1;
                                                event_counts.feed_status_connected += 1;
                                                first_event_ts_ms = Some(
                                                    first_event_ts_ms
                                                        .map_or(recv_ms, |t| t.min(recv_ms)),
                                                );
                                                last_event_ts_ms = Some(
                                                    last_event_ts_ms
                                                        .map_or(recv_ms, |t| t.max(recv_ms)),
                                                );
                                            }
                                            EnqueueStatus::EnqueuedAndReachedCap => {
                                                event_counts.feed_status += 1;
                                                event_counts.feed_status_connected += 1;
                                                first_event_ts_ms = Some(
                                                    first_event_ts_ms
                                                        .map_or(recv_ms, |t| t.min(recv_ms)),
                                                );
                                                last_event_ts_ms = Some(
                                                    last_event_ts_ms
                                                        .map_or(recv_ms, |t| t.max(recv_ms)),
                                                );
                                                break None;
                                            }
                                            EnqueueStatus::DroppedBackpressure => {}
                                            EnqueueStatus::StopSession => break None,
                                        }
                                    }
                                }
                                ParsedMarketPayload::UnknownType(other) => {
                                    malformed_lines += 1;
                                    unknown_types.insert(other);
                                }
                                ParsedMarketPayload::Malformed => {
                                    malformed_lines += 1;
                                }
                            }
                        }
                    }
                    Err(e)
                        if e.kind() == io::ErrorKind::WouldBlock
                            || e.kind() == io::ErrorKind::TimedOut =>
                    {
                        // Enforce frame-level deadline for stalled partial frames!
                        if let Some(age) = framer.pending_frame_age() {
                            if age >= frame_timeout {
                                unterminated_frames += 1;
                                malformed_lines += 1;
                                framer.reset();
                                break Some(format!(
                                    "incomplete_frame_timeout_{}ms",
                                    self.cfg.frame_timeout_ms
                                ));
                            }
                        }
                        if last_activity.elapsed() >= read_stall_timeout {
                            if framer.has_pending_frame() {
                                unterminated_frames += 1;
                                malformed_lines += 1;
                                framer.reset();
                            }
                            break Some(format!("read_timeout_{}ms", self.cfg.read_timeout_ms));
                        }
                        continue;
                    }
                    Err(e) => {
                        if framer.has_pending_frame() {
                            unterminated_frames += 1;
                            malformed_lines += 1;
                            framer.reset();
                        }
                        break Some(format!("read_error:{e}"));
                    }
                }
            };

            if let Some(reason) = disconnect_reason {
                disconnect_count += 1;
                let disc_wall = wall_clock_ms();
                if disconnect_windows.len() < MAX_DIAGNOSTIC_SAMPLES {
                    disconnect_windows.push(DisconnectWindow {
                        disconnected_wall_ms: disc_wall,
                        reconnected_wall_ms: None,
                        reason: reason.clone(),
                    });
                }
                if protocol_detected != DetectedProtocol::AttestedV2 {
                    let marker_ts = last_event_ts_ms
                        .map(|t| t.saturating_add(1).max(disc_wall))
                        .unwrap_or(disc_wall.max(1));
                    for v_name in &venues_seen {
                        let marker = serde_json::json!({
                            "type": "feed_status",
                            "venue": v_name,
                            "connected": false,
                            "reason": format!("recorder_transport_disconnected:{reason}"),
                            "ws_recv_ms": marker_ts
                        });
                        if let Ok(bytes) = serde_json::to_vec(&marker) {
                            match try_enqueue_line(
                                bytes,
                                &mut truncated_by_limit,
                                &mut stop_reason,
                                &mut abnormally_terminated,
                                &mut termination_error,
                                &mut backpressure_drops,
                                &mut accepted_events,
                                &mut accepted_bytes,
                            ) {
                                EnqueueStatus::Enqueued => {
                                    event_counts.feed_status += 1;
                                    event_counts.feed_status_disconnected += 1;
                                    event_counts.synthetic_transport_status += 1;
                                    first_event_ts_ms = Some(
                                        first_event_ts_ms
                                            .map_or(marker_ts, |t| t.min(marker_ts)),
                                    );
                                    last_event_ts_ms = Some(
                                        last_event_ts_ms
                                            .map_or(marker_ts, |t| t.max(marker_ts)),
                                    );
                                }
                                EnqueueStatus::EnqueuedAndReachedCap => {
                                    event_counts.feed_status += 1;
                                    event_counts.feed_status_disconnected += 1;
                                    event_counts.synthetic_transport_status += 1;
                                    first_event_ts_ms = Some(
                                        first_event_ts_ms
                                            .map_or(marker_ts, |t| t.min(marker_ts)),
                                    );
                                    last_event_ts_ms = Some(
                                        last_event_ts_ms
                                            .map_or(marker_ts, |t| t.max(marker_ts)),
                                    );
                                    break 'session;
                                }
                                EnqueueStatus::DroppedBackpressure => {}
                                EnqueueStatus::StopSession => break 'session,
                            }
                        }
                    }
                }
                continue 'session;
            } else {
                break 'session;
            }
        }

        if protocol_detected == DetectedProtocol::LegacyArb5V1 {
            tracker.finalize_unresolved_legacy_gaps(
                last_event_ts_ms.unwrap_or(0),
                &mut seq_gaps_total,
                &mut seq_gaps,
            );
        }

        drop(tx);
        let writer_outcome = match writer_handle.join() {
            Ok(out) => out,
            Err(_) => {
                abnormally_terminated = true;
                let msg = "writer thread panicked".to_string();
                termination_error = Some(msg.clone());
                stop_reason = Some(RecordingStopReason::AbnormalTermination { detail: msg });
                WriterOutcome {
                    written_events: 0,
                    written_bytes: 0,
                    stream_sha256: sha256_hex(&[]),
                    io_error: Some("writer thread panicked".into()),
                }
            }
        };
        if let Some(err) = writer_outcome.io_error {
            abnormally_terminated = true;
            if termination_error.is_none() {
                termination_error = Some(err.clone());
            }
            stop_reason = Some(RecordingStopReason::AbnormalTermination { detail: err });
        }
        event_counts.total_written = writer_outcome.written_events;
        event_counts.total_written_bytes = writer_outcome.written_bytes;

        let actual_duration_ms = started.elapsed().as_millis() as u64;
        let record_end_wall_ms = wall_clock_ms().max(record_start_wall_ms);

        let final_stop_reason = stop_reason.unwrap_or(RecordingStopReason::CleanEof);

        let mut manifest = ShadowFeedManifest {
            schema_version: MANIFEST_SCHEMA_VERSION,
            read_only_credential_free: true,
            source_kind: self.cfg.source.kind_str().to_string(),
            source_endpoint: self.cfg.source.endpoint_string(),
            protocol_mode: self.cfg.protocol_mode,
            protocol_detected,
            diagnostic_only: protocol_detected != DetectedProtocol::AttestedV2,
            sequence_mode: self.cfg.sequence_mode,
            output_ndjson_path: self.cfg.output_ndjson_path.to_string_lossy().to_string(),
            permission_check_passed,
            stream_sha256: writer_outcome.stream_sha256,
            record_start_wall_ms,
            record_end_wall_ms,
            planned_duration_ms: self.cfg.planned_duration_ms,
            actual_duration_ms,
            stop_reason: final_stop_reason,
            first_event_ts_ms,
            last_event_ts_ms,
            boundary_watermarks: watermarks,
            venues_seen: venues_seen.into_iter().collect(),
            symbols_seen: symbols_seen.into_iter().collect(),
            event_counts,
            disconnect_count,
            reconnect_count,
            disconnect_windows,
            symbol_invalidations_total,
            symbol_invalidations,
            seq_gaps_total,
            seq_gaps,
            seq_regressions_total,
            seq_regressions,
            reordered_seqs_total,
            time_regressions_total,
            time_regressions,
            global_time_regressions_total,
            global_time_regressions,
            malformed_lines,
            oversized_lines,
            unterminated_frames,
            unknown_message_types: unknown_types.into_iter().collect(),
            backpressure_drops,
            truncated_by_limit,
            abnormally_terminated,
            termination_error,
            complete_for_comparison: false,
            incompleteness_reasons: Vec::new(),
        };
        manifest.recompute_completeness();

        let manifest_json = manifest.to_json_pretty()?;
        let mut mf = manifest_file;
        mf.write_all(manifest_json.as_bytes())?;
        mf.sync_all()?;

        Ok(manifest)
    }
}

// --- Local Mock Attested v2 Publisher (for offline tests & cross-workspace E2E) ---

/// Helper builder & local loopback TCP publisher for the optional [`AttestedV2Envelope`] protocol.
/// Serializes every frame with a single monotonic `stream_seq`, explicit `SnapshotBegin` /
/// `SnapshotItem` / `SnapshotEnd` boundaries, `publisher_instance_id`, and `publisher_drop_count`.
#[derive(Debug, Clone)]
pub struct LocalAttestedPublisher {
    pub publisher_instance_id: String,
    next_stream_seq: u64,
    pub publisher_drop_count: u64,
}

impl LocalAttestedPublisher {
    pub fn new(publisher_instance_id: impl Into<String>) -> Self {
        Self {
            publisher_instance_id: publisher_instance_id.into(),
            next_stream_seq: 1,
            publisher_drop_count: 0,
        }
    }

    pub fn next_seq(&mut self) -> u64 {
        let s = self.next_stream_seq;
        self.next_stream_seq = self.next_stream_seq.saturating_add(1);
        s
    }

    /// Manually advance the stream sequence (for fault-injection gap tests).
    pub fn skip_seq(&mut self, count: u64) {
        self.next_stream_seq = self.next_stream_seq.saturating_add(count);
    }

    pub fn make_envelope(
        &mut self,
        phase: AttestedPhase,
        emit_ts_ms: i64,
        snapshot_watermark_seq: Option<u64>,
        payload: Option<serde_json::Value>,
    ) -> AttestedV2Envelope {
        let seq = self.next_seq();
        AttestedV2Envelope {
            protocol_version: ATTESTED_PROTOCOL_VERSION,
            publisher_instance_id: self.publisher_instance_id.clone(),
            stream_seq: seq,
            phase,
            publisher_drop_count: self.publisher_drop_count,
            emit_ts_ms,
            snapshot_watermark_seq,
            payload,
        }
    }

    pub fn snapshot_begin(&mut self, emit_ts_ms: i64) -> String {
        serde_json::to_string(&self.make_envelope(
            AttestedPhase::SnapshotBegin,
            emit_ts_ms,
            None,
            None,
        ))
        .expect("serialize SnapshotBegin")
    }

    pub fn snapshot_item(&mut self, emit_ts_ms: i64, payload: serde_json::Value) -> String {
        serde_json::to_string(&self.make_envelope(
            AttestedPhase::SnapshotItem,
            emit_ts_ms,
            None,
            Some(payload),
        ))
        .expect("serialize SnapshotItem")
    }

    pub fn snapshot_end(&mut self, emit_ts_ms: i64, watermark_seq: u64) -> String {
        serde_json::to_string(&self.make_envelope(
            AttestedPhase::SnapshotEnd,
            emit_ts_ms,
            Some(watermark_seq),
            None,
        ))
        .expect("serialize SnapshotEnd")
    }

    pub fn delta(&mut self, emit_ts_ms: i64, payload: serde_json::Value) -> String {
        serde_json::to_string(&self.make_envelope(
            AttestedPhase::Delta,
            emit_ts_ms,
            None,
            Some(payload),
        ))
        .expect("serialize Delta")
    }

    pub fn heartbeat(&mut self, emit_ts_ms: i64) -> String {
        serde_json::to_string(&self.make_envelope(
            AttestedPhase::Heartbeat,
            emit_ts_ms,
            None,
            None,
        ))
        .expect("serialize Heartbeat")
    }

    pub fn stream_end(&mut self, emit_ts_ms: i64) -> String {
        serde_json::to_string(&self.make_envelope(
            AttestedPhase::StreamEnd,
            emit_ts_ms,
            None,
            None,
        ))
        .expect("serialize StreamEnd")
    }

    /// Spawn a loopback `127.0.0.1:0` TCP mock publisher that emits the provided encoded lines
    /// (with optional inter-frame delays) to a single subscriber.
    pub fn spawn_loopback_batch(
        frames: Vec<(Vec<u8>, Duration)>,
        keep_open_ms: u64,
    ) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().unwrap().to_string();
        let handle = thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                for (bytes, delay) in frames {
                    if !delay.is_zero() {
                        thread::sleep(delay);
                    }
                    if stream.write_all(&bytes).is_err() {
                        break;
                    }
                    let _ = stream.flush();
                }
                if keep_open_ms > 0 {
                    thread::sleep(Duration::from_millis(keep_open_ms));
                }
            }
        });
        (addr, handle)
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    /// Mock reader that injects `WouldBlock` timeouts between arbitrary byte chunks.
    struct ChunkedTimeoutReader {
        chunks: VecDeque<Result<Vec<u8>, io::ErrorKind>>,
        cur: Vec<u8>,
        pos: usize,
    }

    impl ChunkedTimeoutReader {
        fn new(chunks: Vec<Result<Vec<u8>, io::ErrorKind>>) -> Self {
            Self {
                chunks: chunks.into(),
                cur: Vec::new(),
                pos: 0,
            }
        }
    }

    impl Read for ChunkedTimeoutReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let avail = self.fill_buf()?;
            let n = avail.len().min(buf.len());
            buf[..n].copy_from_slice(&avail[..n]);
            self.consume(n);
            Ok(n)
        }
    }

    impl BufRead for ChunkedTimeoutReader {
        fn fill_buf(&mut self) -> io::Result<&[u8]> {
            if self.pos >= self.cur.len() {
                match self.chunks.pop_front() {
                    Some(Ok(next)) => {
                        self.cur = next;
                        self.pos = 0;
                    }
                    Some(Err(kind)) => {
                        return Err(io::Error::new(kind, "injected timeout"));
                    }
                    None => {
                        return Ok(&[]);
                    }
                }
            }
            Ok(&self.cur[self.pos..])
        }

        fn consume(&mut self, amt: usize) {
            self.pos = (self.pos + amt).min(self.cur.len());
        }
    }

    #[test]
    fn sha256_matches_fips_180_4_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }

    #[test]
    fn uds_permission_validator_enforces_strict_0600_non_symlink_socket_same_uid() {
        let valid = UnixSocketMetadata {
            is_symlink: false,
            is_socket: true,
            mode: 0o140600,
            uid: 1000,
        };
        assert!(validate_unix_socket_metadata(&valid, 1000).is_ok());

        for bad_mode in [0o140644, 0o140660, 0o140604, 0o140666, 0o140700, 0o140400] {
            let m = UnixSocketMetadata {
                mode: bad_mode,
                ..valid
            };
            assert!(
                validate_unix_socket_metadata(&m, 1000).is_err(),
                "mode 0{:o} must be rejected",
                bad_mode & 0o777
            );
        }

        assert!(validate_unix_socket_metadata(
            &UnixSocketMetadata {
                is_symlink: true,
                ..valid
            },
            1000
        )
        .is_err());

        assert!(validate_unix_socket_metadata(
            &UnixSocketMetadata {
                is_socket: false,
                ..valid
            },
            1000
        )
        .is_err());

        assert!(validate_unix_socket_metadata(&valid, 1001).is_err());
    }

    #[test]
    fn tcp_validator_accepts_loopback_and_rejects_remote_or_zero_port() {
        assert!(validate_local_tcp_addr("127.0.0.1:19500").is_ok());
        assert!(validate_local_tcp_addr("[::1]:19500").is_ok());
        assert!(validate_local_tcp_addr("localhost:19500").is_ok());

        for bad in [
            "",
            "127.0.0.1:0",
            "[::1]:0",
            "localhost:0",
            "0.0.0.0:19500",
            "[::]:19500",
            "8.8.8.8:9000",
            "192.168.1.10:19500",
            "mainnet-ws1.bulk.trade:443",
            "example.com:9000",
            "127.0.0.1",
        ] {
            assert!(
                validate_local_tcp_addr(bad).is_err(),
                "endpoint '{bad}' MUST be rejected"
            );
        }
    }

    #[test]
    fn bounded_line_reader_preserves_partial_and_oversized_state_across_timeouts_and_rejects_unterminated_eof()
    {
        let mut reader = ChunkedTimeoutReader::new(vec![
            Ok(b"{\"part\":".to_vec()),
            Err(io::ErrorKind::WouldBlock),
            Ok(b"1}\n".to_vec()),
            // Oversized line split across two WouldBlock timeouts
            Ok(vec![b'X'; 100]),
            Err(io::ErrorKind::TimedOut),
            Ok(vec![b'Y'; 100]),
            Err(io::ErrorKind::WouldBlock),
            Ok(b"ZZ\n{\"after\":2}\n{\"unterminated\":3}".to_vec()),
        ]);
        let mut framer = BoundedLineReader::new(128);

        assert_eq!(
            framer.read_next(&mut reader).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert!(framer.has_pending_frame());
        assert_eq!(
            framer.read_next(&mut reader).unwrap(),
            BoundedLineRead::Line(b"{\"part\":1}".to_vec())
        );
        assert!(!framer.has_pending_frame());

        assert_eq!(
            framer.read_next(&mut reader).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(
            framer.read_next(&mut reader).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert!(framer.draining_oversized);
        assert_eq!(
            framer.read_next(&mut reader).unwrap(),
            BoundedLineRead::Oversized { bytes_seen: 203 }
        );
        assert_eq!(
            framer.read_next(&mut reader).unwrap(),
            BoundedLineRead::Line(b"{\"after\":2}".to_vec())
        );
        assert_eq!(
            framer.read_next(&mut reader).unwrap(),
            BoundedLineRead::UnterminatedFrameAtEof {
                bytes_seen: 18,
                was_oversized: false
            }
        );
        assert_eq!(framer.read_next(&mut reader).unwrap(), BoundedLineRead::Eof);
    }
}

//! This module never opens a transport or reopens a verified input.
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};
use trading_core::{
    model::{CoreEvent, Venue},
    replay::ReplayLoadSummary,
    shadow::{EngineStreamSummary, ShadowRunner, ShadowStreamItem},
    shadow_feed::{
        load_and_verify_recorded_market_stream_from_bytes, load_bound_market_stream_from_bytes,
        ComparisonAdmissionPolicy, ProtocolMode, SequenceMode,
    },
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Default)]
pub(super) struct RecordingOptions {
    pub(super) manifest: Option<PathBuf>,
    source: Option<String>,
    targets: BTreeSet<(Venue, String)>,
    window: Option<i64>,
    expected_stream_sha256: Option<String>,
    expected_manifest_sha256: Option<String>,
}

impl RecordingOptions {
    pub(super) fn parse(&mut self, flag: &str, value: &str) -> Result<()> {
        match flag {
            "--manifest" if self.manifest.is_none() => self.manifest = Some(value.into()),
            "--source-kind"
                if self.source.is_none() && matches!(value, "unix_socket" | "local_tcp") =>
            {
                self.source = Some(value.into())
            }
            "--min-window-ms" if self.window.is_none() => self.window = Some(value.parse()?),
            "--expected-stream-sha256"
                if self.expected_stream_sha256.is_none() && !value.trim().is_empty() =>
            {
                self.expected_stream_sha256 = Some(value.trim().to_string())
            }
            "--expected-manifest-sha256"
                if self.expected_manifest_sha256.is_none() && !value.trim().is_empty() =>
            {
                self.expected_manifest_sha256 = Some(value.trim().to_string())
            }
            "--target" => {
                let (venue, symbol) = value.split_once('=').ok_or("expected venue=symbol")?;
                let venue = Venue::from_str_opt(venue).ok_or("unknown target venue")?;
                if symbol.trim().is_empty() || !self.targets.insert((venue, symbol.into())) {
                    return Err("invalid or duplicate target".into());
                }
            }
            _ => return Err(format!("invalid or duplicate {flag}").into()),
        }
        Ok(())
    }

    pub(super) fn validate(&self, drill: bool) -> Result<()> {
        if self.manifest.is_some() {
            if drill || self.targets.is_empty() || !matches!(self.window,Some(w) if w>0) {
                return Err(
                    "--manifest requires --stream, --target and positive --min-window-ms".into(),
                );
            }
            if self.expected_stream_sha256.is_some() != self.expected_manifest_sha256.is_some() {
                return Err(
                    "--expected-stream-sha256 and --expected-manifest-sha256 must be provided together"
                        .into(),
                );
            }
        } else if !self.targets.is_empty()
            || self.window.is_some()
            || self.source.is_some()
            || self.expected_stream_sha256.is_some()
            || self.expected_manifest_sha256.is_some()
        {
            return Err("recording options require --manifest".into());
        }
        Ok(())
    }

    pub(super) fn load(
        &self,
        bytes: &[u8],
        manifest: &[u8],
        stale: i64,
    ) -> Result<(Vec<ShadowStreamItem>, ReplayLoadSummary)> {
        let policy = ComparisonAdmissionPolicy {
            required_venues: self.targets.iter().map(|(v, _)| *v).collect(),
            required_symbols: self.targets.iter().map(|(_, s)| s.clone()).collect(),
            min_window_span_ms: self.window,
            max_live_inter_event_gap_ms: Some(stale),
            allowed_source_kinds: vec![self.source.as_deref().unwrap_or("unix_socket").into()],
            ..Default::default()
        };
        // Recorder's single pass recomputes the audit, verifies the manifest and calls
        // require_complete_for_comparison. When trusted capture digests are supplied, bind them
        // directly against the exact immutable stream & manifest bytes via `load_bound_market_stream_from_bytes`.
        let input = match (
            self.expected_stream_sha256.as_deref(),
            self.expected_manifest_sha256.as_deref(),
        ) {
            (Some(exp_s), Some(exp_m)) => {
                load_bound_market_stream_from_bytes(bytes, manifest, exp_s, exp_m, &policy)?
            }
            _ => load_and_verify_recorded_market_stream_from_bytes(bytes, manifest, &policy)?,
        };
        let m = &input.manifest;
        let wm = &m.boundary_watermarks;
        if m.protocol_mode != ProtocolMode::AttestedV2
            || m.sequence_mode != SequenceMode::GatewayGlobalContiguous
            || !wm.snapshot_begin_seen
            || !wm.snapshot_end_seen
            || !wm.stream_end_seen
            || !m.incompleteness_reasons.is_empty()
            || m.source_endpoint.trim().is_empty()
        {
            return Err("unsupported recording mode, source or boundary".into());
        }
        let mut venues = BTreeSet::new();
        let mut symbols = BTreeSet::new();
        let mut last_book = BTreeMap::new();
        let mut counts = ReplayLoadSummary::default();
        for e in &input.events {
            let (v, s) = match e {
                CoreEvent::Book(b) => {
                    counts.book_events += 1;
                    let key = (b.venue, b.symbol.clone());
                    let last = last_book
                        .insert(key, b.recv_ms)
                        .unwrap_or(input.first_event_ts_ms);
                    if b.recv_ms.saturating_sub(last) > stale
                        && self.targets.contains(&(b.venue, b.symbol.clone()))
                    {
                        return Err("stale target book coverage".into());
                    }
                    (b.venue, Some(&b.symbol))
                }
                CoreEvent::Funding(f) => {
                    counts.funding_events += 1;
                    (f.venue, Some(&f.symbol))
                }
                CoreEvent::SymbolFeedDisconnected { venue, symbol, .. } => {
                    counts.status_events += 1;
                    (*venue, Some(symbol))
                }
                CoreEvent::VenueFeedDisconnected { venue, .. }
                | CoreEvent::VenueFeedReconnected { venue, .. } => {
                    counts.status_events += 1;
                    (*venue, None)
                }
                _ => return Err("non-market event in recorder stream".into()),
            };
            venues.insert(v.to_string());
            if let Some(symbol) = s {
                symbols.insert(symbol.clone());
            }
        }
        if venues.into_iter().collect::<Vec<_>>() != m.venues_seen
            || symbols.into_iter().collect::<Vec<_>>() != m.symbols_seen
            || self.targets.iter().any(|k| !last_book.contains_key(k))
        {
            return Err("recording venue/symbol coverage mismatch".into());
        }
        Ok((
            input
                .events
                .into_iter()
                .map(ShadowStreamItem::Event)
                .collect(),
            counts,
        ))
    }

    pub(super) fn check_end(&self, runner: &ShadowRunner, end: i64) -> Result<()> {
        for (v, s) in &self.targets {
            runner
                .engine()
                .market
                .check_book_usable(*v, s, end)
                .map_err(|e| format!("unusable target book {v}:{s}: {e:?}"))?;
        }
        Ok(())
    }

    pub(super) fn check_accounts(
        &self,
        accounts: &BTreeMap<Venue, String>,
        legacy: &EngineStreamSummary,
        new: &mut EngineStreamSummary,
    ) -> Result<()> {
        let mut expected = legacy.venue_account_identities.clone();
        expected.sort();
        let actual: Vec<_> = accounts.iter().map(|(v, id)| (*v, id.clone())).collect();
        if actual != expected || self.targets.iter().any(|(v, _)| !accounts.contains_key(v)) {
            new.unobservable_fields
                .push("missing_or_mismatched_venue_accounts".into());
        } else {
            new.venue_account_identities = actual;
        }
        Ok(())
    }
}

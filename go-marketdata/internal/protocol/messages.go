package protocol

import "encoding/json"

// QfexBboEvent represents a normalized QFEX L2 snapshot/BBO update published over UDS.
type QfexBboEvent struct {
	Type        string      `json:"type"`
	Symbol      string      `json:"symbol"`
	BestBid     string      `json:"best_bid"`
	BestBidQty  string      `json:"best_bid_qty"`
	BestAsk     string      `json:"best_ask"`
	BestAskQty  string      `json:"best_ask_qty"`
	Mid         string      `json:"mid"`
	SpreadBps   string      `json:"spread_bps"`
	Bids        [][2]string `json:"bids,omitempty"`
	Asks        [][2]string `json:"asks,omitempty"`
	DepthLevels int         `json:"depth_levels"`
	RecvMs      uint64      `json:"recv_ms"`
	Seq         uint64      `json:"seq"`
}

// LighterBookEvent represents a normalized Lighter fast-anchor L2 BBO & return signal.
type LighterBookEvent struct {
	Type        string  `json:"type"`
	Symbol      string  `json:"symbol"`
	MarketID    uint64  `json:"market_id"`
	BestBid     string  `json:"best_bid"`
	BestBidQty  string  `json:"best_bid_qty"`
	BestAsk     string  `json:"best_ask"`
	BestAskQty  string  `json:"best_ask_qty"`
	Mid         string  `json:"mid"`
	SpreadBps   string  `json:"spread_bps"`
	Ret50msBps  *string `json:"ret_50ms_bps"`
	Ret150msBps *string `json:"ret_150ms_bps"`
	Ret500msBps *string `json:"ret_500ms_bps"`
	Nonce       *int64  `json:"nonce,omitempty"`
	RecvMs      uint64  `json:"recv_ms"`
	WsRecvMs    uint64  `json:"ws_recv_ms"`
	Seq         uint64  `json:"seq"`
}

// FeedStatusEvent communicates connection health, heartbeats, and book invalidations.
type FeedStatusEvent struct {
	Type      string `json:"type"`
	Venue     string `json:"venue"`
	Connected bool   `json:"connected"`
	WsRecvMs  uint64 `json:"ws_recv_ms"`
	Symbol    string `json:"symbol,omitempty"`
	Reason    string `json:"reason"`
	Seq       uint64 `json:"seq,omitempty"`
}

// AttestedV2Envelope wraps every wire frame in attested v2 mode with serialized contiguous
// stream_seq, publisher_instance_id, snapshot boundaries, and explicit per-subscriber drop counts.
// Field names strictly match Rust trading_core::shadow_feed::AttestedV2Envelope.
type AttestedV2Envelope struct {
	ProtocolVersion      uint32          `json:"protocol_version"`
	PublisherInstanceID  string          `json:"publisher_instance_id"`
	StreamSeq            uint64          `json:"stream_seq"`
	Phase                string          `json:"phase"`
	PublisherDropCount   uint64          `json:"publisher_drop_count"`
	EmitTsMs             int64           `json:"emit_ts_ms"`
	SnapshotWatermarkSeq *uint64         `json:"snapshot_watermark_seq,omitempty"`
	Payload              json.RawMessage `json:"payload,omitempty"`
}

const (
	AttestedProtocolVersion uint32 = 2

	PhaseSnapshotBegin = "snapshot_begin"
	PhaseSnapshotItem  = "snapshot_item"
	PhaseSnapshotEnd   = "snapshot_end"
	PhaseDelta         = "delta"
	PhaseHeartbeat     = "heartbeat"
	PhaseStreamEnd     = "stream_end"
)

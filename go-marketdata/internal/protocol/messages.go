package protocol

// QfexBboEvent represents a legacy normalized QFEX L2 snapshot/BBO update published over UDS.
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

// LighterBookEvent represents a legacy normalized Lighter fast-anchor L2 BBO & return signal.
type LighterBookEvent struct {
	Type        string      `json:"type"`
	Symbol      string      `json:"symbol"`
	MarketID    uint64      `json:"market_id"`
	BestBid     string      `json:"best_bid"`
	BestBidQty  string      `json:"best_bid_qty"`
	BestAsk     string      `json:"best_ask"`
	BestAskQty  string      `json:"best_ask_qty"`
	Mid         string      `json:"mid"`
	SpreadBps   string      `json:"spread_bps"`
	Bids        [][2]string `json:"bids,omitempty"`
	Asks        [][2]string `json:"asks,omitempty"`
	DepthLevels int         `json:"depth_levels,omitempty"`
	Ret50msBps  *string     `json:"ret_50ms_bps"`
	Ret150msBps *string     `json:"ret_150ms_bps"`
	Ret500msBps *string     `json:"ret_500ms_bps"`
	Nonce       *int64      `json:"nonce,omitempty"`
	RecvMs      uint64      `json:"recv_ms"`
	WsRecvMs    uint64      `json:"ws_recv_ms"`
	Seq         uint64      `json:"seq"`
}

// BookUpdateEvent is the unified multi-venue L2 multi-level order book & BBO event.
type BookUpdateEvent struct {
	Type          string      `json:"type"`
	Venue         string      `json:"venue"`
	Symbol        string      `json:"symbol"`
	VenueSymbol   string      `json:"venue_symbol,omitempty"`
	MarketID      *uint64     `json:"market_id,omitempty"`
	BestBid       string      `json:"best_bid"`
	BestBidQty    string      `json:"best_bid_qty"`
	BestAsk       string      `json:"best_ask"`
	BestAskQty    string      `json:"best_ask_qty"`
	Mid           string      `json:"mid"`
	SpreadBps     string      `json:"spread_bps"`
	Bids          [][2]string `json:"bids,omitempty"`
	Asks          [][2]string `json:"asks,omitempty"`
	DepthLevels   int         `json:"depth_levels"`
	Ret50msBps    *string     `json:"ret_50ms_bps,omitempty"`
	Ret150msBps   *string     `json:"ret_150ms_bps,omitempty"`
	Ret500msBps   *string     `json:"ret_500ms_bps,omitempty"`
	Sequence      *int64      `json:"sequence,omitempty"`
	ExchangeTsMs  *uint64     `json:"exchange_ts_ms,omitempty"`
	DeliveryLagMs *uint64     `json:"delivery_lag_ms,omitempty"`
	RecvMs        uint64      `json:"recv_ms"`
	Seq           uint64      `json:"seq"`
}

// MarketStatsEvent carries normalized funding rate, mark price, oracle/index price, and OI.
type MarketStatsEvent struct {
	Type                string  `json:"type"`
	Venue               string  `json:"venue"`
	Symbol              string  `json:"symbol"`
	VenueSymbol         string  `json:"venue_symbol,omitempty"`
	MarketID            *uint64 `json:"market_id,omitempty"`
	MarkPrice           string  `json:"mark_price,omitempty"`
	OraclePrice         string  `json:"oracle_price,omitempty"`
	IndexPrice          string  `json:"index_price,omitempty"`
	FundingRate         string  `json:"funding_rate,omitempty"`
	FundingIntervalSecs uint64  `json:"funding_interval_secs,omitempty"`
	FundingHourlyBps    *string `json:"funding_hourly_bps,omitempty"`
	NextFundingMs       *uint64 `json:"next_funding_ms,omitempty"`
	OpenInterest        string  `json:"open_interest,omitempty"`
	ExchangeTsMs        *uint64 `json:"exchange_ts_ms,omitempty"`
	RecvMs              uint64  `json:"recv_ms"`
	Seq                 uint64  `json:"seq"`
}

// VenueGuardEvent communicates exchange trading-session, halt, and price-bound guard states.
type VenueGuardEvent struct {
	Type           string  `json:"type"`
	Venue          string  `json:"venue"`
	Symbol         string  `json:"symbol"`
	VenueSymbol    string  `json:"venue_symbol,omitempty"`
	MarketID       *uint64 `json:"market_id,omitempty"`
	StatusOnline   bool    `json:"status_online"`
	IsHalted       bool    `json:"is_halted"`
	IsOutsideRTH   bool    `json:"is_outside_rth"`
	UpperExpansion bool    `json:"upper_expansion"`
	LowerExpansion bool    `json:"lower_expansion"`
	UpperBound     string  `json:"upper_bound,omitempty"`
	LowerBound     string  `json:"lower_bound,omitempty"`
	MarkPrice      string  `json:"mark_price,omitempty"`
	Reason         string  `json:"reason"`
	RecvMs         uint64  `json:"recv_ms"`
	Seq            uint64  `json:"seq"`
}

// FeedStatusEvent communicates connection health, heartbeats, and book invalidations.
type FeedStatusEvent struct {
	Type      string `json:"type"`
	Venue     string `json:"venue"`
	Connected bool   `json:"connected"`
	WsRecvMs  uint64 `json:"ws_recv_ms"`
	Symbol    string `json:"symbol,omitempty"`
	Reason    string `json:"reason"`
}

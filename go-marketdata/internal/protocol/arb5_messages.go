package protocol

const (
	TypeArb5Book    = "arb5_book"
	TypeArb5Funding = "arb5_funding"
	TypeFeedStatus  = "feed_status"

	VenueBulk      = "bulk"
	VenueArcus     = "arcus"
	VenueLighter   = "lighter"
	VenueEntropyHL = "entropy_hl"
	VenueRisex     = "risex"
	VenueOndo      = "ondo"

	CategoryCrypto  = "crypto"
	CategoryRWA     = "rwa"
	CategoryUnknown = "unknown"
)

// AllArb5Venues lists the exchanges supported by the multi-exchange funding arbitrage gateway.
var AllArb5Venues = []string{
	VenueBulk,
	VenueArcus,
	VenueLighter,
	VenueEntropyHL,
	VenueRisex,
	VenueOndo,
}

// Arb5BookEvent is a normalized top-N L2 orderbook snapshot for any of the 5 venues.
type Arb5BookEvent struct {
	Type      string       `json:"type"`
	Venue     string       `json:"venue"`
	Symbol    string       `json:"symbol"`
	RawSymbol string       `json:"raw_symbol"`
	MarketID  string       `json:"market_id,omitempty"`
	Bids      [][2]float64 `json:"bids"`
	Asks      [][2]float64 `json:"asks"`
	Mid       float64      `json:"mid"`
	SpreadBps float64      `json:"spread_bps"`
	RecvMs    int64        `json:"recv_ms"`
	Seq       uint64       `json:"seq"`
}

// Arb5FundingEvent is a normalized 1-hour funding rate & contract spec update.
type Arb5FundingEvent struct {
	Type             string  `json:"type"`
	Venue            string  `json:"venue"`
	Symbol           string  `json:"symbol"`
	RawSymbol        string  `json:"raw_symbol"`
	MarketID         string  `json:"market_id,omitempty"`
	Category         string  `json:"category"`
	Rate1hDec        float64 `json:"rate_1h_dec"`
	MarkPx           float64 `json:"mark_px"`
	IndexPx          float64 `json:"index_px"`
	FundingIntervalH float64 `json:"funding_interval_h"`
	NextFundingMs    int64   `json:"next_funding_ms,omitempty"`
	TickSize         float64 `json:"tick_size,omitempty"`
	StepSize         float64 `json:"step_size,omitempty"`
	MinQty           float64 `json:"min_qty,omitempty"`
	MinNotional      float64 `json:"min_notional,omitempty"`
	GrowthMode       bool    `json:"growth_mode,omitempty"`
	RecvMs           int64   `json:"recv_ms"`
	Seq              uint64  `json:"seq"`
}

// Arb5MarketSpec holds exchange-native metadata discovered via REST.
type Arb5MarketSpec struct {
	Venue            string
	Symbol           string
	RawSymbol        string
	MarketID         string
	Category         string
	TickSize         float64
	StepSize         float64
	MinQty           float64
	MinNotional      float64
	FundingIntervalH float64
	GrowthMode       bool
}

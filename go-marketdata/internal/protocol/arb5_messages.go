package protocol

import "math"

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

// Arb5BookEvent is a normalized top-N L2 orderbook snapshot for any of the supported venues.
type Arb5BookEvent struct {
	Type         string       `json:"type"`
	Venue        string       `json:"venue"`
	Symbol       string       `json:"symbol"`
	RawSymbol    string       `json:"raw_symbol"`
	MarketID     string       `json:"market_id,omitempty"`
	Bids         [][2]float64 `json:"bids"`
	Asks         [][2]float64 `json:"asks"`
	Mid          float64      `json:"mid"`
	SpreadBps    float64      `json:"spread_bps"`
	ExchangeTsMs int64        `json:"exchange_ts_ms,omitempty"`
	RecvMs       int64        `json:"recv_ms"`
	Seq          uint64       `json:"seq"`
}

// Arb5FundingEvent is a normalized 1-hour funding rate & contract spec update.
type Arb5FundingEvent struct {
	Type               string  `json:"type"`
	Venue              string  `json:"venue"`
	Symbol             string  `json:"symbol"`
	RawSymbol          string  `json:"raw_symbol"`
	MarketID           string  `json:"market_id,omitempty"`
	Category           string  `json:"category"`
	ContractMultiplier float64 `json:"contract_multiplier,omitempty"`
	Rate1hDec          float64 `json:"rate_1h_dec"`
	MarkPx             float64 `json:"mark_px"`
	IndexPx            float64 `json:"index_px"`
	FundingIntervalH   float64 `json:"funding_interval_h"`
	FundingIntervalSec int64   `json:"funding_interval_sec,omitempty"`
	NextFundingMs      int64   `json:"next_funding_ms,omitempty"`
	TickSize           float64 `json:"tick_size,omitempty"`
	StepSize           float64 `json:"step_size,omitempty"`
	PriceDecimals      int     `json:"price_decimals,omitempty"`
	QtyDecimals        int     `json:"qty_decimals,omitempty"`
	MinQty             float64 `json:"min_qty,omitempty"`
	MinNotional        float64 `json:"min_notional,omitempty"`
	GrowthMode         bool    `json:"growth_mode,omitempty"`
	ExchangeTsMs       int64   `json:"exchange_ts_ms,omitempty"`
	RecvMs             int64   `json:"recv_ms"`
	Seq                uint64  `json:"seq"`
}

// Arb5MarketSpec holds exchange-native metadata discovered via REST.
type Arb5MarketSpec struct {
	Venue              string
	Symbol             string
	RawSymbol          string
	MarketID           string
	Category           string
	ContractMultiplier float64
	TickSize           float64
	StepSize           float64
	PriceDecimals      int
	QtyDecimals        int
	MinQty             float64
	MinNotional        float64
	FundingIntervalH   float64
	FundingIntervalSec int64
	GrowthMode         bool
}

// NormalizeExchangeTsMs converts Unix timestamps arriving in seconds, milliseconds,
// microseconds, or nanoseconds into Unix milliseconds (returns 0 for non-positive or invalid values).
func NormalizeExchangeTsMs(raw int64) int64 {
	switch {
	case raw >= 1_000_000_000_000_000_000:
		return raw / 1_000_000
	case raw >= 1_000_000_000_000_000:
		return raw / 1_000
	case raw >= 1_000_000_000_000:
		return raw
	case raw >= 1_000_000_000:
		return raw * 1_000
	default:
		return 0
	}
}

// DecimalsFromIncrement infers decimal precision from a positive tick_size or step_size (0..8).
func DecimalsFromIncrement(inc float64) int {
	if math.IsNaN(inc) || math.IsInf(inc, 0) || inc <= 0 {
		return 0
	}
	scaled := inc
	for d := 0; d <= 8; d++ {
		if math.Abs(scaled-math.Round(scaled)) < 1e-9 {
			return d
		}
		scaled *= 10.0
	}
	return 8
}

// NextFundingBoundaryMs computes the next UTC funding settlement boundary in Unix ms
// given a reference timestamp and settlement cadence in seconds.
func NextFundingBoundaryMs(nowMs, intervalSec int64) int64 {
	if nowMs <= 0 || intervalSec <= 0 {
		return 0
	}
	intervalMs := intervalSec * 1_000
	return ((nowMs / intervalMs) + 1) * intervalMs
}

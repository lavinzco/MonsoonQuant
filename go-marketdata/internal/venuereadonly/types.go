// Package venuereadonly implements read-only real-protocol HTTP & WebSocket adapters
// for the four enabled ARB5 venues (Bulk, Lighter, EntropyHl, Ondo).
//
// Architectural boundary (monsoonquant-hft-playbook):
//   - Owns venue connectivity, authentication/signing, read-only REST snapshots,
//     order status queries, paginated fill history, private WS streams, reconnect
//     REST backfill, and normalized AccountCapture emission for accountstream.
//   - Strictly read-only: NO order placement, NO order cancellation, NO strategy
//     signals, NO risk limits, and NO implicit reading of .env or production env vars.
package venuereadonly

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// FixedScale matches trading-core::fixed::SCALE (10^8).
	FixedScale int64 = 100_000_000

	VenueBulk      = "bulk"
	VenueLighter   = "lighter"
	VenueEntropyHL = "entropy_hl"
	VenueOndo      = "ondo"

	// DefaultMaxFillPages caps pagination loops to prevent unbounded requests.
	DefaultMaxFillPages = 32
	// DefaultFillLimit is the default per-page limit for fill history queries.
	DefaultFillLimit = 100
	// MaxResponseBytes caps any single HTTP/WS response payload (4 MiB).
	MaxResponseBytes = 4 << 20
)

var (
	ErrMainnetForbidden = errors.New("mainnet/non-loopback endpoint forbidden in readonly safe mode")
	ErrAuthFailed       = errors.New("venue authentication failed")
	ErrRateLimited      = errors.New("venue rate limited")
	ErrUpstreamHTTP     = errors.New("venue upstream http error")
	ErrMalformedPayload = errors.New("malformed venue payload")
	ErrCrossAccount     = errors.New("cross-account payload mismatch")
	ErrCursorLoop       = errors.New("fill pagination cursor loop detected")
	ErrPaginationBroken = errors.New("fill pagination truncated or broken")
	ErrNonCanonicalID   = errors.New("non-canonical or duplicate order/fill identifier")
	ErrLighterNonFill   = errors.New("lighter sendTx/cid or missing quote cannot prove fill")
)

// EndpointPolicy enforces loopback-only connections by default (AllowMainnet=false).
type EndpointPolicy struct {
	AllowMainnet bool
}

// ValidateURL ensures that unless AllowMainnet is explicitly enabled, only loopback
// hosts (127.0.0.1, ::1, localhost) are reachable.
func (p EndpointPolicy) ValidateURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return fmt.Errorf("%w: invalid url %q", ErrMalformedPayload, raw)
	}
	switch u.Scheme {
	case "http", "https", "ws", "wss":
	default:
		return fmt.Errorf("%w: unsupported scheme %q", ErrMalformedPayload, u.Scheme)
	}
	if p.AllowMainnet {
		return nil
	}
	host := u.Hostname()
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("%w: host=%q", ErrMainnetForbidden, host)
}

// RateLimitError carries parsed Retry-After backoff metadata for HTTP 429 responses.
type RateLimitError struct {
	Venue        string
	RetryAfterMs int64
	Body         string
}

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("%s: venue=%s retry_after_ms=%d body=%s", ErrRateLimited, e.Venue, e.RetryAfterMs, e.Body)
}

func (e *RateLimitError) Unwrap() error { return ErrRateLimited }

// HTTPError wraps non-2xx venue HTTP failures with classification.
type HTTPError struct {
	Venue      string
	StatusCode int
	Body       string
	Cause      error
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("%s: venue=%s http=%d body=%s", e.Cause, e.Venue, e.StatusCode, e.Body)
}

func (e *HTTPError) Unwrap() error { return e.Cause }

// IsCanonicalID mirrors trading-core/src/cutover.rs::is_canonical_id.
func IsCanonicalID(s string) bool {
	if len(s) == 0 || len(s) > 256 || strings.TrimSpace(s) != s {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return false
		}
	}
	return true
}

// NormalizeSymbol mirrors trading-core/src/protocol_adapters.rs::normalize_symbol.
func NormalizeSymbol(raw string) string {
	s := strings.ToUpper(strings.TrimSpace(raw))
	if idx := strings.IndexByte(s, ':'); idx >= 0 {
		s = s[idx+1:]
	}
	s = strings.TrimSuffix(s, ".P")
	if idx := strings.IndexByte(s, '/'); idx >= 0 {
		s = s[:idx]
	}
	for _, suf := range []string{
		"-USDC-PERP", "-USDT-PERP", "-USD-PERP",
		"-PERP", "_PERP", "-USDC", "-USDT", "-USD",
		"PERP", "USDC", "USDT",
	} {
		if len(s) > len(suf) && strings.HasSuffix(s, suf) {
			s = s[:len(s)-len(suf)]
			break
		}
	}
	if len(s) > 3 && strings.HasSuffix(s, "USD") &&
		s != "EURUSD" && s != "GBPUSD" && s != "AUDUSD" && s != "NZDUSD" {
		s = s[:len(s)-3]
	}
	s = strings.TrimRight(s, "-_")
	switch s {
	case "XAU":
		return "GOLD"
	case "XAG":
		return "SILVER"
	case "WTI":
		return "CL"
	case "BRENTOIL":
		return "BRENT"
	case "SPACEX":
		return "SPCX"
	default:
		return s
	}
}

// NormalizeTimestampMs converts Unix timestamps in s / ms / us / ns into milliseconds.
func NormalizeTimestampMs(raw int64) int64 {
	switch {
	case raw >= 1_000_000_000 && raw <= 9_999_999_999:
		return raw * 1000
	case raw >= 1_000_000_000_000 && raw <= 9_999_999_999_999:
		return raw
	case raw >= 1_000_000_000_000_000 && raw <= 9_999_999_999_999_999:
		return raw / 1000
	case raw >= 1_000_000_000_000_000_000:
		return raw / 1_000_000
	default:
		return 0
	}
}

// ParseSignedFixed1e8 parses a decimal string or JSON number into signed 10^8 fixed-point
// integer units without floating-point precision drift. Rejects NaN, Inf, overflow, or junk.
func ParseSignedFixed1e8(raw any) (int64, error) {
	var s string
	switch v := raw.(type) {
	case string:
		s = strings.TrimSpace(v)
	case json.Number:
		s = strings.TrimSpace(v.String())
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, fmt.Errorf("%w: non-finite float", ErrMalformedPayload)
		}
		s = strconv.FormatFloat(v, 'f', -1, 64)
	case int64:
		if v > math.MaxInt64/FixedScale || v < math.MinInt64/FixedScale {
			return 0, fmt.Errorf("%w: fixed overflow %d", ErrMalformedPayload, v)
		}
		return v * FixedScale, nil
	case int:
		return ParseSignedFixed1e8(int64(v))
	default:
		return 0, fmt.Errorf("%w: unsupported numeric value %T", ErrMalformedPayload, raw)
	}
	return ParseDecimalString1e8(s)
}

// ParseDecimalString1e8 parses an exact base-10 decimal string (supporting optional sign and
// scientific notation e.g. "1e-5") into signed 10^8 fixed-point units, failing on overflow.
func ParseDecimalString1e8(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("%w: empty decimal string", ErrMalformedPayload)
	}
	low := strings.ToLower(s)
	if low == "nan" || low == "inf" || low == "+inf" || low == "-inf" || low == "infinity" {
		return 0, fmt.Errorf("%w: non-finite decimal %q", ErrMalformedPayload, s)
	}
	// Handle scientific notation safely via strconv.ParseFloat bounds check + decimal format.
	if strings.ContainsAny(s, "eE") {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, fmt.Errorf("%w: invalid scientific decimal %q", ErrMalformedPayload, s)
		}
		s = strconv.FormatFloat(f, 'f', 8, 64)
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if s == "" {
		return 0, fmt.Errorf("%w: sign-only decimal", ErrMalformedPayload)
	}
	intPart, fracPart, hasDot := strings.Cut(s, ".")
	if hasDot && strings.Contains(fracPart, ".") {
		return 0, fmt.Errorf("%w: multiple decimal points in %q", ErrMalformedPayload, s)
	}
	if intPart == "" && fracPart == "" {
		return 0, fmt.Errorf("%w: invalid decimal %q", ErrMalformedPayload, s)
	}
	var intVal uint64
	const maxPos uint64 = math.MaxInt64
	const maxNeg uint64 = uint64(math.MaxInt64) + 1
	limit := maxPos
	if neg {
		limit = maxNeg
	}
	for i := 0; i < len(intPart); i++ {
		c := intPart[i]
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("%w: invalid digit in %q", ErrMalformedPayload, s)
		}
		d := uint64(c - '0')
		if intVal > (limit-d)/10 {
			return 0, fmt.Errorf("%w: integer overflow in %q", ErrMalformedPayload, s)
		}
		intVal = intVal*10 + d
	}
	if intVal > limit/uint64(FixedScale) {
		return 0, fmt.Errorf("%w: scaled overflow in %q", ErrMalformedPayload, s)
	}
	scaled := intVal * uint64(FixedScale)

	var fracVal uint64
	digits := 0
	roundUp := false
	for i := 0; i < len(fracPart); i++ {
		c := fracPart[i]
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("%w: invalid fractional digit in %q", ErrMalformedPayload, s)
		}
		if digits < 8 {
			fracVal = fracVal*10 + uint64(c-'0')
			digits++
		} else if digits == 8 {
			if c >= '5' {
				roundUp = true
			}
			digits++
		}
	}
	for digits < 8 {
		fracVal *= 10
		digits++
	}
	if roundUp {
		fracVal++
	}
	if scaled > limit-fracVal {
		return 0, fmt.Errorf("%w: fixed1e8 overflow in %q", ErrMalformedPayload, s)
	}
	total := scaled + fracVal
	if neg {
		if total == maxNeg {
			return math.MinInt64, nil
		}
		return -int64(total), nil
	}
	return int64(total), nil
}

// ParseUnsignedFixed1e8 parses a non-negative 10^8 fixed-point value.
func ParseUnsignedFixed1e8(raw any) (int64, error) {
	v, err := ParseSignedFixed1e8(raw)
	if err != nil {
		return 0, err
	}
	if v < 0 {
		return 0, fmt.Errorf("%w: negative unsigned fixed value %d", ErrMalformedPayload, v)
	}
	return v, nil
}

// FeeStatus mirrors trading-core::model::FeeStatus JSON wire format:
//   - {"kind":"missing"}
//   - {"kind":"confirmed_zero"}
//   - {"kind":"reported","fee_raw":<int64>}
type FeeStatus struct {
	Kind   string `json:"kind"`
	FeeRaw *int64 `json:"fee_raw,omitempty"`
}

func FeeMissing() FeeStatus       { return FeeStatus{Kind: "missing"} }
func FeeConfirmedZero() FeeStatus { return FeeStatus{Kind: "confirmed_zero"} }
func FeeReported(raw int64) FeeStatus {
	if raw == 0 {
		return FeeConfirmedZero()
	}
	v := raw
	return FeeStatus{Kind: "reported", FeeRaw: &v}
}

// PositionTuple encodes as JSON [symbol, signed_qty_raw] matching Rust Vec<(String, SignedQty)>.
type PositionTuple struct {
	Symbol        string
	SignedQtyRaw  int64
	EntryPriceRaw *int64 // Preserved for reconciliation; nil when missing (never fabricated as 0!)
}

func (p PositionTuple) MarshalJSON() ([]byte, error) {
	return json.Marshal([]any{p.Symbol, p.SignedQtyRaw})
}

func (p *PositionTuple) UnmarshalJSON(data []byte) error {
	var arr [2]json.RawMessage
	if err := json.Unmarshal(data, &arr); err != nil {
		return err
	}
	if err := json.Unmarshal(arr[0], &p.Symbol); err != nil {
		return err
	}
	return json.Unmarshal(arr[1], &p.SignedQtyRaw)
}

// SnapshotOpenOrder matches trading-core::model::SnapshotOpenOrder.
type SnapshotOpenOrder struct {
	ExchangeOrderID string  `json:"exchange_order_id"`
	ClientOrderID   *string `json:"client_order_id"`
	Symbol          string  `json:"symbol"`
	Side            string  `json:"side"` // "buy" | "sell"
	RemainingQty    int64   `json:"remaining_qty"`
}

// AccountSnapshot matches trading-core::model::AccountSnapshot wire format,
// plus non-wire PositionEntries carrying optional EntryPriceRaw (nil when missing).
type AccountSnapshot struct {
	Venue              string              `json:"venue"`
	AccountID          *string             `json:"account_id"`
	Positions          []PositionTuple     `json:"positions"`
	OpenOrders         []SnapshotOpenOrder `json:"open_orders"`
	EquityUSD          *int64              `json:"equity_usd"`
	AvailableMarginUSD *int64              `json:"available_margin_usd"`
	TsMs               int64               `json:"ts_ms"`

	// PositionEntryPrices maps normalized symbol -> optional entry price (1e8 scale).
	// Not emitted into wire AccountSnapshot (which uses deny_unknown_fields in Rust),
	// available directly to Go/Rust reconciliation layers.
	PositionEntryPrices map[string]*int64 `json:"-"`
}

// OrderReport matches trading-core::model::OrderReport.
type OrderReport struct {
	Venue           string    `json:"venue"`
	ClientOrderID   string    `json:"client_order_id"`
	ExchangeOrderID *string   `json:"exchange_order_id"`
	Status          string    `json:"status"`
	CumFilledQty    int64     `json:"cum_filled_qty"`
	AvgFillPx       int64     `json:"avg_fill_px"`
	FeeStatus       FeeStatus `json:"fee_status"`
	TsMs            int64     `json:"ts_ms"`
	Reason          *string   `json:"reason"`
}

// FillRecord matches trading-core::model::FillRecord.
type FillRecord struct {
	Venue           string    `json:"venue"`
	FillID          string    `json:"fill_id"`
	ClientOrderID   *string   `json:"client_order_id"`
	ExchangeOrderID *string   `json:"exchange_order_id"`
	PairID          *string   `json:"pair_id"`
	Symbol          string    `json:"symbol"`
	Side            string    `json:"side"`
	Qty             int64     `json:"qty"`
	Price           int64     `json:"price"`
	FeeStatus       FeeStatus `json:"fee_status"`
	SettleTsMs      int64     `json:"settle_ts_ms"`
	BackfillTsMs    int64     `json:"backfill_ts_ms"`
}

// FillPage matches trading-core::model::FillPage.
type FillPage struct {
	HasMore          bool         `json:"has_more"`
	Fills            []FillRecord `json:"fills"`
	NextCursor       *string      `json:"next_cursor"`
	HasMissingFields bool         `json:"has_missing_fields"`
}

// HistoryPage matches trading-core::venue_bridge::History.
type HistoryPage struct {
	After *string  `json:"after"`
	Page  FillPage `json:"page"`
}

// FundingSettlement matches trading-core::model::FundingSettlement.
type FundingSettlement struct {
	Venue        string  `json:"venue"`
	SettlementID string  `json:"settlement_id"`
	PairID       *string `json:"pair_id"`
	Symbol       string  `json:"symbol"`
	AmountUSD    int64   `json:"amount_usd"`
	SettleTsMs   int64   `json:"settle_ts_ms"`
}

// AccountCapture matches trading-core::venue_bridge::AccountFrame and go-marketdata/internal/accountstream.
type AccountCapture struct {
	Snapshot AccountSnapshot     `json:"snapshot"`
	Reports  []OrderReport       `json:"reports"`
	Funding  []FundingSettlement `json:"funding"`
	Pages    []HistoryPage       `json:"pages"`
}

// OrderQuery identifies a single order for read-only lookup by CID and/or OID.
type OrderQuery struct {
	Symbol          string
	RawSymbol       string
	MarketID        string
	ClientOrderID   string
	ExchangeOrderID string
	ExpectedQty     int64 // optional 1e8 scale
}

// PaginatedFillsResult is the verified result of multi-page fill history collection.
type PaginatedFillsResult struct {
	Pages                 []HistoryPage
	Fills                 []FillRecord
	FinalCursor           string
	FillsVerifiedTsMs     int64
	IncludedSameMsFillIDs []string
	DuplicateFillsMerged  int
}

// PrivateEvent represents a normalized read-only private WS frame.
type PrivateEvent struct {
	Venue      string
	Kind       string // "snapshot" | "order" | "fill" | "position"
	Seq        uint64
	TsMs       int64
	Snapshot   *AccountSnapshot
	Order      *OrderReport
	Fill       *FillRecord
	RawAccount string
}

// VenueReadOnlyClient is the strict read-only protocol contract for all four enabled venues.
type VenueReadOnlyClient interface {
	Venue() string
	AccountID() string
	FetchAccountSnapshot(ctx context.Context) (*AccountSnapshot, error)
	QueryOrder(ctx context.Context, q OrderQuery) (*OrderReport, bool, error)
	FetchFillsPaginated(ctx context.Context, afterCursor *string, sinceMs int64, limit int, maxPages int) (*PaginatedFillsResult, error)
	StreamPrivate(ctx context.Context, onEvent func(PrivateEvent) error) error
}

// --- Shared HTTP / JSON / Deduplication helpers ---

func decodeJSONUseNumber(raw []byte, out any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("%w: %v", ErrMalformedPayload, err)
	}
	return nil
}

func readHTTPResponse(venue string, resp *http.Response) ([]byte, error) {
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUpstreamHTTP, err)
	}
	if len(body) > MaxResponseBytes {
		return nil, fmt.Errorf("%w: response exceeded %d bytes", ErrMalformedPayload, MaxResponseBytes)
	}
	sc := resp.StatusCode
	if sc == http.StatusUnauthorized || sc == http.StatusForbidden {
		return nil, &HTTPError{Venue: venue, StatusCode: sc, Body: string(body), Cause: ErrAuthFailed}
	}
	if sc == http.StatusTooManyRequests {
		retryMs := parseRetryAfterMs(resp.Header.Get("Retry-After"), body)
		return nil, &RateLimitError{Venue: venue, RetryAfterMs: retryMs, Body: string(body)}
	}
	if sc < 200 || sc >= 300 {
		return nil, &HTTPError{Venue: venue, StatusCode: sc, Body: string(body), Cause: ErrUpstreamHTTP}
	}
	return body, nil
}

func parseRetryAfterMs(header string, body []byte) int64 {
	if h := strings.TrimSpace(header); h != "" {
		if secs, err := strconv.ParseFloat(h, 64); err == nil && !math.IsNaN(secs) && !math.IsInf(secs, 0) && secs > 0 {
			return int64(math.Ceil(secs * 1000))
		}
	}
	var m map[string]any
	if decodeJSONUseNumber(body, &m) == nil {
		for _, k := range []string{"retryAfterMs", "retry_after_ms"} {
			if f, ok := anyToFloat(m[k]); ok && f > 0 {
				return int64(math.Ceil(f))
			}
		}
		for _, k := range []string{"retryAfter", "retry_after"} {
			if f, ok := anyToFloat(m[k]); ok && f > 0 {
				return int64(math.Ceil(f * 1000))
			}
		}
	}
	return 1000
}

func anyToFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case json.Number:
		f, err := t.Float64()
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case float64:
		return t, !math.IsNaN(t) && !math.IsInf(t, 0)
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(t), 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	default:
		return 0, false
	}
}

func scalarID(v any) (string, bool) {
	switch t := v.(type) {
	case nil:
		return "", false
	case string:
		if t == "" {
			return "", false
		}
		return t, true
	case json.Number:
		s := t.String()
		return s, s != ""
	case float64:
		if math.IsNaN(t) || math.IsInf(t, 0) {
			return "", false
		}
		return strconv.FormatInt(int64(t), 10), true
	case int64:
		return strconv.FormatInt(t, 10), true
	default:
		return "", false
	}
}

func strictCanonicalScalarID(v any) (string, error) {
	s, ok := scalarID(v)
	if !ok {
		return "", fmt.Errorf("%w: missing required id", ErrNonCanonicalID)
	}
	if !IsCanonicalID(s) {
		return "", fmt.Errorf("%w: non-canonical id %q", ErrNonCanonicalID, s)
	}
	return s, nil
}

func optionalCanonicalScalarID(v any) (*string, error) {
	if v == nil {
		return nil, nil
	}
	s, ok := scalarID(v)
	if !ok {
		return nil, fmt.Errorf("%w: malformed optional id", ErrNonCanonicalID)
	}
	if !IsCanonicalID(s) {
		return nil, fmt.Errorf("%w: non-canonical optional id %q", ErrNonCanonicalID, s)
	}
	return &s, nil
}

func parseInt64Any(v any) (int64, bool) {
	switch t := v.(type) {
	case json.Number:
		n, err := t.Int64()
		return n, err == nil
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(t), 10, 64)
		return n, err == nil
	case float64:
		if math.IsNaN(t) || math.IsInf(t, 0) {
			return 0, false
		}
		return int64(t), true
	case int64:
		return t, true
	default:
		return 0, false
	}
}

func validateOpenOrderUniqueness(orders []SnapshotOpenOrder) error {
	seenOID := make(map[string]string, len(orders))
	seenCID := make(map[string]string, len(orders))
	for _, o := range orders {
		if !IsCanonicalID(o.ExchangeOrderID) || strings.HasPrefix(o.ExchangeOrderID, "cid:") {
			return fmt.Errorf("%w: invalid open order exchange_order_id %q", ErrNonCanonicalID, o.ExchangeOrderID)
		}
		if !IsCanonicalID(o.Symbol) {
			return fmt.Errorf("%w: invalid open order symbol %q", ErrNonCanonicalID, o.Symbol)
		}
		if o.RemainingQty <= 0 {
			return fmt.Errorf("%w: non-positive remaining_qty for oid=%s", ErrMalformedPayload, o.ExchangeOrderID)
		}
		cidVal := ""
		if o.ClientOrderID != nil {
			if !IsCanonicalID(*o.ClientOrderID) {
				return fmt.Errorf("%w: invalid open order client_order_id %q", ErrNonCanonicalID, *o.ClientOrderID)
			}
			cidVal = *o.ClientOrderID
		}
		if prevCID, dup := seenOID[o.ExchangeOrderID]; dup {
			return fmt.Errorf("%w: duplicate open order exchange_order_id %q (prev_cid=%q cid=%q)", ErrNonCanonicalID, o.ExchangeOrderID, prevCID, cidVal)
		}
		seenOID[o.ExchangeOrderID] = cidVal
		if cidVal != "" {
			if prevOID, dup := seenCID[cidVal]; dup {
				return fmt.Errorf("%w: duplicate open order client_order_id %q (prev_oid=%q oid=%q)", ErrNonCanonicalID, cidVal, prevOID, o.ExchangeOrderID)
			}
			seenCID[cidVal] = o.ExchangeOrderID
		}
	}
	return nil
}

// mergeDedupFill merges a fill record into deduped output, upgrading Missing fees to known fees
// and failing closed if the same fill_id has contradictory symbol, side, qty, or price.
func mergeDedupFill(out *[]FillRecord, index map[string]int, f FillRecord) (bool, error) {
	if !IsCanonicalID(f.FillID) || !IsCanonicalID(f.Symbol) {
		return false, fmt.Errorf("%w: invalid fill_id=%q symbol=%q", ErrNonCanonicalID, f.FillID, f.Symbol)
	}
	if f.Qty <= 0 || f.Price <= 0 || f.SettleTsMs <= 0 {
		return false, fmt.Errorf("%w: invalid fill numeric/ts for fill_id=%s", ErrMalformedPayload, f.FillID)
	}
	if idx, exists := index[f.FillID]; exists {
		cur := &(*out)[idx]
		if cur.Symbol != f.Symbol || cur.Side != f.Side || cur.Qty != f.Qty || cur.Price != f.Price {
			return false, fmt.Errorf("%w: conflicting duplicate fill_id=%s", ErrMalformedPayload, f.FillID)
		}
		if cur.ExchangeOrderID == nil && f.ExchangeOrderID != nil {
			cur.ExchangeOrderID = f.ExchangeOrderID
		}
		if cur.ClientOrderID == nil && f.ClientOrderID != nil {
			cur.ClientOrderID = f.ClientOrderID
		}
		if cur.FeeStatus.Kind == "missing" && f.FeeStatus.Kind != "missing" {
			cur.FeeStatus = f.FeeStatus
		}
		return true, nil
	}
	index[f.FillID] = len(*out)
	*out = append(*out, f)
	return false, nil
}

// computeSameMsFillBoundary computes the exact set of fill IDs occurring at the watermark ts_ms.
func computeSameMsFillBoundary(fills []FillRecord, watermarkTsMs int64) []string {
	ids := make([]string, 0)
	for _, f := range fills {
		if f.SettleTsMs == watermarkTsMs {
			ids = append(ids, f.FillID)
		}
	}
	return ids
}

func nowMs(clock func() time.Time) int64 {
	if clock != nil {
		return clock().UnixMilli()
	}
	return time.Now().UnixMilli()
}

func strPtr(s string) *string {
	v := s
	return &v
}

func int64Ptr(v int64) *int64 {
	x := v
	return &x
}

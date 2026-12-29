package venuereadonly

import (
	"context"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// LighterReadOnlyConfig holds explicit read-only configuration for Lighter (`mainnet.zklighter.elliot.ai`).
type LighterReadOnlyConfig struct {
	RestURL          string
	WsURL            string
	AccountIndex     int64
	APIKeyIndex      int
	AccountIDLabel   string // Optional canonical label; defaults to strconv.FormatInt(AccountIndex, 10)
	TokenProvider    LighterTokenProvider
	TokenTTLSec      int64
	Policy           EndpointPolicy
	HTTPTimeout      time.Duration
	HeartbeatTimeout time.Duration
	Clock            func() time.Time
}

// LighterReadOnlyClient implements VenueReadOnlyClient for Lighter.
// Strictly preserves Lighter sendTx non-fill defense: `cid:` pseudo-OIDs and `submitted`
// status NEVER fabricate fills, and execution price must be derived from filled_quote_amount / filled_base_amount.
type LighterReadOnlyClient struct {
	cfg  LighterReadOnlyConfig
	http *http.Client
}

func NewLighterReadOnlyClient(cfg LighterReadOnlyConfig) (*LighterReadOnlyClient, error) {
	if err := cfg.Policy.ValidateURL(cfg.RestURL); err != nil {
		return nil, err
	}
	if cfg.WsURL != "" {
		if err := cfg.Policy.ValidateURL(cfg.WsURL); err != nil {
			return nil, err
		}
	}
	if cfg.AccountIndex < 0 || cfg.APIKeyIndex < 0 || cfg.TokenProvider == nil {
		return nil, fmt.Errorf("%w: lighter readonly client requires valid account_index, api_key_index, and token provider", ErrAuthFailed)
	}
	if cfg.AccountIDLabel == "" {
		cfg.AccountIDLabel = strconv.FormatInt(cfg.AccountIndex, 10)
	}
	if !IsCanonicalID(cfg.AccountIDLabel) {
		return nil, fmt.Errorf("%w: non-canonical lighter account_id", ErrNonCanonicalID)
	}
	if cfg.TokenTTLSec <= 0 {
		cfg.TokenTTLSec = 600
	}
	timeout := cfg.HTTPTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	if cfg.HeartbeatTimeout <= 0 {
		cfg.HeartbeatTimeout = 15 * time.Second
	}
	cfg.RestURL = strings.TrimRight(cfg.RestURL, "/")
	return &LighterReadOnlyClient{
		cfg:  cfg,
		http: &http.Client{Timeout: timeout},
	}, nil
}

func (c *LighterReadOnlyClient) Venue() string     { return VenueLighter }
func (c *LighterReadOnlyClient) AccountID() string { return c.cfg.AccountIDLabel }

func (c *LighterReadOnlyClient) authToken() (string, error) {
	nowSec := nowMs(c.cfg.Clock) / 1000
	return c.cfg.TokenProvider.CreateAuthToken(nowSec+c.cfg.TokenTTLSec, c.cfg.AccountIndex, c.cfg.APIKeyIndex)
}

func (c *LighterReadOnlyClient) getAuthed(ctx context.Context, path string, query url.Values, includeAuth bool) ([]byte, error) {
	var tok string
	if includeAuth {
		var err error
		tok, err = c.authToken()
		if err != nil {
			return nil, err
		}
		query.Set("auth", tok)
	}
	fullURL := c.cfg.RestURL + path + "?" + query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, err
	}
	if includeAuth {
		req.Header.Set("Authorization", tok)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: lighter GET %s: %v", ErrUpstreamHTTP, path, err)
	}
	return readHTTPResponse(VenueLighter, resp)
}

func (c *LighterReadOnlyClient) FetchAccountSnapshot(ctx context.Context) (*AccountSnapshot, error) {
	acctQ := url.Values{}
	acctQ.Set("by", "index")
	acctQ.Set("value", strconv.FormatInt(c.cfg.AccountIndex, 10))
	acctRaw, err := c.getAuthed(ctx, "/api/v1/account", acctQ, false)
	if err != nil {
		return nil, err
	}

	activeQ := url.Values{}
	activeQ.Set("account_index", strconv.FormatInt(c.cfg.AccountIndex, 10))
	activeRaw, err := c.getAuthed(ctx, "/api/v1/accountActiveOrders", activeQ, true)
	if err != nil {
		return nil, err
	}
	return ParseLighterAccountSnapshot(acctRaw, activeRaw, c.cfg.AccountIndex, c.cfg.AccountIDLabel, nowMs(c.cfg.Clock))
}

// ParseLighterAccountSnapshot parses `/api/v1/account` + `/api/v1/accountActiveOrders` into AccountSnapshot.
func ParseLighterAccountSnapshot(acctRaw, activeRaw []byte, expectedAccountIndex int64, accountLabel string, fallbackTs int64) (*AccountSnapshot, error) {
	var acctEnv map[string]any
	if err := decodeJSONUseNumber(acctRaw, &acctEnv); err != nil {
		return nil, err
	}
	accounts, ok := acctEnv["accounts"].([]any)
	if !ok || len(accounts) == 0 {
		return nil, fmt.Errorf("%w: lighter account snapshot missing accounts[0]", ErrMalformedPayload)
	}
	acct, ok := accounts[0].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: lighter accounts[0] not object", ErrMalformedPayload)
	}
	if idxRaw := firstPresent(acct, "account_index", "index"); idxRaw != nil {
		idx, ok := parseInt64Any(idxRaw)
		if !ok || idx != expectedAccountIndex {
			return nil, fmt.Errorf("%w: lighter account_index=%v expected=%d", ErrCrossAccount, idxRaw, expectedAccountIndex)
		}
	}

	equity, hasEq, err := firstFixedField(acct, nil, "total_asset_value", "collateral")
	if err != nil {
		return nil, err
	}
	avail, hasAvail, err := firstFixedField(acct, nil, "available_balance")
	if err != nil {
		return nil, err
	}
	if !hasAvail && hasEq {
		avail = equity
		hasAvail = true
	}

	posArr, ok := acct["positions"].([]any)
	if !ok {
		return nil, fmt.Errorf("%w: lighter account missing positions array", ErrMalformedPayload)
	}
	posMap := make(map[string]int64)
	entryPrices := make(map[string]*int64)
	for _, item := range posArr {
		p, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: lighter position not object", ErrMalformedPayload)
		}
		symRaw, ok := p["symbol"].(string)
		if !ok || strings.TrimSpace(symRaw) == "" {
			return nil, fmt.Errorf("%w: lighter position missing symbol", ErrMalformedPayload)
		}
		sym := NormalizeSymbol(symRaw)
		szRaw := p["position"]
		if szRaw == nil {
			return nil, fmt.Errorf("%w: lighter position missing position size for %s", ErrMalformedPayload, sym)
		}
		sz, err := ParseSignedFixed1e8(szRaw)
		if err != nil {
			return nil, err
		}
		if sz == 0 {
			continue
		}
		signVal, ok := parseInt64Any(p["sign"])
		if !ok || (signVal != 1 && signVal != -1) {
			return nil, fmt.Errorf("%w: lighter position invalid sign for %s", ErrMalformedPayload, sym)
		}
		if sz < 0 {
			sz = -sz
		}
		posMap[sym] += sz * signVal

		if epRaw := firstPresent(p, "avg_entry_price", "entry_price"); epRaw != nil {
			ep, err := ParseUnsignedFixed1e8(epRaw)
			if err != nil || ep <= 0 {
				return nil, fmt.Errorf("%w: lighter invalid avg_entry_price for %s", ErrMalformedPayload, sym)
			}
			entryPrices[sym] = int64Ptr(ep)
		} else {
			entryPrices[sym] = nil
		}
	}

	positions := make([]PositionTuple, 0, len(posMap))
	for sym, q := range posMap {
		if q != 0 {
			positions = append(positions, PositionTuple{
				Symbol:        sym,
				SignedQtyRaw:  q,
				EntryPriceRaw: entryPrices[sym],
			})
		}
	}
	sort.Slice(positions, func(i, j int) bool { return positions[i].Symbol < positions[j].Symbol })

	var activeEnv map[string]any
	if err := decodeJSONUseNumber(activeRaw, &activeEnv); err != nil {
		return nil, err
	}
	if idxRaw := firstPresent(activeEnv, "account_index"); idxRaw != nil {
		if idx, ok := parseInt64Any(idxRaw); !ok || idx != expectedAccountIndex {
			return nil, fmt.Errorf("%w: lighter activeOrders account_index=%v expected=%d", ErrCrossAccount, idxRaw, expectedAccountIndex)
		}
	}
	ordersArr, ok := activeEnv["orders"].([]any)
	if !ok {
		return nil, fmt.Errorf("%w: lighter activeOrders missing orders array", ErrMalformedPayload)
	}
	openOrders := make([]SnapshotOpenOrder, 0, len(ordersArr))
	for _, item := range ordersArr {
		o, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: lighter open order not object", ErrMalformedPayload)
		}
		oid, err := strictCanonicalScalarID(o["order_index"])
		if err != nil {
			return nil, err
		}
		if _, err := strconv.ParseUint(oid, 10, 64); err != nil {
			return nil, fmt.Errorf("%w: lighter order_index must be unsigned numeric, got %q", ErrNonCanonicalID, oid)
		}
		cid, err := optionalCanonicalScalarID(o["client_order_index"])
		if err != nil {
			return nil, err
		}
		symRaw := asString(firstPresent(o, "symbol", "market_symbol"))
		if symRaw == "" {
			return nil, fmt.Errorf("%w: lighter open order missing symbol", ErrMalformedPayload)
		}
		sym := NormalizeSymbol(symRaw)
		remRaw := firstPresent(o, "remaining_base_amount", "initial_base_amount", "size")
		if remRaw == nil {
			return nil, fmt.Errorf("%w: lighter open order missing remaining_base_amount", ErrMalformedPayload)
		}
		rem, err := ParseUnsignedFixed1e8(remRaw)
		if err != nil || rem <= 0 {
			return nil, fmt.Errorf("%w: lighter open order invalid remaining_base_amount", ErrMalformedPayload)
		}
		side := "buy"
		if isAsk, ok := o["is_ask"].(bool); ok {
			if isAsk {
				side = "sell"
			}
		} else if s := strings.ToLower(asString(o["side"])); s == "sell" || s == "ask" {
			side = "sell"
		}
		openOrders = append(openOrders, SnapshotOpenOrder{
			ExchangeOrderID: oid,
			ClientOrderID:   cid,
			Symbol:          sym,
			Side:            side,
			RemainingQty:    rem,
		})
	}
	if err := validateOpenOrderUniqueness(openOrders); err != nil {
		return nil, err
	}

	tsMs := fallbackTs
	if rawTs, ok := parseInt64Any(firstPresent(acctEnv, "timestamp", "ts")); ok {
		if n := NormalizeTimestampMs(rawTs); n > 0 {
			tsMs = n
		}
	}

	snap := &AccountSnapshot{
		Venue:               VenueLighter,
		AccountID:           strPtr(accountLabel),
		Positions:           positions,
		OpenOrders:          openOrders,
		TsMs:                tsMs,
		PositionEntryPrices: entryPrices,
	}
	if hasEq {
		snap.EquityUSD = int64Ptr(equity)
	}
	if hasAvail {
		snap.AvailableMarginUSD = int64Ptr(avail)
	}
	return snap, nil
}

func (c *LighterReadOnlyClient) QueryOrder(ctx context.Context, q OrderQuery) (*OrderReport, bool, error) {
	if !IsCanonicalID(q.ClientOrderID) && !IsCanonicalID(q.ExchangeOrderID) {
		return nil, false, fmt.Errorf("%w: lighter query requires canonical id", ErrNonCanonicalID)
	}
	now := nowMs(c.cfg.Clock)

	activeQ := url.Values{}
	activeQ.Set("account_index", strconv.FormatInt(c.cfg.AccountIndex, 10))
	if q.MarketID != "" {
		activeQ.Set("market_id", q.MarketID)
	}
	activeRaw, err := c.getAuthed(ctx, "/api/v1/accountActiveOrders", activeQ, true)
	if err != nil {
		return nil, false, err
	}
	if rep, found, err := ParseLighterOrderLookup(activeRaw, q, c.cfg.AccountIndex, true, now); err != nil {
		return nil, false, err
	} else if found {
		return rep, true, nil
	}

	inactiveQ := url.Values{}
	inactiveQ.Set("account_index", strconv.FormatInt(c.cfg.AccountIndex, 10))
	if q.MarketID != "" {
		inactiveQ.Set("market_id", q.MarketID)
	}
	inactiveQ.Set("limit", "50")
	inactiveRaw, err := c.getAuthed(ctx, "/api/v1/accountInactiveOrders", inactiveQ, true)
	if err != nil {
		return nil, false, err
	}
	return ParseLighterOrderLookup(inactiveRaw, q, c.cfg.AccountIndex, false, now)
}

// ParseLighterOrderLookup mirrors funding-arb-5ex/src/execution/lighter.rs::parse_lighter_order_lookup
// with fixed-point arithmetic and strict sendTx / missing-quote defenses.
func ParseLighterOrderLookup(raw []byte, q OrderQuery, expectedAccountIndex int64, isActive bool, fallbackNow int64) (*OrderReport, bool, error) {
	var env map[string]any
	if err := decodeJSONUseNumber(raw, &env); err != nil {
		return nil, false, err
	}
	if idxRaw := firstPresent(env, "account_index"); idxRaw != nil {
		if idx, ok := parseInt64Any(idxRaw); !ok || idx != expectedAccountIndex {
			return nil, false, fmt.Errorf("%w: lighter order lookup account_index=%v expected=%d", ErrCrossAccount, idxRaw, expectedAccountIndex)
		}
	}
	orders, ok := env["orders"].([]any)
	if !ok {
		return nil, false, fmt.Errorf("%w: lighter order lookup missing orders array", ErrMalformedPayload)
	}

	matchByClient := false
	targetID := q.ExchangeOrderID
	if strings.HasPrefix(q.ExchangeOrderID, "cid:") {
		matchByClient = true
		rest := strings.TrimPrefix(q.ExchangeOrderID, "cid:")
		targetID = strings.SplitN(rest, ":", 2)[0]
	} else if q.ExchangeOrderID == "" && q.ClientOrderID != "" {
		matchByClient = true
		targetID = q.ClientOrderID
	}

	for _, item := range orders {
		o, ok := item.(map[string]any)
		if !ok {
			return nil, false, fmt.Errorf("%w: lighter order entry not object", ErrMalformedPayload)
		}
		cidx, _ := scalarID(o["client_order_index"])
		oidx, _ := scalarID(o["order_index"])
		matched := false
		if matchByClient {
			matched = cidx != "" && cidx == targetID
		} else {
			matched = oidx != "" && oidx == targetID
		}
		if !matched {
			continue
		}
		return decodeLighterOrderEntry(o, q, isActive, fallbackNow)
	}
	return nil, false, nil
}

func decodeLighterOrderEntry(o map[string]any, q OrderQuery, isActive bool, fallbackNow int64) (*OrderReport, bool, error) {
	oidx, err := strictCanonicalScalarID(o["order_index"])
	if err != nil {
		return nil, false, err
	}
	if strings.HasPrefix(oidx, "cid:") {
		return nil, false, fmt.Errorf("%w: lighter order_index cannot be cid pseudo-id %q", ErrLighterNonFill, oidx)
	}
	cidxPtr, err := optionalCanonicalScalarID(o["client_order_index"])
	if err != nil {
		return nil, false, err
	}
	resolvedCID := q.ClientOrderID
	if resolvedCID == "" && cidxPtr != nil {
		resolvedCID = *cidxPtr
	}
	if !IsCanonicalID(resolvedCID) {
		return nil, false, fmt.Errorf("%w: lighter order missing canonical client_order_id", ErrNonCanonicalID)
	}
	if o["filled_base_amount"] == nil {
		return nil, false, fmt.Errorf("%w: lighter order missing filled_base_amount", ErrMalformedPayload)
	}
	filledBase, err := ParseUnsignedFixed1e8(o["filled_base_amount"])
	if err != nil {
		return nil, false, err
	}
	if q.ExpectedQty > 0 && filledBase > q.ExpectedQty {
		return nil, false, fmt.Errorf("%w: lighter overfill filled=%d expected=%d", ErrMalformedPayload, filledBase, q.ExpectedQty)
	}

	var avgPx int64
	if filledBase > 0 {
		// Lighter IOC limit price is NOT an execution price: require positive filled_quote_amount!
		if o["filled_quote_amount"] == nil {
			return nil, false, fmt.Errorf("%w: lighter filled order missing filled_quote_amount", ErrLighterNonFill)
		}
		filledQuote, err := ParseUnsignedFixed1e8(o["filled_quote_amount"])
		if err != nil || filledQuote <= 0 {
			return nil, false, fmt.Errorf("%w: lighter invalid filled_quote_amount", ErrLighterNonFill)
		}
		avgPx = divFixed1e8(filledQuote, filledBase)
		if avgPx <= 0 {
			return nil, false, fmt.Errorf("%w: lighter computed avg_fill_px <= 0", ErrLighterNonFill)
		}
	}

	statusRaw := strings.ToLower(strings.TrimSpace(asString(o["status"])))
	var status string
	switch {
	case statusRaw == "submitted" || statusRaw == "tx_submitted":
		// Lighter sendTx tx-hash acknowledgement is NEVER a fill!
		if filledBase > 0 {
			return nil, false, fmt.Errorf("%w: lighter submitted status cannot carry filled_base_amount=%d", ErrLighterNonFill, filledBase)
		}
		status = "submitted"
	case statusRaw == "filled":
		if filledBase <= 0 {
			return nil, false, fmt.Errorf("%w: lighter filled status with zero filled_base_amount", ErrLighterNonFill)
		}
		status = "filled"
	case strings.Contains(statusRaw, "cancel"):
		status = "cancelled"
	case strings.Contains(statusRaw, "expired"):
		status = "expired"
	case strings.Contains(statusRaw, "reject") || strings.Contains(statusRaw, "fail"):
		status = "rejected"
	case statusRaw == "open" || statusRaw == "active" || statusRaw == "in-progress" || (statusRaw == "" && isActive):
		if filledBase > 0 {
			status = "partially_filled"
		} else {
			status = "resting"
		}
	default:
		status = "unknown"
	}

	feeStatus, err := parseBulkFeeStatus(o, []string{"fee", "taker_fee", "maker_fee"})
	if err != nil {
		return nil, false, err
	}
	tsMs := fallbackNow
	if rawTs, ok := parseInt64Any(firstPresent(o, "timestamp", "updated_at", "created_at")); ok {
		if n := NormalizeTimestampMs(rawTs); n > 0 {
			tsMs = n
		}
	}
	return &OrderReport{
		Venue:           VenueLighter,
		ClientOrderID:   resolvedCID,
		ExchangeOrderID: strPtr(oidx),
		Status:          status,
		CumFilledQty:    filledBase,
		AvgFillPx:       avgPx,
		FeeStatus:       feeStatus,
		TsMs:            tsMs,
	}, true, nil
}

func (c *LighterReadOnlyClient) FetchFillsPaginated(ctx context.Context, afterCursor *string, sinceMs int64, limit int, maxPages int) (*PaginatedFillsResult, error) {
	if limit <= 0 {
		limit = DefaultFillLimit
	}
	if maxPages <= 0 {
		maxPages = DefaultMaxFillPages
	}
	seenCursors := make(map[string]struct{})
	var cursor *string
	if afterCursor != nil {
		if !IsCanonicalID(*afterCursor) {
			return nil, fmt.Errorf("%w: non-canonical initial lighter cursor", ErrNonCanonicalID)
		}
		seenCursors[*afterCursor] = struct{}{}
		cursor = strPtr(*afterCursor)
	}

	var pages []HistoryPage
	var deduped []FillRecord
	fillIdx := make(map[string]int)
	dupCount := 0
	verifiedTs := int64(0)

	for pageNo := 0; pageNo < maxPages; pageNo++ {
		q := url.Values{}
		q.Set("account_index", strconv.FormatInt(c.cfg.AccountIndex, 10))
		q.Set("limit", strconv.Itoa(limit))
		if sinceMs > 0 {
			q.Set("start_timestamp", strconv.FormatInt(sinceMs/1000, 10))
		}
		if cursor != nil {
			q.Set("cursor", *cursor)
		}
		raw, err := c.getAuthed(ctx, "/api/v1/trades", q, true)
		if err != nil {
			return nil, err
		}
		backfillTs := nowMs(c.cfg.Clock)
		page, nextCursor, err := ParseLighterFillsPage(raw, c.cfg.AccountIndex, backfillTs)
		if err != nil {
			return nil, err
		}
		var pageAfter *string
		if cursor != nil {
			pageAfter = strPtr(*cursor)
		}
		for _, f := range page.Fills {
			if f.SettleTsMs > verifiedTs {
				verifiedTs = f.SettleTsMs
			}
			isDup, err := mergeDedupFill(&deduped, fillIdx, f)
			if err != nil {
				return nil, err
			}
			if isDup {
				dupCount++
			}
		}
		pages = append(pages, HistoryPage{After: pageAfter, Page: *page})
		if !page.HasMore {
			if verifiedTs == 0 {
				verifiedTs = backfillTs
			}
			return &PaginatedFillsResult{
				Pages:                 pages,
				Fills:                 deduped,
				FinalCursor:           nextCursor,
				FillsVerifiedTsMs:     verifiedTs,
				IncludedSameMsFillIDs: computeSameMsFillBoundary(deduped, verifiedTs),
				DuplicateFillsMerged:  dupCount,
			}, nil
		}
		if _, looped := seenCursors[nextCursor]; looped {
			return nil, fmt.Errorf("%w: lighter cursor=%q", ErrCursorLoop, nextCursor)
		}
		seenCursors[nextCursor] = struct{}{}
		cursor = strPtr(nextCursor)
	}
	return nil, fmt.Errorf("%w: lighter fills exceeded max_pages=%d", ErrPaginationBroken, maxPages)
}

func ParseLighterFillsPage(raw []byte, expectedAccountIndex int64, backfillTsMs int64) (*FillPage, string, error) {
	var env map[string]any
	if err := decodeJSONUseNumber(raw, &env); err != nil {
		return nil, "", err
	}
	if idxRaw := firstPresent(env, "account_index"); idxRaw != nil {
		if idx, ok := parseInt64Any(idxRaw); !ok || idx != expectedAccountIndex {
			return nil, "", fmt.Errorf("%w: lighter trades account_index=%v expected=%d", ErrCrossAccount, idxRaw, expectedAccountIndex)
		}
	}
	arr, ok := env["trades"].([]any)
	if !ok {
		return nil, "", fmt.Errorf("%w: lighter trades missing trades array", ErrMalformedPayload)
	}
	nextCursor, hasNext := scalarID(firstPresent(env, "next_cursor", "nextCursor"))
	hasMore := false
	if hm, ok := env["has_more"].(bool); ok {
		hasMore = hm
	} else if hm, ok := env["hasMore"].(bool); ok {
		hasMore = hm
	} else {
		hasMore = hasNext && nextCursor != "" && env["cursor_terminal"] != true
	}
	if !hasNext || !IsCanonicalID(nextCursor) {
		return nil, "", fmt.Errorf("%w: lighter trades missing canonical next_cursor", ErrPaginationBroken)
	}
	if hasMore && len(arr) == 0 {
		return nil, "", fmt.Errorf("%w: lighter trades has_more=true with empty trades", ErrPaginationBroken)
	}

	fills := make([]FillRecord, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, "", fmt.Errorf("%w: lighter trade item not object", ErrMalformedPayload)
		}
		f, err := decodeLighterTradeItem(m, expectedAccountIndex, backfillTsMs)
		if err != nil {
			return nil, "", err
		}
		fills = append(fills, f)
	}
	return &FillPage{
		HasMore:          hasMore,
		Fills:            fills,
		NextCursor:       strPtr(nextCursor),
		HasMissingFields: false,
	}, nextCursor, nil
}

func decodeLighterTradeItem(m map[string]any, expectedAccountIndex int64, backfillTsMs int64) (FillRecord, error) {
	fillID, err := strictCanonicalScalarID(firstPresent(m, "trade_id", "id"))
	if err != nil {
		return FillRecord{}, err
	}
	symRaw := asString(firstPresent(m, "symbol", "market_symbol"))
	if symRaw == "" {
		return FillRecord{}, fmt.Errorf("%w: lighter trade missing symbol", ErrMalformedPayload)
	}
	sym := NormalizeSymbol(symRaw)

	// Verify account participation if bid_account_id / ask_account_id are present.
	var side string
	askAcct, hasAsk := parseInt64Any(m["ask_account_id"])
	bidAcct, hasBid := parseInt64Any(m["bid_account_id"])
	if hasAsk || hasBid {
		switch {
		case hasBid && bidAcct == expectedAccountIndex && (!hasAsk || askAcct != expectedAccountIndex):
			side = "buy"
		case hasAsk && askAcct == expectedAccountIndex && (!hasBid || bidAcct != expectedAccountIndex):
			side = "sell"
		default:
			if m["side"] == nil {
				return FillRecord{}, fmt.Errorf("%w: lighter trade does not belong to account %d", ErrCrossAccount, expectedAccountIndex)
			}
			side, err = parseSide(m["side"], nil)
			if err != nil {
				return FillRecord{}, err
			}
		}
	} else {
		side, err = parseSide(m["side"], nil)
		if err != nil {
			return FillRecord{}, err
		}
	}

	qty, err := ParseUnsignedFixed1e8(firstPresent(m, "size", "base_amount"))
	if err != nil || qty <= 0 {
		return FillRecord{}, fmt.Errorf("%w: lighter trade invalid size", ErrMalformedPayload)
	}
	px, err := ParseUnsignedFixed1e8(firstPresent(m, "price"))
	if err != nil || px <= 0 {
		return FillRecord{}, fmt.Errorf("%w: lighter trade invalid price", ErrMalformedPayload)
	}
	rawTs, ok := parseInt64Any(firstPresent(m, "timestamp", "time"))
	if !ok {
		return FillRecord{}, fmt.Errorf("%w: lighter trade missing timestamp", ErrMalformedPayload)
	}
	settleTs := NormalizeTimestampMs(rawTs)
	if settleTs <= 0 {
		return FillRecord{}, fmt.Errorf("%w: lighter trade invalid timestamp", ErrMalformedPayload)
	}
	oid, err := optionalCanonicalScalarID(firstPresent(m, "order_index", "order_id", "ask_id", "bid_id"))
	if err != nil {
		return FillRecord{}, err
	}
	cid, err := optionalCanonicalScalarID(firstPresent(m, "client_order_index", "client_order_id"))
	if err != nil {
		return FillRecord{}, err
	}
	feeStatus, err := parseBulkFeeStatus(m, []string{"fee", "taker_fee", "maker_fee"})
	if err != nil {
		return FillRecord{}, err
	}
	return FillRecord{
		Venue:           VenueLighter,
		FillID:          fillID,
		ClientOrderID:   cid,
		ExchangeOrderID: oid,
		Symbol:          sym,
		Side:            side,
		Qty:             qty,
		Price:           px,
		FeeStatus:       feeStatus,
		SettleTsMs:      settleTs,
		BackfillTsMs:    maxInt64(backfillTsMs, settleTs),
	}, nil
}

func (c *LighterReadOnlyClient) StreamPrivate(ctx context.Context, onEvent func(PrivateEvent) error) error {
	if c.cfg.WsURL == "" {
		return fmt.Errorf("%w: lighter ws_url not configured", ErrMalformedPayload)
	}
	tok, err := c.authToken()
	if err != nil {
		return err
	}
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, c.cfg.WsURL, nil)
	if err != nil {
		return fmt.Errorf("%w: lighter ws dial: %v", ErrUpstreamHTTP, err)
	}
	defer conn.Close()
	go func() { <-ctx.Done(); _ = conn.Close() }()

	channel := fmt.Sprintf("account_all/%d", c.cfg.AccountIndex)
	if err := conn.WriteJSON(map[string]any{
		"type":    "subscribe",
		"channel": channel,
		"auth":    tok,
	}); err != nil {
		return fmt.Errorf("%w: lighter ws subscribe: %v", ErrUpstreamHTTP, err)
	}

	var seq uint64
	for {
		_ = conn.SetReadDeadline(time.Now().Add(c.cfg.HeartbeatTimeout))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var env map[string]any
		if err := decodeJSONUseNumber(msg, &env); err != nil {
			return err
		}
		typ := strings.ToLower(asString(env["type"]))
		switch typ {
		case "ping":
			_ = conn.WriteJSON(map[string]any{"type": "pong"})
			continue
		case "pong", "connected":
			continue
		case "error":
			return fmt.Errorf("%w: lighter ws error: %s", ErrAuthFailed, string(msg))
		case "subscribed/account_all", "update/account_all":
			if idxRaw := firstPresent(env, "account_index", "account"); idxRaw != nil {
				if idx, ok := parseInt64Any(idxRaw); !ok || idx != c.cfg.AccountIndex {
					return fmt.Errorf("%w: lighter ws account=%v expected=%d", ErrCrossAccount, idxRaw, c.cfg.AccountIndex)
				}
			}
			seq++
			if n, ok := parseInt64Any(firstPresent(env, "nonce", "seq")); ok && n > 0 {
				seq = uint64(n)
			}
			now := nowMs(c.cfg.Clock)
			if orders, ok := env["orders"].([]any); ok {
				for _, item := range orders {
					o, ok := item.(map[string]any)
					if !ok {
						return fmt.Errorf("%w: lighter ws order not object", ErrMalformedPayload)
					}
					cid := asString(o["client_order_index"])
					oid := asString(o["order_index"])
					rep, _, err := decodeLighterOrderEntry(o, OrderQuery{ClientOrderID: cid, ExchangeOrderID: oid}, false, now)
					if err != nil {
						return err
					}
					if err := onEvent(PrivateEvent{Venue: VenueLighter, Kind: "order", Seq: seq, TsMs: rep.TsMs, Order: rep, RawAccount: c.cfg.AccountIDLabel}); err != nil {
						return err
					}
				}
			}
			if trades, ok := env["trades"].([]any); ok {
				for _, item := range trades {
					m, ok := item.(map[string]any)
					if !ok {
						return fmt.Errorf("%w: lighter ws trade not object", ErrMalformedPayload)
					}
					f, err := decodeLighterTradeItem(m, c.cfg.AccountIndex, now)
					if err != nil {
						return err
					}
					if err := onEvent(PrivateEvent{Venue: VenueLighter, Kind: "fill", Seq: seq, TsMs: f.SettleTsMs, Fill: &f, RawAccount: c.cfg.AccountIDLabel}); err != nil {
						return err
					}
				}
			}
		}
	}
}

func divFixed1e8(quote1e8, base1e8 int64) int64 {
	if quote1e8 <= 0 || base1e8 <= 0 {
		return 0
	}
	num := new(big.Int).Mul(big.NewInt(quote1e8), big.NewInt(FixedScale))
	den := big.NewInt(base1e8)
	q := new(big.Int).Quo(num, den)
	if !q.IsInt64() {
		return 0
	}
	return q.Int64()
}

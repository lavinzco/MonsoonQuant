package venuereadonly

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// OndoReadOnlyConfig holds explicit HMAC-SHA256 read-only API credentials for Ondo Perps.
// Never reads .env or production environment variables implicitly.
type OndoReadOnlyConfig struct {
	RestURL          string
	WsURL            string
	APIKeyID         string
	APISecret        string
	AccountIDLabel   string // Optional canonical account label; defaults to APIKeyID
	Policy           EndpointPolicy
	HTTPTimeout      time.Duration
	HeartbeatTimeout time.Duration
	Clock            func() time.Time
}

// OndoReadOnlyClient implements VenueReadOnlyClient for Ondo Perps using RFC 4231 HMAC-SHA256 headers:
// ONDO-KEY-ID, ONDO-TIMESTAMP, ONDO-SIGN.
type OndoReadOnlyClient struct {
	cfg  OndoReadOnlyConfig
	http *http.Client
}

func NewOndoReadOnlyClient(cfg OndoReadOnlyConfig) (*OndoReadOnlyClient, error) {
	if err := cfg.Policy.ValidateURL(cfg.RestURL); err != nil {
		return nil, err
	}
	if cfg.WsURL != "" {
		if err := cfg.Policy.ValidateURL(cfg.WsURL); err != nil {
			return nil, err
		}
	}
	if !IsCanonicalID(cfg.APIKeyID) || strings.TrimSpace(cfg.APISecret) == "" {
		return nil, fmt.Errorf("%w: ondo readonly client requires api_key_id and api_secret", ErrAuthFailed)
	}
	if cfg.AccountIDLabel == "" {
		cfg.AccountIDLabel = cfg.APIKeyID
	}
	if !IsCanonicalID(cfg.AccountIDLabel) {
		return nil, fmt.Errorf("%w: non-canonical ondo account_id", ErrNonCanonicalID)
	}
	timeout := cfg.HTTPTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	if cfg.HeartbeatTimeout <= 0 {
		cfg.HeartbeatTimeout = 15 * time.Second
	}
	cfg.RestURL = strings.TrimRight(cfg.RestURL, "/")
	return &OndoReadOnlyClient{
		cfg:  cfg,
		http: &http.Client{Timeout: timeout},
	}, nil
}

func (c *OndoReadOnlyClient) Venue() string     { return VenueOndo }
func (c *OndoReadOnlyClient) AccountID() string { return c.cfg.AccountIDLabel }

func (c *OndoReadOnlyClient) signedGET(ctx context.Context, pathWithQuery string) ([]byte, error) {
	tsMs := nowMs(c.cfg.Clock)
	sig := SignOndoHMAC(c.cfg.APISecret, tsMs, http.MethodGet, pathWithQuery, "")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.RestURL+pathWithQuery, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("ONDO-KEY-ID", c.cfg.APIKeyID)
	req.Header.Set("ONDO-TIMESTAMP", strconv.FormatInt(tsMs, 10))
	req.Header.Set("ONDO-SIGN", sig)
	req.Header.Set("User-Agent", "fhft-arb5-readonly/1.0")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: ondo GET %s: %v", ErrUpstreamHTTP, pathWithQuery, err)
	}
	return readHTTPResponse(VenueOndo, resp)
}

func checkOndoBusinessEnvelope(env map[string]any, expectedAccount string) error {
	if s, ok := env["success"].(bool); ok && !s {
		return fmt.Errorf("%w: ondo business error success=false", ErrUpstreamHTTP)
	}
	if errField := env["error"]; errField != nil {
		return fmt.Errorf("%w: ondo business error=%v", ErrUpstreamHTTP, errField)
	}
	if codeRaw := env["code"]; codeRaw != nil {
		if codeStr, ok := scalarID(codeRaw); ok && codeStr != "0" && codeStr != "200" {
			return fmt.Errorf("%w: ondo business code=%s", ErrUpstreamHTTP, codeStr)
		}
	}
	if acctRaw := firstPresent(env, "accountId", "account_id", "keyId"); acctRaw != nil {
		acctStr, err := strictCanonicalScalarID(acctRaw)
		if err != nil {
			return err
		}
		if acctStr != expectedAccount {
			return fmt.Errorf("%w: ondo account=%q expected=%q", ErrCrossAccount, acctStr, expectedAccount)
		}
	}
	return nil
}

func extractOndoResultArray(raw []byte, expectedAccount string, nestedKeys ...string) ([]any, map[string]any, error) {
	var env map[string]any
	if err := decodeJSONUseNumber(raw, &env); err != nil {
		return nil, nil, err
	}
	if err := checkOndoBusinessEnvelope(env, expectedAccount); err != nil {
		return nil, nil, err
	}
	if arr, ok := env["result"].([]any); ok {
		return arr, env, nil
	}
	if resObj, ok := env["result"].(map[string]any); ok {
		if acctRaw := firstPresent(resObj, "accountId", "account_id"); acctRaw != nil {
			acctStr, err := strictCanonicalScalarID(acctRaw)
			if err != nil {
				return nil, nil, err
			}
			if acctStr != expectedAccount {
				return nil, nil, fmt.Errorf("%w: ondo result account=%q expected=%q", ErrCrossAccount, acctStr, expectedAccount)
			}
		}
		for _, k := range nestedKeys {
			if arr, ok := resObj[k].([]any); ok {
				return arr, env, nil
			}
		}
	}
	return nil, nil, fmt.Errorf("%w: ondo payload missing result array", ErrMalformedPayload)
}

func (c *OndoReadOnlyClient) FetchAccountSnapshot(ctx context.Context) (*AccountSnapshot, error) {
	acctRaw, err := c.signedGET(ctx, "/v1/perps/account")
	if err != nil {
		return nil, err
	}
	posRaw, err := c.signedGET(ctx, "/v1/perps/positions")
	if err != nil {
		return nil, err
	}
	ooRaw, err := c.signedGET(ctx, "/v1/perps/orders?status=open")
	if err != nil {
		return nil, err
	}
	return ParseOndoAccountSnapshot(acctRaw, posRaw, ooRaw, c.cfg.AccountIDLabel, nowMs(c.cfg.Clock))
}

func ParseOndoAccountSnapshot(acctRaw, posRaw, ooRaw []byte, expectedAccount string, fallbackTs int64) (*AccountSnapshot, error) {
	var acctEnv map[string]any
	if err := decodeJSONUseNumber(acctRaw, &acctEnv); err != nil {
		return nil, err
	}
	if err := checkOndoBusinessEnvelope(acctEnv, expectedAccount); err != nil {
		return nil, err
	}
	acctInner, _ := acctEnv["result"].(map[string]any)
	if acctInner == nil {
		acctInner = acctEnv
	}
	if acctIDRaw := firstPresent(acctInner, "accountId", "account_id"); acctIDRaw != nil {
		acctStr, err := strictCanonicalScalarID(acctIDRaw)
		if err != nil {
			return nil, err
		}
		if acctStr != expectedAccount {
			return nil, fmt.Errorf("%w: ondo account=%q expected=%q", ErrCrossAccount, acctStr, expectedAccount)
		}
	}
	equity, hasEq, err := firstFixedField(acctInner, acctEnv, "equity", "totalEquity", "accountValue", "totalBalance")
	if err != nil {
		return nil, err
	}
	avail, hasAvail, err := firstFixedField(acctInner, acctEnv, "availableMargin", "availableBalance", "freeCollateral")
	if err != nil {
		return nil, err
	}

	posArr, _, err := extractOndoResultArray(posRaw, expectedAccount, "positions")
	if err != nil {
		return nil, err
	}
	ooArr, _, err := extractOndoResultArray(ooRaw, expectedAccount, "orders")
	if err != nil {
		return nil, err
	}

	posMap := make(map[string]int64)
	entryPrices := make(map[string]*int64)
	for _, item := range posArr {
		p, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: ondo position not object", ErrMalformedPayload)
		}
		mkt := asString(firstPresent(p, "market", "symbol"))
		if mkt == "" {
			return nil, fmt.Errorf("%w: ondo position missing market", ErrMalformedPayload)
		}
		sym := NormalizeSymbol(mkt)
		szRaw := firstPresent(p, "size", "baseSize", "quantity")
		if szRaw == nil {
			return nil, fmt.Errorf("%w: ondo position missing size", ErrMalformedPayload)
		}
		sz, err := ParseSignedFixed1e8(szRaw)
		if err != nil {
			return nil, err
		}
		if sz == 0 {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(asString(p["side"]))) {
		case "short", "sell":
			if sz > 0 {
				sz = -sz
			}
		case "long", "buy":
			if sz < 0 {
				sz = -sz
			}
		}
		posMap[sym] += sz

		if epRaw := firstPresent(p, "entryPrice", "avgEntryPrice"); epRaw != nil {
			ep, err := ParseUnsignedFixed1e8(epRaw)
			if err != nil || ep <= 0 {
				return nil, fmt.Errorf("%w: ondo invalid entryPrice for %s", ErrMalformedPayload, sym)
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

	openOrders := make([]SnapshotOpenOrder, 0, len(ooArr))
	for _, item := range ooArr {
		o, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: ondo open order not object", ErrMalformedPayload)
		}
		oid, err := strictCanonicalScalarID(firstPresent(o, "orderID", "orderId", "id"))
		if err != nil {
			return nil, err
		}
		cid, err := optionalCanonicalScalarID(firstPresent(o, "clientOrderId", "client_order_id"))
		if err != nil {
			return nil, err
		}
		mkt := asString(firstPresent(o, "market", "symbol"))
		if mkt == "" {
			return nil, fmt.Errorf("%w: ondo open order missing market", ErrMalformedPayload)
		}
		sym := NormalizeSymbol(mkt)
		side, err := parseSide(o["side"], nil)
		if err != nil {
			return nil, err
		}
		var rem int64
		if rRaw := firstPresent(o, "remainingSize", "remainingBaseSize"); rRaw != nil {
			rem, err = ParseUnsignedFixed1e8(rRaw)
			if err != nil {
				return nil, err
			}
		} else {
			orig, err := ParseUnsignedFixed1e8(firstPresent(o, "size", "baseSize"))
			if err != nil {
				return nil, err
			}
			filled := int64(0)
			if fRaw := firstPresent(o, "filledSize", "filledBaseSize"); fRaw != nil {
				filled, err = ParseUnsignedFixed1e8(fRaw)
				if err != nil {
					return nil, err
				}
			}
			rem = orig - filled
		}
		if rem <= 0 {
			return nil, fmt.Errorf("%w: ondo open order non-positive remaining size", ErrMalformedPayload)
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
	if rawTs, ok := parseInt64Any(firstPresent(acctInner, "timestamp", "ts")); ok {
		if n := NormalizeTimestampMs(rawTs); n > 0 {
			tsMs = n
		}
	}
	snap := &AccountSnapshot{
		Venue:               VenueOndo,
		AccountID:           strPtr(expectedAccount),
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

func (c *OndoReadOnlyClient) QueryOrder(ctx context.Context, q OrderQuery) (*OrderReport, bool, error) {
	if !IsCanonicalID(q.ClientOrderID) && !IsCanonicalID(q.ExchangeOrderID) {
		return nil, false, fmt.Errorf("%w: ondo query requires canonical id", ErrNonCanonicalID)
	}
	now := nowMs(c.cfg.Clock)
	if q.ExchangeOrderID != "" {
		path := "/v1/perps/orders/" + url.PathEscape(q.ExchangeOrderID)
		raw, err := c.signedGET(ctx, path)
		if err != nil {
			var httpErr *HTTPError
			if !(asHTTPError(err, &httpErr) && httpErr.StatusCode == http.StatusNotFound) {
				return nil, false, err
			}
		} else {
			var env map[string]any
			if err := decodeJSONUseNumber(raw, &env); err != nil {
				return nil, false, err
			}
			if err := checkOndoBusinessEnvelope(env, c.cfg.AccountIDLabel); err != nil {
				return nil, false, err
			}
			inner, ok := env["result"].(map[string]any)
			if !ok {
				inner = env
			}
			return decodeOndoOrderObject(inner, q, now)
		}
	}

	params := url.Values{}
	if q.RawSymbol != "" {
		params.Set("market", q.RawSymbol)
	}
	params.Set("limit", "50")
	listRaw, err := c.signedGET(ctx, "/v1/perps/orders?"+params.Encode())
	if err != nil {
		return nil, false, err
	}
	arr, _, err := extractOndoResultArray(listRaw, c.cfg.AccountIDLabel, "orders")
	if err != nil {
		return nil, false, err
	}
	for _, item := range arr {
		o, ok := item.(map[string]any)
		if !ok {
			return nil, false, fmt.Errorf("%w: ondo order list item not object", ErrMalformedPayload)
		}
		oid, _ := scalarID(firstPresent(o, "orderID", "orderId", "id"))
		cid, _ := scalarID(firstPresent(o, "clientOrderId", "client_order_id"))
		if !orderMatchesQuery(q, oid, cid) {
			continue
		}
		return decodeOndoOrderObject(o, q, now)
	}
	return nil, false, nil
}

func decodeOndoOrderObject(inner map[string]any, q OrderQuery, fallbackNow int64) (*OrderReport, bool, error) {
	oid, err := strictCanonicalScalarID(firstPresent(inner, "orderID", "orderId", "id"))
	if err != nil {
		return nil, false, err
	}
	cidPtr, err := optionalCanonicalScalarID(firstPresent(inner, "clientOrderId", "client_order_id"))
	if err != nil {
		return nil, false, err
	}
	cid := ""
	if cidPtr != nil {
		cid = *cidPtr
	}
	if err := verifyConsistentOrderBinding(q, oid, cid); err != nil {
		return nil, false, err
	}
	resolvedCID := cid
	if resolvedCID == "" {
		resolvedCID = q.ClientOrderID
	}
	if !IsCanonicalID(resolvedCID) {
		return nil, false, fmt.Errorf("%w: ondo order missing canonical client_order_id", ErrNonCanonicalID)
	}
	var filled int64
	if fRaw := firstPresent(inner, "filledSize", "filledBaseSize", "filledQuantity"); fRaw != nil {
		v, err := ParseUnsignedFixed1e8(fRaw)
		if err != nil {
			return nil, false, err
		}
		filled = v
	}
	var avgPx int64
	if filled > 0 {
		pxRaw := firstPresent(inner, "avgFillPrice", "averagePrice", "avgPrice", "price")
		if pxRaw == nil {
			return nil, false, fmt.Errorf("%w: ondo filled order missing avgFillPrice", ErrMalformedPayload)
		}
		v, err := ParseUnsignedFixed1e8(pxRaw)
		if err != nil || v <= 0 {
			return nil, false, fmt.Errorf("%w: ondo filled order invalid avgFillPrice", ErrMalformedPayload)
		}
		avgPx = v
	}
	statusRaw := strings.ToLower(strings.TrimSpace(asString(firstPresent(inner, "status", "state"))))
	var status string
	switch {
	case statusRaw == "filled" || statusRaw == "fully_filled":
		if filled <= 0 {
			return nil, false, fmt.Errorf("%w: ondo filled status with zero filledSize", ErrMalformedPayload)
		}
		status = "filled"
	case statusRaw == "pending_cancel" || statusRaw == "cancelling" || statusRaw == "canceling":
		status = "pending_cancel"
	case strings.Contains(statusRaw, "cancel"):
		status = "cancelled"
	case strings.Contains(statusRaw, "expired"):
		status = "expired"
	case strings.Contains(statusRaw, "reject") || strings.Contains(statusRaw, "fail"):
		status = "rejected"
	case statusRaw == "partially_filled" || statusRaw == "partial":
		if q.ExpectedQty > 0 && filled >= q.ExpectedQty {
			status = "filled"
		} else {
			status = "partially_filled"
		}
	case statusRaw == "open" || statusRaw == "new" || statusRaw == "active" || statusRaw == "resting":
		if filled > 0 {
			status = "partially_filled"
		} else {
			status = "resting"
		}
	default:
		status = "unknown"
	}
	feeStatus, err := parseBulkFeeStatus(inner, []string{"fee", "totalFee"})
	if err != nil {
		return nil, false, err
	}
	tsMs := fallbackNow
	if rawTs, ok := parseInt64Any(firstPresent(inner, "updatedAt", "timestamp", "createdAt")); ok {
		if n := NormalizeTimestampMs(rawTs); n > 0 {
			tsMs = n
		}
	}
	return &OrderReport{
		Venue:           VenueOndo,
		ClientOrderID:   resolvedCID,
		ExchangeOrderID: strPtr(oid),
		Status:          status,
		CumFilledQty:    filled,
		AvgFillPx:       avgPx,
		FeeStatus:       feeStatus,
		TsMs:            tsMs,
	}, true, nil
}

func (c *OndoReadOnlyClient) FetchFillsPaginated(ctx context.Context, afterCursor *string, sinceMs int64, limit int, maxPages int) (*PaginatedFillsResult, error) {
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
			return nil, fmt.Errorf("%w: non-canonical initial ondo cursor", ErrNonCanonicalID)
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
		params := url.Values{}
		params.Set("limit", strconv.Itoa(limit))
		if sinceMs > 0 {
			params.Set("startTime", strconv.FormatInt(sinceMs, 10))
		}
		if cursor != nil {
			params.Set("cursor", *cursor)
		}
		raw, err := c.signedGET(ctx, "/v1/perps/fills?"+params.Encode())
		if err != nil {
			return nil, err
		}
		backfillTs := nowMs(c.cfg.Clock)
		page, nextCursor, err := ParseOndoFillsPage(raw, c.cfg.AccountIDLabel, backfillTs)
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
			return nil, fmt.Errorf("%w: ondo cursor=%q", ErrCursorLoop, nextCursor)
		}
		seenCursors[nextCursor] = struct{}{}
		cursor = strPtr(nextCursor)
	}
	return nil, fmt.Errorf("%w: ondo fills exceeded max_pages=%d", ErrPaginationBroken, maxPages)
}

func ParseOndoFillsPage(raw []byte, expectedAccount string, backfillTsMs int64) (*FillPage, string, error) {
	arr, env, err := extractOndoResultArray(raw, expectedAccount, "fills", "trades")
	if err != nil {
		return nil, "", err
	}
	resObj, _ := env["result"].(map[string]any)
	hasMore := false
	if hm, ok := firstPresent(resObj, "hasMore", "has_more").(bool); ok {
		hasMore = hm
	} else if hm, ok := firstPresent(env, "hasMore", "has_more").(bool); ok {
		hasMore = hm
	}
	nextCursorRaw := firstPresent(resObj, "nextCursor", "next_cursor")
	if nextCursorRaw == nil {
		nextCursorRaw = firstPresent(env, "nextCursor", "next_cursor")
	}
	nextCursor, ok := scalarID(nextCursorRaw)
	if !ok || !IsCanonicalID(nextCursor) {
		return nil, "", fmt.Errorf("%w: ondo fills missing canonical nextCursor", ErrPaginationBroken)
	}
	if hasMore && len(arr) == 0 {
		return nil, "", fmt.Errorf("%w: ondo fills hasMore=true with empty result", ErrPaginationBroken)
	}

	fills := make([]FillRecord, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, "", fmt.Errorf("%w: ondo fill item not object", ErrMalformedPayload)
		}
		f, err := decodeOndoFillItem(m, backfillTsMs)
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

func decodeOndoFillItem(m map[string]any, backfillTsMs int64) (FillRecord, error) {
	fillID, err := strictCanonicalScalarID(firstPresent(m, "fillID", "fillId", "tradeId", "id"))
	if err != nil {
		return FillRecord{}, err
	}
	mkt := asString(firstPresent(m, "market", "symbol"))
	if mkt == "" {
		return FillRecord{}, fmt.Errorf("%w: ondo fill missing market", ErrMalformedPayload)
	}
	sym := NormalizeSymbol(mkt)
	side, err := parseSide(m["side"], nil)
	if err != nil {
		return FillRecord{}, err
	}
	qty, err := ParseUnsignedFixed1e8(firstPresent(m, "size", "baseSize", "qty"))
	if err != nil || qty <= 0 {
		return FillRecord{}, fmt.Errorf("%w: ondo fill invalid size", ErrMalformedPayload)
	}
	px, err := ParseUnsignedFixed1e8(firstPresent(m, "price", "fillPrice"))
	if err != nil || px <= 0 {
		return FillRecord{}, fmt.Errorf("%w: ondo fill invalid price", ErrMalformedPayload)
	}
	rawTs, ok := parseInt64Any(firstPresent(m, "timestamp", "time", "executedAt"))
	if !ok {
		return FillRecord{}, fmt.Errorf("%w: ondo fill missing timestamp", ErrMalformedPayload)
	}
	settleTs := NormalizeTimestampMs(rawTs)
	if settleTs <= 0 {
		return FillRecord{}, fmt.Errorf("%w: ondo fill invalid timestamp", ErrMalformedPayload)
	}
	oid, err := optionalCanonicalScalarID(firstPresent(m, "orderID", "orderId"))
	if err != nil {
		return FillRecord{}, err
	}
	cid, err := optionalCanonicalScalarID(firstPresent(m, "clientOrderId", "client_order_id"))
	if err != nil {
		return FillRecord{}, err
	}
	feeStatus, err := parseBulkFeeStatus(m, []string{"fee", "totalFee"})
	if err != nil {
		return FillRecord{}, err
	}
	return FillRecord{
		Venue:           VenueOndo,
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

func (c *OndoReadOnlyClient) StreamPrivate(ctx context.Context, onEvent func(PrivateEvent) error) error {
	if c.cfg.WsURL == "" {
		return fmt.Errorf("%w: ondo ws_url not configured", ErrMalformedPayload)
	}
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, c.cfg.WsURL, nil)
	if err != nil {
		return fmt.Errorf("%w: ondo ws dial: %v", ErrUpstreamHTTP, err)
	}
	defer conn.Close()
	go func() { <-ctx.Done(); _ = conn.Close() }()

	tsMs := nowMs(c.cfg.Clock)
	wsPath := "/ws"
	sig := SignOndoHMAC(c.cfg.APISecret, tsMs, http.MethodGet, wsPath, "")
	if err := conn.WriteJSON(map[string]any{
		"op":        "auth",
		"keyId":     c.cfg.APIKeyID,
		"timestamp": tsMs,
		"sign":      sig,
	}); err != nil {
		return fmt.Errorf("%w: ondo ws auth send: %v", ErrUpstreamHTTP, err)
	}

	// Wait for explicit auth confirmation before subscribing!
	_ = conn.SetReadDeadline(time.Now().Add(c.cfg.HeartbeatTimeout))
	_, authMsg, err := conn.ReadMessage()
	if err != nil {
		return fmt.Errorf("%w: ondo ws auth read: %v", ErrAuthFailed, err)
	}
	var authEnv map[string]any
	if err := decodeJSONUseNumber(authMsg, &authEnv); err != nil {
		return err
	}
	if authEnv["authenticated"] != true {
		return fmt.Errorf("%w: ondo ws auth rejected: %s", ErrAuthFailed, string(authMsg))
	}

	for _, ch := range []string{"ordersPerps", "fillsPerps", "positionsPerps"} {
		if err := conn.WriteJSON(map[string]any{"op": "subscribe", "channel": ch}); err != nil {
			return fmt.Errorf("%w: ondo ws subscribe %s: %v", ErrUpstreamHTTP, ch, err)
		}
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
		typ := strings.ToLower(asString(firstPresent(env, "type", "op")))
		if typ == "ping" {
			_ = conn.WriteJSON(map[string]any{"op": "pong"})
			continue
		}
		if typ == "pong" || typ == "subscribed" {
			continue
		}
		if typ == "error" {
			return fmt.Errorf("%w: ondo ws error: %s", ErrAuthFailed, string(msg))
		}
		if acctRaw := firstPresent(env, "accountId", "account_id"); acctRaw != nil {
			acctStr, err := strictCanonicalScalarID(acctRaw)
			if err != nil {
				return err
			}
			if acctStr != c.cfg.AccountIDLabel {
				return fmt.Errorf("%w: ondo ws account=%q expected=%q", ErrCrossAccount, acctStr, c.cfg.AccountIDLabel)
			}
		}
		ch := asString(env["channel"])
		now := nowMs(c.cfg.Clock)
		switch ch {
		case "ordersPerps":
			arr, ok := env["data"].([]any)
			if !ok {
				return fmt.Errorf("%w: ondo ordersPerps missing data array", ErrMalformedPayload)
			}
			for _, item := range arr {
				o, ok := item.(map[string]any)
				if !ok {
					return fmt.Errorf("%w: ondo ws order item not object", ErrMalformedPayload)
				}
				oid := asString(firstPresent(o, "orderID", "orderId", "id"))
				cid := asString(firstPresent(o, "clientOrderId", "client_order_id"))
				rep, _, err := decodeOndoOrderObject(o, OrderQuery{ClientOrderID: cid, ExchangeOrderID: oid}, now)
				if err != nil {
					return err
				}
				seq++
				if err := onEvent(PrivateEvent{Venue: VenueOndo, Kind: "order", Seq: seq, TsMs: rep.TsMs, Order: rep, RawAccount: c.cfg.AccountIDLabel}); err != nil {
					return err
				}
			}
		case "fillsPerps":
			arr, ok := env["data"].([]any)
			if !ok {
				return fmt.Errorf("%w: ondo fillsPerps missing data array", ErrMalformedPayload)
			}
			for _, item := range arr {
				m, ok := item.(map[string]any)
				if !ok {
					return fmt.Errorf("%w: ondo ws fill item not object", ErrMalformedPayload)
				}
				f, err := decodeOndoFillItem(m, now)
				if err != nil {
					return err
				}
				seq++
				if err := onEvent(PrivateEvent{Venue: VenueOndo, Kind: "fill", Seq: seq, TsMs: f.SettleTsMs, Fill: &f, RawAccount: c.cfg.AccountIDLabel}); err != nil {
					return err
				}
			}
		}
	}
}

func asHTTPError(err error, target **HTTPError) bool {
	if err == nil {
		return false
	}
	if he, ok := err.(*HTTPError); ok {
		*target = he
		return true
	}
	return false
}

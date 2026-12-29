package venuereadonly

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// EntropyReadOnlyConfig holds explicit read-only configuration for Entropy / Hyperliquid HIP-3 (`io:` DEX).
// Uses read-only Ethereum address (never requires or reads any write private key!).
type EntropyReadOnlyConfig struct {
	RestURL          string
	WsURL            string
	UserAddress      string // 0x + 40 hex chars
	Hip3Dex          string // e.g. "io"
	AttestSecret     string // Optional isolated read-only attestation secret for local mock verification
	Policy           EndpointPolicy
	HTTPTimeout      time.Duration
	HeartbeatTimeout time.Duration
	Clock            func() time.Time
}

// EntropyReadOnlyClient implements VenueReadOnlyClient for EntropyHl (`/info` + HL WS).
type EntropyReadOnlyClient struct {
	cfg  EntropyReadOnlyConfig
	http *http.Client
}

func NewEntropyReadOnlyClient(cfg EntropyReadOnlyConfig) (*EntropyReadOnlyClient, error) {
	if err := cfg.Policy.ValidateURL(cfg.RestURL); err != nil {
		return nil, err
	}
	if cfg.WsURL != "" {
		if err := cfg.Policy.ValidateURL(cfg.WsURL); err != nil {
			return nil, err
		}
	}
	if err := ValidateEthAddress(cfg.UserAddress); err != nil {
		return nil, err
	}
	cfg.UserAddress = strings.ToLower(strings.TrimSpace(cfg.UserAddress))
	cfg.Hip3Dex = strings.TrimSpace(cfg.Hip3Dex)
	timeout := cfg.HTTPTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	if cfg.HeartbeatTimeout <= 0 {
		cfg.HeartbeatTimeout = 15 * time.Second
	}
	cfg.RestURL = strings.TrimRight(cfg.RestURL, "/")
	return &EntropyReadOnlyClient{
		cfg:  cfg,
		http: &http.Client{Timeout: timeout},
	}, nil
}

func (c *EntropyReadOnlyClient) Venue() string     { return VenueEntropyHL }
func (c *EntropyReadOnlyClient) AccountID() string { return c.cfg.UserAddress }

func (c *EntropyReadOnlyClient) postInfo(ctx context.Context, payload map[string]any) ([]byte, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal entropy /info: %v", ErrMalformedPayload, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.RestURL+"/info", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.AttestSecret != "" {
		ts := nowMs(c.cfg.Clock)
		req.Header.Set("X-HL-READONLY-USER", c.cfg.UserAddress)
		req.Header.Set("X-HL-TIMESTAMP", strconv.FormatInt(ts, 10))
		req.Header.Set("X-HL-DIGEST", SignEntropyReadOnlyHeader(c.cfg.UserAddress, ts, body, c.cfg.AttestSecret))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: entropy POST /info: %v", ErrUpstreamHTTP, err)
	}
	return readHTTPResponse(VenueEntropyHL, resp)
}

func (c *EntropyReadOnlyClient) FetchAccountSnapshot(ctx context.Context) (*AccountSnapshot, error) {
	chReq := map[string]any{"type": "clearinghouseState", "user": c.cfg.UserAddress}
	ooReq := map[string]any{"type": "openOrders", "user": c.cfg.UserAddress}
	if c.cfg.Hip3Dex != "" {
		chReq["dex"] = c.cfg.Hip3Dex
		ooReq["dex"] = c.cfg.Hip3Dex
	}
	chRaw, err := c.postInfo(ctx, chReq)
	if err != nil {
		return nil, err
	}
	ooRaw, err := c.postInfo(ctx, ooReq)
	if err != nil {
		return nil, err
	}
	return ParseEntropyAccountSnapshot(chRaw, ooRaw, c.cfg.UserAddress, nowMs(c.cfg.Clock))
}

// ParseEntropyAccountSnapshot decodes Hyperliquid `/info` `clearinghouseState` + `openOrders`.
func ParseEntropyAccountSnapshot(chRaw, ooRaw []byte, expectedUser string, fallbackTs int64) (*AccountSnapshot, error) {
	var ch map[string]any
	if err := decodeJSONUseNumber(chRaw, &ch); err != nil {
		return nil, err
	}
	if uRaw := firstPresent(ch, "user", "account"); uRaw != nil {
		uStr, err := strictCanonicalScalarID(uRaw)
		if err != nil {
			return nil, err
		}
		if !strings.EqualFold(uStr, expectedUser) {
			return nil, fmt.Errorf("%w: entropy clearinghouseState user=%q expected=%q", ErrCrossAccount, uStr, expectedUser)
		}
	}
	assetPositions, ok := ch["assetPositions"].([]any)
	if !ok {
		return nil, fmt.Errorf("%w: entropy clearinghouseState missing assetPositions", ErrMalformedPayload)
	}
	var ordersArr []any
	if err := decodeJSONUseNumber(ooRaw, &ordersArr); err != nil {
		return nil, fmt.Errorf("%w: entropy openOrders expected array: %v", ErrMalformedPayload, err)
	}

	ms, _ := ch["marginSummary"].(map[string]any)
	cms, _ := ch["crossMarginSummary"].(map[string]any)
	equity, hasEq, err := firstFixedField(ms, cms, "accountValue")
	if err != nil {
		return nil, err
	}
	marginUsed, hasUsed, err := firstFixedField(ms, cms, "totalMarginUsed")
	if err != nil {
		return nil, err
	}
	avail, hasAvail, err := firstFixedField(ch, nil, "withdrawable")
	if err != nil {
		return nil, err
	}
	if !hasAvail && hasEq {
		if hasUsed {
			avail = equity - marginUsed
			if avail < 0 {
				avail = 0
			}
		} else {
			avail = equity
		}
		hasAvail = true
	}

	posMap := make(map[string]int64)
	entryPrices := make(map[string]*int64)
	for _, item := range assetPositions {
		wrap, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: entropy assetPosition not object", ErrMalformedPayload)
		}
		pos, ok := wrap["position"].(map[string]any)
		if !ok {
			pos = wrap
		}
		coin, ok := pos["coin"].(string)
		if !ok || strings.TrimSpace(coin) == "" {
			return nil, fmt.Errorf("%w: entropy position missing coin", ErrMalformedPayload)
		}
		sym := NormalizeSymbol(coin)
		sziRaw := pos["szi"]
		if sziRaw == nil {
			return nil, fmt.Errorf("%w: entropy position missing szi for %s", ErrMalformedPayload, sym)
		}
		szi, err := ParseSignedFixed1e8(sziRaw)
		if err != nil {
			return nil, err
		}
		if szi == 0 {
			continue
		}
		posMap[sym] += szi

		if epRaw := pos["entryPx"]; epRaw != nil {
			ep, err := ParseUnsignedFixed1e8(epRaw)
			if err != nil || ep <= 0 {
				return nil, fmt.Errorf("%w: entropy invalid entryPx for %s", ErrMalformedPayload, sym)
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

	openOrders := make([]SnapshotOpenOrder, 0, len(ordersArr))
	for _, item := range ordersArr {
		o, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: entropy openOrder not object", ErrMalformedPayload)
		}
		oid, err := strictCanonicalScalarID(firstPresent(o, "oid", "orderId"))
		if err != nil {
			return nil, err
		}
		cid, err := optionalCanonicalScalarID(firstPresent(o, "cloid", "clientOrderId"))
		if err != nil {
			return nil, err
		}
		coin, ok := o["coin"].(string)
		if !ok || strings.TrimSpace(coin) == "" {
			return nil, fmt.Errorf("%w: entropy openOrder missing coin", ErrMalformedPayload)
		}
		sym := NormalizeSymbol(coin)
		side, err := parseSide(o["side"], nil)
		if err != nil {
			return nil, err
		}
		sz, err := ParseUnsignedFixed1e8(o["sz"])
		if err != nil || sz <= 0 {
			return nil, fmt.Errorf("%w: entropy openOrder invalid sz", ErrMalformedPayload)
		}
		openOrders = append(openOrders, SnapshotOpenOrder{
			ExchangeOrderID: oid,
			ClientOrderID:   cid,
			Symbol:          sym,
			Side:            side,
			RemainingQty:    sz,
		})
	}
	if err := validateOpenOrderUniqueness(openOrders); err != nil {
		return nil, err
	}

	tsMs := fallbackTs
	if rawTs, ok := parseInt64Any(firstPresent(ch, "time", "timestamp")); ok {
		if n := NormalizeTimestampMs(rawTs); n > 0 {
			tsMs = n
		}
	}
	snap := &AccountSnapshot{
		Venue:               VenueEntropyHL,
		AccountID:           strPtr(strings.ToLower(expectedUser)),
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

func (c *EntropyReadOnlyClient) QueryOrder(ctx context.Context, q OrderQuery) (*OrderReport, bool, error) {
	var oidParam any
	if q.ExchangeOrderID != "" {
		if !IsCanonicalID(q.ExchangeOrderID) {
			return nil, false, fmt.Errorf("%w: non-canonical entropy oid", ErrNonCanonicalID)
		}
		if num, err := strconv.ParseUint(q.ExchangeOrderID, 10, 64); err == nil {
			oidParam = num
		} else if strings.HasPrefix(q.ExchangeOrderID, "0x") {
			oidParam = q.ExchangeOrderID
		} else {
			return nil, false, fmt.Errorf("%w: invalid entropy oid %q", ErrNonCanonicalID, q.ExchangeOrderID)
		}
	} else if q.ClientOrderID != "" && strings.HasPrefix(q.ClientOrderID, "0x") {
		oidParam = q.ClientOrderID
	} else {
		return nil, false, fmt.Errorf("%w: entropy orderStatus requires numeric oid or 0x cloid", ErrNonCanonicalID)
	}

	raw, err := c.postInfo(ctx, map[string]any{
		"type": "orderStatus",
		"user": c.cfg.UserAddress,
		"oid":  oidParam,
	})
	if err != nil {
		return nil, false, err
	}
	return ParseEntropyOrderStatus(raw, q, c.cfg.UserAddress, nowMs(c.cfg.Clock))
}

func ParseEntropyOrderStatus(raw []byte, q OrderQuery, expectedUser string, fallbackNow int64) (*OrderReport, bool, error) {
	var env map[string]any
	if err := decodeJSONUseNumber(raw, &env); err != nil {
		return nil, false, err
	}
	if uRaw := firstPresent(env, "user", "account"); uRaw != nil {
		uStr, err := strictCanonicalScalarID(uRaw)
		if err != nil {
			return nil, false, err
		}
		if !strings.EqualFold(uStr, expectedUser) {
			return nil, false, fmt.Errorf("%w: entropy orderStatus user=%q expected=%q", ErrCrossAccount, uStr, expectedUser)
		}
	}
	topStatus := asString(env["status"])
	if topStatus == "unknownOid" {
		return nil, false, nil
	}
	if topStatus != "order" {
		return nil, false, fmt.Errorf("%w: unexpected entropy orderStatus status=%q", ErrMalformedPayload, topStatus)
	}
	orderWrap, ok := env["order"].(map[string]any)
	if !ok {
		return nil, false, fmt.Errorf("%w: entropy orderStatus missing order wrapper", ErrMalformedPayload)
	}
	return decodeEntropyOrderWrap(orderWrap, q, fallbackNow)
}

func decodeEntropyOrderWrap(orderWrap map[string]any, q OrderQuery, fallbackNow int64) (*OrderReport, bool, error) {
	inner, ok := orderWrap["order"].(map[string]any)
	if !ok {
		return nil, false, fmt.Errorf("%w: entropy orderStatus missing inner order", ErrMalformedPayload)
	}
	oid, err := strictCanonicalScalarID(firstPresent(inner, "oid", "orderId"))
	if err != nil {
		return nil, false, err
	}
	cidPtr, err := optionalCanonicalScalarID(firstPresent(inner, "cloid", "clientOrderId"))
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
		return nil, false, fmt.Errorf("%w: entropy order missing canonical client_order_id", ErrNonCanonicalID)
	}
	origSz, err := ParseUnsignedFixed1e8(inner["origSz"])
	if err != nil {
		return nil, false, err
	}
	remSz, err := ParseUnsignedFixed1e8(inner["sz"])
	if err != nil || remSz > origSz {
		return nil, false, fmt.Errorf("%w: entropy invalid sz/origSz", ErrMalformedPayload)
	}
	filled := origSz - remSz

	var avgPx int64
	if filled > 0 {
		pxRaw := firstPresent(inner, "avgPx", "limitPx")
		if pxRaw == nil {
			return nil, false, fmt.Errorf("%w: entropy filled order missing avgPx/limitPx", ErrMalformedPayload)
		}
		v, err := ParseUnsignedFixed1e8(pxRaw)
		if err != nil || v <= 0 {
			return nil, false, fmt.Errorf("%w: entropy filled order invalid price", ErrMalformedPayload)
		}
		avgPx = v
	}
	ordStatusRaw := strings.ToLower(strings.TrimSpace(asString(orderWrap["status"])))
	var status string
	switch {
	case ordStatusRaw == "filled":
		if filled <= 0 {
			return nil, false, fmt.Errorf("%w: entropy filled status with zero filled qty", ErrMalformedPayload)
		}
		status = "filled"
	case ordStatusRaw == "open" || ordStatusRaw == "triggered":
		if filled > 0 {
			status = "partially_filled"
		} else {
			status = "resting"
		}
	case strings.Contains(ordStatusRaw, "cancel"):
		status = "cancelled"
	case strings.Contains(ordStatusRaw, "reject"):
		status = "rejected"
	case strings.Contains(ordStatusRaw, "expired"):
		status = "expired"
	default:
		status = "unknown"
	}

	tsMs := fallbackNow
	if rawTs, ok := parseInt64Any(firstPresent(orderWrap, "statusTimestamp", "timestamp")); ok {
		if n := NormalizeTimestampMs(rawTs); n > 0 {
			tsMs = n
		}
	}
	feeSt := FeeConfirmedZero()
	if filled > 0 {
		feeSt = FeeMissing()
	}
	return &OrderReport{
		Venue:           VenueEntropyHL,
		ClientOrderID:   resolvedCID,
		ExchangeOrderID: strPtr(oid),
		Status:          status,
		CumFilledQty:    filled,
		AvgFillPx:       avgPx,
		FeeStatus:       feeSt,
		TsMs:            tsMs,
	}, true, nil
}

func (c *EntropyReadOnlyClient) FetchFillsPaginated(ctx context.Context, afterCursor *string, sinceMs int64, limit int, maxPages int) (*PaginatedFillsResult, error) {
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
			return nil, fmt.Errorf("%w: non-canonical entropy initial cursor", ErrNonCanonicalID)
		}
		seenCursors[*afterCursor] = struct{}{}
		cursor = strPtr(*afterCursor)
	}

	var pages []HistoryPage
	var deduped []FillRecord
	fillIdx := make(map[string]int)
	dupCount := 0
	verifiedTs := int64(0)

	startTime := sinceMs
	for pageNo := 0; pageNo < maxPages; pageNo++ {
		reqBody := map[string]any{
			"type":            "userFillsByTime",
			"user":            c.cfg.UserAddress,
			"startTime":       startTime,
			"aggregateByTime": false,
			"limit":           limit,
		}
		if c.cfg.Hip3Dex != "" {
			reqBody["dex"] = c.cfg.Hip3Dex
		}
		if cursor != nil {
			reqBody["cursor"] = *cursor
		}
		raw, err := c.postInfo(ctx, reqBody)
		if err != nil {
			return nil, err
		}
		backfillTs := nowMs(c.cfg.Clock)
		page, nextCursor, nextStartMs, err := ParseEntropyFillsPage(raw, c.cfg.UserAddress, backfillTs, limit)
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
			return nil, fmt.Errorf("%w: entropy cursor=%q", ErrCursorLoop, nextCursor)
		}
		seenCursors[nextCursor] = struct{}{}
		cursor = strPtr(nextCursor)
		if nextStartMs > startTime {
			startTime = nextStartMs
		}
	}
	return nil, fmt.Errorf("%w: entropy fills exceeded max_pages=%d", ErrPaginationBroken, maxPages)
}

func ParseEntropyFillsPage(raw []byte, expectedUser string, backfillTsMs int64, limit int) (*FillPage, string, int64, error) {
	var list []any
	hasMore := false
	nextCursor := ""
	var env map[string]any
	if err := decodeJSONUseNumber(raw, &env); err == nil {
		if uRaw := firstPresent(env, "user", "account"); uRaw != nil {
			uStr, err := strictCanonicalScalarID(uRaw)
			if err != nil {
				return nil, "", 0, err
			}
			if !strings.EqualFold(uStr, expectedUser) {
				return nil, "", 0, fmt.Errorf("%w: entropy fills user=%q expected=%q", ErrCrossAccount, uStr, expectedUser)
			}
		}
		arr, ok := env["fills"].([]any)
		if !ok {
			arr, ok = env["data"].([]any)
		}
		if !ok {
			return nil, "", 0, fmt.Errorf("%w: entropy fills envelope missing fills/data array", ErrMalformedPayload)
		}
		list = arr
		if hm, ok := env["hasMore"].(bool); ok {
			hasMore = hm
		} else if hm, ok := env["has_more"].(bool); ok {
			hasMore = hm
		}
		nextCursor, _ = scalarID(firstPresent(env, "nextCursor", "next_cursor"))
		if hasMore && !IsCanonicalID(nextCursor) {
			return nil, "", 0, fmt.Errorf("%w: entropy fills hasMore=true without canonical nextCursor", ErrPaginationBroken)
		}
	} else {
		if err2 := decodeJSONUseNumber(raw, &list); err2 != nil {
			return nil, "", 0, err
		}
		if limit > 0 && len(list) >= limit {
			hasMore = true
		}
	}
	if hasMore && len(list) == 0 {
		return nil, "", 0, fmt.Errorf("%w: entropy fills hasMore=true with empty list", ErrPaginationBroken)
	}

	fills := make([]FillRecord, 0, len(list))
	var maxTs int64
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, "", 0, fmt.Errorf("%w: entropy fill item not object", ErrMalformedPayload)
		}
		f, err := decodeEntropyFillItem(m, backfillTsMs)
		if err != nil {
			return nil, "", 0, err
		}
		if f.SettleTsMs > maxTs {
			maxTs = f.SettleTsMs
		}
		fills = append(fills, f)
	}
	if nextCursor == "" {
		if maxTs > 0 {
			nextCursor = fmt.Sprintf("hl-ts:%d", maxTs)
		} else {
			nextCursor = fmt.Sprintf("hl-empty:%d", backfillTsMs)
		}
	}
	if !IsCanonicalID(nextCursor) {
		return nil, "", 0, fmt.Errorf("%w: invalid entropy nextCursor", ErrPaginationBroken)
	}
	return &FillPage{
		HasMore:          hasMore,
		Fills:            fills,
		NextCursor:       strPtr(nextCursor),
		HasMissingFields: false,
	}, nextCursor, maxTs, nil
}

func decodeEntropyFillItem(m map[string]any, backfillTsMs int64) (FillRecord, error) {
	fillID, err := strictCanonicalScalarID(firstPresent(m, "tid", "hash", "fillId", "id"))
	if err != nil {
		return FillRecord{}, err
	}
	coin, ok := m["coin"].(string)
	if !ok || strings.TrimSpace(coin) == "" {
		return FillRecord{}, fmt.Errorf("%w: entropy fill missing coin", ErrMalformedPayload)
	}
	sym := NormalizeSymbol(coin)
	side, err := parseSide(m["side"], nil)
	if err != nil {
		return FillRecord{}, err
	}
	qty, err := ParseUnsignedFixed1e8(firstPresent(m, "sz", "size"))
	if err != nil || qty <= 0 {
		return FillRecord{}, fmt.Errorf("%w: entropy fill invalid sz", ErrMalformedPayload)
	}
	px, err := ParseUnsignedFixed1e8(firstPresent(m, "px", "price"))
	if err != nil || px <= 0 {
		return FillRecord{}, fmt.Errorf("%w: entropy fill invalid px", ErrMalformedPayload)
	}
	rawTs, ok := parseInt64Any(firstPresent(m, "time", "timestamp"))
	if !ok {
		return FillRecord{}, fmt.Errorf("%w: entropy fill missing time", ErrMalformedPayload)
	}
	settleTs := NormalizeTimestampMs(rawTs)
	if settleTs <= 0 {
		return FillRecord{}, fmt.Errorf("%w: entropy fill invalid time", ErrMalformedPayload)
	}
	oid, err := optionalCanonicalScalarID(firstPresent(m, "oid", "orderId"))
	if err != nil {
		return FillRecord{}, err
	}
	cid, err := optionalCanonicalScalarID(firstPresent(m, "cloid", "clientOrderId"))
	if err != nil {
		return FillRecord{}, err
	}
	feeStatus, err := parseBulkFeeStatus(m, []string{"fee", "builderFee"})
	if err != nil {
		return FillRecord{}, err
	}
	return FillRecord{
		Venue:           VenueEntropyHL,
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

func (c *EntropyReadOnlyClient) StreamPrivate(ctx context.Context, onEvent func(PrivateEvent) error) error {
	if c.cfg.WsURL == "" {
		return fmt.Errorf("%w: entropy ws_url not configured", ErrMalformedPayload)
	}
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, c.cfg.WsURL, nil)
	if err != nil {
		return fmt.Errorf("%w: entropy ws dial: %v", ErrUpstreamHTTP, err)
	}
	defer conn.Close()
	go func() { <-ctx.Done(); _ = conn.Close() }()

	subs := []map[string]any{
		{"type": "webData2", "user": c.cfg.UserAddress},
		{"type": "orderUpdates", "user": c.cfg.UserAddress},
		{"type": "userFills", "user": c.cfg.UserAddress},
	}
	for _, s := range subs {
		if c.cfg.Hip3Dex != "" {
			s["dex"] = c.cfg.Hip3Dex
		}
		if err := conn.WriteJSON(map[string]any{
			"method":       "subscribe",
			"subscription": s,
		}); err != nil {
			return fmt.Errorf("%w: entropy ws subscribe: %v", ErrUpstreamHTTP, err)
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
		ch := asString(env["channel"])
		switch ch {
		case "ping":
			_ = conn.WriteJSON(map[string]any{"method": "pong"})
			continue
		case "pong", "subscriptionResponse":
			continue
		case "error":
			return fmt.Errorf("%w: entropy ws error: %s", ErrAuthFailed, string(msg))
		case "webData2":
			data, ok := env["data"].(map[string]any)
			if !ok {
				return fmt.Errorf("%w: entropy webData2 missing data", ErrMalformedPayload)
			}
			if uRaw := firstPresent(data, "user"); uRaw != nil {
				if !strings.EqualFold(asString(uRaw), c.cfg.UserAddress) {
					return fmt.Errorf("%w: entropy webData2 user=%v expected=%s", ErrCrossAccount, uRaw, c.cfg.UserAddress)
				}
			}
			chRaw, _ := json.Marshal(data["clearinghouseState"])
			ooRaw, _ := json.Marshal(data["openOrders"])
			snap, err := ParseEntropyAccountSnapshot(chRaw, ooRaw, c.cfg.UserAddress, nowMs(c.cfg.Clock))
			if err != nil {
				return err
			}
			seq++
			if err := onEvent(PrivateEvent{Venue: VenueEntropyHL, Kind: "snapshot", Seq: seq, TsMs: snap.TsMs, Snapshot: snap, RawAccount: c.cfg.UserAddress}); err != nil {
				return err
			}
		case "orderUpdates":
			arr, ok := env["data"].([]any)
			if !ok {
				return fmt.Errorf("%w: entropy orderUpdates missing data array", ErrMalformedPayload)
			}
			now := nowMs(c.cfg.Clock)
			for _, item := range arr {
				wrap, ok := item.(map[string]any)
				if !ok {
					return fmt.Errorf("%w: entropy orderUpdate item not object", ErrMalformedPayload)
				}
				inner, _ := wrap["order"].(map[string]any)
				oid := asString(firstPresent(inner, "oid", "orderId"))
				cid := asString(firstPresent(inner, "cloid", "clientOrderId"))
				rep, _, err := decodeEntropyOrderWrap(wrap, OrderQuery{ClientOrderID: cid, ExchangeOrderID: oid}, now)
				if err != nil {
					return err
				}
				seq++
				if err := onEvent(PrivateEvent{Venue: VenueEntropyHL, Kind: "order", Seq: seq, TsMs: rep.TsMs, Order: rep, RawAccount: c.cfg.UserAddress}); err != nil {
					return err
				}
			}
		case "userFills":
			data, ok := env["data"].(map[string]any)
			if !ok {
				return fmt.Errorf("%w: entropy userFills missing data", ErrMalformedPayload)
			}
			if uRaw := firstPresent(data, "user"); uRaw != nil {
				if !strings.EqualFold(asString(uRaw), c.cfg.UserAddress) {
					return fmt.Errorf("%w: entropy userFills user=%v expected=%s", ErrCrossAccount, uRaw, c.cfg.UserAddress)
				}
			}
			fillsArr, ok := data["fills"].([]any)
			if !ok {
				return fmt.Errorf("%w: entropy userFills missing fills array", ErrMalformedPayload)
			}
			now := nowMs(c.cfg.Clock)
			for _, item := range fillsArr {
				m, ok := item.(map[string]any)
				if !ok {
					return fmt.Errorf("%w: entropy userFill item not object", ErrMalformedPayload)
				}
				f, err := decodeEntropyFillItem(m, now)
				if err != nil {
					return err
				}
				seq++
				if err := onEvent(PrivateEvent{Venue: VenueEntropyHL, Kind: "fill", Seq: seq, TsMs: f.SettleTsMs, Fill: &f, RawAccount: c.cfg.UserAddress}); err != nil {
					return err
				}
			}
		}
	}
}

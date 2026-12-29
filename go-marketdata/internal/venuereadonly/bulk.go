package venuereadonly

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// BulkReadOnlyConfig holds explicit read-only credentials & endpoints for BULK Exchange.
// Never reads .env or production environment variables implicitly.
type BulkReadOnlyConfig struct {
	RestURL          string
	WsURL            string
	AccountPubkey    string             // Base58 account identity (also used as account_id)
	Ed25519PrivKey   ed25519.PrivateKey // Isolated test/read-only Ed25519 key for signed read headers & WS auth
	Policy           EndpointPolicy
	HTTPTimeout      time.Duration
	HeartbeatTimeout time.Duration
	Clock            func() time.Time
}

// BulkReadOnlyClient implements VenueReadOnlyClient for BULK (`POST /api/v1/account`, private WS `account`).
type BulkReadOnlyClient struct {
	cfg      BulkReadOnlyConfig
	http     *http.Client
	nonceSeq atomic.Uint64
}

func NewBulkReadOnlyClient(cfg BulkReadOnlyConfig) (*BulkReadOnlyClient, error) {
	if err := cfg.Policy.ValidateURL(cfg.RestURL); err != nil {
		return nil, err
	}
	if cfg.WsURL != "" {
		if err := cfg.Policy.ValidateURL(cfg.WsURL); err != nil {
			return nil, err
		}
	}
	if !IsCanonicalID(cfg.AccountPubkey) {
		return nil, fmt.Errorf("%w: invalid bulk account pubkey", ErrAuthFailed)
	}
	if len(cfg.Ed25519PrivKey) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("%w: bulk readonly client requires valid ed25519 key", ErrAuthFailed)
	}
	timeout := cfg.HTTPTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	if cfg.HeartbeatTimeout <= 0 {
		cfg.HeartbeatTimeout = 15 * time.Second
	}
	cfg.RestURL = strings.TrimRight(cfg.RestURL, "/")
	return &BulkReadOnlyClient{
		cfg:  cfg,
		http: &http.Client{Timeout: timeout},
	}, nil
}

func (c *BulkReadOnlyClient) Venue() string     { return VenueBulk }
func (c *BulkReadOnlyClient) AccountID() string { return c.cfg.AccountPubkey }

func (c *BulkReadOnlyClient) postAccount(ctx context.Context, payload map[string]any) ([]byte, error) {
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal bulk payload: %v", ErrMalformedPayload, err)
	}
	ts := nowMs(c.cfg.Clock)
	nonce := strconv.FormatUint(c.nonceSeq.Add(1), 10)
	sig, err := SignBulkReadOnlyEd25519(c.cfg.Ed25519PrivKey, c.cfg.AccountPubkey, ts, nonce, bodyBytes)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.RestURL+"/api/v1/account", bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-BULK-PUBKEY", c.cfg.AccountPubkey)
	req.Header.Set("X-BULK-TIMESTAMP", strconv.FormatInt(ts, 10))
	req.Header.Set("X-BULK-NONCE", nonce)
	req.Header.Set("X-BULK-SIGNATURE", sig)

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: bulk post /api/v1/account: %v", ErrUpstreamHTTP, err)
	}
	return readHTTPResponse(VenueBulk, resp)
}

func (c *BulkReadOnlyClient) FetchAccountSnapshot(ctx context.Context) (*AccountSnapshot, error) {
	raw, err := c.postAccount(ctx, map[string]any{
		"type": "fullAccount",
		"user": c.cfg.AccountPubkey,
	})
	if err != nil {
		return nil, err
	}
	return ParseBulkFullAccountSnapshot(raw, c.cfg.AccountPubkey, nowMs(c.cfg.Clock))
}

// ParseBulkFullAccountSnapshot decodes BULK `POST /api/v1/account` (`type: "fullAccount"`).
func ParseBulkFullAccountSnapshot(raw []byte, expectedAccountID string, fallbackTsMs int64) (*AccountSnapshot, error) {
	var parsed any
	if err := decodeJSONUseNumber(raw, &parsed); err != nil {
		return nil, err
	}
	var full map[string]any
	switch t := parsed.(type) {
	case []any:
		if len(t) == 0 {
			return nil, fmt.Errorf("%w: empty bulk fullAccount array", ErrMalformedPayload)
		}
		first, ok := t[0].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: bulk fullAccount[0] not object", ErrMalformedPayload)
		}
		full, _ = first["fullAccount"].(map[string]any)
	case map[string]any:
		if f, ok := t["fullAccount"].(map[string]any); ok {
			full = f
		}
	}
	if full == nil {
		return nil, fmt.Errorf("%w: missing bulk fullAccount object", ErrMalformedPayload)
	}
	if acctRaw, ok := full["account"]; ok && acctRaw != nil {
		acctStr, err := strictCanonicalScalarID(acctRaw)
		if err != nil {
			return nil, err
		}
		if acctStr != expectedAccountID {
			return nil, fmt.Errorf("%w: bulk account=%q expected=%q", ErrCrossAccount, acctStr, expectedAccountID)
		}
	} else if acctRaw, ok := full["user"]; ok && acctRaw != nil {
		acctStr, err := strictCanonicalScalarID(acctRaw)
		if err != nil {
			return nil, err
		}
		if acctStr != expectedAccountID {
			return nil, fmt.Errorf("%w: bulk user=%q expected=%q", ErrCrossAccount, acctStr, expectedAccountID)
		}
	}

	posArr, ok := full["positions"].([]any)
	if !ok {
		return nil, fmt.Errorf("%w: missing bulk positions array", ErrMalformedPayload)
	}
	ooArr, ok := full["openOrders"].([]any)
	if !ok {
		return nil, fmt.Errorf("%w: missing bulk openOrders array", ErrMalformedPayload)
	}

	marginObj, _ := full["margin"].(map[string]any)
	equity, hasEquity, err := firstFixedField(marginObj, full, "totalMargin", "totalBalance", "equity", "accountValue")
	if err != nil {
		return nil, err
	}
	marginUsed, hasUsed, err := firstFixedField(marginObj, full, "marginUsed")
	if err != nil {
		return nil, err
	}
	avail, hasAvail, err := firstFixedField(marginObj, full, "availableMargin", "availableBalance", "freeCollateral")
	if err != nil {
		return nil, err
	}
	if !hasAvail && hasEquity && hasUsed {
		avail = equity - marginUsed
		if avail < 0 {
			avail = 0
		}
		hasAvail = true
	}

	posMap := make(map[string]int64)
	entryPrices := make(map[string]*int64)
	for _, item := range posArr {
		p, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: bulk position not object", ErrMalformedPayload)
		}
		symRaw, ok := p["symbol"].(string)
		if !ok || strings.TrimSpace(symRaw) == "" {
			return nil, fmt.Errorf("%w: bulk position missing symbol", ErrMalformedPayload)
		}
		sym := NormalizeSymbol(symRaw)
		if !IsCanonicalID(sym) {
			return nil, fmt.Errorf("%w: invalid bulk symbol %q", ErrNonCanonicalID, symRaw)
		}
		szVal, exists := p["size"]
		if !exists {
			return nil, fmt.Errorf("%w: bulk position missing size for %s", ErrMalformedPayload, sym)
		}
		sz, err := ParseSignedFixed1e8(szVal)
		if err != nil {
			return nil, fmt.Errorf("%w: bulk position size for %s: %v", ErrMalformedPayload, sym, err)
		}
		if sideStr, ok := p["side"].(string); ok {
			switch strings.ToLower(strings.TrimSpace(sideStr)) {
			case "short", "sell":
				if sz > 0 {
					sz = -sz
				}
			case "long", "buy":
				if sz < 0 {
					sz = -sz
				}
			}
		}
		if sz == 0 {
			continue
		}
		posMap[sym] += sz

		// Missing entry price stays nil (never fabricated as 0).
		if epRaw := firstPresent(p, "entryPrice", "entryPx", "avgEntryPrice"); epRaw != nil {
			ep, err := ParseUnsignedFixed1e8(epRaw)
			if err != nil || ep <= 0 {
				return nil, fmt.Errorf("%w: invalid bulk entryPrice for %s", ErrMalformedPayload, sym)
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
			return nil, fmt.Errorf("%w: bulk openOrder not object", ErrMalformedPayload)
		}
		oid, err := strictCanonicalScalarID(firstPresent(o, "orderId", "oid"))
		if err != nil {
			return nil, err
		}
		cid, err := optionalCanonicalScalarID(firstPresent(o, "clientOrderId", "client_order_id", "cloid"))
		if err != nil {
			return nil, err
		}
		symRaw, ok := o["symbol"].(string)
		if !ok || strings.TrimSpace(symRaw) == "" {
			return nil, fmt.Errorf("%w: bulk openOrder missing symbol", ErrMalformedPayload)
		}
		sym := NormalizeSymbol(symRaw)
		remRaw := firstPresent(o, "remainingSize", "size", "sz", "originalSize")
		if remRaw == nil {
			return nil, fmt.Errorf("%w: bulk openOrder missing size", ErrMalformedPayload)
		}
		remSigned, err := ParseSignedFixed1e8(remRaw)
		if err != nil {
			return nil, err
		}
		rem := remSigned
		if rem < 0 {
			rem = -rem
		}
		side := "buy"
		if s, ok := o["side"].(string); ok {
			switch strings.ToLower(strings.TrimSpace(s)) {
			case "sell", "short", "ask", "a":
				side = "sell"
			case "buy", "long", "bid", "b":
				side = "buy"
			default:
				return nil, fmt.Errorf("%w: unknown bulk openOrder side %q", ErrMalformedPayload, s)
			}
		} else if remSigned < 0 {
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

	tsMs := fallbackTsMs
	if rawTs, ok := parseInt64Any(firstPresent(full, "timestamp", "ts", "tsMs")); ok {
		if n := NormalizeTimestampMs(rawTs); n > 0 {
			tsMs = n
		}
	}

	snap := &AccountSnapshot{
		Venue:               VenueBulk,
		AccountID:           strPtr(expectedAccountID),
		Positions:           positions,
		OpenOrders:          openOrders,
		TsMs:                tsMs,
		PositionEntryPrices: entryPrices,
	}
	if hasEquity {
		snap.EquityUSD = int64Ptr(equity)
	}
	if hasAvail {
		snap.AvailableMarginUSD = int64Ptr(avail)
	}
	return snap, nil
}

func (c *BulkReadOnlyClient) QueryOrder(ctx context.Context, q OrderQuery) (*OrderReport, bool, error) {
	if !IsCanonicalID(q.ClientOrderID) && !IsCanonicalID(q.ExchangeOrderID) {
		return nil, false, fmt.Errorf("%w: query requires canonical client or exchange order id", ErrNonCanonicalID)
	}
	now := nowMs(c.cfg.Clock)

	// 1. Check live openOrders via fullAccount
	fullRaw, err := c.postAccount(ctx, map[string]any{
		"type": "fullAccount",
		"user": c.cfg.AccountPubkey,
	})
	if err != nil {
		return nil, false, err
	}
	if rep, found, err := parseBulkOrderFromFullAccount(fullRaw, q, c.cfg.AccountPubkey, now); err != nil {
		return nil, false, err
	} else if found {
		return rep, true, nil
	}

	// 2. Check orderHistory
	histRaw, err := c.postAccount(ctx, map[string]any{
		"type":  "orderHistory",
		"user":  c.cfg.AccountPubkey,
		"limit": 100,
	})
	if err != nil {
		return nil, false, err
	}
	rep, found, err := parseBulkOrderFromHistory(histRaw, q, c.cfg.AccountPubkey, now)
	if err != nil {
		return nil, false, err
	}
	if found {
		return rep, true, nil
	}
	return nil, false, nil
}

func parseBulkOrderFromFullAccount(raw []byte, q OrderQuery, expectedAccount string, fallbackNow int64) (*OrderReport, bool, error) {
	// Also enforces account ownership & open order uniqueness.
	if _, err := ParseBulkFullAccountSnapshot(raw, expectedAccount, fallbackNow); err != nil {
		return nil, false, err
	}
	var parsed any
	_ = decodeJSONUseNumber(raw, &parsed)
	var full map[string]any
	switch t := parsed.(type) {
	case []any:
		if len(t) > 0 {
			if m, ok := t[0].(map[string]any); ok {
				full, _ = m["fullAccount"].(map[string]any)
			}
		}
	case map[string]any:
		full, _ = t["fullAccount"].(map[string]any)
	}
	ooArr, _ := full["openOrders"].([]any)
	for _, item := range ooArr {
		o, _ := item.(map[string]any)
		oid, _ := scalarID(firstPresent(o, "orderId", "oid"))
		cid, _ := scalarID(firstPresent(o, "clientOrderId", "client_order_id", "cloid"))
		if !orderMatchesQuery(q, oid, cid) {
			continue
		}
		if err := verifyConsistentOrderBinding(q, oid, cid); err != nil {
			return nil, false, err
		}
		return decodeBulkOrderReport(o, q, oid, cid, true, fallbackNow)
	}
	return nil, false, nil
}

func parseBulkOrderFromHistory(raw []byte, q OrderQuery, expectedAccount string, fallbackNow int64) (*OrderReport, bool, error) {
	var env map[string]any
	var list []any
	if err := decodeJSONUseNumber(raw, &env); err == nil {
		if acctRaw := firstPresent(env, "account", "user"); acctRaw != nil {
			acctStr, err := strictCanonicalScalarID(acctRaw)
			if err != nil {
				return nil, false, err
			}
			if acctStr != expectedAccount {
				return nil, false, fmt.Errorf("%w: bulk orderHistory account=%q expected=%q", ErrCrossAccount, acctStr, expectedAccount)
			}
		}
		arr, ok := env["data"].([]any)
		if !ok {
			return nil, false, fmt.Errorf("%w: bulk orderHistory missing data array", ErrMalformedPayload)
		}
		list = arr
	} else {
		if err2 := decodeJSONUseNumber(raw, &list); err2 != nil {
			return nil, false, err
		}
	}
	for _, item := range list {
		o, ok := item.(map[string]any)
		if !ok {
			return nil, false, fmt.Errorf("%w: bulk orderHistory entry not object", ErrMalformedPayload)
		}
		oid, err := strictCanonicalScalarID(firstPresent(o, "orderId", "oid"))
		if err != nil {
			return nil, false, err
		}
		cidPtr, err := optionalCanonicalScalarID(firstPresent(o, "clientOrderId", "client_order_id", "cloid"))
		if err != nil {
			return nil, false, err
		}
		cid := ""
		if cidPtr != nil {
			cid = *cidPtr
		}
		if !orderMatchesQuery(q, oid, cid) {
			continue
		}
		if err := verifyConsistentOrderBinding(q, oid, cid); err != nil {
			return nil, false, err
		}
		return decodeBulkOrderReport(o, q, oid, cid, false, fallbackNow)
	}
	return nil, false, nil
}

func decodeBulkOrderReport(o map[string]any, q OrderQuery, oid, cid string, isOpen bool, fallbackNow int64) (*OrderReport, bool, error) {
	if !IsCanonicalID(oid) || strings.HasPrefix(oid, "cid:") {
		return nil, false, fmt.Errorf("%w: invalid bulk oid %q", ErrNonCanonicalID, oid)
	}
	resolvedCID := cid
	if resolvedCID == "" {
		resolvedCID = q.ClientOrderID
	}
	if !IsCanonicalID(resolvedCID) {
		return nil, false, fmt.Errorf("%w: missing canonical client_order_id", ErrNonCanonicalID)
	}
	var filled int64
	if rawFilled := firstPresent(o, "executedSize", "filledSize", "filledSz", "totalSz"); rawFilled != nil {
		v, err := ParseSignedFixed1e8(rawFilled)
		if err != nil {
			return nil, false, err
		}
		if v < 0 {
			v = -v
		}
		filled = v
	}
	var avgPx int64
	if filled > 0 {
		rawPx := firstPresent(o, "avgPrice", "avgPx", "vwap", "price", "px")
		if rawPx == nil {
			return nil, false, fmt.Errorf("%w: bulk filled order missing execution price", ErrMalformedPayload)
		}
		v, err := ParseUnsignedFixed1e8(rawPx)
		if err != nil || v <= 0 {
			return nil, false, fmt.Errorf("%w: bulk filled order invalid price", ErrMalformedPayload)
		}
		avgPx = v
	}
	statusRaw := strings.ToLower(strings.TrimSpace(asString(o["status"])))
	status := mapBulkOrderStatus(statusRaw, isOpen, filled, q.ExpectedQty)
	if status == "filled" && filled <= 0 {
		return nil, false, fmt.Errorf("%w: bulk zero-qty filled status contradiction", ErrMalformedPayload)
	}
	feeStatus, err := parseBulkFeeStatus(o, []string{"fee", "takerFee", "makerFee"})
	if err != nil {
		return nil, false, err
	}
	tsMs := fallbackNow
	if rawTs, ok := parseInt64Any(firstPresent(o, "updatedAt", "timestamp", "time", "createdAt")); ok {
		if n := NormalizeTimestampMs(rawTs); n > 0 {
			tsMs = n
		}
	}
	var reason *string
	if r := strings.TrimSpace(asString(o["reason"])); r != "" {
		reason = &r
	}
	return &OrderReport{
		Venue:           VenueBulk,
		ClientOrderID:   resolvedCID,
		ExchangeOrderID: strPtr(oid),
		Status:          status,
		CumFilledQty:    filled,
		AvgFillPx:       avgPx,
		FeeStatus:       feeStatus,
		TsMs:            tsMs,
		Reason:          reason,
	}, true, nil
}

func mapBulkOrderStatus(raw string, isOpen bool, filled int64, expectedQty int64) string {
	switch raw {
	case "filled":
		return "filled"
	case "cancelled", "canceled":
		return "cancelled"
	case "expired":
		return "expired"
	case "pending_cancel", "cancelling", "canceling":
		return "pending_cancel"
	case "partiallyfilled", "partially_filled":
		if !isOpen {
			if expectedQty > 0 && filled >= expectedQty {
				return "filled"
			}
			return "cancelled"
		}
		return "partially_filled"
	case "resting", "working", "open", "new":
		if filled > 0 {
			return "partially_filled"
		}
		return "resting"
	default:
		if strings.HasPrefix(raw, "rejected") {
			return "rejected"
		}
		if isOpen {
			if filled > 0 {
				return "partially_filled"
			}
			return "resting"
		}
		return "unknown"
	}
}

func (c *BulkReadOnlyClient) FetchFillsPaginated(ctx context.Context, afterCursor *string, sinceMs int64, limit int, maxPages int) (*PaginatedFillsResult, error) {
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
			return nil, fmt.Errorf("%w: non-canonical initial cursor", ErrNonCanonicalID)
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
		reqBody := map[string]any{
			"type":  "fills",
			"user":  c.cfg.AccountPubkey,
			"limit": limit,
		}
		if cursor != nil {
			reqBody["cursor"] = *cursor
		}
		if sinceMs > 0 {
			reqBody["startTime"] = sinceMs
		}
		raw, err := c.postAccount(ctx, reqBody)
		if err != nil {
			return nil, err
		}
		backfillTs := nowMs(c.cfg.Clock)
		page, nextCursor, err := ParseBulkFillsPage(raw, c.cfg.AccountPubkey, backfillTs)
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
			return nil, fmt.Errorf("%w: bulk cursor=%q", ErrCursorLoop, nextCursor)
		}
		seenCursors[nextCursor] = struct{}{}
		cursor = strPtr(nextCursor)
	}
	return nil, fmt.Errorf("%w: bulk fills exceeded max_pages=%d", ErrPaginationBroken, maxPages)
}

// ParseBulkFillsPage parses one page of BULK `POST /api/v1/account` (`type: "fills"`).
func ParseBulkFillsPage(raw []byte, expectedAccount string, backfillTsMs int64) (*FillPage, string, error) {
	var env map[string]any
	if err := decodeJSONUseNumber(raw, &env); err != nil {
		return nil, "", err
	}
	if acctRaw := firstPresent(env, "account", "user"); acctRaw != nil {
		acctStr, err := strictCanonicalScalarID(acctRaw)
		if err != nil {
			return nil, "", err
		}
		if acctStr != expectedAccount {
			return nil, "", fmt.Errorf("%w: bulk fills account=%q expected=%q", ErrCrossAccount, acctStr, expectedAccount)
		}
	}
	arr, ok := env["data"].([]any)
	if !ok {
		return nil, "", fmt.Errorf("%w: bulk fills missing data array", ErrMalformedPayload)
	}
	hasMore := false
	var nextCursorRaw any
	if pageObj, ok := env["page"].(map[string]any); ok {
		if hm, ok := pageObj["hasMore"].(bool); ok {
			hasMore = hm
		}
		nextCursorRaw = firstPresent(pageObj, "nextCursor", "next_cursor")
	}
	if hm, ok := env["hasMore"].(bool); ok {
		hasMore = hm
	}
	if nextCursorRaw == nil {
		nextCursorRaw = firstPresent(env, "nextCursor", "next_cursor")
	}
	nextCursor, ok := scalarID(nextCursorRaw)
	if !ok || !IsCanonicalID(nextCursor) {
		return nil, "", fmt.Errorf("%w: bulk fills missing canonical nextCursor", ErrPaginationBroken)
	}
	if hasMore && len(arr) == 0 {
		return nil, "", fmt.Errorf("%w: bulk fills hasMore=true with empty data", ErrPaginationBroken)
	}

	fills := make([]FillRecord, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, "", fmt.Errorf("%w: bulk fill item not object", ErrMalformedPayload)
		}
		f, err := decodeBulkFillItem(m, backfillTsMs)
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

func decodeBulkFillItem(m map[string]any, backfillTsMs int64) (FillRecord, error) {
	var fillID string
	if slot, ok1 := scalarID(m["slot"]); ok1 {
		if seq, ok2 := scalarID(m["sequence"]); ok2 {
			fillID = fmt.Sprintf("slot:%s:%s", slot, seq)
		}
	}
	if fillID == "" {
		var err error
		fillID, err = strictCanonicalScalarID(firstPresent(m, "fillId", "fill_id", "tradeId", "trade_id", "executionId", "tid", "id"))
		if err != nil {
			return FillRecord{}, err
		}
	}
	if !IsCanonicalID(fillID) {
		return FillRecord{}, fmt.Errorf("%w: invalid bulk fill_id %q", ErrNonCanonicalID, fillID)
	}
	symRaw, ok := m["symbol"].(string)
	if !ok || strings.TrimSpace(symRaw) == "" {
		return FillRecord{}, fmt.Errorf("%w: bulk fill missing symbol", ErrMalformedPayload)
	}
	sym := NormalizeSymbol(symRaw)
	side, err := parseSide(m["side"], m["isBuy"])
	if err != nil {
		return FillRecord{}, err
	}
	qtyRaw := firstPresent(m, "amount", "size", "sz", "qty")
	if qtyRaw == nil {
		return FillRecord{}, fmt.Errorf("%w: bulk fill missing size", ErrMalformedPayload)
	}
	qtySigned, err := ParseSignedFixed1e8(qtyRaw)
	if err != nil || qtySigned == 0 {
		return FillRecord{}, fmt.Errorf("%w: bulk fill invalid size", ErrMalformedPayload)
	}
	if qtySigned < 0 {
		qtySigned = -qtySigned
	}
	pxRaw := firstPresent(m, "price", "px")
	if pxRaw == nil {
		return FillRecord{}, fmt.Errorf("%w: bulk fill missing price", ErrMalformedPayload)
	}
	px, err := ParseUnsignedFixed1e8(pxRaw)
	if err != nil || px <= 0 {
		return FillRecord{}, fmt.Errorf("%w: bulk fill invalid price", ErrMalformedPayload)
	}
	rawTs, ok := parseInt64Any(firstPresent(m, "timestamp", "time", "ts", "executedAt"))
	if !ok {
		return FillRecord{}, fmt.Errorf("%w: bulk fill missing timestamp", ErrMalformedPayload)
	}
	settleTs := NormalizeTimestampMs(rawTs)
	if settleTs <= 0 {
		return FillRecord{}, fmt.Errorf("%w: bulk fill invalid timestamp %d", ErrMalformedPayload, rawTs)
	}
	oid, err := optionalCanonicalScalarID(firstPresent(m, "orderId", "oid", "orderIdMaker", "orderIdTaker"))
	if err != nil {
		return FillRecord{}, err
	}
	cid, err := optionalCanonicalScalarID(firstPresent(m, "clientOrderId", "client_order_id", "cloid"))
	if err != nil {
		return FillRecord{}, err
	}
	feeKeys := []string{"fee", "takerFee", "makerFee"}
	if isMaker, ok := m["isMaker"].(bool); ok {
		if isMaker {
			feeKeys = []string{"makerFee", "fee"}
		} else {
			feeKeys = []string{"takerFee", "fee"}
		}
	}
	feeStatus, err := parseBulkFeeStatus(m, feeKeys)
	if err != nil {
		return FillRecord{}, err
	}
	return FillRecord{
		Venue:           VenueBulk,
		FillID:          fillID,
		ClientOrderID:   cid,
		ExchangeOrderID: oid,
		Symbol:          sym,
		Side:            side,
		Qty:             qtySigned,
		Price:           px,
		FeeStatus:       feeStatus,
		SettleTsMs:      settleTs,
		BackfillTsMs:    maxInt64(backfillTsMs, settleTs),
	}, nil
}

func (c *BulkReadOnlyClient) StreamPrivate(ctx context.Context, onEvent func(PrivateEvent) error) error {
	if c.cfg.WsURL == "" {
		return fmt.Errorf("%w: bulk ws_url not configured", ErrMalformedPayload)
	}
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, c.cfg.WsURL, nil)
	if err != nil {
		return fmt.Errorf("%w: bulk ws dial: %v", ErrUpstreamHTTP, err)
	}
	defer conn.Close()
	go func() { <-ctx.Done(); _ = conn.Close() }()

	ts := nowMs(c.cfg.Clock)
	nonce := strconv.FormatUint(c.nonceSeq.Add(1), 10)
	subObj := map[string]any{
		"method": "subscribe",
		"subscription": []map[string]any{
			{"type": "account", "user": c.cfg.AccountPubkey},
		},
	}
	subPayload, _ := json.Marshal(subObj)
	sig, err := SignBulkReadOnlyEd25519(c.cfg.Ed25519PrivKey, c.cfg.AccountPubkey, ts, nonce, subPayload)
	if err != nil {
		return err
	}
	subObj["auth"] = map[string]any{
		"pubkey":    c.cfg.AccountPubkey,
		"timestamp": ts,
		"nonce":     nonce,
		"signature": sig,
	}
	if err := conn.WriteJSON(subObj); err != nil {
		return fmt.Errorf("%w: bulk ws subscribe: %v", ErrUpstreamHTTP, err)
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
		case "pong", "subscribed":
			continue
		case "error":
			return fmt.Errorf("%w: bulk ws error: %s", ErrAuthFailed, string(msg))
		case "account":
			data, ok := env["data"].(map[string]any)
			if !ok {
				return fmt.Errorf("%w: bulk ws account missing data", ErrMalformedPayload)
			}
			if acctRaw := firstPresent(data, "account", "user"); acctRaw != nil {
				acctStr, err := strictCanonicalScalarID(acctRaw)
				if err != nil {
					return err
				}
				if acctStr != c.cfg.AccountPubkey {
					return fmt.Errorf("%w: bulk ws account=%q expected=%q", ErrCrossAccount, acctStr, c.cfg.AccountPubkey)
				}
			}
			seq++
			if s, ok := parseInt64Any(firstPresent(data, "seq", "sequence")); ok && s > 0 {
				seq = uint64(s)
			}
			evType := asString(data["type"])
			now := nowMs(c.cfg.Clock)
			switch evType {
			case "accountSnapshot":
				wrapped, _ := json.Marshal(map[string]any{"fullAccount": data})
				snap, err := ParseBulkFullAccountSnapshot(wrapped, c.cfg.AccountPubkey, now)
				if err != nil {
					return err
				}
				if err := onEvent(PrivateEvent{Venue: VenueBulk, Kind: "snapshot", Seq: seq, TsMs: snap.TsMs, Snapshot: snap, RawAccount: c.cfg.AccountPubkey}); err != nil {
					return err
				}
			case "orderUpdate":
				oid, err := strictCanonicalScalarID(firstPresent(data, "orderId", "oid"))
				if err != nil {
					return err
				}
				cidPtr, err := optionalCanonicalScalarID(firstPresent(data, "clientOrderId", "client_order_id", "cloid"))
				if err != nil {
					return err
				}
				cid := ""
				if cidPtr != nil {
					cid = *cidPtr
				}
				rep, _, err := decodeBulkOrderReport(data, OrderQuery{ClientOrderID: cid, ExchangeOrderID: oid}, oid, cid, false, now)
				if err != nil {
					return err
				}
				if err := onEvent(PrivateEvent{Venue: VenueBulk, Kind: "order", Seq: seq, TsMs: rep.TsMs, Order: rep, RawAccount: c.cfg.AccountPubkey}); err != nil {
					return err
				}
			case "fill":
				f, err := decodeBulkFillItem(data, now)
				if err != nil {
					return err
				}
				if err := onEvent(PrivateEvent{Venue: VenueBulk, Kind: "fill", Seq: seq, TsMs: f.SettleTsMs, Fill: &f, RawAccount: c.cfg.AccountPubkey}); err != nil {
					return err
				}
			default:
				// Support nested fields as observed in archive/bulk-us500-mm
				if snapObj, ok := data["accountSnapshot"].(map[string]any); ok {
					wrapped, _ := json.Marshal(map[string]any{"fullAccount": snapObj})
					snap, err := ParseBulkFullAccountSnapshot(wrapped, c.cfg.AccountPubkey, now)
					if err != nil {
						return err
					}
					if err := onEvent(PrivateEvent{Venue: VenueBulk, Kind: "snapshot", Seq: seq, TsMs: snap.TsMs, Snapshot: snap, RawAccount: c.cfg.AccountPubkey}); err != nil {
						return err
					}
				}
				if fObj, ok := data["fill"].(map[string]any); ok {
					f, err := decodeBulkFillItem(fObj, now)
					if err != nil {
						return err
					}
					if err := onEvent(PrivateEvent{Venue: VenueBulk, Kind: "fill", Seq: seq, TsMs: f.SettleTsMs, Fill: &f, RawAccount: c.cfg.AccountPubkey}); err != nil {
						return err
					}
				}
			}
		}
	}
}

// --- shared helpers used across venue adapters ---

func firstPresent(m map[string]any, keys ...string) any {
	if m == nil {
		return nil
	}
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			return v
		}
	}
	return nil
}

func firstFixedField(primary, secondary map[string]any, keys ...string) (int64, bool, error) {
	for _, k := range keys {
		if v := firstPresent(primary, k); v != nil {
			n, err := ParseSignedFixed1e8(v)
			return n, err == nil, err
		}
		if v := firstPresent(secondary, k); v != nil {
			n, err := ParseSignedFixed1e8(v)
			return n, err == nil, err
		}
	}
	return 0, false, nil
}

func parseBulkFeeStatus(m map[string]any, keys []string) (FeeStatus, error) {
	for _, k := range keys {
		if v := firstPresent(m, k); v != nil {
			raw, err := ParseSignedFixed1e8(v)
			if err != nil {
				return FeeMissing(), err
			}
			return FeeReported(raw), nil
		}
	}
	return FeeMissing(), nil
}

func parseSide(sideVal, isBuyVal any) (string, error) {
	if b, ok := isBuyVal.(bool); ok {
		if b {
			return "buy", nil
		}
		return "sell", nil
	}
	s := strings.ToLower(strings.TrimSpace(asString(sideVal)))
	switch s {
	case "buy", "bid", "long", "b":
		return "buy", nil
	case "sell", "ask", "short", "a":
		return "sell", nil
	default:
		return "", fmt.Errorf("%w: invalid side %q", ErrMalformedPayload, s)
	}
}

func asString(v any) string {
	s, ok := scalarID(v)
	if !ok {
		return ""
	}
	return s
}

func orderMatchesQuery(q OrderQuery, oid, cid string) bool {
	if q.ExchangeOrderID != "" && oid == q.ExchangeOrderID {
		return true
	}
	if q.ClientOrderID != "" && cid == q.ClientOrderID {
		return true
	}
	return false
}

func verifyConsistentOrderBinding(q OrderQuery, oid, cid string) error {
	if q.ExchangeOrderID != "" && oid != "" && oid != q.ExchangeOrderID {
		return fmt.Errorf("%w: contradictory exchange_order_id got=%q want=%q", ErrNonCanonicalID, oid, q.ExchangeOrderID)
	}
	if q.ClientOrderID != "" && cid != "" && cid != q.ClientOrderID {
		return fmt.Errorf("%w: contradictory client_order_id got=%q want=%q", ErrNonCanonicalID, cid, q.ClientOrderID)
	}
	return nil
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

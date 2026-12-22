package feed

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
)

// SafeSymbolAliases maps verified equivalent base symbols across the 5 venues.
// Rust still enforces a hard |mid_A/mid_B - 1| <= 1% identity guard to block collisions.
var SafeSymbolAliases = map[string]string{
	"XAU":      "GOLD",
	"XAUUSD":   "GOLD",
	"XAG":      "SILVER",
	"XAGUSD":   "SILVER",
	"WTI":      "CL",
	"USOIL":    "CL",
	"BRENTOIL": "BRENT",
	"UKOIL":    "BRENT",
	"SPACEX":   "SPCX",
	"OPENAI":   "OAI",
	"ANTHROPIC":"ANTH",
	"SP500":    "US500",
	"SPX500":   "US500",
	"NAS100":   "US100",
	"NDX100":   "US100",
}

// KnownRWASymbols classifies equities, commodities, FX, and pre-IPO stocks so fee tiers & RTH gates apply accurately.
var KnownRWASymbols = map[string]struct{}{
	"NVDA": {}, "TSLA": {}, "AAPL": {}, "MSFT": {}, "AMZN": {}, "GOOGL": {}, "GOOG": {},
	"META": {}, "PLTR": {}, "COIN": {}, "MSTR": {}, "HOOD": {}, "AMD": {}, "INTC": {},
	"MU": {}, "SNDK": {}, "CRCL": {}, "NFLX": {}, "ORCL": {}, "IBM": {}, "AVGO": {},
	"SPY": {}, "QQQ": {}, "IWM": {}, "US500": {}, "US100": {}, "US30": {}, "DXY": {},
	"GOLD": {}, "SILVER": {}, "CL": {}, "BRENT": {}, "NG": {}, "COPPER": {}, "PLATINUM": {}, "PALLADIUM": {},
	"EUR": {}, "GBP": {}, "JPY": {}, "CHF": {}, "AUD": {}, "CAD": {}, "KRW": {},
	"EURUSD": {}, "GBPUSD": {}, "USDJPY": {}, "USDCHF": {}, "AUDUSD": {}, "USDCAD": {}, "USDKRW": {},
	"SPCX": {}, "OAI": {}, "ANTH": {}, "STRIPE": {}, "DATABRICKS": {},
}

// NormBase normalizes an exchange-native symbol into a canonical base asset symbol.
func NormBase(raw string) string {
	s := strings.TrimSpace(strings.ToUpper(raw))
	if s == "" {
		return ""
	}
	// Strip HIP-3 DEX prefix (e.g. "IO:NVDA" -> "NVDA")
	if idx := strings.Index(s, ":"); idx >= 0 {
		s = s[idx+1:]
	}
	// Strip perpetual suffixes
	for _, suf := range []string{"-USD-PERP", "-USDC-PERP", "-USDT-PERP", "-PERP", "_PERP", "/PERP", "-USD", "-USDC", "-USDT", "_USD", "_USDC", "_USDT", "/USD", "/USDC", "/USDT"} {
		if strings.HasSuffix(s, suf) {
			s = strings.TrimSuffix(s, suf)
			break
		}
	}
	// Handle bare quote suffixes for long crypto pairs (e.g. "BTCUSDC", "ETHUSDT")
	for _, suf := range []string{"USDC", "USDT"} {
		if len(s) > len(suf)+1 && strings.HasSuffix(s, suf) {
			s = strings.TrimSuffix(s, suf)
			break
		}
	}
	// Keep FX pairs like EURUSD intact, strip trailing USD only if mapped or > 5 chars
	if alias, ok := SafeSymbolAliases[s]; ok {
		return alias
	}
	return s
}

// ClassifyCategory classifies a canonical symbol as "rwa" or "crypto".
func ClassifyCategory(canonical string) string {
	if _, ok := KnownRWASymbols[canonical]; ok {
		return protocol.CategoryRWA
	}
	return protocol.CategoryCrypto
}

// Arb5DiscoveryResult holds the dynamically discovered markets per venue and the overlapping universe.
type Arb5DiscoveryResult struct {
	ByVenue       map[string][]protocol.Arb5MarketSpec
	OverlapBySym  map[string][]protocol.Arb5MarketSpec
	OverlapSyms   []string
}

// Arb5Endpoints holds the REST base URLs for the 5 venues.
type Arb5Endpoints struct {
	BulkRest      string
	ArcusRest     string
	LighterRest   string
	EntropyRest   string
	EntropyDex    string
	RisexRest     string
}

func DefaultArb5Endpoints() Arb5Endpoints {
	return Arb5Endpoints{
		BulkRest:    "https://mainnet-api1.bulk.trade",
		ArcusRest:   "https://api.arcus.xyz",
		LighterRest: "https://mainnet.zklighter.elliot.ai",
		EntropyRest: "https://api.hyperliquid.xyz",
		EntropyDex:  "io",
		RisexRest:   "https://api.rise.trade",
	}
}

// DiscoverArb5Markets queries all 5 exchanges concurrently and computes all overlapping symbols (len(venues) >= minVenues).
func DiscoverArb5Markets(ctx context.Context, ep Arb5Endpoints, minVenues int) Arb5DiscoveryResult {
	if minVenues < 2 {
		minVenues = 2
	}
	client := &http.Client{Timeout: 12 * time.Second}
	res := Arb5DiscoveryResult{
		ByVenue:      make(map[string][]protocol.Arb5MarketSpec, 5),
		OverlapBySym: make(map[string][]protocol.Arb5MarketSpec),
	}

	type fetchOut struct {
		venue string
		specs []protocol.Arb5MarketSpec
		err   error
	}
	ch := make(chan fetchOut, 5)
	go func() {
		s, err := discoverBulk(ctx, client, ep.BulkRest)
		ch <- fetchOut{protocol.VenueBulk, s, err}
	}()
	go func() {
		s, err := discoverArcus(ctx, client, ep.ArcusRest)
		ch <- fetchOut{protocol.VenueArcus, s, err}
	}()
	go func() {
		s, err := discoverLighter(ctx, client, ep.LighterRest)
		ch <- fetchOut{protocol.VenueLighter, s, err}
	}()
	go func() {
		s, err := discoverEntropyHL(ctx, client, ep.EntropyRest, ep.EntropyDex)
		ch <- fetchOut{protocol.VenueEntropyHL, s, err}
	}()
	go func() {
		s, err := discoverRisex(ctx, client, ep.RisexRest)
		ch <- fetchOut{protocol.VenueRisex, s, err}
	}()

	bySym := make(map[string]map[string]protocol.Arb5MarketSpec)
	for i := 0; i < 5; i++ {
		out := <-ch
		if out.err != nil {
			slog.Warn("arb5 discovery failed for venue", "venue", out.venue, "err", out.err)
			continue
		}
		slog.Info("arb5 discovery completed for venue", "venue", out.venue, "markets", len(out.specs))
		for _, spec := range out.specs {
			if spec.Symbol == "" {
				continue
			}
			if _, ok := bySym[spec.Symbol]; !ok {
				bySym[spec.Symbol] = make(map[string]protocol.Arb5MarketSpec)
			}
			if _, exists := bySym[spec.Symbol][spec.Venue]; !exists {
				bySym[spec.Symbol][spec.Venue] = spec
			}
		}
	}

	for sym, venueMap := range bySym {
		if len(venueMap) < minVenues {
			continue
		}
		res.OverlapSyms = append(res.OverlapSyms, sym)
		specs := make([]protocol.Arb5MarketSpec, 0, len(venueMap))
		for _, spec := range venueMap {
			specs = append(specs, spec)
			res.ByVenue[spec.Venue] = append(res.ByVenue[spec.Venue], spec)
		}
		sort.Slice(specs, func(i, j int) bool { return specs[i].Venue < specs[j].Venue })
		res.OverlapBySym[sym] = specs
	}
	sort.Strings(res.OverlapSyms)
	for v := range res.ByVenue {
		sort.Slice(res.ByVenue[v], func(i, j int) bool { return res.ByVenue[v][i].Symbol < res.ByVenue[v][j].Symbol })
	}
	return res
}

func discoverBulk(ctx context.Context, client *http.Client, baseURL string) ([]protocol.Arb5MarketSpec, error) {
	url := strings.TrimRight(baseURL, "/") + "/api/v1/exchangeInfo"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("bulk exchangeInfo status %d", resp.StatusCode)
	}
	var raw []map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		var wrapped struct {
			Symbols []map[string]any `json:"symbols"`
			Markets []map[string]any `json:"markets"`
		}
		if err2 := json.Unmarshal(body, &wrapped); err2 != nil {
			return nil, fmt.Errorf("decode bulk exchangeInfo: %w", err)
		}
		if len(wrapped.Symbols) > 0 {
			raw = wrapped.Symbols
		} else {
			raw = wrapped.Markets
		}
	}
	out := make([]protocol.Arb5MarketSpec, 0, len(raw))
	for _, m := range raw {
		rawSym := firstString(m, "symbol", "name", "market")
		if rawSym == "" {
			continue
		}
		if status := strings.ToUpper(firstString(m, "status")); status != "" && status != "TRADING" && status != "ACTIVE" && status != "OPEN" {
			continue
		}
		sym := NormBase(rawSym)
		out = append(out, protocol.Arb5MarketSpec{
			Venue:            protocol.VenueBulk,
			Symbol:           sym,
			RawSymbol:        rawSym,
			MarketID:         rawSym,
			Category:         ClassifyCategory(sym),
			TickSize:         firstFloat(m, "tickSize", "tick_size", "priceIncrement"),
			StepSize:         firstFloat(m, "lotSize", "stepSize", "step_size", "sizeIncrement"),
			MinQty:           firstFloat(m, "minQty", "min_qty", "minOrderSize"),
			MinNotional:      firstFloat(m, "minNotional", "min_notional"),
			FundingIntervalH: 1.0,
		})
	}
	return out, nil
}

func discoverArcus(ctx context.Context, client *http.Client, baseURL string) ([]protocol.Arb5MarketSpec, error) {
	url := strings.TrimRight(baseURL, "/") + "/v1/markets"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("arcus markets status %d", resp.StatusCode)
	}
	var raw []map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		var wrapped struct {
			Data    []map[string]any `json:"data"`
			Markets []map[string]any `json:"markets"`
		}
		if err2 := json.Unmarshal(body, &wrapped); err2 != nil {
			return nil, fmt.Errorf("decode arcus markets: %w", err)
		}
		if len(wrapped.Markets) > 0 {
			raw = wrapped.Markets
		} else {
			raw = wrapped.Data
		}
	}
	out := make([]protocol.Arb5MarketSpec, 0, len(raw))
	for _, m := range raw {
		rawSym := firstString(m, "symbol", "market", "name")
		if rawSym == "" {
			continue
		}
		sym := NormBase(rawSym)
		cat := ClassifyCategory(sym)
		if c := strings.ToLower(firstString(m, "category", "assetClass", "asset_class")); strings.Contains(c, "rwa") || strings.Contains(c, "equit") || strings.Contains(c, "stock") || strings.Contains(c, "commod") || strings.Contains(c, "fx") {
			cat = protocol.CategoryRWA
		}
		out = append(out, protocol.Arb5MarketSpec{
			Venue:            protocol.VenueArcus,
			Symbol:           sym,
			RawSymbol:        rawSym,
			MarketID:         firstString(m, "marketId", "market_id", "id", "symbol"),
			Category:         cat,
			TickSize:         firstFloat(m, "tickSize", "tick_size"),
			StepSize:         firstFloat(m, "stepSize", "step_size", "lotSize"),
			MinQty:           firstFloat(m, "minOrderSize", "min_qty"),
			MinNotional:      firstFloat(m, "minNotional", "min_notional"),
			FundingIntervalH: 1.0,
		})
	}
	return out, nil
}

func discoverLighter(ctx context.Context, client *http.Client, baseURL string) ([]protocol.Arb5MarketSpec, error) {
	url := strings.TrimRight(baseURL, "/") + "/api/v1/orderBookDetails"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("lighter orderBookDetails status %d", resp.StatusCode)
	}
	var payload struct {
		OrderBookDetails []map[string]any `json:"order_book_details"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode lighter orderBookDetails: %w", err)
	}
	out := make([]protocol.Arb5MarketSpec, 0, len(payload.OrderBookDetails))
	for _, m := range payload.OrderBookDetails {
		if status := strings.ToLower(firstString(m, "status")); status != "" && status != "active" {
			continue
		}
		if mtype := strings.ToLower(firstString(m, "market_type")); mtype != "" && mtype != "perp" {
			continue
		}
		rawSym := firstString(m, "symbol")
		if rawSym == "" {
			continue
		}
		sym := NormBase(rawSym)
		priceDec := int(firstFloat(m, "price_decimals", "supported_price_decimals"))
		sizeDec := int(firstFloat(m, "size_decimals", "supported_size_decimals"))
		tick := 0.0
		if priceDec > 0 {
			tick = math.Pow10(-priceDec)
		}
		step := 0.0
		if sizeDec > 0 {
			step = math.Pow10(-sizeDec)
		}
		out = append(out, protocol.Arb5MarketSpec{
			Venue:            protocol.VenueLighter,
			Symbol:           sym,
			RawSymbol:        rawSym,
			MarketID:         firstString(m, "market_id"),
			Category:         ClassifyCategory(sym),
			TickSize:         tick,
			StepSize:         step,
			MinQty:           firstFloat(m, "min_base_amount"),
			MinNotional:      firstFloat(m, "min_quote_amount"),
			FundingIntervalH: 1.0,
		})
	}
	return out, nil
}

func discoverEntropyHL(ctx context.Context, client *http.Client, baseURL, dex string) ([]protocol.Arb5MarketSpec, error) {
	if dex == "" {
		dex = "io"
	}
	infoURL := strings.TrimRight(baseURL, "/") + "/info"

	// 1. Resolve perp_dex_index for HIP-3 asset ID formula: 100000 + perp_dex_index * 10000 + idx
	dexIdx := 0
	if rawDexs, err := postJSON(ctx, client, infoURL, map[string]any{"type": "perpDexs"}); err == nil {
		var dexs []json.RawMessage
		if json.Unmarshal(rawDexs, &dexs) == nil {
			for i, item := range dexs {
				var obj struct {
					Name string `json:"name"`
				}
				if json.Unmarshal(item, &obj) == nil && strings.EqualFold(obj.Name, dex) {
					dexIdx = i
					break
				}
			}
		}
	}

	// 2. Fetch metaAndAssetCtxs for the HIP-3 dex
	body, err := postJSON(ctx, client, infoURL, map[string]any{"type": "metaAndAssetCtxs", "dex": dex})
	if err != nil {
		return nil, err
	}
	var tuple []json.RawMessage
	if err := json.Unmarshal(body, &tuple); err != nil || len(tuple) < 1 {
		return nil, fmt.Errorf("decode entropy metaAndAssetCtxs: %w", err)
	}
	var meta struct {
		Universe []struct {
			Name       string `json:"name"`
			SzDecimals int    `json:"szDecimals"`
			GrowthMode string `json:"growthMode"`
		} `json:"universe"`
	}
	if err := json.Unmarshal(tuple[0], &meta); err != nil {
		return nil, fmt.Errorf("decode entropy universe: %w", err)
	}

	out := make([]protocol.Arb5MarketSpec, 0, len(meta.Universe))
	for idx, u := range meta.Universe {
		rawSym := u.Name
		if !strings.Contains(rawSym, ":") {
			rawSym = dex + ":" + rawSym
		}
		sym := NormBase(rawSym)
		assetID := 100000 + dexIdx*10000 + idx
		step := math.Pow10(-u.SzDecimals)
		growthOn := strings.EqualFold(u.GrowthMode, "enabled") || strings.EqualFold(u.GrowthMode, "on") || strings.EqualFold(u.GrowthMode, "true")
		out = append(out, protocol.Arb5MarketSpec{
			Venue:            protocol.VenueEntropyHL,
			Symbol:           sym,
			RawSymbol:        rawSym,
			MarketID:         strconv.Itoa(assetID),
			Category:         ClassifyCategory(sym),
			StepSize:         step,
			FundingIntervalH: 1.0,
			GrowthMode:       growthOn,
		})
	}
	return out, nil
}

func discoverRisex(ctx context.Context, client *http.Client, baseURL string) ([]protocol.Arb5MarketSpec, error) {
	url := strings.TrimRight(baseURL, "/") + "/v1/markets"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("risex markets status %d", resp.StatusCode)
	}
	var raw []map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		var wrapped struct {
			Data    []map[string]any `json:"data"`
			Markets []map[string]any `json:"markets"`
		}
		if err2 := json.Unmarshal(body, &wrapped); err2 != nil {
			return nil, fmt.Errorf("decode risex markets: %w", err)
		}
		if len(wrapped.Markets) > 0 {
			raw = wrapped.Markets
		} else {
			raw = wrapped.Data
		}
	}
	out := make([]protocol.Arb5MarketSpec, 0, len(raw))
	for _, m := range raw {
		rawSym := firstString(m, "symbol", "market", "name", "ticker")
		if rawSym == "" {
			continue
		}
		sym := NormBase(rawSym)
		out = append(out, protocol.Arb5MarketSpec{
			Venue:            protocol.VenueRisex,
			Symbol:           sym,
			RawSymbol:        rawSym,
			MarketID:         firstString(m, "market_id", "marketId", "id", "symbol"),
			Category:         ClassifyCategory(sym),
			TickSize:         firstFloat(m, "tick_size", "tickSize", "price_step"),
			StepSize:         firstFloat(m, "step_size", "stepSize", "size_step"),
			MinQty:           firstFloat(m, "min_size", "min_qty", "minOrderSize"),
			MinNotional:      firstFloat(m, "min_notional", "minNotional"),
			FundingIntervalH: 1.0,
		})
	}
	return out, nil
}

func postJSON(ctx context.Context, client *http.Client, url string, payload any) ([]byte, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("POST %s status %d", url, resp.StatusCode)
	}
	return body, nil
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch t := v.(type) {
		case string:
			if strings.TrimSpace(t) != "" {
				return strings.TrimSpace(t)
			}
		case float64:
			return strconv.FormatInt(int64(t), 10)
		}
	}
	return ""
}

func firstFloat(m map[string]any, keys ...string) float64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch t := v.(type) {
		case float64:
			return t
		case string:
			if f, err := strconv.ParseFloat(strings.TrimSpace(t), 64); err == nil {
				return f
			}
		}
	}
	return 0
}

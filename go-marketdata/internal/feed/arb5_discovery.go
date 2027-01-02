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
	"XAU":       "GOLD",
	"XAUUSD":    "GOLD",
	"XAG":       "SILVER",
	"XAGUSD":    "SILVER",
	"WTI":       "CL",
	"USOIL":     "CL",
	"BRENTOIL":  "BRENT",
	"UKOIL":     "BRENT",
	"SPACEX":    "SPCX",
	"OPENAI":    "OAI",
	"ANTHROPIC": "ANTH",
	"SP500":     "US500",
	"SPX500":    "US500",
	"NAS100":    "US100",
	"NDX100":    "US100",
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
	// Strip Ondo Perps ".P" suffix (e.g. "NVDA-USD.P" -> "NVDA-USD")
	s = strings.TrimSuffix(s, ".P")
	// Strip perpetual suffixes
	for _, suf := range []string{
		"-USD-PERP", "-USDC-PERP", "-USDT-PERP",
		"-PERP", "_PERP", "/PERP",
		"-USD", "-USDC", "-USDT",
		"_USD", "_USDC", "_USDT",
		"/USD", "/USDC", "/USDT",
	} {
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
	ByVenue      map[string][]protocol.Arb5MarketSpec
	OverlapBySym map[string][]protocol.Arb5MarketSpec
	OverlapSyms  []string
}

// Arb5Endpoints holds the REST base URLs for the 5 venues.
type Arb5Endpoints struct {
	BulkRest    string
	ArcusRest   string
	LighterRest string
	EntropyRest string
	EntropyDex  string
	RisexRest   string
	OndoRest    string
}

func DefaultArb5Endpoints() Arb5Endpoints {
	return Arb5Endpoints{
		BulkRest:    "https://mainnet-api1.bulk.trade",
		ArcusRest:   "https://api.arcus.xyz",
		LighterRest: "https://mainnet.zklighter.elliot.ai",
		EntropyRest: "https://api.hyperliquid.xyz",
		EntropyDex:  "io",
		RisexRest:   "https://api.rise.trade",
		OndoRest:    "https://api.ondoperps.xyz",
	}
}

// DiscoverArb5Markets queries all supported exchanges concurrently and computes all overlapping symbols (len(venues) >= minVenues).
func DiscoverArb5Markets(ctx context.Context, ep Arb5Endpoints, minVenues int) Arb5DiscoveryResult {
	if minVenues < 2 {
		minVenues = 2
	}
	client := &http.Client{Timeout: 12 * time.Second}
	res := Arb5DiscoveryResult{
		ByVenue:      make(map[string][]protocol.Arb5MarketSpec, 6),
		OverlapBySym: make(map[string][]protocol.Arb5MarketSpec),
	}

	type fetchOut struct {
		venue string
		specs []protocol.Arb5MarketSpec
		err   error
	}
	ch := make(chan fetchOut, 6)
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
	go func() {
		s, err := discoverOndo(ctx, client, ep.OndoRest)
		ch <- fetchOut{protocol.VenueOndo, s, err}
	}()

	bySym := make(map[string]map[string]protocol.Arb5MarketSpec)
	for i := 0; i < 6; i++ {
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
		rawSym := arb5FirstString(m, "symbol", "name", "market")
		if rawSym == "" {
			continue
		}
		if status := strings.ToUpper(arb5FirstString(m, "status")); status != "" && status != "TRADING" && status != "ACTIVE" && status != "OPEN" {
			continue
		}
		sym := NormBase(rawSym)
		tick := arb5FirstFloat(m, "tickSize", "tick_size", "priceIncrement")
		step := arb5FirstFloat(m, "lotSize", "stepSize", "step_size", "sizeIncrement")
		mult := arb5FirstFloat(m, "contractMultiplier", "contract_multiplier", "contractSize", "contract_size", "multiplier")
		if mult <= 0 {
			mult = 1.0
		}
		intervalH := arb5FirstFloat(m, "fundingIntervalHours", "funding_interval_hours", "funding_interval_h")
		if intervalH <= 0 {
			intervalH = 1.0
		}
		out = append(out, protocol.Arb5MarketSpec{
			Venue:              protocol.VenueBulk,
			Symbol:             sym,
			RawSymbol:          rawSym,
			MarketID:           rawSym,
			Category:           ClassifyCategory(sym),
			ContractMultiplier: mult,
			TickSize:           tick,
			StepSize:           step,
			PriceDecimals:      protocol.DecimalsFromIncrement(tick),
			QtyDecimals:        protocol.DecimalsFromIncrement(step),
			MinQty:             arb5FirstFloat(m, "minQty", "min_qty", "minOrderSize"),
			MinNotional:        arb5FirstFloat(m, "minNotional", "min_notional"),
			FundingIntervalH:   intervalH,
			FundingIntervalSec: int64(math.Round(intervalH * 3600.0)),
		})
	}
	return out, nil
}

// ParseArcusMarketsPayload decodes Arcus `GET /v1/markets` JSON (`{"markets":[{"marketDisplayName":...,"marketId":...}]}`).
func ParseArcusMarketsPayload(body []byte) ([]protocol.Arb5MarketSpec, []map[string]any, error) {
	raw, err := arb5ExtractMarketsArray(body)
	if err != nil {
		return nil, nil, fmt.Errorf("decode arcus markets: %w", err)
	}
	out := make([]protocol.Arb5MarketSpec, 0, len(raw))
	for _, m := range raw {
		// Arcus mainnet returns `marketDisplayName` (e.g. "BTC-USD", "NVDA-USD")
		rawSym := arb5FirstString(m, "marketDisplayName", "market_display_name", "displayName", "symbol", "market", "name")
		if rawSym == "" {
			continue
		}
		if status := strings.ToUpper(arb5FirstString(m, "status")); status != "" &&
			status != "ONLINE" && status != "ACTIVE" && status != "TRADING" && status != "OPEN" {
			continue
		}
		sym := NormBase(rawSym)
		cat := ClassifyCategory(sym)
		if c := strings.ToLower(arb5FirstString(m, "category", "assetClass", "asset_class")); strings.Contains(c, "rwa") || strings.Contains(c, "equit") || strings.Contains(c, "stock") || strings.Contains(c, "commod") || strings.Contains(c, "fx") {
			cat = protocol.CategoryRWA
		}
		tick := arb5FirstFloat(m, "tickSize", "tick_size")
		step := arb5FirstFloat(m, "stepSize", "step_size", "lotSize")
		mult := arb5FirstFloat(m, "contractMultiplier", "contract_multiplier", "contractSize", "contract_size", "multiplier")
		if mult <= 0 {
			mult = 1.0
		}
		out = append(out, protocol.Arb5MarketSpec{
			Venue:              protocol.VenueArcus,
			Symbol:             sym,
			RawSymbol:          rawSym,
			MarketID:           arb5FirstString(m, "marketId", "market_id", "id", "marketDisplayName", "symbol"),
			Category:           cat,
			ContractMultiplier: mult,
			TickSize:           tick,
			StepSize:           step,
			PriceDecimals:      protocol.DecimalsFromIncrement(tick),
			QtyDecimals:        protocol.DecimalsFromIncrement(step),
			MinQty:             arb5FirstFloat(m, "minOrderSize", "min_order_size", "min_qty"),
			MinNotional:        arb5FirstFloat(m, "minOrderNotional", "minNotional", "min_notional"),
			FundingIntervalH:   1.0,
			FundingIntervalSec: 3600,
		})
	}
	return out, raw, nil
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
	specs, _, err := ParseArcusMarketsPayload(body)
	return specs, err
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
		if status := strings.ToLower(arb5FirstString(m, "status")); status != "" && status != "active" {
			continue
		}
		if mtype := strings.ToLower(arb5FirstString(m, "market_type")); mtype != "" && mtype != "perp" {
			continue
		}
		rawSym := arb5FirstString(m, "symbol")
		if rawSym == "" {
			continue
		}
		sym := NormBase(rawSym)
		priceDec, hasPriceDec := arb5FirstInt(m, "price_decimals", "supported_price_decimals")
		sizeDec, hasSizeDec := arb5FirstInt(m, "size_decimals", "supported_size_decimals")
		tick := 0.0
		if hasPriceDec && priceDec >= 0 {
			tick = math.Pow10(-priceDec)
		}
		step := 0.0
		if hasSizeDec && sizeDec >= 0 {
			step = math.Pow10(-sizeDec)
		}
		out = append(out, protocol.Arb5MarketSpec{
			Venue:              protocol.VenueLighter,
			Symbol:             sym,
			RawSymbol:          rawSym,
			MarketID:           arb5FirstString(m, "market_id"),
			Category:           ClassifyCategory(sym),
			ContractMultiplier: 1.0,
			TickSize:           tick,
			StepSize:           step,
			PriceDecimals:      priceDec,
			QtyDecimals:        sizeDec,
			MinQty:             arb5FirstFloat(m, "min_base_amount"),
			MinNotional:        arb5FirstFloat(m, "min_quote_amount"),
			FundingIntervalH:   1.0,
			FundingIntervalSec: 3600,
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
	if rawDexs, err := arb5PostJSON(ctx, client, infoURL, map[string]any{"type": "perpDexs"}); err == nil {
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
	body, err := arb5PostJSON(ctx, client, infoURL, map[string]any{"type": "metaAndAssetCtxs", "dex": dex})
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
			Venue:              protocol.VenueEntropyHL,
			Symbol:             sym,
			RawSymbol:          rawSym,
			MarketID:           strconv.Itoa(assetID),
			Category:           ClassifyCategory(sym),
			ContractMultiplier: 1.0,
			StepSize:           step,
			QtyDecimals:        u.SzDecimals,
			MinQty:             step,
			MinNotional:        10.0,
			FundingIntervalH:   1.0,
			FundingIntervalSec: 3600,
			GrowthMode:         growthOn,
		})
	}
	return out, nil
}

// ParseRisexMarketsPayload decodes RISEx `GET /v1/markets` JSON (`{"data":{"markets":[...]}}` or `{"markets":[...]}`).
func ParseRisexMarketsPayload(body []byte) ([]protocol.Arb5MarketSpec, []map[string]any, error) {
	raw, err := arb5ExtractMarketsArray(body)
	if err != nil {
		return nil, nil, fmt.Errorf("decode risex markets: %w", err)
	}
	out := make([]protocol.Arb5MarketSpec, 0, len(raw))
	for _, m := range raw {
		cfgMap, _ := m["config"].(map[string]any)
		// Match risex-arcus-open/risex_client.py::_extract_base priority
		rawSym := ""
		if cfgMap != nil {
			rawSym = arb5FirstString(cfgMap, "name", "symbol")
		}
		if rawSym == "" {
			rawSym = arb5FirstString(m, "display_name", "base_asset_symbol", "underlying", "symbol", "market", "name", "ticker")
		}
		if rawSym == "" {
			continue
		}
		mid := arb5FirstString(m, "market_id", "marketId", "id")
		if mid == "" {
			mid = rawSym
		}
		sym := NormBase(rawSym)
		tick := arb5FirstFloat(cfgMap, "step_price", "tick_size", "tickSize")
		if tick == 0 {
			tick = arb5FirstFloat(m, "step_price", "tick_size", "tickSize", "price_step")
		}
		step := arb5FirstFloat(cfgMap, "step_size", "stepSize")
		if step == 0 {
			step = arb5FirstFloat(m, "step_size", "stepSize", "size_step")
		}
		minQty := arb5FirstFloat(cfgMap, "min_order_size", "min_size", "min_qty")
		if minQty == 0 {
			minQty = arb5FirstFloat(m, "min_order_size", "min_size", "min_qty", "minOrderSize")
		}
		minNotional := arb5FirstFloat(cfgMap, "min_notional", "minNotional")
		if minNotional == 0 {
			minNotional = arb5FirstFloat(m, "min_notional", "minNotional")
		}
		out = append(out, protocol.Arb5MarketSpec{
			Venue:              protocol.VenueRisex,
			Symbol:             sym,
			RawSymbol:          rawSym,
			MarketID:           mid,
			Category:           ClassifyCategory(sym),
			ContractMultiplier: 1.0,
			TickSize:           tick,
			StepSize:           step,
			PriceDecimals:      protocol.DecimalsFromIncrement(tick),
			QtyDecimals:        protocol.DecimalsFromIncrement(step),
			MinQty:             minQty,
			MinNotional:        minNotional,
			FundingIntervalH:   1.0,
			FundingIntervalSec: 3600,
		})
	}
	return out, raw, nil
}

func discoverRisex(ctx context.Context, client *http.Client, baseURL string) ([]protocol.Arb5MarketSpec, error) {
	url := strings.TrimRight(baseURL, "/") + "/v1/markets"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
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
	specs, _, err := ParseRisexMarketsPayload(body)
	return specs, err
}

// arb5ExtractMarketsArray handles all common REST shapes:
// - `[...]`
// - `{"markets": [...]}`
// - `{"data": [...]}`
// - `{"data": {"markets": [...]}}` (RISEx mainnet)
func arb5ExtractMarketsArray(body []byte) ([]map[string]any, error) {
	var list []map[string]any
	if err := json.Unmarshal(body, &list); err == nil {
		return list, nil
	}
	var env struct {
		Markets []map[string]any `json:"markets"`
		Symbols []map[string]any `json:"symbols"`
		Data    json.RawMessage  `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, err
	}
	if len(env.Markets) > 0 {
		return env.Markets, nil
	}
	if len(env.Symbols) > 0 {
		return env.Symbols, nil
	}
	if len(env.Data) > 0 && string(env.Data) != "null" {
		if err := json.Unmarshal(env.Data, &list); err == nil {
			return list, nil
		}
		var nested struct {
			Markets []map[string]any `json:"markets"`
			Symbols []map[string]any `json:"symbols"`
		}
		if err := json.Unmarshal(env.Data, &nested); err == nil {
			if len(nested.Markets) > 0 {
				return nested.Markets, nil
			}
			if len(nested.Symbols) > 0 {
				return nested.Symbols, nil
			}
			return []map[string]any{}, nil
		}
	}
	return nil, fmt.Errorf("no markets array found in response")
}

func arb5PostJSON(ctx context.Context, client *http.Client, url string, payload any) ([]byte, error) {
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

func arb5FirstString(m map[string]any, keys ...string) string {
	if m == nil {
		return ""
	}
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
		case json.Number:
			if strings.TrimSpace(t.String()) != "" {
				return strings.TrimSpace(t.String())
			}
		case float64:
			return strconv.FormatInt(int64(t), 10)
		}
	}
	return ""
}

func arb5FirstInt(m map[string]any, keys ...string) (int, bool) {
	if m == nil {
		return 0, false
	}
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch t := v.(type) {
		case float64:
			return int(math.Round(t)), true
		case int:
			return t, true
		case int64:
			return int(t), true
		case json.Number:
			if i, err := t.Int64(); err == nil {
				return int(i), true
			}
			if f, err := t.Float64(); err == nil {
				return int(math.Round(f)), true
			}
		case string:
			s := strings.TrimSpace(t)
			if i, err := strconv.Atoi(s); err == nil {
				return i, true
			}
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				return int(math.Round(f)), true
			}
		}
	}
	return 0, false
}

func arb5FirstFloat(m map[string]any, keys ...string) float64 {
	if m == nil {
		return 0
	}
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch t := v.(type) {
		case float64:
			return t
		case json.Number:
			if f, err := t.Float64(); err == nil {
				return f
			}
		case string:
			if f, err := strconv.ParseFloat(strings.TrimSpace(t), 64); err == nil {
				return f
			}
		}
	}
	return 0
}

// Arb5SpecsEqual returns true when two market-spec slices represent the same venue universe
// (order-independent) so periodic re-discovery can avoid unnecessary WS disconnects.
func Arb5SpecsEqual(a, b []protocol.Arb5MarketSpec) bool {
	if len(a) != len(b) {
		return false
	}
	keyOf := func(s protocol.Arb5MarketSpec) string {
		mult := s.ContractMultiplier
		if mult == 0 {
			mult = 1.0
		}
		intervalSec := s.FundingIntervalSec
		if intervalSec == 0 && s.FundingIntervalH > 0 {
			intervalSec = int64(math.Round(s.FundingIntervalH * 3600.0))
		}
		return fmt.Sprintf("%s|%s|%s|%s|%.12g|%.12g|%.12g|%.12g|%.12g|%.6g|%d|%t",
			s.Venue, s.Symbol, s.RawSymbol, s.MarketID,
			mult, s.TickSize, s.StepSize, s.MinQty, s.MinNotional,
			s.FundingIntervalH, intervalSec, s.GrowthMode)
	}
	counts := make(map[string]int, len(a))
	for _, s := range a {
		counts[keyOf(s)]++
	}
	for _, s := range b {
		k := keyOf(s)
		if counts[k] == 0 {
			return false
		}
		counts[k]--
	}
	return true
}

// ParseOndoMarketsPayload decodes Ondo Perps `GET /v1/markets` JSON (`{"success":true,"result":{"perps":{"tradingPairs":[...]}}}`).
func ParseOndoMarketsPayload(body []byte) ([]protocol.Arb5MarketSpec, error) {
	var env struct {
		Success bool `json:"success"`
		Result  struct {
			Perps struct {
				TradingPairs []map[string]any `json:"tradingPairs"`
			} `json:"perps"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("decode ondo markets: %w", err)
	}
	out := make([]protocol.Arb5MarketSpec, 0, len(env.Result.Perps.TradingPairs))
	for _, m := range env.Result.Perps.TradingPairs {
		if disabled, ok := m["disabled"].(bool); ok && disabled {
			continue
		}
		if st := strings.ToUpper(arb5FirstString(m, "tradingState")); st != "" && st != "TRADING" {
			continue
		}
		rawSym := arb5FirstString(m, "market")
		if rawSym == "" {
			continue
		}
		sym := NormBase(rawSym)
		if sym == "" {
			continue
		}
		cat := ClassifyCategory(sym)
		if tags, ok := m["tags"].([]any); ok {
			for _, t := range tags {
				ts := strings.ToLower(fmt.Sprint(t))
				if ts == "stock" || ts == "etf" || ts == "equity" || ts == "commodity" || ts == "index" || ts == "fx" {
					cat = protocol.CategoryRWA
					break
				}
			}
		}
		tick := arb5FirstFloat(m, "quoteIncrement")
		step := arb5FirstFloat(m, "baseIncrement")
		mult := arb5FirstFloat(m, "contractMultiplier", "contractSize", "multiplier")
		if mult <= 0 {
			mult = 1.0
		}
		out = append(out, protocol.Arb5MarketSpec{
			Venue:              protocol.VenueOndo,
			Symbol:             sym,
			RawSymbol:          rawSym,
			MarketID:           rawSym,
			Category:           cat,
			ContractMultiplier: mult,
			TickSize:           tick,
			StepSize:           step,
			PriceDecimals:      protocol.DecimalsFromIncrement(tick),
			QtyDecimals:        protocol.DecimalsFromIncrement(step),
			MinQty:             step,
			MinNotional:        10.0,
			FundingIntervalH:   1.0,
			FundingIntervalSec: 3600,
		})
	}
	return out, nil
}

func discoverOndo(ctx context.Context, client *http.Client, baseURL string) ([]protocol.Arb5MarketSpec, error) {
	url := strings.TrimRight(baseURL, "/") + "/v1/markets"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "fhft-arb5-gateway/1.0")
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
		return nil, fmt.Errorf("ondo markets status %d", resp.StatusCode)
	}
	return ParseOndoMarketsPayload(body)
}

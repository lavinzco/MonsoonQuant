package feed

import (
	"encoding/json"
	"testing"
)

func TestParseQfexLevel2Formats(t *testing.T) {
	raw1 := []byte(`{
		"type": "level2",
		"symbol": "NBIS-USD",
		"bids": [["35.10", "10.0"], ["35.05", "20.0"]],
		"asks": [{"price": "35.15", "quantity": "8.0"}]
	}`)
	sym, bids, asks, ok := ParseQfexLevel2(raw1)
	if !ok {
		t.Fatal("expected valid level2 parse")
	}
	if sym != "NBIS-USD" || len(bids) != 2 || len(asks) != 1 {
		t.Fatalf("unexpected parse result: sym=%s bids=%d asks=%d", sym, len(bids), len(asks))
	}

	raw2 := []byte(`{
		"data": {
			"instrument": "AMD-USD",
			"bids": [{"px": 124.90, "sz": 5}],
			"asks": [[125.00, 6]]
		}
	}`)
	sym2, bids2, asks2, ok2 := ParseQfexLevel2(raw2)
	if !ok2 || sym2 != "AMD-USD" || bids2[0].Price != 124.90 || asks2[0].Price != 125.00 {
		t.Fatalf("unexpected nested parse result: ok=%v sym=%s", ok2, sym2)
	}

	rawEmpty := []byte(`{
		"type": "level2",
		"symbol": "NBIS-USD",
		"bids": [],
		"asks": [["35.15", "8.0"]]
	}`)
	sym3, bids3, asks3, ok3 := ParseQfexLevel2(rawEmpty)
	if !ok3 || sym3 != "NBIS-USD" || len(bids3) != 0 || len(asks3) != 1 {
		t.Fatalf("expected one-sided book to parse for invalidation: ok=%v sym=%s bids=%d asks=%d", ok3, sym3, len(bids3), len(asks3))
	}
}

func TestResolveLighterMarketIDsAliasesAndFallback(t *testing.T) {
	raw := []byte(`{
		"order_book_details": [
			{"symbol": "NBIS", "status": "active", "market_id": 189},
			{"symbol": "AMD", "status": "active", "market_id": 138},
			{"symbol": "XAG", "status": "active", "market_id": 93},
			{"symbol": "MSTR", "status": "inactive", "market_id": 122}
		]
	}`)
	symbols := []string{"NBIS-USD", "AMD-USD", "SILVER-USD", "MSTR-USD", "COIN-USD"}
	fallbacks := map[string]uint64{"MSTR-USD": 122, "COIN-USD": 109}
	resolved := ResolveLighterMarketIDs(raw, symbols, fallbacks)

	if resolved[189] != "NBIS-USD" || resolved[138] != "AMD-USD" || resolved[93] != "SILVER-USD" {
		t.Fatalf("unexpected resolved map: %+v", resolved)
	}
	if _, exists := resolved[122]; exists {
		t.Fatalf("explicitly inactive MSTR (122) must NOT be subscribed via fallback: %+v", resolved)
	}
	if resolved[109] != "COIN-USD" {
		t.Fatalf("unlisted COIN-USD should still use fallback 109, got %+v", resolved)
	}
}

func TestParseLighterMarketStats(t *testing.T) {
	stats := map[string]any{
		"mark_price":           "90123.5",
		"index_price":          "90120.0",
		"current_funding_rate": "0.0012",
		"open_interest":        "1234.5",
		"funding_timestamp":    float64(1797051600),
	}
	ev, ok := ParseLighterMarketStats("BTC-USD", 1, stats, 1797050000000, 42)
	if !ok {
		t.Fatal("expected valid lighter market_stats parse")
	}
	if ev.Venue != "lighter" || ev.MarkPrice != "90123.5" || ev.OraclePrice != "90120" {
		t.Fatalf("unexpected stats event: %+v", ev)
	}
	// Lighter reports funding rate in percent: 0.0012% = 0.120000 bps/h
	if ev.FundingHourlyBps == nil || *ev.FundingHourlyBps != "0.120000" {
		t.Fatalf("expected 0.120000 hourly bps, got %v", ev.FundingHourlyBps)
	}
}

func TestParseBinanceMarkPriceAndDepth(t *testing.T) {
	mpData := map[string]any{
		"e": "markPriceUpdate",
		"E": float64(1797050000123),
		"s": "BTCUSDT",
		"p": "90100.25",
		"i": "90095.10",
		"r": "0.0008",
		"T": float64(1797072000000),
	}
	ev, ok := ParseBinanceMarkPrice("BTC-USD", "BTCUSDT", mpData, 8*3600, 1797050000200, 10)
	if !ok {
		t.Fatal("expected valid binance markPrice parse")
	}
	if ev.MarkPrice != "90100.25" || ev.OraclePrice != "90095.1" || ev.FundingIntervalSecs != 28800 {
		t.Fatalf("unexpected binance stats: %+v", ev)
	}
	// 0.0008 over 8h => 8 bps / 8h = 1.000000 bp/h
	if ev.FundingHourlyBps == nil || *ev.FundingHourlyBps != "1.000000" {
		t.Fatalf("expected 1.000000 hourly bps, got %v", ev.FundingHourlyBps)
	}

	depthData := map[string]any{
		"e":  "depthUpdate",
		"E":  float64(1797050000123),
		"s":  "BTCUSDT",
		"U":  float64(101),
		"u":  float64(105),
		"pu": float64(100),
		"b":  []any{[]any{"90099.0", "1.5"}},
		"a":  []any{[]any{"90101.0", "2.0"}},
	}
	vs, d, okD := ParseBinanceDepthUpdate(depthData)
	if !okD || vs != "BTCUSDT" || d.FirstU != 101 || d.FinalU != 105 || d.PrevU != 100 || len(d.Bids) != 1 || len(d.Asks) != 1 {
		t.Fatalf("unexpected binance depth parse: ok=%v vs=%s d=%+v", okD, vs, d)
	}
}

func TestParseBulkBookAndTicker(t *testing.T) {
	var snapRoot map[string]any
	_ = json.Unmarshal([]byte(`{
		"type": "l2Snapshot",
		"data": {
			"book": {
				"symbol": "BTC-USD",
				"timestamp": 1797050000123456789,
				"levels": [[{"px": "90000", "sz": "1.2"}], [{"px": "90005", "sz": "0.8"}]]
			}
		}
	}`), &snapRoot)
	frame, ok := ParseBulkBookFrame(snapRoot)
	if !ok || !frame.IsSnapshot || frame.Symbol != "BTC-USD" || len(frame.Bids) != 1 || len(frame.Asks) != 1 {
		t.Fatalf("unexpected bulk snapshot: ok=%v frame=%+v", ok, frame)
	}

	var tickRoot map[string]any
	_ = json.Unmarshal([]byte(`{
		"type": "ticker",
		"data": {
			"symbol": "BTC-USD",
			"markPrice": "90002.5",
			"oraclePrice": "90001.0",
			"fundingRate": "0.0002",
			"openInterest": "500.0"
		}
	}`), &tickRoot)
	ev, okT := ParseBulkTicker(tickRoot, map[string]string{"BTC-USD": "BTC-USD"}, 1797050000200, 11)
	if !okT || ev.MarkPrice != "90002.5" || ev.OraclePrice != "90001" || ev.FundingHourlyBps == nil || *ev.FundingHourlyBps != "2.000000" {
		t.Fatalf("unexpected bulk ticker: ok=%v ev=%+v", okT, ev)
	}
}

func TestParseArcusOracleAndRisexStats(t *testing.T) {
	byID := map[uint64]arcusMarketMeta{
		7: {MarketID: 7, Canonical: "NVDA-USD", VenueSymbol: "NVDA-USD"},
	}
	var seq uint64
	contents := map[string]any{
		"prices": []any{
			map[string]any{"marketId": float64(7), "markPrice": "0", "price": "135.50"},
		},
	}
	res := ParseArcusOraclePrices(contents, byID, 1000, func() uint64 { seq++; return seq })
	if len(res) != 1 || res[0].MarkPrice != "" || res[0].OraclePrice != "135.5" {
		t.Fatalf("Arcus markPrice==0 must remain empty and not fallback to oracle price: %+v", res)
	}

	risexObj := map[string]any{
		"oracle_price": "135.40",
		"funding_rate": "-0.00005",
	}
	rEv, okR := ParseRisexMarketStats("NVDA-USD", "NVDA/USD", 12, risexObj, 1000, 2)
	if !okR || rEv.OraclePrice != "135.4" || rEv.MarkPrice != "135.4" || rEv.FundingHourlyBps == nil || *rEv.FundingHourlyBps != "-0.500000" {
		t.Fatalf("unexpected risex stats: ok=%v ev=%+v", okR, rEv)
	}
}

func TestParseOndoDepthAndStats(t *testing.T) {
	var depthRoot map[string]any
	_ = json.Unmarshal([]byte(`{
		"channel": "depthBooksPerps",
		"type": "snapshot",
		"data": {
			"market": "AAPL-USD.P",
			"sequence": 77,
			"bids": [["225.10", "10"], ["225.05", "20"]],
			"asks": [["225.20", "15"]]
		}
	}`), &depthRoot)
	vs, isSnap, bids, asks, seq, _, ok := ParseOndoDepthBook(depthRoot)
	if !ok || !isSnap || vs != "AAPL-USD.P" || len(bids) != 2 || len(asks) != 1 || seq == nil || *seq != 77 {
		t.Fatalf("unexpected ondo depth parse: ok=%v snap=%v vs=%s bids=%d asks=%d", ok, isSnap, vs, len(bids), len(asks))
	}

	var fundRoot map[string]any
	_ = json.Unmarshal([]byte(`{
		"channel": "fundingRatesPerps",
		"data": {
			"market": "AAPL-USD.P",
			"markPrice": "225.15",
			"oraclePrice": "225.14",
			"fundingRate": "0.00015",
			"fundingIntervalSeconds": 3600
		}
	}`), &fundRoot)
	ev, okS := ParseOndoStats(fundRoot, map[string]string{"AAPL-USD.P": "AAPL-USD"}, 1000, 99)
	if !okS || ev.Venue != "ondo" || ev.Symbol != "AAPL-USD" || ev.MarkPrice != "225.15" || ev.OraclePrice != "225.14" {
		t.Fatalf("unexpected ondo stats: ok=%v ev=%+v", okS, ev)
	}
	if ev.FundingHourlyBps == nil || *ev.FundingHourlyBps != "1.500000" {
		t.Fatalf("expected 1.500000 hourly bps, got %v", ev.FundingHourlyBps)
	}
}

package feed

import (
	"testing"

	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
)

func TestNormBase(t *testing.T) {
	cases := map[string]string{
		"BTC-USD":       "BTC",
		"ETH-USDC-PERP": "ETH",
		"io:NVDA":       "NVDA",
		"IO:TSLA":       "TSLA",
		"XAU-USD":       "GOLD",
		"XAGUSD":        "SILVER",
		"WTI-PERP":      "CL",
		"BRENTOIL":      "BRENT",
		"SPACEX-USD":    "SPCX",
		"SOLUSDT":       "SOL",
		"EURUSD":        "EURUSD",
		"BTC/USD":       "BTC",
		"NVDA-PERP":     "NVDA",
		"NVDA-USD.P":    "NVDA",
		"AAVE-USD.P":    "AAVE",
	}
	for raw, want := range cases {
		if got := NormBase(raw); got != want {
			t.Errorf("NormBase(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestClassifyCategory(t *testing.T) {
	if got := ClassifyCategory("NVDA"); got != protocol.CategoryRWA {
		t.Fatalf("expected NVDA to be rwa, got %s", got)
	}
	if got := ClassifyCategory("GOLD"); got != protocol.CategoryRWA {
		t.Fatalf("expected GOLD to be rwa, got %s", got)
	}
	if got := ClassifyCategory("BTC"); got != protocol.CategoryCrypto {
		t.Fatalf("expected BTC to be crypto, got %s", got)
	}
}

func TestParseArcusMarketsPayload(t *testing.T) {
	body := []byte(`{
		"markets": [
			{
				"marketId": 1,
				"marketDisplayName": "BTC-USD",
				"status": "ONLINE",
				"tickSize": "0.1",
				"stepSize": "0.001",
				"minOrderSize": "0.001",
				"minOrderNotional": "5"
			},
			{
				"marketId": 2,
				"marketDisplayName": "NVDA-USD",
				"status": "ONLINE",
				"tickSize": "0.01",
				"stepSize": "0.1",
				"minOrderSize": "0.1",
				"minOrderNotional": "5"
			},
			{
				"marketId": 99,
				"marketDisplayName": "OLD-USD",
				"status": "DELISTED",
				"tickSize": "0.01",
				"stepSize": "0.1"
			}
		]
	}`)
	specs, _, err := ParseArcusMarketsPayload(body)
	if err != nil {
		t.Fatalf("ParseArcusMarketsPayload error: %v", err)
	}
	if len(specs) != 2 {
		t.Fatalf("expected 2 ONLINE Arcus markets, got %d", len(specs))
	}
	if specs[0].Symbol != "BTC" || specs[0].RawSymbol != "BTC-USD" || specs[0].MarketID != "1" {
		t.Fatalf("unexpected first Arcus spec: %+v", specs[0])
	}
	if specs[1].Symbol != "NVDA" || specs[1].Category != protocol.CategoryRWA {
		t.Fatalf("unexpected second Arcus spec: %+v", specs[1])
	}
}

func TestParseRisexMarketsPayloadNestedData(t *testing.T) {
	body := []byte(`{
		"data": {
			"markets": [
				{
					"market_id": 1,
					"display_name": "BTC/USD",
					"base_asset_symbol": "BTC",
					"funding_rate": "0.0001",
					"mark_price": "95000.5",
					"config": {
						"name": "BTC-PERP",
						"step_price": "0.1",
						"step_size": "0.001",
						"min_order_size": "0.001"
					}
				},
				{
					"market_id": 3,
					"display_name": "SOL/USD",
					"config": {
						"name": "SOL-PERP",
						"step_price": "0.01",
						"step_size": "0.1",
						"min_order_size": "0.1"
					}
				}
			]
		}
	}`)
	specs, _, err := ParseRisexMarketsPayload(body)
	if err != nil {
		t.Fatalf("ParseRisexMarketsPayload error: %v", err)
	}
	if len(specs) != 2 {
		t.Fatalf("expected 2 RISEx markets, got %d", len(specs))
	}
	if specs[0].Symbol != "BTC" || specs[0].MarketID != "1" || specs[0].TickSize != 0.1 || specs[0].StepSize != 0.001 {
		t.Fatalf("unexpected first RISEx spec: %+v", specs[0])
	}
	if specs[1].Symbol != "SOL" || specs[1].MarketID != "3" || specs[1].MinQty != 0.1 {
		t.Fatalf("unexpected second RISEx spec: %+v", specs[1])
	}
}

func TestParseBulkWSMessage(t *testing.T) {
	bookFrame := []byte(`{
		"type": "l2Snapshot",
		"data": {
			"book": {
				"symbol": "BTC-USD",
				"timestamp": 1730000000000000000,
				"updateType": "snapshot",
				"levels": [
					[{"px": "95000.5", "sz": "1.2"}, {"px": "95000.0", "sz": "2.0"}],
					[{"px": "95001.0", "sz": "0.8"}, {"px": "95002.0", "sz": "1.5"}]
				]
			}
		}
	}`)
	parsed, ok := ParseBulkWSMessage(bookFrame)
	if !ok || parsed.Kind != "book" || parsed.RawSym != "BTC-USD" {
		t.Fatalf("unexpected parsed BULK book: ok=%v %+v", ok, parsed)
	}
	if len(parsed.Bids) != 2 || parsed.Bids[0][0] != 95000.5 || len(parsed.Asks) != 2 || parsed.Asks[0][0] != 95001.0 {
		t.Fatalf("unexpected BULK book levels: bids=%v asks=%v", parsed.Bids, parsed.Asks)
	}

	tickerFrame := []byte(`{
		"type": "ticker",
		"data": {
			"ticker": {
				"symbol": "BTC-USD",
				"timestamp": 1730000000000000000,
				"fundingRate": 0.00012,
				"markPrice": 95000.75,
				"oraclePrice": 95000.25
			}
		}
	}`)
	parsed, ok = ParseBulkWSMessage(tickerFrame)
	if !ok || parsed.Kind != "funding" || parsed.RawSym != "BTC-USD" {
		t.Fatalf("unexpected parsed BULK ticker: ok=%v %+v", ok, parsed)
	}
	if parsed.Rate1h != 0.00012 || parsed.MarkPx != 95000.75 || parsed.IndexPx != 95000.25 {
		t.Fatalf("unexpected BULK ticker values: %+v", parsed)
	}

	pingParsed, ok := ParseBulkWSMessage([]byte(`{"type":"ping"}`))
	if !ok || !pingParsed.IsPing {
		t.Fatalf("expected ping to parse, got ok=%v %+v", ok, pingParsed)
	}
}

func TestArb5SpecsEqual(t *testing.T) {
	a := []protocol.Arb5MarketSpec{
		{Venue: protocol.VenueLighter, Symbol: "BTC", RawSymbol: "BTC", MarketID: "1", TickSize: 0.1, StepSize: 0.001, FundingIntervalH: 1},
		{Venue: protocol.VenueLighter, Symbol: "ETH", RawSymbol: "ETH", MarketID: "2", TickSize: 0.01, StepSize: 0.01, FundingIntervalH: 1},
	}
	bReordered := []protocol.Arb5MarketSpec{a[1], a[0]}
	if !Arb5SpecsEqual(a, bReordered) {
		t.Fatalf("expected reordered identical specs to be equal")
	}
	cChanged := []protocol.Arb5MarketSpec{
		a[0],
		{Venue: protocol.VenueLighter, Symbol: "ETH", RawSymbol: "ETH", MarketID: "2", TickSize: 0.05, StepSize: 0.01, FundingIntervalH: 1},
	}
	if Arb5SpecsEqual(a, cChanged) {
		t.Fatalf("expected changed tick size to differ")
	}
	if Arb5SpecsEqual(a, a[:1]) {
		t.Fatalf("expected different length slices to differ")
	}
}

func TestParseOndoMarketsAndDepth(t *testing.T) {
	body := []byte(`{
		"success": true,
		"result": {
			"perps": {
				"tradingPairs": [
					{
						"market": "NVDA-USD.P",
						"baseIncrement": "0.01",
						"quoteIncrement": "0.01",
						"disabled": false,
						"tags": ["Stock"],
						"tradingState": "TRADING"
					},
					{
						"market": "BTC-USD.P",
						"baseIncrement": "0.0001",
						"quoteIncrement": "1",
						"disabled": false,
						"tags": ["Crypto"],
						"tradingState": "TRADING"
					},
					{
						"market": "OLD-USD.P",
						"disabled": true,
						"tradingState": "TRADING"
					}
				]
			}
		}
	}`)
	specs, err := ParseOndoMarketsPayload(body)
	if err != nil {
		t.Fatalf("ParseOndoMarketsPayload error: %v", err)
	}
	if len(specs) != 2 {
		t.Fatalf("expected 2 enabled Ondo markets, got %d", len(specs))
	}
	if specs[0].Symbol != "NVDA" || specs[0].RawSymbol != "NVDA-USD.P" || specs[0].Category != protocol.CategoryRWA {
		t.Fatalf("unexpected first Ondo spec: %+v", specs[0])
	}
	if specs[1].Symbol != "BTC" || specs[1].StepSize != 0.0001 || specs[1].TickSize != 1 {
		t.Fatalf("unexpected second Ondo spec: %+v", specs[1])
	}

	wsMsg := []byte(`{"type":"update","channel":"depthBooksPerps","data":[{"market":"BTC-USD.P","asks":[["47216","1.0795"]],"bids":[["47203","0.5"]]}]}`)
	updates := ParseOndoDepthMessage(wsMsg)
	if len(updates) != 1 || updates[0].Market != "BTC-USD.P" || updates[0].Bids[0][0] != 47203 || updates[0].Asks[0][0] != 47216 {
		t.Fatalf("unexpected Ondo depth parse: %+v", updates)
	}
}

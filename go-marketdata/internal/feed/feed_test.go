package feed

import (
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

	// One-sided / emptied book must still parse with ok=true so the caller invalidates stale BBO.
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

	if resolved[189] != "NBIS-USD" {
		t.Fatalf("expected 189 -> NBIS-USD, got %+v", resolved)
	}
	if resolved[138] != "AMD-USD" {
		t.Fatalf("expected 138 -> AMD-USD, got %+v", resolved)
	}
	if resolved[93] != "SILVER-USD" {
		t.Fatalf("expected SILVER alias XAG (93) -> SILVER-USD, got %+v", resolved)
	}
	if _, exists := resolved[122]; exists {
		t.Fatalf("explicitly inactive MSTR (122) must NOT be subscribed via fallback: %+v", resolved)
	}
	if resolved[109] != "COIN-USD" {
		t.Fatalf("unlisted COIN-USD should still use fallback 109, got %+v", resolved)
	}
}

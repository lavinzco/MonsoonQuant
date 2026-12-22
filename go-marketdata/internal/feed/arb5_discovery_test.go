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

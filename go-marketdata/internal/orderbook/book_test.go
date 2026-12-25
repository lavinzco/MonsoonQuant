package orderbook

import (
	"math"
	"testing"
)

func i64ptr(v int64) *int64 { return &v }

func TestSnapshotDeltaAndTopLevels(t *testing.T) {
	b := NewLocalBook("NBIS-USD")
	b.ApplySnapshot(
		[]Level{{Price: 31.20, Size: 10}, {Price: 31.25, Size: 25}},
		[]Level{{Price: 31.28, Size: 15}, {Price: 31.30, Size: 30}},
		i64ptr(100),
		1_000,
	)

	bb, bbSz, ba, baSz, mid, spread, ok := b.TopOfBook()
	if !ok {
		t.Fatal("expected valid top of book")
	}
	if bb != 31.25 || bbSz != 25 || ba != 31.28 || baSz != 15 {
		t.Fatalf("unexpected BBO: bid=%.4f(%.2f) ask=%.4f(%.2f)", bb, bbSz, ba, baSz)
	}
	if math.Abs(mid-31.265) > 1e-6 {
		t.Fatalf("unexpected mid: %.6f", mid)
	}
	if spread <= 9.0 || spread >= 10.0 {
		t.Fatalf("unexpected spread bps: %.4f", spread)
	}

	// Delta removes best bid and tightens best ask.
	if !b.ApplyDelta(
		[]Level{{Price: 31.25, Size: 0}},
		[]Level{{Price: 31.27, Size: 12}},
		i64ptr(100), i64ptr(101),
		1_150,
	) {
		t.Fatal("expected delta with matching begin_nonce to succeed")
	}
	bb, _, ba, _, _, _, ok = b.TopOfBook()
	if !ok || bb != 31.20 || ba != 31.27 {
		t.Fatalf("expected 31.20/31.27 after delta, got %.4f/%.4f", bb, ba)
	}

	bids, asks := b.TopLevels(2)
	if len(bids) != 1 || bids[0][0] != "31.2" {
		t.Fatalf("unexpected top bids: %+v", bids)
	}
	if len(asks) != 2 || asks[0][0] != "31.27" || asks[1][0] != "31.28" {
		t.Fatalf("unexpected top asks: %+v", asks)
	}
}

func TestNonceGapResetsBook(t *testing.T) {
	b := NewLocalBook("AMD-USD")
	b.ApplySnapshot(
		[]Level{{Price: 120.00, Size: 5}},
		[]Level{{Price: 120.10, Size: 5}},
		i64ptr(50),
		2_000,
	)
	ok := b.ApplyDelta(
		[]Level{{Price: 120.02, Size: 4}},
		nil,
		i64ptr(52), i64ptr(53),
		2_050,
	)
	if ok {
		t.Fatal("expected nonce gap to return false")
	}
	if b.Initialized {
		t.Fatal("expected book to reset on nonce gap")
	}
}

func TestFastAnchorReturn150ms(t *testing.T) {
	b := NewLocalBook("SILVER-USD")
	b.ApplySnapshot(
		[]Level{{Price: 29.99, Size: 100}},
		[]Level{{Price: 30.01, Size: 100}},
		i64ptr(1),
		10_000,
	)
	b.ApplyDelta(
		[]Level{{Price: 29.99, Size: 0}, {Price: 30.05, Size: 100}},
		[]Level{{Price: 30.01, Size: 0}, {Price: 30.07, Size: 100}},
		i64ptr(1), i64ptr(2),
		10_150,
	)
	// Mid moved from 30.00 to 30.06 => +20 bps
	ret := b.FastAnchorRet150Bps(10_150)
	if math.Abs(ret-20.0) > 0.1 {
		t.Fatalf("expected ~20.0 bps return, got %.4f", ret)
	}
	// If quiet for >150ms, return decays to 0 to prevent stale jump-cancels.
	if staleRet := b.FastAnchorRet150Bps(10_400); staleRet != 0 {
		t.Fatalf("expected stale return to zero out, got %.4f", staleRet)
	}
}

func TestCrossedBookRejected(t *testing.T) {
	b := NewLocalBook("NBIS-USD")
	b.ApplySnapshot(
		[]Level{{Price: 31.30, Size: 10}},
		[]Level{{Price: 31.25, Size: 10}},
		nil,
		5_000,
	)
	if _, _, _, _, _, _, ok := b.TopOfBook(); ok {
		t.Fatal("crossed book must not report valid TopOfBook")
	}
}

func TestBulkGhostLevelSelfHealing(t *testing.T) {
	b := NewLocalBook("BTC-USD")
	if !b.ApplyBulkSnapshot(1000, []Level{{Price: 90000, Size: 1}}, []Level{{Price: 90010, Size: 1}}, 100) {
		t.Fatal("initial bulk snapshot should apply")
	}
	// Delta adds a level at timestamp 1050.
	if !b.ApplyBulkDelta(1050, []Level{{Price: 90005, Size: 2}}, nil, 110) {
		t.Fatal("bulk delta should apply")
	}
	// Snapshot arrives with the SAME timestamp 1050 without the ghost level 90005.
	// Must overwrite local book because HasDeltaSinceSnap is true.
	if !b.ApplyBulkSnapshot(1050, []Level{{Price: 90000, Size: 1}}, []Level{{Price: 90010, Size: 1}}, 120) {
		t.Fatal("same-timestamp bulk snapshot after delta must self-heal")
	}
	bb, _, _, _, _, _, ok := b.TopOfBook()
	if !ok || bb != 90000 {
		t.Fatalf("expected ghost level 90005 cleared and best bid 90000, got %.2f (ok=%v)", bb, ok)
	}
	// Another identical-timestamp snapshot with no intervening delta should be skipped.
	if b.ApplyBulkSnapshot(1050, []Level{{Price: 90000, Size: 1}}, []Level{{Price: 90010, Size: 1}}, 130) {
		t.Fatal("duplicate snapshot without delta should be skipped")
	}
}

func TestBinanceDepthSyncAndGapReset(t *testing.T) {
	b := NewLocalBook("BTC-USD")
	b.ApplyBinanceSnapshot(100, []Level{{Price: 90000, Size: 1}}, []Level{{Price: 90010, Size: 1}}, 1000)

	// Stale event before snapshot is ignored without gap.
	applied, gap := b.ApplyBinanceDelta(95, 99, 94, nil, nil, 1005)
	if applied || gap {
		t.Fatalf("expected stale event ignored, got applied=%v gap=%v", applied, gap)
	}

	// Bridged event overlapping lastUpdateId+1 applies cleanly.
	applied, gap = b.ApplyBinanceDelta(100, 102, 99, []Level{{Price: 90002, Size: 3}}, nil, 1010)
	if !applied || gap {
		t.Fatalf("expected bridged delta to apply, got applied=%v gap=%v", applied, gap)
	}
	bb, _, _, _, _, _, ok := b.TopOfBook()
	if !ok || bb != 90002 {
		t.Fatalf("expected best bid 90002, got %.2f", bb)
	}

	// Next event with matching pu == 102 applies cleanly.
	applied, gap = b.ApplyBinanceDelta(103, 105, 102, nil, []Level{{Price: 90008, Size: 2}}, 1020)
	if !applied || gap {
		t.Fatalf("expected continuous pu=102 delta to apply, got applied=%v gap=%v", applied, gap)
	}

	// Discontinuous pu != 105 triggers gap and resets book.
	applied, gap = b.ApplyBinanceDelta(110, 112, 109, nil, nil, 1030)
	if applied || !gap || b.Initialized {
		t.Fatalf("expected gap reset, got applied=%v gap=%v init=%v", applied, gap, b.Initialized)
	}
}

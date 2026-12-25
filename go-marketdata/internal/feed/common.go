package feed

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/orderbook"
	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
	"github.com/lavinzco/fhft/go-marketdata/internal/publisher"
)

const (
	defaultRotateDuration = 22 * time.Hour
	defaultHTTPTimeout    = 8 * time.Second
	defaultDialTimeout    = 10 * time.Second
)

func normalizeTsNs(raw uint64) uint64 {
	switch {
	case raw == 0:
		return 0
	case raw >= 1_000_000_000_000_000_000:
		return raw // 19-digit ns
	case raw >= 1_000_000_000_000_000:
		return raw * 1_000 // 16-digit us
	case raw >= 1_000_000_000_000:
		return raw * 1_000_000 // 13-digit ms
	default:
		return raw * 1_000_000_000 // 10-digit s
	}
}

func normalizeTsMs(raw uint64) uint64 {
	switch {
	case raw == 0:
		return 0
	case raw >= 1_000_000_000_000_000_000:
		return raw / 1_000_000 // ns -> ms
	case raw >= 1_000_000_000_000_000:
		return raw / 1_000 // us -> ms
	case raw >= 1_000_000_000_000:
		return raw // ms
	default:
		return raw * 1_000 // s -> ms
	}
}

func parseUint64(v any) (uint64, bool) {
	if v == nil {
		return 0, false
	}
	switch t := v.(type) {
	case float64:
		if t < 0 || math.IsNaN(t) || math.IsInf(t, 0) {
			return 0, false
		}
		return uint64(t), true
	case int64:
		if t < 0 {
			return 0, false
		}
		return uint64(t), true
	case uint64:
		return t, true
	case json.Number:
		if u, err := strconv.ParseUint(strings.TrimSpace(t.String()), 10, 64); err == nil {
			return u, true
		}
		if f, err := t.Float64(); err == nil && f >= 0 {
			return uint64(f), true
		}
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return 0, false
		}
		if u, err := strconv.ParseUint(s, 10, 64); err == nil {
			return u, true
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil && f >= 0 {
			return uint64(f), true
		}
	}
	return 0, false
}

func firstUint64(m map[string]any, keys ...string) (uint64, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if u, okU := parseUint64(v); okU {
				return u, true
			}
		}
	}
	return 0, false
}

func parseBool(v any) (bool, bool) {
	switch t := v.(type) {
	case bool:
		return t, true
	case string:
		s := strings.ToLower(strings.TrimSpace(t))
		if s == "true" || s == "1" {
			return true, true
		}
		if s == "false" || s == "0" {
			return false, true
		}
	}
	return false, false
}

func formatDecimalOpt(v float64, ok bool) string {
	if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
		return ""
	}
	return orderbook.FormatDecimal(v)
}

func formatPositiveDecimalOpt(v float64, ok bool) string {
	if !ok || v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return ""
	}
	return orderbook.FormatDecimal(v)
}

// computeHourlyFundingBps converts a decimal funding rate per funding interval (e.g. 0.0001 = 1 bp)
// into an hourly rate in basis points.
func computeHourlyFundingBps(decimalRate float64, ok bool, intervalSecs uint64) *string {
	if !ok || intervalSecs == 0 || math.IsNaN(decimalRate) || math.IsInf(decimalRate, 0) {
		return nil
	}
	hourlyBps := decimalRate * 10_000.0 * (3600.0 / float64(intervalSecs))
	s := fmt.Sprintf("%.6f", hourlyBps)
	return &s
}

func uint64Ptr(v uint64) *uint64 {
	return &v
}

func buildBookUpdateEvent(
	venue string,
	canonicalSym string,
	venueSym string,
	marketID *uint64,
	b *orderbook.LocalBook,
	depthLevels int,
	seqNum *int64,
	exTsMs *uint64,
	deliveryLagMs *uint64,
	recvMs uint64,
	pub publisher.Publisher,
) (*protocol.BookUpdateEvent, bool) {
	bb, bbSz, ba, baSz, mid, spreadBps, valid := b.TopOfBook()
	if !valid {
		return nil, false
	}
	if depthLevels <= 0 {
		depthLevels = 10
	}
	topBids, topAsks := b.TopLevels(depthLevels)
	ret50, ok50 := b.CausalReturnBps(recvMs, 50)
	ret150 := b.FastAnchorRet150Bps(recvMs)
	ret500, ok500 := b.CausalReturnBps(recvMs, 500)
	ret150Str := fmt.Sprintf("%.4f", ret150)

	return &protocol.BookUpdateEvent{
		Type:          "book_update",
		Venue:         venue,
		Symbol:        canonicalSym,
		VenueSymbol:   venueSym,
		MarketID:      marketID,
		BestBid:       orderbook.FormatDecimal(bb),
		BestBidQty:    orderbook.FormatDecimal(bbSz),
		BestAsk:       orderbook.FormatDecimal(ba),
		BestAskQty:    orderbook.FormatDecimal(baSz),
		Mid:           orderbook.FormatDecimal(mid),
		SpreadBps:     fmt.Sprintf("%.4f", spreadBps),
		Bids:          topBids,
		Asks:          topAsks,
		DepthLevels:   depthLevels,
		Ret50msBps:    formatOptBps(ret50, ok50),
		Ret150msBps:   &ret150Str,
		Ret500msBps:   formatOptBps(ret500, ok500),
		Sequence:      seqNum,
		ExchangeTsMs:  exTsMs,
		DeliveryLagMs: deliveryLagMs,
		RecvMs:        recvMs,
		Seq:           pub.NextSeq(),
	}, true
}

func resolveVenueSymbol(canonical string, symbolMap map[string]string, defaultFn func(string) string) string {
	if symbolMap != nil {
		if v, ok := symbolMap[canonical]; ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
		upper := strings.ToUpper(strings.TrimSpace(canonical))
		if v, ok := symbolMap[upper]; ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	if defaultFn != nil {
		return defaultFn(canonical)
	}
	return strings.TrimSpace(canonical)
}

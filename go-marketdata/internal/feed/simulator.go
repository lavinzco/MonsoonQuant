package feed

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"strings"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/config"
	"github.com/lavinzco/fhft/go-marketdata/internal/orderbook"
	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
	"github.com/lavinzco/fhft/go-marketdata/internal/publisher"
)

type simAsset struct {
	symbol     string
	marketID   uint64
	fairMid    float64
	qfexMid    float64
	tick       float64
	qfexHalfSp float64 // half-spread in bps
	lgtHalfSp  float64 // half-spread in bps
	nonce      int64
}

func defaultSimAsset(m config.LiveMarketConfig) *simAsset {
	sym := strings.ToUpper(m.Symbol)
	switch sym {
	case "NBIS-USD":
		return &simAsset{symbol: m.Symbol, marketID: m.LighterMarketID, fairMid: 35.00, qfexMid: 35.00, tick: 0.01, qfexHalfSp: 2.8, lgtHalfSp: 1.6, nonce: 1}
	case "AMD-USD":
		return &simAsset{symbol: m.Symbol, marketID: m.LighterMarketID, fairMid: 125.00, qfexMid: 125.00, tick: 0.01, qfexHalfSp: 2.2, lgtHalfSp: 1.2, nonce: 1}
	case "SILVER-USD":
		return &simAsset{symbol: m.Symbol, marketID: m.LighterMarketID, fairMid: 31.50, qfexMid: 31.50, tick: 0.005, qfexHalfSp: 1.6, lgtHalfSp: 0.8, nonce: 1}
	default:
		return &simAsset{symbol: m.Symbol, marketID: m.LighterMarketID, fairMid: 100.00, qfexMid: 100.00, tick: 0.01, qfexHalfSp: 2.5, lgtHalfSp: 1.2, nonce: 1}
	}
}

func roundTick(px, tick float64) float64 {
	return math.Round(px/tick) * tick
}

// RunSimulator generates realistic QFEX + Lighter L2 orderbooks over UDS for offline
// end-to-end integration testing of Go -> Rust -> SQLite/JSONL -> Python reporting.
func RunSimulator(
	ctx context.Context,
	markets []config.LiveMarketConfig,
	depthLevels int,
	seed int64,
	duration time.Duration,
	qfexStore *orderbook.Store,
	lighterStore *orderbook.Store,
	pub publisher.Publisher,
) {
	rng := rand.New(rand.NewSource(seed))
	assets := make([]*simAsset, 0, len(markets))
	for _, m := range markets {
		assets = append(assets, defaultSimAsset(m))
	}

	var deadline time.Time
	if duration > 0 {
		deadline = time.Now().Add(duration)
	}

	now := nowMs()
	_ = pub.Publish(protocol.FeedStatusEvent{Type: "feed_status", Venue: "qfex_mds", Connected: true, WsRecvMs: now, Reason: "sim_connected"})
	_ = pub.Publish(protocol.FeedStatusEvent{Type: "feed_status", Venue: "lighter", Connected: true, WsRecvMs: now, Reason: "sim_connected"})
	slog.Info("starting simulated marketdata feeds", "symbols", len(assets), "seed", seed, "duration", duration)

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	step := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !deadline.IsZero() && time.Now().After(deadline) {
				slog.Info("simulated marketdata duration reached", "steps", step)
				return
			}
			step++
			recv := nowMs()

			for _, a := range assets {
				// Fair price follows a small random walk with periodic sharp Lighter lead-jumps.
				shockBps := rng.NormFloat64() * 0.45
				if step%60 == 0 && rng.Float64() < 0.5 {
					// Occasional +/- 2.8 bps fast-anchor jump to test Lighter jump-cancel defense.
					dir := 1.0
					if rng.Float64() < 0.5 {
						dir = -1.0
					}
					shockBps += dir * 2.8
				}
				a.fairMid *= 1.0 + shockBps/10_000.0
				// QFEX lags Lighter slightly and mean-reverts toward fairMid (lead-lag dynamics).
				a.qfexMid += 0.35 * (a.fairMid - a.qfexMid)

				// 1. Update Lighter L2 book at 20 Hz.
				lgtHalf := a.fairMid * (a.lgtHalfSp / 10_000.0)
				lgtBid := roundTick(a.fairMid-lgtHalf, a.tick)
				lgtAsk := roundTick(a.fairMid+lgtHalf, a.tick)
				if lgtAsk <= lgtBid {
					lgtAsk = lgtBid + a.tick
				}
				lgtBids := make([]orderbook.Level, depthLevels)
				lgtAsks := make([]orderbook.Level, depthLevels)
				for i := 0; i < depthLevels; i++ {
					lgtBids[i] = orderbook.Level{Price: lgtBid - float64(i)*a.tick, Size: 20 + rng.Float64()*30}
					lgtAsks[i] = orderbook.Level{Price: lgtAsk + float64(i)*a.tick, Size: 20 + rng.Float64()*30}
				}
				nonce := a.nonce
				a.nonce++
				var lgtEv *protocol.LighterBookEvent
				lighterStore.WithBook(a.symbol, func(b *orderbook.LocalBook) {
					b.ApplySnapshot(lgtBids, lgtAsks, &nonce, recv)
					bb, bbSz, ba, baSz, mid, sp, ok := b.TopOfBook()
					if !ok {
						return
					}
					ret50, ok50 := b.CausalReturnBps(recv, 50)
					ret150 := b.FastAnchorRet150Bps(recv)
					ret500, ok500 := b.CausalReturnBps(recv, 500)
					ret150Str := fmt.Sprintf("%.4f", ret150)
					lgtEv = &protocol.LighterBookEvent{
						Type:        "lighter_book",
						Symbol:      a.symbol,
						MarketID:    a.marketID,
						BestBid:     orderbook.FormatDecimal(bb),
						BestBidQty:  orderbook.FormatDecimal(bbSz),
						BestAsk:     orderbook.FormatDecimal(ba),
						BestAskQty:  orderbook.FormatDecimal(baSz),
						Mid:         orderbook.FormatDecimal(mid),
						SpreadBps:   fmt.Sprintf("%.4f", sp),
						Ret50msBps:  formatOptBps(ret50, ok50),
						Ret150msBps: &ret150Str,
						Ret500msBps: formatOptBps(ret500, ok500),
						Nonce:       &nonce,
						RecvMs:      recv,
						WsRecvMs:    recv,
						Seq:         pub.NextSeq(),
					}
				})
				if lgtEv != nil {
					_ = pub.Publish(lgtEv)
				}

				// 2. Update QFEX MDS L2 book every 4 steps (~5 Hz in sim, vs 2 Hz live).
				if step == 1 || step%4 == 0 {
					qHalf := a.qfexMid * (a.qfexHalfSp / 10_000.0)
					qBid := roundTick(a.qfexMid-qHalf, a.tick)
					qAsk := roundTick(a.qfexMid+qHalf, a.tick)
					if qAsk <= qBid {
						qAsk = qBid + a.tick
					}
					qBids := make([]orderbook.Level, depthLevels)
					qAsks := make([]orderbook.Level, depthLevels)
					for i := 0; i < depthLevels; i++ {
						qBids[i] = orderbook.Level{Price: qBid - float64(i)*a.tick, Size: 15 + rng.Float64()*25}
						qAsks[i] = orderbook.Level{Price: qAsk + float64(i)*a.tick, Size: 15 + rng.Float64()*25}
					}
					var qEv *protocol.QfexBboEvent
					qfexStore.WithBook(a.symbol, func(b *orderbook.LocalBook) {
						b.ApplySnapshot(qBids, qAsks, nil, recv)
						bb, bbSz, ba, baSz, mid, sp, ok := b.TopOfBook()
						if !ok {
							return
						}
						topB, topA := b.TopLevels(depthLevels)
						qEv = &protocol.QfexBboEvent{
							Type:        "qfex_bbo",
							Symbol:      a.symbol,
							BestBid:     orderbook.FormatDecimal(bb),
							BestBidQty:  orderbook.FormatDecimal(bbSz),
							BestAsk:     orderbook.FormatDecimal(ba),
							BestAskQty:  orderbook.FormatDecimal(baSz),
							Mid:         orderbook.FormatDecimal(mid),
							SpreadBps:   fmt.Sprintf("%.4f", sp),
							Bids:        topB,
							Asks:        topA,
							DepthLevels: depthLevels,
							RecvMs:      recv,
							Seq:         pub.NextSeq(),
						}
					})
					if qEv != nil {
						_ = pub.Publish(qEv)
					}
				}
			}
		}
	}
}

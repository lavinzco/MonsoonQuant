package feed

import (
	"context"
	"math"
	"math/rand"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
	"github.com/lavinzco/fhft/go-marketdata/internal/publisher"
)

// RunArb5Sim runs a deterministic 5-exchange offline market simulator for E2E testing.
// It emits realistic overlapping crypto & RWA orderbooks and divergent 1h funding rates
// across bulk, arcus, lighter, entropy_hl, and risex.
func RunArb5Sim(ctx context.Context, pub publisher.Publisher, seed int64, tickInterval time.Duration) {
	if tickInterval <= 0 {
		tickInterval = 200 * time.Millisecond
	}
	rng := rand.New(rand.NewSource(seed))

	type simMarket struct {
		symbol   string
		category string
		baseMid  float64
		venues   []string
		// base 1h funding rate per venue (decimal)
		rates map[string]float64
	}

	markets := []simMarket{
		{
			symbol:   "BTC",
			category: protocol.CategoryCrypto,
			baseMid:  95000.0,
			venues:   []string{protocol.VenueBulk, protocol.VenueLighter, protocol.VenueArcus, protocol.VenueRisex},
			rates: map[string]float64{
				protocol.VenueBulk:    0.00018,  // ~157% APR
				protocol.VenueLighter: 0.00001,  // ~8.8% APR
				protocol.VenueArcus:   0.00005,
				protocol.VenueRisex:   0.00004,
			},
		},
		{
			symbol:   "SOL",
			category: protocol.CategoryCrypto,
			baseMid:  185.0,
			venues:   []string{protocol.VenueBulk, protocol.VenueLighter, protocol.VenueRisex},
			rates: map[string]float64{
				protocol.VenueBulk:    -0.00002,
				protocol.VenueLighter: 0.00002,
				protocol.VenueRisex:   0.00022, // ~192% APR
			},
		},
		{
			symbol:   "NVDA",
			category: protocol.CategoryRWA,
			baseMid:  138.0,
			venues:   []string{protocol.VenueBulk, protocol.VenueArcus, protocol.VenueLighter, protocol.VenueEntropyHL},
			rates: map[string]float64{
				protocol.VenueBulk:      0.00001,
				protocol.VenueArcus:     0.00015, // ~131% APR
				protocol.VenueLighter:   0.00001,
				protocol.VenueEntropyHL: 0.00019, // ~166% APR
			},
		},
		{
			symbol:   "GOLD",
			category: protocol.CategoryRWA,
			baseMid:  2720.0,
			venues:   []string{protocol.VenueBulk, protocol.VenueLighter, protocol.VenueEntropyHL},
			rates: map[string]float64{
				protocol.VenueBulk:      0.00003,
				protocol.VenueLighter:   0.00001,
				protocol.VenueEntropyHL: 0.00002,
			},
		},
	}

	for _, v := range protocol.AllArb5Venues {
		_ = pub.Publish(protocol.FeedStatusEvent{
			Type:      protocol.TypeFeedStatus,
			Venue:     v,
			Connected: true,
			Reason:    "sim_ready",
			WsRecvMs:  uint64(time.Now().UnixMilli()),
		})
	}

	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	step := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			step++
			nowMs := time.Now().UnixMilli()
			for i := range markets {
				m := &markets[i]
				// Gentle random walk on mid
				m.baseMid *= 1.0 + (rng.Float64()-0.5)*0.0004
				for _, v := range m.venues {
					// Tiny cross-venue basis jitter (<= 3 bps)
					venueMid := m.baseMid * (1.0 + (rng.Float64()-0.5)*0.0003)
					halfSpread := venueMid * 0.0002 // 2 bps half spread (4 bps full spread)
					bids := make([][2]float64, 5)
					asks := make([][2]float64, 5)
					for lvl := 0; lvl < 5; lvl++ {
						pxStep := venueMid * 0.00015 * float64(lvl)
						bidPx := round8(venueMid - halfSpread - pxStep)
						askPx := round8(venueMid + halfSpread + pxStep)
						// ~$8,000 per level => ~$40,000 top-5 liquidity
						sz := round8((8000.0 + rng.Float64()*4000.0) / venueMid)
						bids[lvl] = [2]float64{bidPx, sz}
						asks[lvl] = [2]float64{askPx, sz}
					}
					spreadBps := (asks[0][0] - bids[0][0]) / venueMid * 10000.0
					rawSym := m.symbol + "-USD"
					if v == protocol.VenueEntropyHL {
						rawSym = "io:" + m.symbol
					}
					_ = pub.Publish(protocol.Arb5BookEvent{
						Type:         protocol.TypeArb5Book,
						Venue:        v,
						Symbol:       m.symbol,
						RawSymbol:    rawSym,
						MarketID:     rawSym,
						Bids:         bids,
						Asks:         asks,
						Mid:          round8(venueMid),
						SpreadBps:    spreadBps,
						ExchangeTsMs: nowMs,
						RecvMs:       nowMs,
					})

					if step%2 == 1 {
						rate := m.rates[v] + (rng.Float64()-0.5)*0.000005
						tickSize := round8(venueMid * 0.00001)
						_ = pub.Publish(protocol.Arb5FundingEvent{
							Type:               protocol.TypeArb5Funding,
							Venue:              v,
							Symbol:             m.symbol,
							RawSymbol:          rawSym,
							MarketID:           rawSym,
							Category:           m.category,
							ContractMultiplier: 1.0,
							Rate1hDec:          rate,
							MarkPx:             round8(venueMid),
							IndexPx:            round8(m.baseMid),
							FundingIntervalH:   1.0,
							FundingIntervalSec: 3600,
							NextFundingMs:      protocol.NextFundingBoundaryMs(nowMs, 3600),
							TickSize:           tickSize,
							StepSize:           0.001,
							PriceDecimals:      protocol.DecimalsFromIncrement(tickSize),
							QtyDecimals:        3,
							MinQty:             0.001,
							MinNotional:        10.0,
							GrowthMode:         v == protocol.VenueEntropyHL,
							ExchangeTsMs:       nowMs,
							RecvMs:             nowMs,
						})
					}
				}
			}
		}
	}
}

func round8(v float64) float64 {
	return math.Round(v*1e8) / 1e8
}

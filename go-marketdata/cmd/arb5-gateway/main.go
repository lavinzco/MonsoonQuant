package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/feed"
	"github.com/lavinzco/fhft/go-marketdata/internal/protocol"
	"github.com/lavinzco/fhft/go-marketdata/internal/publisher"
)

func main() {
	var (
		mode           = flag.String("mode", "live", "feed mode: live | sim")
		udsPath        = flag.String("uds", "/tmp/fhft_arb5_md.sock", "Unix domain socket path (0600)")
		tcpAddr        = flag.String("tcp", "", "Optional localhost TCP bind address (e.g. 127.0.0.1:19500) instead of UDS")
		tapePath       = flag.String("tape", "", "Optional NDJSON / .ndjson.gz tape recording path")
		minVenues      = flag.Int("min-venues", 2, "Minimum overlapping venues required to subscribe a symbol")
		bookLevels     = flag.Int("book-levels", 5, "Top-N orderbook levels to publish per side")
		discoverySecs  = flag.Int("discovery-secs", 300, "Periodic market re-discovery interval in seconds")
		simSeed        = flag.Int64("sim-seed", 42, "Deterministic RNG seed in sim mode")
		simDurationSec = flag.Int("sim-duration-secs", 0, "Optional auto-exit duration in sim mode (0 = run until signal)")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var (
		pub *publisher.UDSPublisher
		err error
	)
	if *tcpAddr != "" {
		pub, err = publisher.NewTCPPublisher(*tcpAddr, *tapePath)
		if err != nil {
			slog.Error("failed to start TCP publisher", "addr", *tcpAddr, "err", err)
			os.Exit(1)
		}
		slog.Info("arb5-gateway listening on TCP", "addr", *tcpAddr, "mode", *mode)
	} else {
		pub, err = publisher.NewUDSPublisher(*udsPath, *tapePath)
		if err != nil {
			slog.Error("failed to start UDS publisher", "uds", *udsPath, "err", err)
			os.Exit(1)
		}
		slog.Info("arb5-gateway listening on UDS", "uds", *udsPath, "mode", *mode)
	}
	defer func() { _ = pub.Close() }()

	go pub.Serve(ctx)

	if *mode == "sim" {
		simCtx := ctx
		var simCancel context.CancelFunc
		if *simDurationSec > 0 {
			simCtx, simCancel = context.WithTimeout(ctx, time.Duration(*simDurationSec)*time.Second)
			defer simCancel()
		}
		slog.Info("starting arb5 deterministic simulator", "seed", *simSeed, "duration_secs", *simDurationSec)
		feed.RunArb5Sim(simCtx, pub, *simSeed, 200*time.Millisecond)
		return
	}

	ep := feed.DefaultArb5Endpoints()
	wsURLs := map[string]string{
		protocol.VenueBulk:      "wss://mainnet-ws1.bulk.trade",
		protocol.VenueArcus:     "wss://api.arcus.xyz/v1/ws",
		protocol.VenueLighter:   "wss://mainnet.zklighter.elliot.ai/stream",
		protocol.VenueEntropyHL: "wss://api.hyperliquid.xyz/ws",
		protocol.VenueRisex:     "wss://ws.rise.trade/ws",
	}
	restURLs := map[string]string{
		protocol.VenueBulk:      ep.BulkRest,
		protocol.VenueArcus:     ep.ArcusRest,
		protocol.VenueLighter:   ep.LighterRest,
		protocol.VenueEntropyHL: ep.EntropyRest,
		protocol.VenueRisex:     ep.RisexRest,
	}

	rediscoverInterval := time.Duration(*discoverySecs) * time.Second
	if rediscoverInterval < 30*time.Second {
		rediscoverInterval = 30 * time.Second
	}

	for {
		if ctx.Err() != nil {
			return
		}
		disc := feed.DiscoverArb5Markets(ctx, ep, *minVenues)
		slog.Info("arb5 overlap universe discovered",
			"overlap_symbols", len(disc.OverlapSyms),
			"bulk", len(disc.ByVenue[protocol.VenueBulk]),
			"arcus", len(disc.ByVenue[protocol.VenueArcus]),
			"lighter", len(disc.ByVenue[protocol.VenueLighter]),
			"entropy_hl", len(disc.ByVenue[protocol.VenueEntropyHL]),
			"risex", len(disc.ByVenue[protocol.VenueRisex]),
		)

		roundCtx, roundCancel := context.WithTimeout(ctx, rediscoverInterval)
		var wg sync.WaitGroup
		for _, venue := range protocol.AllArb5Venues {
			v := venue
			runner := &feed.Arb5VenueRunner{
				Venue:      v,
				RestURL:    restURLs[v],
				WsURL:      wsURLs[v],
				Hip3Dex:    ep.EntropyDex,
				Specs:      disc.ByVenue[v],
				BookLevels: *bookLevels,
				Pub:        pub,
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				runner.Run(roundCtx)
			}()
		}
		<-roundCtx.Done()
		roundCancel()
		wg.Wait()
	}
}

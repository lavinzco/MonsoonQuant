package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lavinzco/fhft/go-marketdata/internal/config"
	"github.com/lavinzco/fhft/go-marketdata/internal/feed"
	"github.com/lavinzco/fhft/go-marketdata/internal/orderbook"
	"github.com/lavinzco/fhft/go-marketdata/internal/publisher"
)

func main() {
	cfgPath := flag.String("config", "../config/qfex_300u.toml", "Path to shared TOML configuration (legacy QFEX or multi-venue [venues.*])")
	mode := flag.String("mode", "live", "Feed mode: live (enabled venues) or sim (offline QFEX+Lighter simulator)")
	udsOverride := flag.String("uds", "", "Override Unix Domain Socket path")
	tapeOverride := flag.String("tape", "", "Optional NDJSON / .jsonl.gz tape recording path")
	simDurationSecs := flag.Int("sim-duration-secs", 0, "Optional simulator run duration in seconds (0 = infinite)")
	simSeed := flag.Int64("sim-seed", 20261217, "Deterministic random seed for sim mode")
	logLevel := flag.String("log-level", "info", "Log level: debug, info, warn, error")
	flag.Parse()

	level := slog.LevelInfo
	switch strings.ToLower(*logLevel) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level})))

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		slog.Error("failed to load config", "err", err)
		os.Exit(1)
	}

	udsPath := cfg.MarketData.UDSPath
	if strings.TrimSpace(*udsOverride) != "" {
		udsPath = strings.TrimSpace(*udsOverride)
	}
	tapePath := cfg.MarketData.TapeOutputPath
	if strings.TrimSpace(*tapeOverride) != "" {
		tapePath = strings.TrimSpace(*tapeOverride)
	}

	pub, err := publisher.NewUDSPublisherWithOptions(udsPath, publisher.TapeOptions{
		Path:          tapePath,
		RotateDaily:   cfg.MarketData.TapeRotateDaily,
		RetentionDays: cfg.MarketData.TapeRetentionDays,
	})
	if err != nil {
		slog.Error("failed to start UDS publisher", "uds", udsPath, "err", err)
		os.Exit(1)
	}
	defer func() {
		if err := pub.Close(); err != nil {
			slog.Warn("publisher close error", "err", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go pub.Serve(ctx)

	venueNames := make([]string, 0, len(cfg.Venues))
	stores := make(map[string]*orderbook.Store, len(cfg.Venues))
	for name, vc := range cfg.Venues {
		if !vc.Enabled {
			continue
		}
		venueNames = append(venueNames, name)
		stores[name] = orderbook.NewStore(vc.Symbols)
	}
	sort.Strings(venueNames)

	slog.Info("MonsoonQuant Go marketdata gateway started",
		"mode", *mode,
		"uds", udsPath,
		"venues", venueNames,
		"depth", cfg.MarketData.PublishDepthLevels,
		"tape", tapePath,
	)

	// Periodic telemetry log across all active venue stores.
	go func() {
		t := time.NewTicker(15 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				published, dropped, subs := pub.Stats()
				attrs := []any{
					"published", published,
					"dropped", dropped,
					"subscribers", subs,
				}
				for _, name := range venueNames {
					attrs = append(attrs, name, stores[name].DebugSummary())
				}
				slog.Info("md-gateway stats", attrs...)
			}
		}
	}()

	switch strings.ToLower(*mode) {
	case "sim":
		qfexStore := stores["qfex_mds"]
		if qfexStore == nil {
			qfexStore = orderbook.NewStore(cfg.Symbols())
		}
		lighterStore := stores["lighter"]
		if lighterStore == nil {
			lighterStore = orderbook.NewStore(cfg.Symbols())
		}
		dur := time.Duration(*simDurationSecs) * time.Second
		feed.RunSimulator(ctx, cfg.LiveMarkets, cfg.MarketData.PublishDepthLevels, *simSeed, dur, qfexStore, lighterStore, pub)

	case "live":
		var wg sync.WaitGroup
		for _, name := range venueNames {
			vName := name
			vc := cfg.Venues[vName]
			st := stores[vName]

			switch vName {
			case "qfex_mds":
				wg.Add(1)
				go func() {
					defer wg.Done()
					feed.RunQfexMdsFeed(ctx, vc.WSURL, vc.Symbols, vc.DepthLevels, st, pub)
				}()
			case "lighter":
				wg.Add(1)
				go func() {
					defer wg.Done()
					feed.RunLighterFeedWithOptions(ctx, feed.LighterOptions{
						RestDetailsURL: vc.RestURL,
						WSURL:          vc.WSURL,
						Symbols:        vc.Symbols,
						SymbolMap:      vc.SymbolMap,
						Fallbacks:      vc.MarketIDs,
						DepthLevels:    vc.DepthLevels,
						EmitLegacy:     vc.EmitLegacy,
					}, st, pub)
				}()
			case "binance":
				wg.Add(1)
				go func() {
					defer wg.Done()
					feed.RunBinanceFeed(ctx, feed.BinanceOptions{
						WSURL:       vc.WSURL,
						RestURL:     vc.RestURL,
						Symbols:     vc.Symbols,
						SymbolMap:   vc.SymbolMap,
						DepthLevels: vc.DepthLevels,
					}, st, pub)
				}()
			case "bulk":
				wg.Add(1)
				go func() {
					defer wg.Done()
					feed.RunBulkFeed(ctx, feed.BulkOptions{
						WSURL:       vc.WSURL,
						Symbols:     vc.Symbols,
						SymbolMap:   vc.SymbolMap,
						DepthLevels: vc.DepthLevels,
					}, st, pub)
				}()
			case "arcus":
				wg.Add(1)
				go func() {
					defer wg.Done()
					feed.RunArcusFeed(ctx, feed.ArcusOptions{
						WSURL:         vc.WSURL,
						RestURL:       vc.RestURL,
						Symbols:       vc.Symbols,
						SymbolMap:     vc.SymbolMap,
						DepthLevels:   vc.DepthLevels,
						StatsPollSecs: vc.StatsPollSecs,
					}, st, pub)
				}()
			case "risex":
				wg.Add(1)
				go func() {
					defer wg.Done()
					feed.RunRisexFeed(ctx, feed.RisexOptions{
						WSURL:         vc.WSURL,
						RestURL:       vc.RestURL,
						Symbols:       vc.Symbols,
						SymbolMap:     vc.SymbolMap,
						Fallbacks:     vc.MarketIDs,
						DepthLevels:   vc.DepthLevels,
						StatsPollSecs: vc.StatsPollSecs,
					}, st, pub)
				}()
			case "ondo":
				wg.Add(1)
				go func() {
					defer wg.Done()
					feed.RunOndoFeed(ctx, feed.OndoOptions{
						WSURL:         vc.WSURL,
						RestURL:       vc.RestURL,
						Symbols:       vc.Symbols,
						SymbolMap:     vc.SymbolMap,
						DepthLevels:   vc.DepthLevels,
						StatsPollSecs: vc.StatsPollSecs,
					}, st, pub)
				}()
			default:
				slog.Warn("unknown venue in config; skipping", "venue", vName)
			}
		}
		wg.Wait()

	default:
		slog.Error("invalid --mode (expected live or sim)", "mode", *mode)
		os.Exit(2)
	}

	published, dropped, _ := pub.Stats()
	slog.Info("MonsoonQuant Go marketdata gateway stopped", "published", published, "dropped", dropped)
}

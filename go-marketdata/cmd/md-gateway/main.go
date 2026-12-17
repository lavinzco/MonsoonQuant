package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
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
	cfgPath := flag.String("config", "../config/qfex_300u.toml", "Path to shared QFEX TOML configuration")
	mode := flag.String("mode", "live", "Feed mode: live (QFEX MDS + Lighter WS) or sim (offline simulator)")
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

	pub, err := publisher.NewUDSPublisher(udsPath, tapePath)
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

	symbols := cfg.Symbols()
	qfexStore := orderbook.NewStore(symbols)
	lighterStore := orderbook.NewStore(symbols)

	slog.Info("fHFT Go marketdata gateway started",
		"mode", *mode,
		"uds", udsPath,
		"symbols", symbols,
		"depth", cfg.MarketData.PublishDepthLevels,
		"tape", tapePath,
	)

	// Periodic telemetry log
	go func() {
		t := time.NewTicker(15 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				published, dropped, subs := pub.Stats()
				slog.Info("md-gateway stats",
					"published", published,
					"dropped", dropped,
					"subscribers", subs,
					"qfex", qfexStore.DebugSummary(),
					"lighter", lighterStore.DebugSummary(),
				)
			}
		}
	}()

	switch strings.ToLower(*mode) {
	case "sim":
		dur := time.Duration(*simDurationSecs) * time.Second
		feed.RunSimulator(ctx, cfg.LiveMarkets, cfg.MarketData.PublishDepthLevels, *simSeed, dur, qfexStore, lighterStore, pub)
	case "live":
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			feed.RunQfexMdsFeed(ctx, cfg.MarketData.QfexMdsWSURL, symbols, cfg.MarketData.PublishDepthLevels, qfexStore, pub)
		}()
		go func() {
			defer wg.Done()
			feed.RunLighterFeed(ctx, cfg.MarketData.LighterRestDetailsURL, cfg.MarketData.LighterWSURL, symbols, cfg.LighterFallbackIDs(), lighterStore, pub)
		}()
		wg.Wait()
	default:
		slog.Error("invalid --mode (expected live or sim)", "mode", *mode)
		os.Exit(2)
	}

	published, dropped, _ := pub.Stats()
	slog.Info("fHFT Go marketdata gateway stopped", "published", published, "dropped", dropped)
}

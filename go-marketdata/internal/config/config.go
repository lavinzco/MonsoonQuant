package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/BurntSushi/toml"
)

const (
	DefaultUDSPath            = "/tmp/fhft_qfex_md.sock"
	DefaultQfexMdsWSURL       = "wss://mds.qfex.com"
	DefaultLighterDetailsURL  = "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails"
	DefaultLighterWSURL       = "wss://mainnet.zklighter.elliot.ai/stream"
	DefaultBinanceFuturesWS   = "wss://fstream.binance.com/stream"
	DefaultBinanceFuturesREST = "https://fapi.binance.com"
	DefaultBulkWSURL          = "wss://mainnet-ws1.bulk.trade"
	DefaultBulkRestURL        = "https://exchange-api.bulk.trade"
	DefaultArcusWSURL         = "wss://api.arcus.xyz/v1/ws"
	DefaultArcusRestURL       = "https://api.arcus.xyz"
	DefaultRisexWSURL         = "wss://ws.rise.trade/ws"
	DefaultRisexRestURL       = "https://api.rise.trade"
	DefaultOndoWSURL          = "wss://api.ondoperps.xyz/ws"
	DefaultOndoRestURL        = "https://api.ondoperps.xyz"
	DefaultPublishDepthLevels = 10
	DefaultStatsPollSecs      = 15
)

type MarketDataConfig struct {
	UDSPath               string `toml:"uds_path"`
	UseExternalGateway    bool   `toml:"use_external_gateway"`
	PublishDepthLevels    int    `toml:"publish_depth_levels"`
	QfexMdsWSURL          string `toml:"qfex_mds_ws_url"`
	LighterRestDetailsURL string `toml:"lighter_rest_details_url"`
	LighterWSURL          string `toml:"lighter_ws_url"`
	TapeOutputPath        string `toml:"tape_output_path"`
	TapeRotateDaily       bool   `toml:"tape_rotate_daily"`
	TapeRetentionDays     int    `toml:"tape_retention_days"`
}

type LiveMarketConfig struct {
	Symbol          string `toml:"symbol"`
	LighterMarketID uint64 `toml:"lighter_market_id"`
}

type VenueConfig struct {
	Enabled       bool              `toml:"enabled"`
	WSURL         string            `toml:"ws_url"`
	RestURL       string            `toml:"rest_url"`
	DepthLevels   int               `toml:"depth_levels"`
	StatsPollSecs int               `toml:"stats_poll_secs"`
	Symbols       []string          `toml:"symbols"`
	SymbolMap     map[string]string `toml:"symbol_map"` // canonical -> venue symbol
	MarketIDs     map[string]uint64 `toml:"market_ids"` // canonical -> fallback numeric market_id
	EmitLegacy    bool              `toml:"emit_legacy"`
}

type AppConfig struct {
	MarketData  MarketDataConfig       `toml:"marketdata"`
	LiveMarkets []LiveMarketConfig     `toml:"live_markets"`
	Venues      map[string]VenueConfig `toml:"venues"`
}

// Load parses either a legacy QFEX TOML config ([[live_markets]]) or a multi-venue TOML config ([venues.*]).
func Load(path string) (*AppConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var cfg AppConfig
	if err := toml.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("parse toml %s: %w", path, err)
	}

	if strings.TrimSpace(cfg.MarketData.UDSPath) == "" {
		cfg.MarketData.UDSPath = DefaultUDSPath
	}
	if cfg.MarketData.PublishDepthLevels <= 0 {
		cfg.MarketData.PublishDepthLevels = DefaultPublishDepthLevels
	}
	if strings.TrimSpace(cfg.MarketData.QfexMdsWSURL) == "" {
		cfg.MarketData.QfexMdsWSURL = DefaultQfexMdsWSURL
	}
	if strings.TrimSpace(cfg.MarketData.LighterRestDetailsURL) == "" {
		cfg.MarketData.LighterRestDetailsURL = DefaultLighterDetailsURL
	}
	if strings.TrimSpace(cfg.MarketData.LighterWSURL) == "" {
		cfg.MarketData.LighterWSURL = DefaultLighterWSURL
	}

	if envUDS := strings.TrimSpace(os.Getenv("FHFT_UDS_PATH")); envUDS != "" {
		cfg.MarketData.UDSPath = envUDS
	}
	if envMds := strings.TrimSpace(os.Getenv("QFEX_MDS_WS_URL")); envMds != "" {
		cfg.MarketData.QfexMdsWSURL = envMds
	}
	if envLighter := strings.TrimSpace(os.Getenv("LIGHTER_WS_URL")); envLighter != "" {
		cfg.MarketData.LighterWSURL = envLighter
	}

	// Backward compatibility: if [venues] is not configured, synthesize qfex_mds + lighter from [[live_markets]].
	if len(cfg.Venues) == 0 {
		if len(cfg.LiveMarkets) == 0 {
			return nil, fmt.Errorf("config %s defines neither [venues] nor [[live_markets]]", path)
		}
		seen := make(map[string]struct{}, len(cfg.LiveMarkets))
		for _, m := range cfg.LiveMarkets {
			sym := strings.ToUpper(strings.TrimSpace(m.Symbol))
			if sym == "" {
				return nil, fmt.Errorf("empty symbol in [[live_markets]]")
			}
			if _, dup := seen[sym]; dup {
				return nil, fmt.Errorf("duplicate symbol %s in [[live_markets]]", sym)
			}
			seen[sym] = struct{}{}
		}
		cfg.Venues = map[string]VenueConfig{
			"qfex_mds": {
				Enabled:     true,
				WSURL:       cfg.MarketData.QfexMdsWSURL,
				DepthLevels: cfg.MarketData.PublishDepthLevels,
				Symbols:     cfg.Symbols(),
				EmitLegacy:  true,
			},
			"lighter": {
				Enabled:     true,
				WSURL:       cfg.MarketData.LighterWSURL,
				RestURL:     cfg.MarketData.LighterRestDetailsURL,
				DepthLevels: cfg.MarketData.PublishDepthLevels,
				Symbols:     cfg.Symbols(),
				MarketIDs:   cfg.LighterFallbackIDs(),
				EmitLegacy:  true,
			},
		}
		return &cfg, nil
	}

	// Normalize configured venues and apply defaults.
	normalized := make(map[string]VenueConfig, len(cfg.Venues))
	enabledCount := 0
	for rawName, v := range cfg.Venues {
		name := strings.ToLower(strings.TrimSpace(rawName))
		if name == "" {
			continue
		}
		if v.DepthLevels <= 0 {
			v.DepthLevels = cfg.MarketData.PublishDepthLevels
		}
		if v.StatsPollSecs <= 0 {
			v.StatsPollSecs = DefaultStatsPollSecs
		}
		v = applyVenueDefaults(name, v, &cfg.MarketData)
		if v.Enabled {
			if len(v.Symbols) == 0 {
				return nil, fmt.Errorf("venue %s is enabled but has no symbols", name)
			}
			enabledCount++
		}
		normalized[name] = v
	}
	if enabledCount == 0 {
		return nil, fmt.Errorf("config %s has no enabled venues", path)
	}
	cfg.Venues = normalized
	return &cfg, nil
}

func applyVenueDefaults(name string, v VenueConfig, md *MarketDataConfig) VenueConfig {
	switch name {
	case "qfex_mds":
		if strings.TrimSpace(v.WSURL) == "" {
			v.WSURL = md.QfexMdsWSURL
		}
	case "lighter":
		if strings.TrimSpace(v.WSURL) == "" {
			v.WSURL = md.LighterWSURL
		}
		if strings.TrimSpace(v.RestURL) == "" {
			v.RestURL = md.LighterRestDetailsURL
		}
	case "binance":
		if strings.TrimSpace(v.WSURL) == "" {
			v.WSURL = DefaultBinanceFuturesWS
		}
		if strings.TrimSpace(v.RestURL) == "" {
			v.RestURL = DefaultBinanceFuturesREST
		}
	case "bulk":
		if strings.TrimSpace(v.WSURL) == "" {
			v.WSURL = DefaultBulkWSURL
		}
		if strings.TrimSpace(v.RestURL) == "" {
			v.RestURL = DefaultBulkRestURL
		}
	case "arcus":
		if strings.TrimSpace(v.WSURL) == "" {
			v.WSURL = DefaultArcusWSURL
		}
		if strings.TrimSpace(v.RestURL) == "" {
			v.RestURL = DefaultArcusRestURL
		}
	case "risex":
		if strings.TrimSpace(v.WSURL) == "" {
			v.WSURL = DefaultRisexWSURL
		}
		if strings.TrimSpace(v.RestURL) == "" {
			v.RestURL = DefaultRisexRestURL
		}
	case "ondo":
		if strings.TrimSpace(v.WSURL) == "" {
			v.WSURL = DefaultOndoWSURL
		}
		if strings.TrimSpace(v.RestURL) == "" {
			v.RestURL = DefaultOndoRestURL
		}
	}
	return v
}

func (c *AppConfig) Symbols() []string {
	out := make([]string, 0, len(c.LiveMarkets))
	for _, m := range c.LiveMarkets {
		out = append(out, m.Symbol)
	}
	return out
}

func (c *AppConfig) LighterFallbackIDs() map[string]uint64 {
	out := make(map[string]uint64, len(c.LiveMarkets))
	for _, m := range c.LiveMarkets {
		if m.LighterMarketID > 0 {
			out[m.Symbol] = m.LighterMarketID
		}
	}
	return out
}

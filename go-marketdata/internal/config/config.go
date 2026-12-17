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
	DefaultPublishDepthLevels = 5
)

type MarketDataConfig struct {
	UDSPath               string `toml:"uds_path"`
	UseExternalGateway    bool   `toml:"use_external_gateway"`
	PublishDepthLevels    int    `toml:"publish_depth_levels"`
	QfexMdsWSURL          string `toml:"qfex_mds_ws_url"`
	LighterRestDetailsURL string `toml:"lighter_rest_details_url"`
	LighterWSURL          string `toml:"lighter_ws_url"`
	TapeOutputPath        string `toml:"tape_output_path"`
}

type LiveMarketConfig struct {
	Symbol          string `toml:"symbol"`
	LighterMarketID uint64 `toml:"lighter_market_id"`
}

type AppConfig struct {
	MarketData  MarketDataConfig   `toml:"marketdata"`
	LiveMarkets []LiveMarketConfig `toml:"live_markets"`
}

// Load parses the shared QFEX TOML configuration and applies sensible defaults and env overrides.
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

	if len(cfg.LiveMarkets) == 0 {
		return nil, fmt.Errorf("config %s defines no [[live_markets]] entries", path)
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
	return &cfg, nil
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

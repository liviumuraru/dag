package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/liviumuraru/dag/internal/model"
)

// DefaultServePort is the default TCP port for `dag serve` and MCP server discovery.
const DefaultServePort = 7474

// TierAgent defines the default agent runtime, model, and estimated shadow USD per run for a tier.
type TierAgent struct {
	Runtime         string  `json:"runtime"`
	Model           string  `json:"model"`
	ShadowUSDPerRun float64 `json:"shadow_usd_per_run"`
}

// Config is persisted in <dataDir>/config.json.
type Config struct {
	ServePort  int                  `json:"serve_port,omitempty"`
	TierAgents map[string]TierAgent `json:"tier_agents"`
}

// DefaultConfig returns sensible default tier-to-agent mappings and serve port.
func DefaultConfig() *Config {
	rates := model.DefaultTierShadowRates()
	return &Config{
		ServePort: DefaultServePort,
		TierAgents: map[string]TierAgent{
			string(model.TierFast): {
				Runtime:         "agy",
				Model:           "gemini-4-hydrogen",
				ShadowUSDPerRun: rates.FastUSDPerRun,
			},
			string(model.TierStandard): {
				Runtime:         "agy",
				Model:           "gemini-4-neon",
				ShadowUSDPerRun: rates.StandardUSDPerRun,
			},
			string(model.TierFrontier): {
				Runtime:         "agy",
				Model:           "gemini-4-neon-high",
				ShadowUSDPerRun: rates.FrontierUSDPerRun,
			},
		},
	}
}

// Path returns the config.json path inside dataDir.
func Path(dataDir string) string {
	return filepath.Join(dataDir, "config.json")
}

// Load reads <dataDir>/config.json and fills any missing tier entries from DefaultConfig().
func Load(dataDir string) (*Config, error) {
	def := DefaultConfig()
	if dataDir == "" {
		return def, nil
	}
	raw, err := os.ReadFile(Path(dataDir))
	if err != nil {
		if os.IsNotExist(err) {
			return def, nil
		}
		return nil, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if cfg.ServePort <= 0 {
		cfg.ServePort = DefaultServePort
	}
	if cfg.TierAgents == nil {
		cfg.TierAgents = make(map[string]TierAgent)
	}
	for tier, da := range def.TierAgents {
		cur, ok := cfg.TierAgents[tier]
		if !ok {
			cfg.TierAgents[tier] = da
			continue
		}
		if cur.Runtime == "" {
			cur.Runtime = da.Runtime
		}
		if cur.Model == "" {
			cur.Model = da.Model
		}
		if cur.ShadowUSDPerRun <= 0 {
			cur.ShadowUSDPerRun = da.ShadowUSDPerRun
		}
		cfg.TierAgents[tier] = cur
	}
	return &cfg, nil
}

// Save writes formatted JSON to <dataDir>/config.json.
func Save(dataDir string, cfg *Config) error {
	if cfg == nil {
		cfg = DefaultConfig()
	}
	if cfg.ServePort < 0 || cfg.ServePort > 65535 {
		return model.NewValidationError("serve_port %d out of range (0..65535)", cfg.ServePort)
	}
	if cfg.ServePort == 0 {
		cfg.ServePort = DefaultServePort
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return fmt.Errorf("create config dir: %w", err)
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	return os.WriteFile(Path(dataDir), b, 0o644)
}

// ToShadowRates converts the tier agent shadow rates into model.TierShadowRates.
func (c *Config) ToShadowRates() model.TierShadowRates {
	rates := model.DefaultTierShadowRates()
	if c == nil || c.TierAgents == nil {
		return rates
	}
	if a, ok := c.TierAgents[string(model.TierFast)]; ok && a.ShadowUSDPerRun > 0 {
		rates.FastUSDPerRun = a.ShadowUSDPerRun
	}
	if a, ok := c.TierAgents[string(model.TierStandard)]; ok && a.ShadowUSDPerRun > 0 {
		rates.StandardUSDPerRun = a.ShadowUSDPerRun
	}
	if a, ok := c.TierAgents[string(model.TierFrontier)]; ok && a.ShadowUSDPerRun > 0 {
		rates.FrontierUSDPerRun = a.ShadowUSDPerRun
	}
	return rates
}

package config

import (
	"errors"
	"os"
	"testing"

	"github.com/liviumuraru/dag/internal/model"
)

func TestConfigLoadSaveAndDefaults(t *testing.T) {
	dir := t.TempDir()

	// Missing file returns defaults
	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("Load missing: %v", err)
	}
	if cfg.TierAgents["fast"].Model != "gemini-4-hydrogen" ||
		cfg.TierAgents["standard"].Model != "gemini-4-neon" ||
		cfg.TierAgents["frontier"].Model != "gemini-4-neon-high" {
		t.Fatalf("unexpected default tier agents: %+v", cfg.TierAgents)
	}

	// Customize fast tier and save
	cfg.TierAgents["fast"] = TierAgent{
		Runtime:         "claude",
		Model:           "claude-haiku",
		ShadowUSDPerRun: 0.010,
	}
	if err := Save(dir, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}

	reloaded, err := Load(dir)
	if err != nil {
		t.Fatalf("Load saved: %v", err)
	}
	if reloaded.TierAgents["fast"].Model != "claude-haiku" || reloaded.TierAgents["fast"].Runtime != "claude" {
		t.Fatalf("expected persisted fast tier, got %+v", reloaded.TierAgents["fast"])
	}
	rates := reloaded.ToShadowRates()
	if rates.FastUSDPerRun != 0.010 || rates.StandardUSDPerRun != model.DefaultTierShadowRates().StandardUSDPerRun {
		t.Fatalf("unexpected shadow rates: %+v", rates)
	}
}

func TestServePortConfig(t *testing.T) {
	if DefaultServePort != 7474 {
		t.Fatalf("expected DefaultServePort 7474, got %d", DefaultServePort)
	}
	if def := DefaultConfig(); def.ServePort != DefaultServePort {
		t.Fatalf("expected DefaultConfig().ServePort == %d, got %d", DefaultServePort, def.ServePort)
	}

	// Missing directory/file defaults to DefaultServePort
	dir := t.TempDir()
	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("Load missing: %v", err)
	}
	if cfg.ServePort != DefaultServePort {
		t.Fatalf("expected missing config ServePort == %d, got %d", DefaultServePort, cfg.ServePort)
	}

	// Legacy config.json without serve_port defaults to DefaultServePort
	legacyJSON := `{
  "tier_agents": {
    "fast": {
      "runtime": "agy",
      "model": "gemini-4-hydrogen",
      "shadow_usd_per_run": 0.01
    }
  }
}
`
	if err := os.WriteFile(Path(dir), []byte(legacyJSON), 0o644); err != nil {
		t.Fatalf("write legacy config: %v", err)
	}
	cfg, err = Load(dir)
	if err != nil {
		t.Fatalf("Load legacy: %v", err)
	}
	if cfg.ServePort != DefaultServePort {
		t.Fatalf("expected legacy config ServePort == %d, got %d", DefaultServePort, cfg.ServePort)
	}

	// Save & Load round-trip for custom port and boundary ports
	for _, port := range []int{1, 8484, 65535} {
		cfg.ServePort = port
		if err := Save(dir, cfg); err != nil {
			t.Fatalf("Save port %d: %v", port, err)
		}
		reloaded, err := Load(dir)
		if err != nil {
			t.Fatalf("Load port %d: %v", port, err)
		}
		if reloaded.ServePort != port {
			t.Fatalf("expected ServePort %d after round-trip, got %d", port, reloaded.ServePort)
		}
	}

	// Save with ServePort == 0 fills DefaultServePort
	cfg.ServePort = 0
	if err := Save(dir, cfg); err != nil {
		t.Fatalf("Save zero port: %v", err)
	}
	if cfg.ServePort != DefaultServePort {
		t.Fatalf("expected Save with 0 to fill DefaultServePort (%d), got %d", DefaultServePort, cfg.ServePort)
	}
	reloaded, err := Load(dir)
	if err != nil {
		t.Fatalf("Load after zero save: %v", err)
	}
	if reloaded.ServePort != DefaultServePort {
		t.Fatalf("expected reloaded ServePort %d, got %d", DefaultServePort, reloaded.ServePort)
	}

	// Validation error for out-of-range ports
	for _, badPort := range []int{-1, -100, 65536, 70000} {
		badCfg := DefaultConfig()
		badCfg.ServePort = badPort
		err := Save(dir, badCfg)
		if err == nil {
			t.Fatalf("expected ValidationError for port %d, got nil", badPort)
		}
		var valErr *model.ValidationError
		if !errors.As(err, &valErr) {
			t.Fatalf("expected *model.ValidationError for port %d, got %T (%v)", badPort, err, err)
		}
	}
}

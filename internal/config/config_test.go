package config

import (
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

package config

import (
	"path/filepath"
	"testing"
)

func TestConfigRoundTripAndValidation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")

	// Missing file returns valid defaults.
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load missing file failed: %v", err)
	}
	if cfg.Mode != ModeOptIn {
		t.Fatalf("expected default mode %q, got %q", ModeOptIn, cfg.Mode)
	}

	cfg.Mode = ModeAutoAll
	cfg.ResetBufferSeconds = 60
	cfg.ContinueMessage = "Keep going # not a comment"
	cfg.GoalResumeMessage = "/goal resume"
	cfg.MaxResumesPerThread = 4
	cfg.NotifyURL = "https://ntfy.sh/example-topic"
	cfg.InhibitSleep = false
	cfg.DisarmOnCleanComplete = false

	if err := Save(path, cfg); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load saved config failed: %v", err)
	}
	if loaded != cfg {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", loaded, cfg)
	}

	// Invalid mode fails closed.
	cfg.Mode = "bogus"
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected validation error for invalid mode")
	}
}

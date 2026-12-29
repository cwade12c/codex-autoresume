package config

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	ModeOptIn   = "opt-in"
	ModeAutoAll = "auto-all"
)

// Config holds the user-configurable settings for codex-autoresume.
type Config struct {
	Mode                      string `json:"mode"`
	CodexBin                  string `json:"codex_bin"`
	CodexHome                 string `json:"codex_home"`
	ChatGPTBin                string `json:"chatgpt_bin"`
	ResetBufferSeconds        int    `json:"reset_buffer_seconds"`
	EarlyCheckIntervalSeconds int    `json:"early_check_interval_seconds"`
	ContinueMessage           string `json:"continue_message"`
	GoalResumeMessage         string `json:"goal_resume_message"`
	MaxResumesPerThread       int    `json:"max_resumes_per_thread"`
	NotifyURL                 string `json:"notify_url"`
	InhibitSleep              bool   `json:"inhibit_sleep"`
	DisarmOnCleanComplete     bool   `json:"disarm_on_clean_complete"`
}

// DefaultPath returns ~/.config/codex-autoresume/config.toml (respecting XDG_CONFIG_HOME).
func DefaultPath() string {
	if xdg := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); xdg != "" {
		return filepath.Join(xdg, "codex-autoresume", "config.toml")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "config.toml"
	}
	return filepath.Join(home, ".config", "codex-autoresume", "config.toml")
}

// Default returns a Config populated with safe, Bluefin-friendly defaults.
func Default() Config {
	home, _ := os.UserHomeDir()
	codexHome := strings.TrimSpace(os.Getenv("CODEX_HOME"))
	if codexHome == "" && home != "" {
		codexHome = filepath.Join(home, ".codex")
	}
	codexBin := "/home/linuxbrew/.linuxbrew/bin/codex"
	if _, err := os.Stat(codexBin); err != nil {
		codexBin = "codex"
	}
	chatgptBin := "/home/linuxbrew/.linuxbrew/bin/chatgpt"
	if _, err := os.Stat(chatgptBin); err != nil {
		chatgptBin = ""
	}
	return Config{
		Mode:                      ModeOptIn,
		CodexBin:                  codexBin,
		CodexHome:                 codexHome,
		ChatGPTBin:                chatgptBin,
		ResetBufferSeconds:        45,
		EarlyCheckIntervalSeconds: 900,
		ContinueMessage:           "Usage limit has reset. Please continue from where you left off.",
		GoalResumeMessage:     "/goal resume",
		MaxResumesPerThread:   6,
		NotifyURL:             "",
		InhibitSleep:          true,
		DisarmOnCleanComplete: true,
	}
}

// Load reads config from path, returning defaults if the file does not exist.
func Load(path string) (Config, error) {
	cfg := Default()
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil
		}
		return cfg, fmt.Errorf("open config %s: %w", path, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(stripComment(scanner.Text()))
		if line == "" || strings.HasPrefix(line, "[") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return cfg, fmt.Errorf("%s:%d: invalid line %q", path, lineNo, line)
		}
		key := strings.TrimSpace(k)
		val := strings.TrimSpace(v)

		switch key {
		case "mode":
			s, err := parseTOMLString(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: mode: %w", path, lineNo, err)
			}
			cfg.Mode = s
		case "codex_bin":
			s, err := parseTOMLString(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: codex_bin: %w", path, lineNo, err)
			}
			cfg.CodexBin = expandHome(s)
		case "codex_home":
			s, err := parseTOMLString(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: codex_home: %w", path, lineNo, err)
			}
			cfg.CodexHome = expandHome(s)
		case "chatgpt_bin":
			s, err := parseTOMLString(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: chatgpt_bin: %w", path, lineNo, err)
			}
			cfg.ChatGPTBin = expandHome(s)
		case "reset_buffer_seconds":
			n, err := strconv.Atoi(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: reset_buffer_seconds: %w", path, lineNo, err)
			}
			cfg.ResetBufferSeconds = n
		case "early_check_interval_seconds":
			n, err := strconv.Atoi(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: early_check_interval_seconds: %w", path, lineNo, err)
			}
			cfg.EarlyCheckIntervalSeconds = n
		case "continue_message":
			s, err := parseTOMLString(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: continue_message: %w", path, lineNo, err)
			}
			cfg.ContinueMessage = s
		case "goal_resume_message":
			s, err := parseTOMLString(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: goal_resume_message: %w", path, lineNo, err)
			}
			cfg.GoalResumeMessage = s
		case "max_resumes_per_thread":
			n, err := strconv.Atoi(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: max_resumes_per_thread: %w", path, lineNo, err)
			}
			cfg.MaxResumesPerThread = n
		case "notify_url":
			s, err := parseTOMLString(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: notify_url: %w", path, lineNo, err)
			}
			cfg.NotifyURL = s
		case "inhibit_sleep":
			b, err := strconv.ParseBool(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: inhibit_sleep: %w", path, lineNo, err)
			}
			cfg.InhibitSleep = b
		case "disarm_on_clean_complete":
			b, err := strconv.ParseBool(val)
			if err != nil {
				return cfg, fmt.Errorf("%s:%d: disarm_on_clean_complete: %w", path, lineNo, err)
			}
			cfg.DisarmOnCleanComplete = b
		}
	}
	if err := scanner.Err(); err != nil {
		return cfg, fmt.Errorf("read config %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// Validate checks config invariants.
func (c Config) Validate() error {
	if c.Mode != ModeOptIn && c.Mode != ModeAutoAll {
		return fmt.Errorf("invalid mode %q (must be %q or %q)", c.Mode, ModeOptIn, ModeAutoAll)
	}
	if c.ResetBufferSeconds < 0 {
		return fmt.Errorf("reset_buffer_seconds must be >= 0 (got %d)", c.ResetBufferSeconds)
	}
	if c.EarlyCheckIntervalSeconds < 0 {
		return fmt.Errorf("early_check_interval_seconds must be >= 0 (got %d)", c.EarlyCheckIntervalSeconds)
	}
	if c.MaxResumesPerThread < 1 {
		return fmt.Errorf("max_resumes_per_thread must be >= 1 (got %d)", c.MaxResumesPerThread)
	}
	if strings.TrimSpace(c.CodexHome) == "" {
		return fmt.Errorf("codex_home must not be empty")
	}
	if strings.TrimSpace(c.CodexBin) == "" {
		return fmt.Errorf("codex_bin must not be empty")
	}
	if strings.TrimSpace(c.ContinueMessage) == "" {
		return fmt.Errorf("continue_message must not be empty")
	}
	if strings.TrimSpace(c.GoalResumeMessage) == "" {
		return fmt.Errorf("goal_resume_message must not be empty")
	}
	return nil
}

// Save atomically writes Config as TOML to path.
func Save(path string, cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}
	var b strings.Builder
	b.WriteString("# codex-autoresume configuration\n")
	b.WriteString("# mode: \"opt-in\" (default) or \"auto-all\"\n")
	fmt.Fprintf(&b, "mode = %s\n", strconv.Quote(cfg.Mode))
	fmt.Fprintf(&b, "codex_bin = %s\n", strconv.Quote(cfg.CodexBin))
	fmt.Fprintf(&b, "codex_home = %s\n", strconv.Quote(cfg.CodexHome))
	fmt.Fprintf(&b, "chatgpt_bin = %s\n", strconv.Quote(cfg.ChatGPTBin))
	fmt.Fprintf(&b, "reset_buffer_seconds = %d\n", cfg.ResetBufferSeconds)
	fmt.Fprintf(&b, "early_check_interval_seconds = %d\n", cfg.EarlyCheckIntervalSeconds)
	fmt.Fprintf(&b, "continue_message = %s\n", strconv.Quote(cfg.ContinueMessage))
	fmt.Fprintf(&b, "goal_resume_message = %s\n", strconv.Quote(cfg.GoalResumeMessage))
	fmt.Fprintf(&b, "max_resumes_per_thread = %d\n", cfg.MaxResumesPerThread)
	fmt.Fprintf(&b, "notify_url = %s\n", strconv.Quote(cfg.NotifyURL))
	fmt.Fprintf(&b, "inhibit_sleep = %t\n", cfg.InhibitSleep)
	fmt.Fprintf(&b, "disarm_on_clean_complete = %t\n", cfg.DisarmOnCleanComplete)

	tmp, err := os.CreateTemp(dir, ".config-*.toml.tmp")
	if err != nil {
		return fmt.Errorf("create temp config: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.WriteString(b.String()); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp config: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp config: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp config: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return fmt.Errorf("chmod temp config: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename temp config: %w", err)
	}
	cleanup = false
	return nil
}

func stripComment(line string) string {
	inDouble := false
	inSingle := false
	escaped := false
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if inDouble {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if ch == '\'' {
				inSingle = false
			}
			continue
		}
		switch ch {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '#':
			return line[:i]
		}
	}
	return line
}

func parseTOMLString(val string) (string, error) {
	if len(val) >= 2 && val[0] == '"' && val[len(val)-1] == '"' {
		return strconv.Unquote(val)
	}
	if len(val) >= 2 && val[0] == '\'' && val[len(val)-1] == '\'' {
		return val[1 : len(val)-1], nil
	}
	return "", fmt.Errorf("expected quoted string, got %q", val)
}

func expandHome(p string) string {
	if p == "~" {
		if h, err := os.UserHomeDir(); err == nil {
			return h
		}
	}
	if strings.HasPrefix(p, "~/") {
		if h, err := os.UserHomeDir(); err == nil {
			return filepath.Join(h, p[2:])
		}
	}
	return p
}

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/cwade12c/codex-autoresume/internal/codex"
	"github.com/cwade12c/codex-autoresume/internal/config"
	"github.com/cwade12c/codex-autoresume/internal/daemon"
	"github.com/cwade12c/codex-autoresume/internal/inhibit"
	"github.com/cwade12c/codex-autoresume/internal/mcp"
	"github.com/cwade12c/codex-autoresume/internal/notify"
	"github.com/cwade12c/codex-autoresume/internal/rollout"
	"github.com/cwade12c/codex-autoresume/internal/state"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	cfgPath := envOrDefault("CODEX_AUTORESUME_CONFIG", config.DefaultPath())
	statePath := envOrDefault("CODEX_AUTORESUME_STATE", state.DefaultPath())

	sub := os.Args[1]
	args := os.Args[2:]

	var err error
	switch sub {
	case "daemon":
		err = runDaemon(cfgPath, statePath, args)
	case "mcp":
		err = runMCP(cfgPath, statePath, args)
	case "arm":
		err = runArm(cfgPath, statePath, args)
	case "disarm":
		err = runDisarm(cfgPath, statePath, args)
	case "status":
		err = runStatus(cfgPath, statePath, args)
	case "config":
		err = runConfig(cfgPath, args)
	case "check":
		err = runCheck(cfgPath, statePath, args)
	case "probe":
		err = runProbe(cfgPath, args)
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", sub)
		usage()
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Println(`codex-autoresume - Auto-continue ChatGPT Desktop / Codex threads after 5h usage limit resets

Usage:
  codex-autoresume daemon                              Run long-lived background watcher daemon
  codex-autoresume mcp                                 Run stdio JSON-RPC 2.0 MCP server
  codex-autoresume arm [--thread <UUID>] [--message]   Opt in a thread for auto-resume
  codex-autoresume disarm [--thread <UUID> | --all]    Disarm a thread (or all threads)
  codex-autoresume status [--json]                     Show mode, live quota, threads, sleep-inhibit, events
  codex-autoresume check                               Immediately check live quota for an early reset
  codex-autoresume config [--mode opt-in|auto-all]     View or update configuration
  codex-autoresume probe                               Read-only diagnostic check of Codex app-server & queue`)
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func runDaemon(cfgPath, statePath string, args []string) error {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	fs.StringVar(&cfgPath, "config", cfgPath, "Path to config.toml")
	fs.StringVar(&statePath, "state", statePath, "Path to state.json")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	store := state.NewStore(statePath)
	client := codex.NewCLIClient(cfg.CodexBin, cfg.CodexHome, cfg.ChatGPTBin)
	logger := log.New(os.Stderr, "[codex-autoresume] ", log.LstdFlags)
	d := daemon.New(cfgPath, store, client, inhibit.NewSystemdInhibitor(), notify.New(), logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return d.Run(ctx)
}

func runMCP(cfgPath, statePath string, args []string) error {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	fs.StringVar(&cfgPath, "config", cfgPath, "Path to config.toml")
	fs.StringVar(&statePath, "state", statePath, "Path to state.json")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	store := state.NewStore(statePath)
	client := codex.NewCLIClient(cfg.CodexBin, cfg.CodexHome, cfg.ChatGPTBin)
	srv := mcp.NewServer(cfgPath, store, client)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return srv.Serve(ctx, os.Stdin, os.Stdout)
}

func runArm(cfgPath, statePath string, args []string) error {
	fs := flag.NewFlagSet("arm", flag.ContinueOnError)
	var threadID, message string
	fs.StringVar(&threadID, "thread", "", "Thread UUID to arm")
	fs.StringVar(&message, "message", "", "Optional custom continue message")
	fs.StringVar(&cfgPath, "config", cfgPath, "Path to config.toml")
	fs.StringVar(&statePath, "state", statePath, "Path to state.json")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}

	threadID = strings.ToLower(strings.TrimSpace(threadID))
	if threadID == "" {
		threadID = strings.ToLower(strings.TrimSpace(os.Getenv("CODEX_THREAD_ID")))
	}
	if threadID == "" {
		recent, _ := rollout.ListRecentThreads(cfg.CodexHome, 5, 0)
		fmt.Println("No --thread specified (and CODEX_THREAD_ID is not set). Recent threads:")
		for _, r := range recent {
			fmt.Printf("  %s  %-24s  %s\n", r.ThreadID, r.Title, r.CWD)
		}
		return fmt.Errorf("specify --thread <UUID>")
	}

	rp, err := rollout.FindRolloutByThreadID(cfg.CodexHome, threadID)
	if err != nil {
		return fmt.Errorf("thread %s not found in %s/sessions", threadID, cfg.CodexHome)
	}
	_, cwd, _ := rollout.ReadSessionMetaQuick(rp)
	titles := rollout.LoadTitles(cfg.CodexHome)
	now := time.Now().UTC()

	store := state.NewStore(statePath)
	_, err = store.Modify(func(st *state.State) error {
		t := st.Threads[threadID]
		if t == nil {
			t = &state.ThreadState{ThreadID: threadID}
			st.Threads[threadID] = t
		}
		t.Status = state.StatusArmed
		t.ExplicitArm = true
		t.ExplicitDisarm = false
		t.ResumeCount = 0
		t.WaitingSince = time.Time{}
		t.ResetAt = 0
		t.ScheduledResumeAt = 0
		t.NextCheckAt = 0
		t.RetryCount = 0
		if strings.TrimSpace(message) != "" {
			t.CustomMessage = strings.TrimSpace(message)
		}
		t.RolloutPath = rp
		if cwd != "" {
			t.CWD = cwd
		}
		if titles[threadID] != "" {
			t.Title = titles[threadID]
		}
		t.ArmedAt = now
		t.UpdatedAt = now
		t.AttentionReason = ""
		t.LastError = ""
		st.AddEvent(threadID, "armed", fmt.Sprintf("armed via CLI; resume counter reset to 0/%d", cfg.MaxResumesPerThread))
		return nil
	})
	if err != nil {
		return err
	}
	fmt.Printf("Armed thread %s (resumes=0/%d, %s)\n", threadID, cfg.MaxResumesPerThread, rp)
	return nil
}

func runDisarm(cfgPath, statePath string, args []string) error {
	fs := flag.NewFlagSet("disarm", flag.ContinueOnError)
	var threadID string
	var all bool
	fs.StringVar(&threadID, "thread", "", "Thread UUID to disarm")
	fs.BoolVar(&all, "all", false, "Disarm all tracked threads")
	fs.StringVar(&cfgPath, "config", cfgPath, "Path to config.toml")
	fs.StringVar(&statePath, "state", statePath, "Path to state.json")
	if err := fs.Parse(args); err != nil {
		return err
	}

	store := state.NewStore(statePath)
	now := time.Now().UTC()

	if all {
		count := 0
		_, err := store.Modify(func(st *state.State) error {
			for _, t := range st.Threads {
				if t.Status != state.StatusDisarmed {
					t.Status = state.StatusDisarmed
					t.ExplicitArm = false
					t.ExplicitDisarm = true
					t.WaitingSince = time.Time{}
					t.ResetAt = 0
					t.ScheduledResumeAt = 0
					t.NextCheckAt = 0
					t.UpdatedAt = now
					count++
				}
			}
			st.AddEvent("", "disarmed_all", fmt.Sprintf("disarmed %d thread(s) via CLI", count))
			return nil
		})
		if err != nil {
			return err
		}
		fmt.Printf("Disarmed %d thread(s).\n", count)
		return nil
	}

	threadID = strings.ToLower(strings.TrimSpace(threadID))
	if threadID == "" {
		threadID = strings.ToLower(strings.TrimSpace(os.Getenv("CODEX_THREAD_ID")))
	}
	if threadID == "" {
		return fmt.Errorf("specify --thread <UUID> or --all")
	}

	_, err := store.Modify(func(st *state.State) error {
		t := st.Threads[threadID]
		if t == nil {
			t = &state.ThreadState{ThreadID: threadID}
			st.Threads[threadID] = t
		}
		t.Status = state.StatusDisarmed
		t.ExplicitArm = false
		t.ExplicitDisarm = true
		t.WaitingSince = time.Time{}
		t.ResetAt = 0
		t.ScheduledResumeAt = 0
		t.NextCheckAt = 0
		t.AttentionReason = ""
		t.UpdatedAt = now
		st.AddEvent(threadID, "disarmed", "disarmed via CLI")
		return nil
	})
	if err != nil {
		return err
	}
	fmt.Printf("Disarmed thread %s\n", threadID)
	return nil
}

func runStatus(cfgPath, statePath string, args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	var asJSON bool
	fs.BoolVar(&asJSON, "json", false, "Output status as JSON")
	fs.StringVar(&cfgPath, "config", cfgPath, "Path to config.toml")
	fs.StringVar(&statePath, "state", statePath, "Path to state.json")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	store := state.NewStore(statePath)
	st, err := store.Load()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := codex.NewCLIClient(cfg.CodexBin, cfg.CodexHome, cfg.ChatGPTBin)
	rl, rlErr := client.ReadRateLimits(ctx)

	if asJSON {
		out := map[string]any{
			"config":     cfg,
			"state":      st,
			"rateLimits": rl,
		}
		if rlErr != nil {
			out["rateLimitsError"] = rlErr.Error()
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(out)
	}

	fmt.Printf("Mode:             %s\n", cfg.Mode)
	fmt.Printf("Config:           %s\n", cfgPath)
	fmt.Printf("State:            %s\n", statePath)
	fmt.Printf("CODEX_HOME:       %s\n", cfg.CodexHome)
	if st.SleepInhibited {
		since := ""
		if st.InhibitSince != nil {
			since = " (since " + st.InhibitSince.Local().Format("15:04:05") + ")"
		}
		fmt.Printf("Sleep inhibit:    ACTIVE%s\n", since)
	} else {
		fmt.Printf("Sleep inhibit:    inactive\n")
	}

	if rlErr != nil {
		fmt.Printf("Live quota:       ERROR (%v)\n", rlErr)
	} else {
		b := rl.EffectiveBucket()
		allowed := "null"
		if rl.OrdinaryUsageAllowed != nil {
			allowed = fmt.Sprintf("%t", *rl.OrdinaryUsageAllowed)
		}
		plan := "unknown"
		if b.PlanType != nil {
			plan = *b.PlanType
		}
		fmt.Printf("Live quota:       ordinaryUsageAllowed=%s  plan=%s\n", allowed, plan)
		if b.Primary != nil {
			resetStr := "n/a"
			if b.Primary.ResetsAt != nil {
				resetStr = time.Unix(*b.Primary.ResetsAt, 0).Local().Format("2006-01-02 15:04:05 MST")
			}
			fmt.Printf("  5-hour window:  %d%% used (resets %s)\n", b.Primary.UsedPercent, resetStr)
		}
		if b.Secondary != nil {
			resetStr := "n/a"
			if b.Secondary.ResetsAt != nil {
				resetStr = time.Unix(*b.Secondary.ResetsAt, 0).Local().Format("2006-01-02 15:04:05 MST")
			}
			fmt.Printf("  Weekly window:  %d%% used (resets %s)\n", b.Secondary.UsedPercent, resetStr)
		}
	}

	threads := st.SortedThreads()
	fmt.Printf("\nThreads (%d):\n", len(threads))
	if len(threads) == 0 {
		fmt.Println("  (none)")
	}
	for _, t := range threads {
		extra := ""
		if t.IsPausedGoal {
			extra += " [Goal]"
		}
		if (t.Status == state.StatusWaitingForReset || t.Status == state.StatusWaitingForWeeklyReset) && t.ScheduledResumeAt > 0 {
			extra += fmt.Sprintf(" resume_at=%s", time.Unix(t.ScheduledResumeAt, 0).Local().Format("2006-01-02 15:04:05"))
		}
		if t.AttentionReason != "" {
			extra += fmt.Sprintf(" attention=%q", t.AttentionReason)
		}
		if t.Title != "" {
			extra += fmt.Sprintf(" title=%q", t.Title)
		} else if t.CWD != "" {
			extra += fmt.Sprintf(" cwd=%s", t.CWD)
		}
		fmt.Printf("  %s  %-17s  resumes=%d/%d%s\n", t.ThreadID, t.Status, t.ResumeCount, cfg.MaxResumesPerThread, extra)
	}

	fmt.Printf("\nRecent events:\n")
	if len(st.RecentEvents) == 0 {
		fmt.Println("  (none)")
	} else {
		start := 0
		if len(st.RecentEvents) > 12 {
			start = len(st.RecentEvents) - 12
		}
		for _, ev := range st.RecentEvents[start:] {
			tid := ev.ThreadID
			if len(tid) > 8 {
				tid = tid[:8]
			}
			fmt.Printf("  %s  %-18s  %-8s  %s\n", ev.Time.Local().Format("2006-01-02 15:04:05"), ev.Kind, tid, ev.Detail)
		}
	}
	return nil
}

func runConfig(cfgPath string, args []string) error {
	fs := flag.NewFlagSet("config", flag.ContinueOnError)
	var mode, notifyURL string
	var resetBuf, earlyCheck, maxResumes int
	var setNotify, setInhibit bool
	var inhibitVal bool
	fs.StringVar(&mode, "mode", "", "Trigger mode: opt-in or auto-all")
	fs.StringVar(&notifyURL, "notify-url", "", "Optional HTTP POST / ntfy.sh URL")
	fs.IntVar(&resetBuf, "reset-buffer", -1, "Seconds to wait after resetsAt before resuming")
	fs.IntVar(&earlyCheck, "early-check-interval", -1, "Seconds between early-reset polls while waiting (0 to disable)")
	fs.IntVar(&maxResumes, "max-resumes", -1, "Max auto-resumes per thread")
	fs.BoolVar(&inhibitVal, "inhibit-sleep", true, "Inhibit sleep while waiting for reset")
	fs.StringVar(&cfgPath, "config", cfgPath, "Path to config.toml")
	if err := fs.Parse(args); err != nil {
		return err
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "notify-url" {
			setNotify = true
		}
		if f.Name == "inhibit-sleep" {
			setInhibit = true
		}
	})

	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}

	changed := false
	if mode != "" {
		cfg.Mode = mode
		changed = true
	}
	if setNotify {
		cfg.NotifyURL = notifyURL
		changed = true
	}
	if resetBuf >= 0 {
		cfg.ResetBufferSeconds = resetBuf
		changed = true
	}
	if earlyCheck >= 0 {
		cfg.EarlyCheckIntervalSeconds = earlyCheck
		changed = true
	}
	if maxResumes >= 0 {
		cfg.MaxResumesPerThread = maxResumes
		changed = true
	}
	if setInhibit {
		cfg.InhibitSleep = inhibitVal
		changed = true
	}

	if changed {
		if err := config.Save(cfgPath, cfg); err != nil {
			return err
		}
		fmt.Printf("Saved updated config to %s\n\n", cfgPath)
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(cfg)
}

func runCheck(cfgPath, statePath string, args []string) error {
	fs := flag.NewFlagSet("check", flag.ContinueOnError)
	fs.StringVar(&cfgPath, "config", cfgPath, "Path to config.toml")
	fs.StringVar(&statePath, "state", statePath, "Path to state.json")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := codex.NewCLIClient(cfg.CodexBin, cfg.CodexHome, cfg.ChatGPTBin)
	rl, rlErr := client.ReadRateLimits(ctx)
	if rlErr != nil {
		fmt.Printf("Live quota: ERROR (%v)\n", rlErr)
	} else {
		b := rl.EffectiveBucket()
		v := codex.EvaluateForResume(rl)
		pct := -1
		if b.Primary != nil {
			pct = b.Primary.UsedPercent
		}
		fmt.Printf("Live quota: 5h=%d%%, canResumeNow=%t (%s)\n", pct, v.CanResumeNow, v.Reason)
	}

	store := state.NewStore(statePath)
	var waiting int
	_, err = store.Modify(func(st *state.State) error {
		waiting = st.AnyWaitingCount()
		if waiting > 0 {
			st.CheckRequestedAt = time.Now().UTC().UnixNano()
			st.AddEvent("", "check_requested", "early-reset check requested via CLI")
		}
		return nil
	})
	if err != nil {
		return err
	}
	if waiting == 0 {
		fmt.Println("No threads are currently in waiting_for_reset.")
		return nil
	}
	fmt.Printf("Signaled daemon to immediately check %d waiting thread(s).\n", waiting)
	return nil
}

func runProbe(cfgPath string, args []string) error {
	fs := flag.NewFlagSet("probe", flag.ContinueOnError)
	fs.StringVar(&cfgPath, "config", cfgPath, "Path to config.toml")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}

	fmt.Printf("== codex-autoresume probe ==\n")
	fmt.Printf("Config path:  %s\n", cfgPath)
	fmt.Printf("Mode:         %s\n", cfg.Mode)
	fmt.Printf("codex_bin:    %s\n", cfg.CodexBin)
	fmt.Printf("codex_home:   %s\n", cfg.CodexHome)
	fmt.Printf("chatgpt_bin:  %s (desktop running=%t)\n", cfg.ChatGPTBin, codex.ChatGPTDesktopRunning())

	// 1. Verify codex binary & version
	verOut, err := exec.Command(cfg.CodexBin, "--version").CombinedOutput()
	if err != nil {
		return fmt.Errorf("codex --version failed: %w (%s)", err, strings.TrimSpace(string(verOut)))
	}
	fmt.Printf("codex ver:    %s\n", strings.TrimSpace(string(verOut)))

	// 2. Verify codex queue --help
	qOut, err := exec.Command(cfg.CodexBin, "queue", "--help").CombinedOutput()
	if err != nil {
		return fmt.Errorf("codex queue --help failed: %w (%s)", err, strings.TrimSpace(string(qOut)))
	}
	hasThread := strings.Contains(string(qOut), "--thread")
	hasResume := strings.Contains(string(qOut), "--resume")
	hasMsg := strings.Contains(string(qOut), "--message")
	fmt.Printf("codex queue:  OK (--thread=%t, --resume=%t, --message=%t)\n", hasThread, hasResume, hasMsg)

	// 3. Verify CODEX_HOME/sessions
	sessDir := filepath.Join(cfg.CodexHome, "sessions")
	recent, err := rollout.ListRecentThreads(cfg.CodexHome, 3, 0)
	if err != nil {
		return fmt.Errorf("inspect %s: %w", sessDir, err)
	}
	fmt.Printf("sessions dir: %s (recent user threads found: %d)\n", sessDir, len(recent))
	for _, r := range recent {
		fmt.Printf("  - %s  %s  (%s)\n", r.ThreadID, r.ModTime.Local().Format("2006-01-02 15:04"), r.CWD)
	}

	// 4. Live read-only app-server probe
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := codex.NewCLIClient(cfg.CodexBin, cfg.CodexHome, cfg.ChatGPTBin)
	initRes, rl, err := client.Probe(ctx)
	if err != nil {
		return fmt.Errorf("app-server probe failed: %w", err)
	}
	fmt.Printf("\napp-server initialize:\n")
	fmt.Printf("  userAgent:  %s\n", initRes.UserAgent)
	fmt.Printf("  codexHome:  %s\n", initRes.CodexHome)
	if initRes.CodexHome != cfg.CodexHome {
		fmt.Printf("  WARNING: app-server codexHome (%s) differs from configured codex_home (%s)!\n", initRes.CodexHome, cfg.CodexHome)
	}

	b := rl.EffectiveBucket()
	fmt.Printf("\naccount/rateLimits/read:\n")
	if rl.OrdinaryUsageAllowed != nil {
		fmt.Printf("  ordinaryUsageAllowed: %t\n", *rl.OrdinaryUsageAllowed)
	} else {
		fmt.Printf("  ordinaryUsageAllowed: null\n")
	}
	if b.PlanType != nil {
		fmt.Printf("  planType:             %s\n", *b.PlanType)
	}
	if b.Primary != nil {
		resets := "n/a"
		if b.Primary.ResetsAt != nil {
			resets = time.Unix(*b.Primary.ResetsAt, 0).Local().Format(time.RFC3339)
		}
		fmt.Printf("  primary (5h):         %d%% used, resetsAt=%s\n", b.Primary.UsedPercent, resets)
	}
	if b.Secondary != nil {
		resets := "n/a"
		if b.Secondary.ResetsAt != nil {
			resets = time.Unix(*b.Secondary.ResetsAt, 0).Local().Format(time.RFC3339)
		}
		fmt.Printf("  secondary (weekly):   %d%% used, resetsAt=%s\n", b.Secondary.UsedPercent, resets)
	}
	if b.Credits != nil {
		bal := ""
		if b.Credits.Balance != nil {
			bal = *b.Credits.Balance
		}
		fmt.Printf("  credits:              hasCredits=%t unlimited=%t balance=%q\n", b.Credits.HasCredits, b.Credits.Unlimited, bal)
	}
	if b.SpendControlReached != nil {
		fmt.Printf("  spendControlReached:  %t\n", *b.SpendControlReached)
	}
	if b.RateLimitReachedType != nil {
		fmt.Printf("  rateLimitReachedType: %s\n", *b.RateLimitReachedType)
	}

	v := codex.EvaluateForResume(rl)
	fmt.Printf("  resume verdict now:   canResumeNow=%t blocked=%t (%s)\n", v.CanResumeNow, v.Blocked, v.Reason)
	return nil
}

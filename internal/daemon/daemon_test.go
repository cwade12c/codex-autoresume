package daemon

import (
	"context"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cwade12c/codex-autoresume/internal/codex"
	"github.com/cwade12c/codex-autoresume/internal/config"
	"github.com/cwade12c/codex-autoresume/internal/notify"
	"github.com/cwade12c/codex-autoresume/internal/state"
)

type fakeClient struct {
	mu           sync.Mutex
	rateLimits   *codex.RateLimitsResponse
	rateLimitErr error
	rlReadCalls  int
	goals        map[string]*codex.ThreadGoal
	queueCalls   []queueCall
	onQueue      func(threadID, msg string) (codex.QueueResult, error)
}

type queueCall struct {
	threadID string
	message  string
}

func (f *fakeClient) Probe(ctx context.Context) (*codex.InitializeResult, *codex.RateLimitsResponse, error) {
	return &codex.InitializeResult{CodexHome: "/tmp"}, f.rateLimits, f.rateLimitErr
}

func (f *fakeClient) ReadRateLimits(ctx context.Context) (*codex.RateLimitsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rlReadCalls++
	return f.rateLimits, f.rateLimitErr
}

func (f *fakeClient) GetThreadGoal(ctx context.Context, threadID string) (*codex.ThreadGoal, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.goals == nil {
		return nil, nil
	}
	return f.goals[threadID], nil
}

func (f *fakeClient) QueueResume(ctx context.Context, threadID, message string) (codex.QueueResult, error) {
	f.mu.Lock()
	f.queueCalls = append(f.queueCalls, queueCall{threadID: threadID, message: message})
	cb := f.onQueue
	f.mu.Unlock()
	if cb != nil {
		return cb(threadID, message)
	}
	return codex.QueueResult{ExitCode: 0}, nil
}

type fakeInhibitor struct {
	mu     sync.Mutex
	active bool
	since  *time.Time
	acqs   int
	rels   int
}

func (i *fakeInhibitor) Acquire(why string) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.active = true
	now := time.Now().UTC()
	i.since = &now
	i.acqs++
	return nil
}

func (i *fakeInhibitor) Release() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.active = false
	i.since = nil
	i.rels++
	return nil
}

func (i *fakeInhibitor) Active() bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.active
}

func (i *fakeInhibitor) Since() *time.Time {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.since
}

func bPtr(b bool) *bool    { return &b }
func iPtr(v int64) *int64  { return &v }
func sPtr(s string) *string { return &s }

func setupTestEnv(t *testing.T, mode string) (string, *state.Store, string, *fakeClient, *fakeInhibitor, *Daemon, *time.Time) {
	t.Helper()
	root := t.TempDir()
	codexHome := filepath.Join(root, ".codex")
	_ = os.MkdirAll(filepath.Join(codexHome, "sessions", "2026", "12", "27"), 0o755)
	cfgPath := filepath.Join(root, "config.toml")
	statePath := filepath.Join(root, "state.json")

	cfg := config.Default()
	cfg.Mode = mode
	cfg.CodexHome = codexHome
	cfg.CodexBin = "/bin/true"
	cfg.ResetBufferSeconds = 45
	cfg.MaxResumesPerThread = 2
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}

	now := time.Unix(1800000000, 0).UTC()
	store := state.NewStore(statePath)
	fc := &fakeClient{
		rateLimits: &codex.RateLimitsResponse{
			OrdinaryUsageAllowed: bPtr(false),
			RateLimits: codex.RateLimitSnapshot{
				Primary:   &codex.RateLimitWindow{UsedPercent: 100, ResetsAt: iPtr(now.Unix() + 600)},
				Secondary: &codex.RateLimitWindow{UsedPercent: 25, ResetsAt: iPtr(now.Unix() + 86400)},
				PlanType:  sPtr("plus"),
			},
		},
	}
	inh := &fakeInhibitor{}
	d := New(cfgPath, store, fc, inh, notify.New(), log.New(io.Discard, "", 0))
	d.Now = func() time.Time { return now }
	d.VerifyTimeout = 200 * time.Millisecond
	d.VerifyPoll = 25 * time.Millisecond
	d.RetryBackoffs = []time.Duration{30 * time.Second, 60 * time.Second}

	return codexHome, store, cfgPath, fc, inh, d, &now
}

func appendRolloutLines(t *testing.T, path string, lines []string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open rollout: %v", err)
	}
	defer f.Close()
	for _, l := range lines {
		_, _ = f.WriteString(l + "\n")
	}
}

func TestDaemonEndToEndSingleShotAndCleanDisarm(t *testing.T) {
	codexHome, store, _, fc, inh, d, now := setupTestEnv(t, config.ModeOptIn)
	tid := "01a2b8f5-01c4-7d00-b64b-ae46f59d3a10"
	rp := filepath.Join(codexHome, "sessions", "2026", "12", "27", "rollout-2026-12-27T20-00-00-"+tid+".jsonl")

	// Arm thread explicitly.
	_, err := store.Modify(func(st *state.State) error {
		st.Threads[tid] = &state.ThreadState{
			ThreadID:    tid,
			Status:      state.StatusArmed,
			ExplicitArm: true,
			RolloutPath: rp,
			ArmedAt:     *now,
			UpdatedAt:   *now,
		}
		return nil
	})
	if err != nil {
		t.Fatalf("arm: %v", err)
	}

	appendRolloutLines(t, rp, []string{
		`{"timestamp":"2026-12-27T20:00:00Z","type":"session_meta","payload":{"id":"` + tid + `","cwd":"/tmp/work","thread_source":"user"}}`,
		`{"timestamp":"2026-12-27T20:00:01Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}`,
		`{"timestamp":"2026-12-27T20:10:00Z","type":"event_msg","payload":{"type":"token_count","rate_limits":{"limit_id":"codex","primary":{"used_percent":100.0,"window_minutes":300,"resets_at":1800000600},"secondary":{"used_percent":25.0,"window_minutes":10080,"resets_at":1800086400}}}}`,
		`{"timestamp":"2026-12-27T20:10:01Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","completed_at":1800000001,"error":{"message":"You’ve hit your usage limit.","codex_error_info":"usage_limit_exceeded"}}}`,
	})

	ctx := context.Background()
	d.ProcessRollout(ctx, rp)
	d.syncInhibitor(ctx)

	st, _ := store.Load()
	th := st.Threads[tid]
	if th.Status != state.StatusWaitingForReset {
		t.Fatalf("expected waiting_for_reset, got %q", th.Status)
	}
	if th.ScheduledResumeAt != now.Unix()+645 {
		t.Fatalf("expected scheduled=%d, got %d", now.Unix()+645, th.ScheduledResumeAt)
	}
	if !inh.Active() || !st.SleepInhibited {
		t.Fatalf("expected sleep inhibitor active while waiting")
	}

	// Simulate reset + buffer elapsed AND quota propagated.
	*now = time.Unix(now.Unix()+646, 0).UTC()
	fc.rateLimits = &codex.RateLimitsResponse{
		OrdinaryUsageAllowed: bPtr(true),
		RateLimits: codex.RateLimitSnapshot{
			Primary:   &codex.RateLimitWindow{UsedPercent: 0, ResetsAt: iPtr(now.Unix() + 18000)},
			Secondary: &codex.RateLimitWindow{UsedPercent: 25, ResetsAt: iPtr(now.Unix() + 86400)},
			PlanType:  sPtr("plus"),
		},
	}
	fc.onQueue = func(threadID, msg string) (codex.QueueResult, error) {
		// Simulate ChatGPT Desktop starting a new turn in the rollout.
		appendRolloutLines(t, rp, []string{
			`{"timestamp":"2026-12-27T20:21:00Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-2"}}`,
		})
		return codex.QueueResult{ExitCode: 0, Stdout: "Queued"}, nil
	}

	d.ProcessDueThreads(ctx)
	d.syncInhibitor(ctx)

	if len(fc.queueCalls) != 1 {
		t.Fatalf("expected exactly 1 queue call, got %d", len(fc.queueCalls))
	}
	st, _ = store.Load()
	th = st.Threads[tid]
	if th.Status != state.StatusArmed || th.ResumeCount != 1 {
		t.Fatalf("expected armed with resume_count=1, got status=%q count=%d", th.Status, th.ResumeCount)
	}
	if inh.Active() || st.SleepInhibited {
		t.Fatalf("expected sleep inhibitor released once no threads waiting")
	}

	// Duplicate-send prevention: re-running ProcessRollout/ProcessDueThreads does NOT send again.
	d.ProcessRollout(ctx, rp)
	d.ProcessDueThreads(ctx)
	if len(fc.queueCalls) != 1 {
		t.Fatalf("duplicate send occurred: got %d calls", len(fc.queueCalls))
	}

	// Clean turn completion after resume -> auto-disarms!
	appendRolloutLines(t, rp, []string{
		`{"timestamp":"2026-12-27T20:30:00Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-2","last_agent_message":"Finished!","error":null}}`,
	})
	d.ProcessRollout(ctx, rp)
	st, _ = store.Load()
	if st.Threads[tid].Status != state.StatusDisarmed {
		t.Fatalf("expected auto-disarm on clean completion after resume, got %q", st.Threads[tid].Status)
	}
}

func TestDaemonPausedGoalAndAmbiguousDeliveryFailClosed(t *testing.T) {
	codexHome, store, _, fc, _, d, now := setupTestEnv(t, config.ModeOptIn)
	tid := "01a2b8f5-01c4-7d00-b64b-ae46f59d3a11"
	rp := filepath.Join(codexHome, "sessions", "2026", "12", "27", "rollout-2026-12-27T20-00-00-"+tid+".jsonl")

	_, _ = store.Modify(func(st *state.State) error {
		st.Threads[tid] = &state.ThreadState{
			ThreadID:    tid,
			Status:      state.StatusArmed,
			ExplicitArm: true,
			RolloutPath: rp,
			ArmedAt:     *now,
			UpdatedAt:   *now,
		}
		return nil
	})
	fc.goals = map[string]*codex.ThreadGoal{
		tid: {ThreadID: tid, Status: "usageLimited"},
	}

	appendRolloutLines(t, rp, []string{
		`{"timestamp":"2026-12-27T20:00:00Z","type":"session_meta","payload":{"id":"` + tid + `","cwd":"/tmp/goal","thread_source":"user"}}`,
		`{"timestamp":"2026-12-27T20:00:01Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}`,
		`{"timestamp":"2026-12-27T20:10:01Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","completed_at":1800000001,"error":{"message":"You’ve hit your usage limit.","codex_error_info":"usage_limit_exceeded"}}}`,
	})

	ctx := context.Background()
	d.ProcessRollout(ctx, rp)

	*now = time.Unix(now.Unix()+700, 0).UTC()
	fc.rateLimits.OrdinaryUsageAllowed = bPtr(true)
	fc.rateLimits.RateLimits.Primary.UsedPercent = 0
	// Simulate codex queue exiting 0 with a warning AND NOT starting a new turn in rollout.
	fc.onQueue = func(threadID, msg string) (codex.QueueResult, error) {
		return codex.QueueResult{ExitCode: 0, Stderr: "Warning: failed to resume thread", HasWarning: true}, nil
	}

	d.ProcessDueThreads(ctx)

	if len(fc.queueCalls) != 1 {
		t.Fatalf("expected 1 queue call, got %d", len(fc.queueCalls))
	}
	if fc.queueCalls[0].message != "/goal resume" {
		t.Fatalf("expected paused Goal to send /goal resume, got %q", fc.queueCalls[0].message)
	}
	st, _ := store.Load()
	if st.Threads[tid].Status != state.StatusNeedsAttention {
		t.Fatalf("expected needs_attention when no new turn confirmed, got %q", st.Threads[tid].Status)
	}
	// Never blindly resend!
	d.ProcessDueThreads(ctx)
	d.ProcessRollout(ctx, rp)
	if len(fc.queueCalls) != 1 {
		t.Fatalf("must never resend after ambiguous delivery; got %d calls", len(fc.queueCalls))
	}
}

func TestDaemonManualTurnCancelsWaitAndAutoAllRespectsDisarm(t *testing.T) {
	codexHome, store, _, fc, _, d, now := setupTestEnv(t, config.ModeAutoAll)
	tid1 := "01a2b8f5-01c4-7d00-b64b-ae46f59d3a21"
	tid2 := "01a2b8f5-01c4-7d00-b64b-ae46f59d3a22"
	rp1 := filepath.Join(codexHome, "sessions", "2026", "12", "27", "rollout-2026-12-27T20-00-00-"+tid1+".jsonl")
	rp2 := filepath.Join(codexHome, "sessions", "2026", "12", "27", "rollout-2026-12-27T20-00-00-"+tid2+".jsonl")

	// Disarm tid2 explicitly; auto-all must respect it.
	_, _ = store.Modify(func(st *state.State) error {
		st.Threads[tid2] = &state.ThreadState{
			ThreadID:       tid2,
			Status:         state.StatusDisarmed,
			ExplicitDisarm: true,
			UpdatedAt:      *now,
		}
		return nil
	})

	ts := now.Format(time.RFC3339)
	for _, pair := range [][2]string{{tid1, rp1}, {tid2, rp2}} {
		appendRolloutLines(t, pair[1], []string{
			`{"timestamp":"` + ts + `","type":"session_meta","payload":{"id":"` + pair[0] + `","cwd":"/tmp/auto","thread_source":"user"}}`,
			`{"timestamp":"` + ts + `","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}`,
			`{"timestamp":"` + ts + `","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","completed_at":1800000001,"error":{"message":"You’ve hit your usage limit.","codex_error_info":"usage_limit_exceeded"}}}`,
		})
	}

	ctx := context.Background()
	d.Reconcile(ctx)
	st, _ := store.Load()
	if st.Threads[tid1] == nil || st.Threads[tid1].Status != state.StatusWaitingForReset {
		t.Fatalf("expected auto-all to put tid1 into waiting_for_reset, got %+v", st.Threads[tid1])
	}
	if st.Threads[tid2].Status != state.StatusDisarmed {
		t.Fatalf("auto-all must respect explicit disarm on tid2, got %q", st.Threads[tid2].Status)
	}

	// User manually sends a message on tid1 from phone before reset -> cancels pending wait!
	appendRolloutLines(t, rp1, []string{
		`{"timestamp":"` + ts + `","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-manual"}}`,
		`{"timestamp":"` + ts + `","type":"event_msg","payload":{"type":"item_completed","turn_id":"turn-manual","item":{"type":"UserMessage","id":"u-manual"}}}`,
	})
	*now = time.Unix(now.Unix()+700, 0).UTC()
	fc.rateLimits.OrdinaryUsageAllowed = bPtr(true)
	fc.rateLimits.RateLimits.Primary.UsedPercent = 0

	d.ProcessDueThreads(ctx)
	if len(fc.queueCalls) != 0 {
		t.Fatalf("manual user turn must cancel pending resume; got %d queue calls", len(fc.queueCalls))
	}
}

func TestDaemonBackoffExhaustionAndCrashRecovery(t *testing.T) {
	codexHome, store, _, fc, _, d, now := setupTestEnv(t, config.ModeOptIn)
	tid := "01a2b8f5-01c4-7d00-b64b-ae46f59d3a33"
	rp := filepath.Join(codexHome, "sessions", "2026", "12", "27", "rollout-2026-12-27T20-00-00-"+tid+".jsonl")

	_, _ = store.Modify(func(st *state.State) error {
		st.Threads[tid] = &state.ThreadState{
			ThreadID:    tid,
			Status:      state.StatusArmed,
			ExplicitArm: true,
			RolloutPath: rp,
			ArmedAt:     *now,
			UpdatedAt:   *now,
		}
		return nil
	})
	appendRolloutLines(t, rp, []string{
		`{"timestamp":"2026-12-27T20:00:00Z","type":"session_meta","payload":{"id":"` + tid + `","cwd":"/tmp/retry","thread_source":"user"}}`,
		`{"timestamp":"2026-12-27T20:00:01Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}`,
		`{"timestamp":"2026-12-27T20:10:01Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","completed_at":1800000001,"error":{"message":"You’ve hit your usage limit.","codex_error_info":"usage_limit_exceeded"}}}`,
	})

	ctx := context.Background()
	d.ProcessRollout(ctx, rp)

	// Quota stays ordinaryUsageAllowed=false across all retries -> backoff then needs_attention.
	*now = time.Unix(now.Unix()+700, 0).UTC()
	d.ProcessDueThreads(ctx) // retry 1 (+30s)
	*now = now.Add(35 * time.Second)
	d.ProcessDueThreads(ctx) // retry 2 (+60s)
	*now = now.Add(65 * time.Second)
	d.ProcessDueThreads(ctx) // exhausted -> needs_attention

	st, _ := store.Load()
	if st.Threads[tid].Status != state.StatusNeedsAttention {
		t.Fatalf("expected needs_attention after retry exhaustion, got %q", st.Threads[tid].Status)
	}
	if len(fc.queueCalls) != 0 {
		t.Fatalf("must not send while ordinaryUsageAllowed=false; got %d calls", len(fc.queueCalls))
	}

	// Simulate crash mid-send (StatusResuming): recovery must NEVER resend.
	_, _ = store.Modify(func(st *state.State) error {
		st.Threads[tid].Status = state.StatusResuming
		st.Threads[tid].LastProcessedOffset = 999999
		return nil
	})
	d.recoverInFlightResumes(ctx)
	st, _ = store.Load()
	if st.Threads[tid].Status != state.StatusNeedsAttention {
		t.Fatalf("expected crash recovery without new turn -> needs_attention, got %q", st.Threads[tid].Status)
	}
	if !strings.Contains(st.Threads[tid].AttentionReason, "restarted") {
		t.Fatalf("expected restart reason, got %q", st.Threads[tid].AttentionReason)
	}
}

func TestDaemonEarlyResetPollingAndForcedCheck(t *testing.T) {
	codexHome, store, _, fc, inh, d, now := setupTestEnv(t, config.ModeOptIn)
	tid := "01a2b8f5-01c4-7d00-b64b-ae46f59d3a44"
	rp := filepath.Join(codexHome, "sessions", "2026", "12", "27", "rollout-2026-12-27T20-00-00-"+tid+".jsonl")

	// Set 5-hour reset window (18000s ahead).
	origReset := now.Unix() + 18000
	fc.rateLimits.RateLimits.Primary.ResetsAt = iPtr(origReset)

	_, _ = store.Modify(func(st *state.State) error {
		st.Threads[tid] = &state.ThreadState{
			ThreadID:    tid,
			Status:      state.StatusArmed,
			ExplicitArm: true,
			RolloutPath: rp,
			ArmedAt:     *now,
			UpdatedAt:   *now,
		}
		return nil
	})
	appendRolloutLines(t, rp, []string{
		`{"timestamp":"2026-12-27T20:00:00Z","type":"session_meta","payload":{"id":"` + tid + `","cwd":"/tmp/early","thread_source":"user"}}`,
		`{"timestamp":"2026-12-27T20:00:01Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}`,
		`{"timestamp":"2026-12-27T20:10:01Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","completed_at":1800000001,"error":{"message":"You’ve hit your usage limit.","codex_error_info":"usage_limit_exceeded"}}}`,
	})

	ctx := context.Background()
	d.ProcessRollout(ctx, rp)
	d.syncInhibitor(ctx)
	readsBefore := fc.rlReadCalls

	// +5 minutes: inside default 15m EarlyCheckIntervalSeconds -> must NOT poll yet.
	*now = now.Add(5 * time.Minute)
	d.CheckEarlyResets(ctx, false)
	if fc.rlReadCalls != readsBefore {
		t.Fatalf("expected 0 early polls at +5m (interval=15m), got %d", fc.rlReadCalls-readsBefore)
	}

	// +15 minutes: backend still at 100%, but moved resetsAt 1 hour earlier -> shorten schedule.
	*now = now.Add(10 * time.Minute)
	shorterReset := origReset - 3600
	fc.rateLimits.RateLimits.Primary.ResetsAt = iPtr(shorterReset)
	d.CheckEarlyResets(ctx, false)
	if fc.rlReadCalls != readsBefore+1 {
		t.Fatalf("expected 1 early poll at +15m, got %d", fc.rlReadCalls-readsBefore)
	}
	st, _ := store.Load()
	if st.Threads[tid].ResetAt != shorterReset || st.Threads[tid].Status != state.StatusWaitingForReset {
		t.Fatalf("expected shortened ResetAt=%d and still waiting, got %+v", shorterReset, st.Threads[tid])
	}

	// +20 minutes (only 5m since last poll): must NOT poll again yet.
	*now = now.Add(5 * time.Minute)
	d.CheckEarlyResets(ctx, false)
	if fc.rlReadCalls != readsBefore+1 {
		t.Fatalf("expected no poll 5m after last poll, got %d total", fc.rlReadCalls-readsBefore)
	}

	// +30 minutes: OpenAI grants an early reset (0% used, ordinaryUsageAllowed=true)!
	*now = now.Add(10 * time.Minute)
	fc.rateLimits = &codex.RateLimitsResponse{
		OrdinaryUsageAllowed: bPtr(true),
		RateLimits: codex.RateLimitSnapshot{
			Primary:   &codex.RateLimitWindow{UsedPercent: 0, ResetsAt: iPtr(now.Unix() + 18000)},
			Secondary: &codex.RateLimitWindow{UsedPercent: 0, ResetsAt: iPtr(now.Unix() + 604800)},
			PlanType:  sPtr("plus"),
		},
	}
	fc.onQueue = func(threadID, msg string) (codex.QueueResult, error) {
		appendRolloutLines(t, rp, []string{
			`{"timestamp":"2026-12-27T20:40:00Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-early-resumed"}}`,
		})
		return codex.QueueResult{ExitCode: 0}, nil
	}

	d.CheckEarlyResets(ctx, false)
	d.syncInhibitor(ctx)

	if len(fc.queueCalls) != 1 {
		t.Fatalf("expected early reset to trigger exactly 1 queue call, got %d", len(fc.queueCalls))
	}
	st, _ = store.Load()
	if st.Threads[tid].Status != state.StatusArmed || st.Threads[tid].ResumeCount != 1 {
		t.Fatalf("expected armed with resume_count=1 after early reset, got %+v", st.Threads[tid])
	}
	if inh.Active() {
		t.Fatalf("expected sleep inhibitor released after early resume")
	}

	// Test forced check via CheckRequestedAt even within 2 minutes of hitting a limit.
	*now = now.Add(5 * time.Minute)
	fc.rateLimits = &codex.RateLimitsResponse{
		OrdinaryUsageAllowed: bPtr(false),
		RateLimits: codex.RateLimitSnapshot{
			Primary:   &codex.RateLimitWindow{UsedPercent: 100, ResetsAt: iPtr(now.Unix() + 18000)},
			Secondary: &codex.RateLimitWindow{UsedPercent: 10},
			PlanType:  sPtr("plus"),
		},
	}
	appendRolloutLines(t, rp, []string{
		`{"timestamp":"2026-12-27T20:45:01Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-early-resumed","completed_at":1800002700,"error":{"message":"You’ve hit your usage limit.","codex_error_info":"usage_limit_exceeded"}}}`,
	})
	d.ProcessRollout(ctx, rp)

	*now = now.Add(2 * time.Minute)
	fc.rateLimits.OrdinaryUsageAllowed = bPtr(true)
	fc.rateLimits.RateLimits.Primary.UsedPercent = 0
	fc.onQueue = func(threadID, msg string) (codex.QueueResult, error) {
		appendRolloutLines(t, rp, []string{
			`{"timestamp":"2026-12-27T20:47:00Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-forced-check"}}`,
		})
		return codex.QueueResult{ExitCode: 0}, nil
	}
	_, _ = store.Modify(func(st *state.State) error {
		st.CheckRequestedAt = now.UnixNano()
		return nil
	})
	if !d.consumeCheckRequest() {
		t.Fatalf("expected consumeCheckRequest=true")
	}
	d.CheckEarlyResets(ctx, true)
	if len(fc.queueCalls) != 2 {
		t.Fatalf("expected forced check to trigger resume #2, got %d calls", len(fc.queueCalls))
	}
}

func TestDaemonWeeklyLimitEarlyResetWithoutSleepInhibit(t *testing.T) {
	codexHome, store, _, fc, inh, d, now := setupTestEnv(t, config.ModeOptIn)
	tid := "01a2b8f5-01c4-7d00-b64b-ae46f59d3a55"
	rp := filepath.Join(codexHome, "sessions", "2026", "12", "27", "rollout-2026-12-27T20-00-00-"+tid+".jsonl")

	weeklyReset := now.Unix() + 5*86400 // 5 days out
	fc.rateLimits = &codex.RateLimitsResponse{
		OrdinaryUsageAllowed: bPtr(false),
		RateLimits: codex.RateLimitSnapshot{
			Primary:   &codex.RateLimitWindow{UsedPercent: 100, ResetsAt: iPtr(now.Unix() + 18000)},
			Secondary: &codex.RateLimitWindow{UsedPercent: 100, ResetsAt: iPtr(weeklyReset)},
			PlanType:  sPtr("plus"),
		},
	}

	_, _ = store.Modify(func(st *state.State) error {
		st.Threads[tid] = &state.ThreadState{
			ThreadID:    tid,
			Status:      state.StatusArmed,
			ExplicitArm: true,
			RolloutPath: rp,
			ArmedAt:     *now,
			UpdatedAt:   *now,
		}
		return nil
	})
	ts := now.Format(time.RFC3339)
	appendRolloutLines(t, rp, []string{
		`{"timestamp":"` + ts + `","type":"session_meta","payload":{"id":"` + tid + `","cwd":"/tmp/weekly","thread_source":"user"}}`,
		`{"timestamp":"` + ts + `","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-w1"}}`,
		`{"timestamp":"` + ts + `","type":"event_msg","payload":{"type":"token_count","rate_limits":{"limit_id":"codex","primary":{"used_percent":100.0,"window_minutes":300,"resets_at":1800018000},"secondary":{"used_percent":100.0,"window_minutes":10080,"resets_at":1800432000}}}}`,
		`{"timestamp":"` + ts + `","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-w1","completed_at":1800000001,"error":{"message":"You’ve hit your usage limit. Try again in 5 days.","codex_error_info":"usage_limit_exceeded"}}}`,
	})

	ctx := context.Background()
	d.ProcessRollout(ctx, rp)
	d.syncInhibitor(ctx)

	st, _ := store.Load()
	th := st.Threads[tid]
	if th.Status != state.StatusWaitingForWeeklyReset {
		t.Fatalf("expected waiting_for_weekly_reset, got %q (reason=%q)", th.Status, th.AttentionReason)
	}
	if inh.Active() || st.SleepInhibited {
		t.Fatalf("weekly wait must NOT hold systemd sleep inhibitor")
	}

	// +15 minutes: weekly limit still 100% -> must remain waiting_for_weekly_reset (NOT needs_attention!)
	*now = now.Add(15 * time.Minute)
	d.CheckEarlyResets(ctx, false)
	st, _ = store.Load()
	if st.Threads[tid].Status != state.StatusWaitingForWeeklyReset {
		t.Fatalf("expected still waiting_for_weekly_reset while weekly=100%%, got %q", st.Threads[tid].Status)
	}
	if len(fc.queueCalls) != 0 {
		t.Fatalf("must not resume while weekly=100%%")
	}

	// +30 minutes: OpenAI drops a New Year's Eve reset (0% 5h, 0% weekly, ordinaryUsageAllowed=true)!
	*now = now.Add(15 * time.Minute)
	fc.rateLimits = &codex.RateLimitsResponse{
		OrdinaryUsageAllowed: bPtr(true),
		RateLimits: codex.RateLimitSnapshot{
			Primary:   &codex.RateLimitWindow{UsedPercent: 0, ResetsAt: iPtr(now.Unix() + 18000)},
			Secondary: &codex.RateLimitWindow{UsedPercent: 0, ResetsAt: iPtr(now.Unix() + 7*86400)},
			PlanType:  sPtr("plus"),
		},
	}
	fc.onQueue = func(threadID, msg string) (codex.QueueResult, error) {
		appendRolloutLines(t, rp, []string{
			`{"timestamp":"` + now.Format(time.RFC3339) + `","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-nye"}}`,
		})
		return codex.QueueResult{ExitCode: 0}, nil
	}

	d.CheckEarlyResets(ctx, false)
	if len(fc.queueCalls) != 1 {
		t.Fatalf("expected early NYE weekly reset to resume thread, got %d queue calls", len(fc.queueCalls))
	}
	st, _ = store.Load()
	if st.Threads[tid].Status != state.StatusArmed || st.Threads[tid].ResumeCount != 1 {
		t.Fatalf("expected armed with resume_count=1 after NYE weekly reset, got %+v", st.Threads[tid])
	}
}

package daemon

import (
	"context"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/cwade12c/codex-autoresume/internal/codex"
	"github.com/cwade12c/codex-autoresume/internal/config"
	"github.com/cwade12c/codex-autoresume/internal/inhibit"
	"github.com/cwade12c/codex-autoresume/internal/notify"
	"github.com/cwade12c/codex-autoresume/internal/rollout"
	"github.com/cwade12c/codex-autoresume/internal/state"
)

var defaultRetryBackoffs = []time.Duration{
	30 * time.Second,
	60 * time.Second,
	120 * time.Second,
	120 * time.Second,
	120 * time.Second,
	120 * time.Second,
}

// Daemon watches Codex rollouts, tracks armed/auto-all threads, manages sleep inhibition,
// and executes single-shot verified resumes after 5-hour usage limit resets.
type Daemon struct {
	ConfigPath string
	Store      *state.Store
	Client     codex.Client
	Inhibitor  inhibit.Manager
	Notifier   *notify.Notifier
	Logger     *log.Logger

	// Tunable hooks for testing.
	Now               func() time.Time
	ReconcileInterval time.Duration
	VerifyTimeout     time.Duration
	VerifyPoll        time.Duration
	RetryBackoffs     []time.Duration
	AutoAllMaxAge     time.Duration

	mu                  sync.Mutex
	resuming            map[string]bool
	lastEarlyPoll       time.Time
	lastHandledCheckReq int64
	wakeCh              chan struct{}
	watchedMu           sync.Mutex
	watched             map[string]bool
}

func New(configPath string, store *state.Store, client codex.Client, inh inhibit.Manager, notif *notify.Notifier, logger *log.Logger) *Daemon {
	if logger == nil {
		logger = log.New(os.Stderr, "[codex-autoresume] ", log.LstdFlags)
	}
	if inh == nil {
		inh = inhibit.NewSystemdInhibitor()
	}
	if notif == nil {
		notif = notify.New()
	}
	return &Daemon{
		ConfigPath:        configPath,
		Store:             store,
		Client:            client,
		Inhibitor:         inh,
		Notifier:          notif,
		Logger:            logger,
		Now:               func() time.Time { return time.Now().UTC() },
		ReconcileInterval: 60 * time.Second,
		VerifyTimeout:     18 * time.Second,
		VerifyPoll:        500 * time.Millisecond,
		RetryBackoffs:     defaultRetryBackoffs,
		AutoAllMaxAge:     6 * time.Hour,
		resuming:          make(map[string]bool),
		wakeCh:            make(chan struct{}, 1),
		watched:           make(map[string]bool),
	}
}

func (d *Daemon) loadConfig() config.Config {
	cfg, err := config.Load(d.ConfigPath)
	if err != nil {
		d.Logger.Printf("warning: failed to reload config %s: %v (using defaults)", d.ConfigPath, err)
		return config.Default()
	}
	return cfg
}

// Run starts the fsnotify watcher, reconciliation loop, and reset scheduler until ctx is cancelled.
func (d *Daemon) Run(ctx context.Context) error {
	defer func() {
		_ = d.Inhibitor.Release()
		_, _ = d.Store.Modify(func(st *state.State) error {
			st.SleepInhibited = false
			st.InhibitSince = nil
			return nil
		})
	}()

	cfg := d.loadConfig()
	d.Logger.Printf("starting daemon (mode=%s, codex_home=%s, codex_bin=%s, inhibit_sleep=%t)",
		cfg.Mode, cfg.CodexHome, cfg.CodexBin, cfg.InhibitSleep)

	d.recoverInFlightResumes(ctx)

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("create fsnotify watcher: %w", err)
	}
	defer watcher.Close()

	sessionsDir := filepath.Join(cfg.CodexHome, "sessions")
	_ = os.MkdirAll(sessionsDir, 0o755)
	d.addRecursiveWatches(watcher, sessionsDir)
	d.addSingleWatch(watcher, filepath.Dir(d.ConfigPath))
	d.addSingleWatch(watcher, filepath.Dir(d.Store.Path))

	// Initial reconciliation sweep.
	d.Reconcile(ctx)
	d.ProcessDueThreads(ctx)
	d.CheckEarlyResets(ctx, d.consumeCheckRequest())
	d.syncInhibitor(ctx)

	reconcileTicker := time.NewTicker(d.ReconcileInterval)
	defer reconcileTicker.Stop()

	timer := time.NewTimer(d.nextWaitDuration())
	defer timer.Stop()

	resetTimer := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(d.nextWaitDuration())
	}

	debounceMap := make(map[string]time.Time)

	for {
		select {
		case <-ctx.Done():
			d.Logger.Printf("daemon shutting down")
			return nil

		case ev, ok := <-watcher.Events:
			if !ok {
				return nil
			}
			// Add newly created subdirectories under sessions/ (e.g., new YYYY/MM/DD at midnight).
			if ev.Op&fsnotify.Create != 0 {
				if info, err := os.Stat(ev.Name); err == nil && info.IsDir() {
					if strings.HasPrefix(ev.Name, sessionsDir) {
						d.addRecursiveWatches(watcher, ev.Name)
					}
				}
			}

			base := filepath.Base(ev.Name)
			if strings.HasPrefix(base, "rollout-") && strings.HasSuffix(base, ".jsonl") {
				if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) != 0 {
					now := d.Now()
					if last, ok := debounceMap[ev.Name]; ok && now.Sub(last) < 250*time.Millisecond {
						continue
					}
					debounceMap[ev.Name] = now
					d.ProcessRollout(ctx, ev.Name)
					d.syncInhibitor(ctx)
					resetTimer()
				}
			} else if ev.Name == d.Store.Path || ev.Name == d.ConfigPath {
				d.Reconcile(ctx)
				d.ProcessDueThreads(ctx)
				d.CheckEarlyResets(ctx, d.consumeCheckRequest())
				d.syncInhibitor(ctx)
				resetTimer()
			}

		case watchErr, ok := <-watcher.Errors:
			if !ok {
				return nil
			}
			d.Logger.Printf("fsnotify error: %v", watchErr)

		case <-reconcileTicker.C:
			// Re-walk sessions dir in case any directory creation was missed.
			curCfg := d.loadConfig()
			d.addRecursiveWatches(watcher, filepath.Join(curCfg.CodexHome, "sessions"))
			d.Reconcile(ctx)
			d.ProcessDueThreads(ctx)
			d.CheckEarlyResets(ctx, d.consumeCheckRequest())
			d.syncInhibitor(ctx)
			resetTimer()

		case <-timer.C:
			d.ProcessDueThreads(ctx)
			d.CheckEarlyResets(ctx, d.consumeCheckRequest())
			d.syncInhibitor(ctx)
			resetTimer()

		case <-d.wakeCh:
			d.ProcessDueThreads(ctx)
			d.CheckEarlyResets(ctx, d.consumeCheckRequest())
			d.syncInhibitor(ctx)
			resetTimer()
		}
	}
}

func (d *Daemon) addSingleWatch(w *fsnotify.Watcher, dir string) {
	if dir == "" {
		return
	}
	_ = os.MkdirAll(dir, 0o755)
	d.watchedMu.Lock()
	if d.watched[dir] {
		d.watchedMu.Unlock()
		return
	}
	d.watchedMu.Unlock()
	if err := w.Add(dir); err == nil {
		d.watchedMu.Lock()
		d.watched[dir] = true
		d.watchedMu.Unlock()
	}
}

func (d *Daemon) addRecursiveWatches(w *fsnotify.Watcher, root string) {
	_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return nil
		}
		d.addSingleWatch(w, path)
		return nil
	})
}

func isWaitingStatus(st state.ThreadStatus) bool {
	return st == state.StatusWaitingForReset || st == state.StatusWaitingForWeeklyReset
}

func isUsageLimitOutcome(o rollout.Outcome) bool {
	return o == rollout.OutcomeUsageLimit5h || o == rollout.OutcomeUsageLimitWeekly
}

func (d *Daemon) nextWaitDuration() time.Duration {
	st, err := d.Store.Load()
	if err != nil {
		return 30 * time.Second
	}
	now := d.Now().Unix()
	var earliest int64
	for _, th := range st.Threads {
		if !isWaitingStatus(th.Status) {
			continue
		}
		target := th.NextCheckAt
		if target == 0 {
			target = th.ScheduledResumeAt
		}
		if target == 0 {
			continue
		}
		if earliest == 0 || target < earliest {
			earliest = target
		}
	}
	if earliest == 0 {
		return 60 * time.Second
	}
	delta := earliest - now
	if delta <= 0 {
		return 1 * time.Second
	}
	dur := time.Duration(delta) * time.Second
	if dur > 60*time.Second {
		// Cap sleep so clock drift or suspend/resume wakes promptly.
		return 60 * time.Second
	}
	return dur
}

// recoverInFlightResumes handles crash recovery if daemon stopped mid-send.
// Fail-closed: never blindly re-sends; verifies rollout or marks needs_attention.
func (d *Daemon) recoverInFlightResumes(ctx context.Context) {
	st, err := d.Store.Load()
	if err != nil {
		return
	}
	cfg := d.loadConfig()
	for tid, th := range st.Threads {
		if th.Status != state.StatusResuming {
			continue
		}
		rp := th.RolloutPath
		if rp == "" {
			rp, _ = rollout.FindRolloutByThreadID(cfg.CodexHome, tid)
		}
		progressed := false
		if rp != "" {
			if a, err := rollout.AnalyzeFile(rp); err == nil {
				if a.LastTurnStartOffset > th.LastProcessedOffset || a.LastUserMessageOffset > th.LastProcessedOffset {
					progressed = true
				}
			}
		}
		_, _ = d.Store.Modify(func(cur *state.State) error {
			t := cur.Threads[tid]
			if t == nil || t.Status != state.StatusResuming {
				return nil
			}
			if progressed {
				t.Status = state.StatusArmed
				t.ResumeCount++
				t.LastResumedLimitEventKey = t.LastAttemptLimitEventKey
				t.LastResumedAt = d.Now()
				t.WaitingSince = time.Time{}
				t.NextCheckAt = 0
				t.UpdatedAt = d.Now()
				cur.AddEvent(tid, "recovered_resumed", "new turn detected after restart")
			} else {
				t.Status = state.StatusNeedsAttention
				t.AttentionReason = "daemon restarted while resume was in flight; not resending automatically"
				t.WaitingSince = time.Time{}
				t.NextCheckAt = 0
				t.UpdatedAt = d.Now()
				cur.AddEvent(tid, "needs_attention", t.AttentionReason)
			}
			return nil
		})
	}
}

// Reconcile scans all tracked threads plus recent threads (in auto-all mode).
func (d *Daemon) Reconcile(ctx context.Context) {
	cfg := d.loadConfig()
	st, err := d.Store.Load()
	if err != nil {
		d.Logger.Printf("reconcile: load state failed: %v", err)
		return
	}

	seen := make(map[string]bool)
	for tid, th := range st.Threads {
		if th.ExplicitDisarm || th.Status == state.StatusDisarmed {
			continue
		}
		rp := th.RolloutPath
		if rp == "" {
			var findErr error
			rp, findErr = rollout.FindRolloutByThreadID(cfg.CodexHome, tid)
			if findErr != nil {
				continue
			}
		}
		seen[rp] = true
		d.ProcessRollout(ctx, rp)
	}

	if cfg.Mode == config.ModeAutoAll {
		recent, err := rollout.ListRecentThreads(cfg.CodexHome, 40, d.AutoAllMaxAge)
		if err == nil {
			for _, cand := range recent {
				if seen[cand.RolloutPath] {
					continue
				}
				d.ProcessRollout(ctx, cand.RolloutPath)
			}
		}
	}
}

// ProcessRollout evaluates one rollout file against the fail-closed state machine.
func (d *Daemon) ProcessRollout(ctx context.Context, rolloutPath string) {
	cfg := d.loadConfig()
	analysis, err := rollout.AnalyzeFile(rolloutPath)
	if err != nil {
		return
	}
	if analysis.ThreadID == "" || analysis.IsSubagent {
		return
	}
	tid := analysis.ThreadID

	st, err := d.Store.Load()
	if err != nil {
		d.Logger.Printf("load state failed: %v", err)
		return
	}
	th := st.Threads[tid]
	if th != nil && th.ExplicitDisarm {
		return
	}

	isExplicitlyArmed := th != nil && (th.ExplicitArm || th.Status == state.StatusArmed || isWaitingStatus(th.Status) || th.Status == state.StatusResuming)
	if cfg.Mode == config.ModeOptIn && !isExplicitlyArmed {
		return
	}
	if cfg.Mode == config.ModeAutoAll && !isExplicitlyArmed {
		// In auto-all mode, ignore historical sessions older than AutoAllMaxAge.
		refTime := analysis.LastTerminalTime
		if refTime.IsZero() {
			refTime = analysis.ModTime
		}
		if d.Now().Sub(refTime) > d.AutoAllMaxAge {
			return
		}
	}

	// Never interfere while a send is actively in-flight.
	if th != nil && th.Status == state.StatusResuming {
		return
	}

	titles := rollout.LoadTitles(cfg.CodexHome)
	title := titles[tid]

	// Case 1: Already waiting for reset (5h or weekly) — verify no newer user activity superseded it.
	if th != nil && isWaitingStatus(th.Status) {
		if !isUsageLimitOutcome(analysis.Outcome) || analysis.LimitEventKey != th.LastLimitEventKey {
			d.Logger.Printf("thread %s: canceling pending wait (rollout state changed to %s)", tid, analysis.Outcome)
			_, _ = d.Store.Modify(func(cur *state.State) error {
				t := cur.Threads[tid]
				if t == nil || !isWaitingStatus(t.Status) {
					return nil
				}
				t.RolloutPath = rolloutPath
				if analysis.CWD != "" {
					t.CWD = analysis.CWD
				}
				if title != "" {
					t.Title = title
				}
				t.WaitingSince = time.Time{}
				t.ResetAt = 0
				t.ScheduledResumeAt = 0
				t.NextCheckAt = 0
				t.RetryCount = 0
				t.UpdatedAt = d.Now()
				if analysis.Outcome == rollout.OutcomeCompletedNormal && t.ResumeCount > 0 && cfg.DisarmOnCleanComplete {
					t.Status = state.StatusDisarmed
					t.ExplicitArm = false
					cur.AddEvent(tid, "disarmed", "canceled pending wait after clean completion")
				} else if t.ExplicitArm {
					t.Status = state.StatusArmed
					cur.AddEvent(tid, "wait_canceled", fmt.Sprintf("superseded by newer activity (%s)", analysis.Outcome))
				} else {
					delete(cur.Threads, tid)
					cur.AddEvent(tid, "wait_canceled", fmt.Sprintf("auto-all wait superseded (%s)", analysis.Outcome))
				}
				return nil
			})
			// If it changed into a BRAND NEW limit event, fall through below to evaluate it.
			if !isUsageLimitOutcome(analysis.Outcome) {
				return
			}
			st, err = d.Store.Load()
			if err != nil {
				return
			}
			th = st.Threads[tid]
		} else {
			return
		}
	}

	// Case 2: Clean completion after at least one resume -> auto-disarm if configured.
	if analysis.Outcome == rollout.OutcomeCompletedNormal {
		if th != nil && th.Status == state.StatusArmed && th.ResumeCount > 0 && cfg.DisarmOnCleanComplete && !analysis.SawAutoResumeToolCall {
			if analysis.LastTerminalOffset > th.LastProcessedOffset || (!analysis.LastTerminalTime.IsZero() && analysis.LastTerminalTime.After(th.LastResumedAt)) {
				d.Logger.Printf("thread %s: task completed cleanly after %d resume(s); auto-disarming", tid, th.ResumeCount)
				_, _ = d.Store.Modify(func(cur *state.State) error {
					t := cur.Threads[tid]
					if t == nil || t.Status != state.StatusArmed {
						return nil
					}
					t.Status = state.StatusDisarmed
					t.ExplicitArm = false
					t.LastProcessedOffset = analysis.LastTerminalOffset
					t.UpdatedAt = d.Now()
					cur.AddEvent(tid, "auto_disarmed", "clean turn completion after auto-resume")
					return nil
				})
			}
		}
		return
	}

	// Case 3: Only proceed on confirmed 5-hour or weekly usage limit exhaustion!
	// Normal completion, manual interrupt, approval/user-input wait, in-progress, and other errors
	// ALL fail closed here.
	if !isUsageLimitOutcome(analysis.Outcome) || analysis.LimitEventKey == "" {
		return
	}

	// Deduplicate: never re-trigger on a limit event we already attempted, resumed, or flagged.
	if th != nil {
		if th.LastAttemptLimitEventKey == analysis.LimitEventKey ||
			th.LastResumedLimitEventKey == analysis.LimitEventKey ||
			(th.Status == state.StatusNeedsAttention && th.LastLimitEventKey == analysis.LimitEventKey) {
			return
		}
	}

	// Enforce max_resumes_per_thread.
	if th != nil && th.ResumeCount >= cfg.MaxResumesPerThread {
		reason := fmt.Sprintf("max_resumes_per_thread (%d) reached", cfg.MaxResumesPerThread)
		d.Logger.Printf("thread %s: %s", tid, reason)
		_, _ = d.Store.Modify(func(cur *state.State) error {
			t := cur.Threads[tid]
			if t == nil {
				return nil
			}
			t.Status = state.StatusNeedsAttention
			t.AttentionReason = reason
			t.LastLimitEventKey = analysis.LimitEventKey
			t.LastProcessedOffset = analysis.LastTerminalOffset
			t.UpdatedAt = d.Now()
			cur.AddEvent(tid, "needs_attention", reason)
			return nil
		})
		d.sendNotification(ctx, cfg.NotifyURL, "Codex Auto-Resume: Max Resumes Reached",
			fmt.Sprintf("Thread %s reached %d auto-resumes and paused for review.", shortID(tid), cfg.MaxResumesPerThread), "default")
		return
	}

	// Check Goal status via live app-server (and rollout hint).
	isPausedGoal := analysis.GoalPausedOnUsageLimit
	probeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	goal, goalErr := d.Client.GetThreadGoal(probeCtx, tid)
	rl, rlErr := d.Client.ReadRateLimits(probeCtx)
	cancel()

	if goalErr == nil && goal != nil {
		switch strings.ToLower(goal.Status) {
		case "blocked", "budgetlimited", "budget_limited", "complete":
			reason := fmt.Sprintf("thread goal is in terminal/blocked status %q (fail-closed)", goal.Status)
			d.Logger.Printf("thread %s: %s", tid, reason)
			if th != nil && th.ExplicitArm {
				_, _ = d.Store.Modify(func(cur *state.State) error {
					t := cur.Threads[tid]
					if t == nil {
						return nil
					}
					t.Status = state.StatusNeedsAttention
					t.AttentionReason = reason
					t.LastLimitEventKey = analysis.LimitEventKey
					t.LastProcessedOffset = analysis.LastTerminalOffset
					t.UpdatedAt = d.Now()
					cur.AddEvent(tid, "needs_attention", reason)
					return nil
				})
			}
			return
		case "usagelimited", "usage_limited", "paused":
			isPausedGoal = true
		}
	}

	if rlErr != nil {
		d.Logger.Printf("thread %s: live rateLimits probe failed (%v); falling back to rollout timestamp", tid, rlErr)
	}

	now := d.Now()
	isWeeklyRollout := analysis.Outcome == rollout.OutcomeUsageLimitWeekly
	storedHint := analysis.RolloutResetsAt
	if isWeeklyRollout {
		storedHint = analysis.RolloutSecondaryResetsAt
	}

	// If the limit event happened at least reset_buffer_seconds ago and live quota is ALREADY
	// reset (e.g., thread re-armed after an early/holiday reset), schedule immediate resume.
	alreadyReset := false
	if rlErr == nil && !analysis.LastTerminalTime.IsZero() && now.Sub(analysis.LastTerminalTime) >= time.Duration(cfg.ResetBufferSeconds)*time.Second {
		if earlyV := codex.EvaluateForEarlyReset(rl, storedHint, isWeeklyRollout); earlyV.CanResumeNow {
			alreadyReset = true
		}
	}

	var targetStatus state.ThreadStatus
	var resetsAt, scheduled int64
	var limitKind string

	if alreadyReset {
		targetStatus = state.StatusWaitingForReset
		if isWeeklyRollout {
			targetStatus = state.StatusWaitingForWeeklyReset
		}
		resetsAt = now.Unix()
		scheduled = now.Unix()
		limitKind = "already-reset limit"
	} else {
		verdict := codex.EvaluateForWait(rl, analysis.RolloutResetsAt, analysis.RolloutSecondaryResetsAt)
		if verdict.Blocked || (!verdict.CanWaitFor5h && !verdict.CanWaitForWeekly) {
			d.Logger.Printf("thread %s: fail-closed on rate limit check: %s", tid, verdict.Reason)
			if th != nil && th.ExplicitArm {
				_, _ = d.Store.Modify(func(cur *state.State) error {
					t := cur.Threads[tid]
					if t == nil {
						return nil
					}
					t.Status = state.StatusNeedsAttention
					t.AttentionReason = verdict.Reason
					t.LastLimitEventKey = analysis.LimitEventKey
					t.LastProcessedOffset = analysis.LastTerminalOffset
					t.UpdatedAt = now
					cur.AddEvent(tid, "needs_attention", verdict.Reason)
					return nil
				})
				d.sendNotification(ctx, cfg.NotifyURL, "Codex Auto-Resume: Blocked",
					fmt.Sprintf("Thread %s will not auto-resume: %s", shortID(tid), verdict.Reason), "high")
			}
			return
		}
		resetsAt = verdict.ResetsAt
		scheduled = resetsAt + int64(cfg.ResetBufferSeconds)
		if scheduled < now.Unix() {
			scheduled = now.Unix() + 2
		}
		if verdict.CanWaitForWeekly || (rlErr != nil && isWeeklyRollout) {
			targetStatus = state.StatusWaitingForWeeklyReset
			limitKind = "weekly limit"
		} else {
			targetStatus = state.StatusWaitingForReset
			limitKind = "5h limit"
		}
	}

	_, err = d.Store.Modify(func(cur *state.State) error {
		t := cur.Threads[tid]
		if t == nil {
			t = &state.ThreadState{
				ThreadID: tid,
				ArmedAt:  now,
			}
			cur.Threads[tid] = t
		}
		if t.ExplicitDisarm {
			return nil
		}
		if t.LastAttemptLimitEventKey == analysis.LimitEventKey || t.LastResumedLimitEventKey == analysis.LimitEventKey {
			return nil
		}
		t.Status = targetStatus
		t.IsPausedGoal = isPausedGoal
		t.RolloutPath = rolloutPath
		if analysis.CWD != "" {
			t.CWD = analysis.CWD
		}
		if title != "" {
			t.Title = title
		}
		t.WaitingSince = now
		t.ResetAt = resetsAt
		t.ScheduledResumeAt = scheduled
		t.NextCheckAt = scheduled
		t.RetryCount = 0
		t.LastLimitEventKey = analysis.LimitEventKey
		t.LastProcessedOffset = analysis.LastTerminalOffset
		t.AttentionReason = ""
		t.LastError = ""
		t.UpdatedAt = now

		kindDesc := "chat"
		if isPausedGoal {
			kindDesc = "paused Goal (/goal resume)"
		}
		if alreadyReset {
			cur.AddEvent(tid, "early_reset_detected", fmt.Sprintf("%s (%s); live quota already reset — resuming immediately", limitKind, kindDesc))
		} else if targetStatus == state.StatusWaitingForWeeklyReset {
			cur.AddEvent(tid, "waiting_for_weekly_reset", fmt.Sprintf("weekly limit hit (%s); polling every %ds for early resets (no sleep-inhibit; scheduled %s)",
				kindDesc, cfg.EarlyCheckIntervalSeconds, time.Unix(scheduled, 0).Local().Format(time.RFC3339)))
		} else {
			cur.AddEvent(tid, "waiting_for_reset", fmt.Sprintf("5h limit hit (%s); resume scheduled for %s",
				kindDesc, time.Unix(scheduled, 0).Local().Format(time.RFC3339)))
		}
		return nil
	})
	if err != nil {
		d.Logger.Printf("thread %s: failed to persist %s: %v", tid, targetStatus, err)
		return
	}

	if alreadyReset {
		d.Logger.Printf("thread %s: live quota already reset for %s; resuming immediately", tid, limitKind)
		d.attemptResume(ctx, tid)
		return
	}

	d.Logger.Printf("thread %s: %s (goal=%t, resetsAt=%s, scheduled=%s)",
		tid, targetStatus, isPausedGoal,
		time.Unix(resetsAt, 0).Local().Format("2006-01-02 15:04:05"),
		time.Unix(scheduled, 0).Local().Format("2006-01-02 15:04:05"))

	if targetStatus == state.StatusWaitingForWeeklyReset {
		d.sendNotification(ctx, cfg.NotifyURL, "Codex Auto-Resume: Weekly Limit (Watching for Early Reset)",
			fmt.Sprintf("Thread %s hit weekly limit (resets %s). PC can sleep normally; will check for early resets while awake.",
				shortID(tid), time.Unix(scheduled, 0).Local().Format("Mon Jan 2 3:04 PM")), "default")
	} else {
		d.sendNotification(ctx, cfg.NotifyURL, "Codex Auto-Resume: Waiting for Reset",
			fmt.Sprintf("Thread %s hit 5h limit. Scheduled auto-resume at %s.",
				shortID(tid), time.Unix(scheduled, 0).Local().Format("3:04 PM")), "default")
	}
}

// ProcessDueThreads checks all threads in waiting_for_reset / waiting_for_weekly_reset whose NextCheckAt <= now.
func (d *Daemon) ProcessDueThreads(ctx context.Context) {
	st, err := d.Store.Load()
	if err != nil {
		return
	}
	nowUnix := d.Now().Unix()
	var due []string
	for tid, th := range st.Threads {
		if !isWaitingStatus(th.Status) {
			continue
		}
		target := th.NextCheckAt
		if target == 0 {
			target = th.ScheduledResumeAt
		}
		if target <= nowUnix {
			due = append(due, tid)
		}
	}
	for _, tid := range due {
		d.attemptResume(ctx, tid)
	}
}

func (d *Daemon) consumeCheckRequest() bool {
	st, err := d.Store.Load()
	if err != nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if st.CheckRequestedAt > d.lastHandledCheckReq {
		d.lastHandledCheckReq = st.CheckRequestedAt
		return true
	}
	return false
}

// CheckEarlyResets polls account/rateLimits/read at most once per EarlyCheckIntervalSeconds
// (or immediately when force=true) while at least one thread is in waiting_for_reset.
// If OpenAI applied an early/unscheduled quota reset, it immediately triggers the normal
// fail-closed single-shot resume flow; if resetsAt moved earlier, it shortens the wait schedule.
func (d *Daemon) CheckEarlyResets(ctx context.Context, force bool) {
	cfg := d.loadConfig()
	st, err := d.Store.Load()
	if err != nil {
		return
	}

	now := d.Now()
	nowUnix := now.Unix()
	earlyInterval := time.Duration(cfg.EarlyCheckIntervalSeconds) * time.Second

	var waiting []*state.ThreadState
	for _, th := range st.Threads {
		if !isWaitingStatus(th.Status) || th.ExplicitDisarm {
			continue
		}
		target := th.NextCheckAt
		if target == 0 {
			target = th.ScheduledResumeAt
		}
		if target > nowUnix {
			waiting = append(waiting, th)
		}
	}

	if len(waiting) == 0 {
		d.mu.Lock()
		d.lastEarlyPoll = time.Time{}
		d.mu.Unlock()
		return
	}

	if !force {
		if earlyInterval <= 0 {
			return
		}
		d.mu.Lock()
		lastPoll := d.lastEarlyPoll
		d.mu.Unlock()
		if !lastPoll.IsZero() && now.Sub(lastPoll) < earlyInterval {
			return
		}
	}

	// Filter to threads eligible for an early check. On periodic polls, require the thread to
	// have been waiting at least earlyInterval so we do not poll right after hitting a limit.
	var eligible []*state.ThreadState
	for _, th := range waiting {
		if force || th.WaitingSince.IsZero() || now.Sub(th.WaitingSince) >= earlyInterval {
			eligible = append(eligible, th)
		}
	}
	if len(eligible) == 0 {
		return
	}

	d.mu.Lock()
	d.lastEarlyPoll = now
	d.mu.Unlock()

	probeCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	rl, rlErr := d.Client.ReadRateLimits(probeCtx)
	cancel()
	if rlErr != nil {
		d.Logger.Printf("early-reset check: account/rateLimits/read failed (%v); keeping scheduled wait", rlErr)
		return
	}

	var toResume []string
	for _, th := range eligible {
		isWeekly := th.Status == state.StatusWaitingForWeeklyReset
		v := codex.EvaluateForEarlyReset(rl, th.ResetAt, isWeekly)
		if v.Blocked {
			d.markNeedsAttention(ctx, cfg, th.ThreadID, "early-reset check blocked: "+v.Reason)
			continue
		}
		if v.CanResumeNow {
			origSched := time.Unix(th.ScheduledResumeAt, 0).Local().Format("2006-01-02 15:04:05")
			d.Logger.Printf("thread %s: early quota reset detected (%s; originally scheduled %s) — resuming now",
				th.ThreadID, v.Reason, origSched)
			_, _ = d.Store.Modify(func(cur *state.State) error {
				t := cur.Threads[th.ThreadID]
				if t == nil || !isWaitingStatus(t.Status) {
					return nil
				}
				t.NextCheckAt = nowUnix
				t.UpdatedAt = now
				cur.AddEvent(th.ThreadID, "early_reset_detected", fmt.Sprintf("%s (was scheduled %s)", v.Reason, origSched))
				return nil
			})
			toResume = append(toResume, th.ThreadID)
			continue
		}

		// Not yet reset, but check if backend shortened the reset window.
		if earlier := codex.EarlierResetAt(rl, th.ResetAt, isWeekly); earlier > 0 {
			newSched := earlier + int64(cfg.ResetBufferSeconds)
			if newSched < nowUnix {
				newSched = nowUnix + 2
			}
			d.Logger.Printf("thread %s: reset window moved earlier (%s -> %s)",
				th.ThreadID,
				time.Unix(th.ResetAt, 0).Local().Format("2006-01-02 15:04:05"),
				time.Unix(earlier, 0).Local().Format("2006-01-02 15:04:05"))
			_, _ = d.Store.Modify(func(cur *state.State) error {
				t := cur.Threads[th.ThreadID]
				if t == nil || !isWaitingStatus(t.Status) {
					return nil
				}
				t.ResetAt = earlier
				t.ScheduledResumeAt = newSched
				if t.NextCheckAt == 0 || newSched < t.NextCheckAt {
					t.NextCheckAt = newSched
				}
				t.UpdatedAt = now
				cur.AddEvent(th.ThreadID, "reset_window_shortened", fmt.Sprintf("new scheduled resume %s",
					time.Unix(newSched, 0).Local().Format(time.RFC3339)))
				return nil
			})
		}
	}

	for _, tid := range toResume {
		d.attemptResume(ctx, tid)
	}
}

func (d *Daemon) attemptResume(ctx context.Context, tid string) {
	d.mu.Lock()
	if d.resuming[tid] {
		d.mu.Unlock()
		return
	}
	d.resuming[tid] = true
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		delete(d.resuming, tid)
		d.mu.Unlock()
	}()

	cfg := d.loadConfig()
	st, err := d.Store.Load()
	if err != nil {
		return
	}
	th := st.Threads[tid]
	if th == nil || !isWaitingStatus(th.Status) || th.ExplicitDisarm {
		return
	}

	// Step 1: Re-check rollout tail right before sending to ensure no manual turn occurred.
	rp := th.RolloutPath
	if rp == "" {
		rp, _ = rollout.FindRolloutByThreadID(cfg.CodexHome, tid)
	}
	if rp == "" {
		d.markNeedsAttention(ctx, cfg, tid, "rollout file not found before resume")
		return
	}
	analysis, err := rollout.AnalyzeFile(rp)
	if err != nil {
		d.markNeedsAttention(ctx, cfg, tid, fmt.Sprintf("failed to inspect rollout before resume: %v", err))
		return
	}
	if !isUsageLimitOutcome(analysis.Outcome) || analysis.LimitEventKey != th.LastLimitEventKey {
		d.Logger.Printf("thread %s: newer activity detected before resume (%s); canceling pending resume", tid, analysis.Outcome)
		_, _ = d.Store.Modify(func(cur *state.State) error {
			t := cur.Threads[tid]
			if t == nil || !isWaitingStatus(t.Status) {
				return nil
			}
			t.WaitingSince = time.Time{}
			t.ResetAt = 0
			t.ScheduledResumeAt = 0
			t.NextCheckAt = 0
			t.RetryCount = 0
			t.UpdatedAt = d.Now()
			if t.ExplicitArm {
				t.Status = state.StatusArmed
			} else {
				delete(cur.Threads, tid)
			}
			cur.AddEvent(tid, "wait_canceled", fmt.Sprintf("manual or newer activity (%s) canceled pending resume", analysis.Outcome))
			return nil
		})
		return
	}

	if th.ResumeCount >= cfg.MaxResumesPerThread {
		d.markNeedsAttention(ctx, cfg, tid, fmt.Sprintf("max_resumes_per_thread (%d) reached", cfg.MaxResumesPerThread))
		return
	}

	// Step 2: Re-query live account/rateLimits/read to confirm included quota actually reset.
	probeCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	rl, rlErr := d.Client.ReadRateLimits(probeCtx)
	goal, goalErr := d.Client.GetThreadGoal(probeCtx, tid)
	cancel()

	if rlErr != nil {
		d.scheduleBackoffOrAttention(ctx, cfg, tid, fmt.Sprintf("account/rateLimits/read failed: %v", rlErr))
		return
	}
	verdict := codex.EvaluateForResume(rl)
	if verdict.Blocked {
		d.markNeedsAttention(ctx, cfg, tid, verdict.Reason)
		return
	}
	if !verdict.CanResumeNow {
		d.scheduleBackoffOrAttention(ctx, cfg, tid, verdict.Reason)
		return
	}

	// Step 3: Verify goal status and choose exact continuation message.
	isPausedGoal := th.IsPausedGoal
	if goalErr == nil && goal != nil {
		switch strings.ToLower(goal.Status) {
		case "blocked", "budgetlimited", "budget_limited", "complete":
			d.markNeedsAttention(ctx, cfg, tid, fmt.Sprintf("goal status changed to %q before resume", goal.Status))
			return
		case "usagelimited", "usage_limited", "paused":
			isPausedGoal = true
		}
	}

	msg := cfg.ContinueMessage
	if isPausedGoal {
		msg = cfg.GoalResumeMessage
	} else if strings.TrimSpace(th.CustomMessage) != "" {
		msg = th.CustomMessage
	}

	limitEventKey := th.LastLimitEventKey
	preTurnSeq := analysis.TurnSeq
	preUserMsgs := analysis.UserMessageCount
	preTerminalOffset := analysis.LastTerminalOffset

	// Step 4: Atomically transition to StatusResuming & record LastAttemptLimitEventKey BEFORE sending.
	// Guarantees strict single-shot delivery even across crashes or concurrent ticks.
	proceed := false
	_, err = d.Store.Modify(func(cur *state.State) error {
		t := cur.Threads[tid]
		if t == nil || !isWaitingStatus(t.Status) || t.ExplicitDisarm {
			return nil
		}
		if t.LastAttemptLimitEventKey == limitEventKey || t.LastResumedLimitEventKey == limitEventKey {
			return nil
		}
		t.Status = state.StatusResuming
		t.IsPausedGoal = isPausedGoal
		t.LastAttemptAt = d.Now()
		t.LastAttemptLimitEventKey = limitEventKey
		t.LastProcessedOffset = preTerminalOffset
		t.UpdatedAt = d.Now()
		cur.AddEvent(tid, "resuming", fmt.Sprintf("sending continuation via codex queue (goal=%t)", isPausedGoal))
		proceed = true
		return nil
	})
	if err != nil || !proceed {
		return
	}

	// Step 5: Execute single-shot `codex queue --thread <UUID> --resume --message <msg>`.
	d.Logger.Printf("thread %s: invoking codex queue --resume (goal=%t)", tid, isPausedGoal)
	qCtx, qCancel := context.WithTimeout(ctx, 30*time.Second)
	qRes, qErr := d.Client.QueueResume(qCtx, tid, msg)
	qCancel()

	if qErr != nil {
		d.markNeedsAttention(ctx, cfg, tid, fmt.Sprintf("codex queue failed: %v", qErr))
		return
	}

	if qRes.WakeAttempted {
		d.Logger.Printf("thread %s: desktop wake handoff (ok=%t): %s", tid, qRes.WakeSucceeded, qRes.WakeDetail)
	}

	// Step 6: Do NOT blindly trust exit code 0. Monitor rollout for a newly started turn.
	confirmed := d.waitForNewTurn(ctx, rp, preTurnSeq, preUserMsgs, preTerminalOffset)

	if confirmed {
		d.Logger.Printf("thread %s: confirmed new turn started after codex queue", tid)
		_, _ = d.Store.Modify(func(cur *state.State) error {
			t := cur.Threads[tid]
			if t == nil {
				return nil
			}
			t.Status = state.StatusArmed
			t.ResumeCount++
			t.LastResumedLimitEventKey = limitEventKey
			t.LastResumedAt = d.Now()
			t.WaitingSince = time.Time{}
			t.ResetAt = 0
			t.ScheduledResumeAt = 0
			t.NextCheckAt = 0
			t.RetryCount = 0
			t.AttentionReason = ""
			t.LastError = ""
			t.UpdatedAt = d.Now()
			cur.AddEvent(tid, "resumed", fmt.Sprintf("verified new turn started (resume #%d)", t.ResumeCount))
			return nil
		})
		d.sendNotification(ctx, cfg.NotifyURL, "Codex Auto-Resume: Resumed",
			fmt.Sprintf("Thread %s resumed automatically and started a new turn.", shortID(tid)), "default")
		return
	}

	// Ambiguous delivery (no new turn confirmed within verify window) -> NEVER resend; mark needs_attention.
	detail := fmt.Sprintf("codex queue exited %d (warning=%t, desktop_wake=%t) but no new turn started in rollout within %s",
		qRes.ExitCode, qRes.HasWarning, qRes.WakeSucceeded, d.VerifyTimeout)
	if qRes.WakeDetail != "" {
		detail += fmt.Sprintf("; wake: %s", truncate(qRes.WakeDetail, 200))
	}
	if qRes.Stderr != "" {
		detail += fmt.Sprintf("; stderr: %s", truncate(qRes.Stderr, 240))
	} else if qRes.Stdout != "" {
		detail += fmt.Sprintf("; stdout: %s", truncate(qRes.Stdout, 240))
	}
	d.markNeedsAttention(ctx, cfg, tid, detail)
}

func (d *Daemon) waitForNewTurn(ctx context.Context, rolloutPath string, preTurnSeq, preUserMsgs int, preTerminalOffset int64) bool {
	deadline := time.Now().Add(d.VerifyTimeout)
	for {
		if a, err := rollout.AnalyzeFile(rolloutPath); err == nil {
			if a.TurnSeq > preTurnSeq ||
				a.UserMessageCount > preUserMsgs ||
				a.LastTurnStartOffset > preTerminalOffset ||
				a.LastUserMessageOffset > preTerminalOffset {
				return true
			}
		}
		if time.Now().After(deadline) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(d.VerifyPoll):
		}
	}
}

func (d *Daemon) scheduleBackoffOrAttention(ctx context.Context, cfg config.Config, tid, reason string) {
	var exhausted bool
	var nextRetry int
	var delay time.Duration

	_, _ = d.Store.Modify(func(cur *state.State) error {
		t := cur.Threads[tid]
		if t == nil || !isWaitingStatus(t.Status) {
			return nil
		}
		if t.RetryCount >= len(d.RetryBackoffs) {
			exhausted = true
			t.Status = state.StatusNeedsAttention
			t.AttentionReason = fmt.Sprintf("quota still not reset after %d retries: %s", t.RetryCount, reason)
			t.LastError = reason
			t.WaitingSince = time.Time{}
			t.NextCheckAt = 0
			t.UpdatedAt = d.Now()
			cur.AddEvent(tid, "needs_attention", t.AttentionReason)
			return nil
		}
		delay = d.RetryBackoffs[t.RetryCount]
		t.RetryCount++
		nextRetry = t.RetryCount
		t.NextCheckAt = d.Now().Add(delay).Unix()
		t.LastError = reason
		t.UpdatedAt = d.Now()
		cur.AddEvent(tid, "quota_retry", fmt.Sprintf("retry %d/%d in %s (%s)", nextRetry, len(d.RetryBackoffs), delay, reason))
		return nil
	})

	if exhausted {
		d.Logger.Printf("thread %s: backoff exhausted -> needs_attention (%s)", tid, reason)
		d.sendNotification(ctx, cfg.NotifyURL, "Codex Auto-Resume: Needs Attention",
			fmt.Sprintf("Thread %s could not verify quota reset after retries: %s", shortID(tid), reason), "high")
	} else {
		d.Logger.Printf("thread %s: quota not ready (%s); retry %d/%d in %s",
			tid, reason, nextRetry, len(d.RetryBackoffs), delay)
	}
}

func (d *Daemon) markNeedsAttention(ctx context.Context, cfg config.Config, tid, reason string) {
	d.Logger.Printf("thread %s: needs_attention: %s", tid, reason)
	_, _ = d.Store.Modify(func(cur *state.State) error {
		t := cur.Threads[tid]
		if t == nil {
			return nil
		}
		t.Status = state.StatusNeedsAttention
		t.AttentionReason = reason
		t.LastError = reason
		t.WaitingSince = time.Time{}
		t.NextCheckAt = 0
		t.UpdatedAt = d.Now()
		cur.AddEvent(tid, "needs_attention", reason)
		return nil
	})
	d.sendNotification(ctx, cfg.NotifyURL, "Codex Auto-Resume: Needs Attention",
		fmt.Sprintf("Thread %s needs attention: %s", shortID(tid), reason), "high")
}

func (d *Daemon) syncInhibitor(ctx context.Context) {
	cfg := d.loadConfig()
	st, err := d.Store.Load()
	if err != nil {
		return
	}
	need := cfg.InhibitSleep && st.WaitingCount() > 0
	if need && !d.Inhibitor.Active() {
		if err := d.Inhibitor.Acquire("Waiting for Codex usage limit reset"); err != nil {
			d.Logger.Printf("warning: failed to acquire sleep inhibitor: %v", err)
		} else {
			d.Logger.Printf("acquired systemd sleep inhibitor (%d thread(s) waiting)", st.WaitingCount())
		}
	} else if !need && d.Inhibitor.Active() {
		if err := d.Inhibitor.Release(); err != nil {
			d.Logger.Printf("warning: failed to release sleep inhibitor: %v", err)
		} else {
			d.Logger.Printf("released systemd sleep inhibitor (no threads waiting)")
		}
	}

	active := d.Inhibitor.Active()
	since := d.Inhibitor.Since()
	if st.SleepInhibited != active {
		_, _ = d.Store.Modify(func(cur *state.State) error {
			cur.SleepInhibited = active
			cur.InhibitSince = since
			return nil
		})
	}
}

func (d *Daemon) sendNotification(ctx context.Context, url, title, body, priority string) {
	if strings.TrimSpace(url) == "" || d.Notifier == nil {
		return
	}
	nCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := d.Notifier.Send(nCtx, url, title, body, priority); err != nil {
		d.Logger.Printf("warning: notification failed: %v", err)
	}
}

func shortID(tid string) string {
	if len(tid) > 8 {
		return tid[:8]
	}
	return tid
}

func truncate(s string, maxLen int) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

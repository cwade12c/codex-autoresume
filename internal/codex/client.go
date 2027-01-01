package codex

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

// RateLimitWindow matches `codex app-server` v2 RateLimitWindow.
type RateLimitWindow struct {
	UsedPercent        int    `json:"usedPercent"`
	WindowDurationMins *int64 `json:"windowDurationMins,omitempty"`
	ResetsAt           *int64 `json:"resetsAt,omitempty"`
}

// CreditsSnapshot matches `codex app-server` v2 CreditsSnapshot.
type CreditsSnapshot struct {
	HasCredits bool    `json:"hasCredits"`
	Unlimited  bool    `json:"unlimited"`
	Balance    *string `json:"balance,omitempty"`
}

// RateLimitSnapshot matches `codex app-server` v2 RateLimitSnapshot.
type RateLimitSnapshot struct {
	LimitID              *string          `json:"limitId,omitempty"`
	LimitName            *string          `json:"limitName,omitempty"`
	NormalModelSlug      *string          `json:"normalModelSlug,omitempty"`
	Primary              *RateLimitWindow `json:"primary,omitempty"`
	Secondary            *RateLimitWindow `json:"secondary,omitempty"`
	Credits              *CreditsSnapshot `json:"credits,omitempty"`
	SpendControlReached  *bool            `json:"spendControlReached,omitempty"`
	PlanType             *string          `json:"planType,omitempty"`
	RateLimitReachedType *string          `json:"rateLimitReachedType,omitempty"`
}

// RateLimitsResponse matches `codex app-server` v2 GetAccountRateLimitsResponse.
type RateLimitsResponse struct {
	AccountID            *string                      `json:"accountId,omitempty"`
	OrdinaryUsageAllowed *bool                        `json:"ordinaryUsageAllowed,omitempty"`
	RateLimits           RateLimitSnapshot            `json:"rateLimits"`
	RateLimitsByLimitID  map[string]RateLimitSnapshot `json:"rateLimitsByLimitId,omitempty"`
}

// EffectiveBucket returns the primary "codex" rate limit bucket if present, else RateLimits.
func (r *RateLimitsResponse) EffectiveBucket() RateLimitSnapshot {
	if r == nil {
		return RateLimitSnapshot{}
	}
	if b, ok := r.RateLimitsByLimitID["codex"]; ok {
		return b
	}
	return r.RateLimits
}

// ThreadGoal matches `codex app-server` v2 ThreadGoal.
type ThreadGoal struct {
	ThreadID        string `json:"threadId"`
	Objective       string `json:"objective"`
	Status          string `json:"status"` // active, paused, blocked, usageLimited, budgetLimited, complete
	TokenBudget     *int64 `json:"tokenBudget,omitempty"`
	TokensUsed      int64  `json:"tokensUsed"`
	TimeUsedSeconds int64  `json:"timeUsedSeconds"`
	CreatedAt       int64  `json:"createdAt"`
	UpdatedAt       int64  `json:"updatedAt"`
}

// InitializeResult matches `codex app-server` v1 InitializeResponse.
type InitializeResult struct {
	UserAgent      string `json:"userAgent"`
	CodexHome      string `json:"codexHome"`
	PlatformFamily string `json:"platformFamily"`
	PlatformOS     string `json:"platformOs"`
}

// QuotaVerdict describes whether included usage is ready, waiting on 5h/weekly reset, or blocked fail-closed.
type QuotaVerdict struct {
	CanResumeNow     bool
	CanWaitFor5h     bool
	CanWaitForWeekly bool
	Blocked          bool
	ResetsAt         int64
	Reason           string
}

// EvaluateForWait checks live quota before entering waiting_for_reset (5h) or waiting_for_weekly_reset.
// Fail-closed on spend-control/credits depletion or unknown billing states.
func EvaluateForWait(resp *RateLimitsResponse, rolloutResetsAt, rolloutSecondaryResetsAt int64) QuotaVerdict {
	if resp == nil {
		if rolloutResetsAt > 0 {
			return QuotaVerdict{
				CanWaitFor5h: true,
				ResetsAt:     rolloutResetsAt,
				Reason:       "live rateLimits unavailable; using rollout reset timestamp",
			}
		}
		if rolloutSecondaryResetsAt > 0 {
			return QuotaVerdict{
				CanWaitForWeekly: true,
				ResetsAt:         rolloutSecondaryResetsAt,
				Reason:           "live rateLimits unavailable; using rollout weekly reset timestamp",
			}
		}
		return QuotaVerdict{Blocked: true, Reason: "unable to determine rate limit reset time"}
	}

	b := resp.EffectiveBucket()
	if b.SpendControlReached != nil && *b.SpendControlReached {
		return QuotaVerdict{
			Blocked: true,
			Reason:  "spend control limit reached",
		}
	}
	if b.RateLimitReachedType != nil {
		t := strings.ToLower(*b.RateLimitReachedType)
		if strings.Contains(t, "credits_depleted") {
			return QuotaVerdict{
				Blocked: true,
				Reason:  fmt.Sprintf("billing/credits blocked (%s)", *b.RateLimitReachedType),
			}
		}
	}
	if b.PlanType != nil && strings.EqualFold(*b.PlanType, "unknown") {
		return QuotaVerdict{
			Blocked: true,
			Reason:  "unknown billing plan type (fail-closed)",
		}
	}

	if b.Secondary != nil && b.Secondary.UsedPercent >= 100 {
		var weeklyReset int64
		if b.Secondary.ResetsAt != nil && *b.Secondary.ResetsAt > 0 {
			weeklyReset = *b.Secondary.ResetsAt
		} else if rolloutSecondaryResetsAt > 0 {
			weeklyReset = rolloutSecondaryResetsAt
		}
		if weeklyReset == 0 {
			return QuotaVerdict{
				Blocked: true,
				Reason:  fmt.Sprintf("weekly limit exhausted (%d%% used) and no resetsAt available", b.Secondary.UsedPercent),
			}
		}
		return QuotaVerdict{
			CanWaitForWeekly: true,
			ResetsAt:         weeklyReset,
			Reason:           fmt.Sprintf("weekly limit exhausted (%d%% used); waiting without sleep-inhibit (checking periodically for early resets)", b.Secondary.UsedPercent),
		}
	}

	var resetsAt int64
	if b.Primary != nil && b.Primary.ResetsAt != nil && *b.Primary.ResetsAt > 0 {
		resetsAt = *b.Primary.ResetsAt
	} else if rolloutResetsAt > 0 {
		resetsAt = rolloutResetsAt
	}
	if resetsAt == 0 {
		return QuotaVerdict{
			Blocked: true,
			Reason:  "no 5-hour resetsAt timestamp available (fail-closed)",
		}
	}

	return QuotaVerdict{
		CanWaitFor5h: true,
		ResetsAt:     resetsAt,
		Reason:       "5-hour usage limit confirmed; weekly quota available",
	}
}

// EvaluateForResume verifies after wake-up that ordinary included quota has actually reset.
// Per Codex schema, ordinaryUsageAllowed must be explicitly true; null or false fails closed.
func EvaluateForResume(resp *RateLimitsResponse) QuotaVerdict {
	if resp == nil {
		return QuotaVerdict{CanResumeNow: false, Reason: "empty rate limits response"}
	}
	b := resp.EffectiveBucket()

	if b.Secondary != nil && b.Secondary.UsedPercent >= 100 {
		return QuotaVerdict{
			Blocked: true,
			Reason:  fmt.Sprintf("weekly limit exhausted (%d%% used)", b.Secondary.UsedPercent),
		}
	}
	if b.SpendControlReached != nil && *b.SpendControlReached {
		return QuotaVerdict{
			Blocked: true,
			Reason:  "spend control limit reached",
		}
	}
	if b.RateLimitReachedType != nil && *b.RateLimitReachedType != "" {
		t := strings.ToLower(*b.RateLimitReachedType)
		if strings.Contains(t, "credits_depleted") {
			return QuotaVerdict{
				Blocked: true,
				Reason:  fmt.Sprintf("credits depleted (%s)", *b.RateLimitReachedType),
			}
		}
		return QuotaVerdict{
			CanResumeNow: false,
			Reason:       fmt.Sprintf("rate limit still active (%s)", *b.RateLimitReachedType),
		}
	}
	if b.PlanType != nil && strings.EqualFold(*b.PlanType, "unknown") {
		return QuotaVerdict{
			Blocked: true,
			Reason:  "unknown billing plan type (fail-closed)",
		}
	}
	// If backend says ordinary included usage is NOT allowed (or unavailable/null), do NOT resume.
	// This also prevents spending paid credits when included quota hasn't reset.
	if resp.OrdinaryUsageAllowed == nil {
		return QuotaVerdict{
			CanResumeNow: false,
			Reason:       "ordinaryUsageAllowed is null/unavailable (fail-closed)",
		}
	}
	if !*resp.OrdinaryUsageAllowed {
		if b.Credits != nil && b.Credits.HasCredits && !b.Credits.Unlimited {
			return QuotaVerdict{
				CanResumeNow: false,
				Reason:       "ordinary included usage not yet allowed (would require paid credits)",
			}
		}
		return QuotaVerdict{
			CanResumeNow: false,
			Reason:       "ordinaryUsageAllowed is false (quota reset not yet propagated)",
		}
	}
	if b.Primary != nil && b.Primary.UsedPercent >= 100 {
		var resetsAt int64
		if b.Primary.ResetsAt != nil {
			resetsAt = *b.Primary.ResetsAt
		}
		return QuotaVerdict{
			CanResumeNow: false,
			ResetsAt:     resetsAt,
			Reason:       fmt.Sprintf("5-hour window still at %d%%", b.Primary.UsedPercent),
		}
	}

	return QuotaVerdict{
		CanResumeNow: true,
		Reason:       "ordinary included usage verified available",
	}
}

// EvaluateForEarlyReset verifies whether an unscheduled/early quota reset occurred before
// the originally scheduled resetsAt time (for either a 5h or weekly wait). It enforces all
// fail-closed EvaluateForResume rules AND requires positive evidence of an actual reset so
// stale pre-limit snapshots cannot false-trigger.
func EvaluateForEarlyReset(resp *RateLimitsResponse, storedResetAt int64, isWeeklyWait bool) QuotaVerdict {
	b := resp.EffectiveBucket()
	// When already waiting on a weekly reset, weekly >= 100% simply means the reset hasn't
	// happened yet (keep waiting, do not escalate to Blocked/needs_attention).
	if isWeeklyWait && resp != nil && b.Secondary != nil && b.Secondary.UsedPercent >= 100 {
		if b.SpendControlReached != nil && *b.SpendControlReached {
			return QuotaVerdict{Blocked: true, Reason: "spend control limit reached"}
		}
		if b.RateLimitReachedType != nil && strings.Contains(strings.ToLower(*b.RateLimitReachedType), "credits_depleted") {
			return QuotaVerdict{Blocked: true, Reason: fmt.Sprintf("credits depleted (%s)", *b.RateLimitReachedType)}
		}
		return QuotaVerdict{
			CanResumeNow: false,
			Reason:       fmt.Sprintf("weekly limit still exhausted (%d%% used)", b.Secondary.UsedPercent),
		}
	}

	v := EvaluateForResume(resp)
	if v.Blocked || !v.CanResumeNow {
		return v
	}
	if isWeeklyWait {
		if b.Secondary == nil {
			return QuotaVerdict{
				CanResumeNow: false,
				Reason:       "secondary (weekly) window missing; cannot confirm early weekly reset",
			}
		}
		weeklyDropped := b.Secondary.UsedPercent < 95
		weeklyAdvanced := storedResetAt > 0 && b.Secondary.ResetsAt != nil && *b.Secondary.ResetsAt > storedResetAt
		if !weeklyDropped && !weeklyAdvanced {
			return QuotaVerdict{
				CanResumeNow: false,
				Reason:       fmt.Sprintf("no positive early weekly-reset signal (weekly=%d%%, same window)", b.Secondary.UsedPercent),
			}
		}
		if b.Primary != nil && b.Primary.UsedPercent >= 95 {
			return QuotaVerdict{
				CanResumeNow: false,
				Reason:       fmt.Sprintf("5h window still near limit (%d%%)", b.Primary.UsedPercent),
			}
		}
		primaryPct := 0
		if b.Primary != nil {
			primaryPct = b.Primary.UsedPercent
		}
		return QuotaVerdict{
			CanResumeNow: true,
			Reason:       fmt.Sprintf("early weekly quota reset verified (ordinaryUsageAllowed=true, 5h=%d%%, weekly=%d%%)", primaryPct, b.Secondary.UsedPercent),
		}
	}

	if b.Primary == nil {
		return QuotaVerdict{
			CanResumeNow: false,
			Reason:       "primary window missing; cannot confirm early reset",
		}
	}
	usedDropped := b.Primary.UsedPercent < 95
	windowAdvanced := storedResetAt > 0 && b.Primary.ResetsAt != nil && *b.Primary.ResetsAt > storedResetAt
	if !usedDropped && !windowAdvanced {
		return QuotaVerdict{
			CanResumeNow: false,
			Reason:       fmt.Sprintf("no positive early-reset signal (5h=%d%%, same window)", b.Primary.UsedPercent),
		}
	}
	return QuotaVerdict{
		CanResumeNow: true,
		Reason:       fmt.Sprintf("early quota reset verified (ordinaryUsageAllowed=true, 5h=%d%%)", b.Primary.UsedPercent),
	}
}

// EarlierResetAt returns a new resetsAt timestamp if the backend shortened the
// reset window compared to storedResetAt; otherwise returns 0.
func EarlierResetAt(resp *RateLimitsResponse, storedResetAt int64, isWeeklyWait bool) int64 {
	if resp == nil || storedResetAt <= 0 {
		return 0
	}
	b := resp.EffectiveBucket()
	var win *RateLimitWindow
	if isWeeklyWait {
		win = b.Secondary
	} else {
		win = b.Primary
	}
	if win == nil || win.ResetsAt == nil {
		return 0
	}
	if *win.ResetsAt > 0 && *win.ResetsAt < storedResetAt {
		return *win.ResetsAt
	}
	return 0
}

// Client talks to `codex app-server --stdio` and `codex queue`.
type Client interface {
	Probe(ctx context.Context) (*InitializeResult, *RateLimitsResponse, error)
	ReadRateLimits(ctx context.Context) (*RateLimitsResponse, error)
	GetThreadGoal(ctx context.Context, threadID string) (*ThreadGoal, error)
	QueueResume(ctx context.Context, threadID, message string) (QueueResult, error)
}

// CLIClient implements Client by invoking the configured codex binary.
type CLIClient struct {
	CodexBin   string
	CodexHome  string
	ChatGPTBin string
}

func NewCLIClient(codexBin, codexHome, chatgptBin string) *CLIClient {
	return &CLIClient{
		CodexBin:   codexBin,
		CodexHome:  codexHome,
		ChatGPTBin: chatgptBin,
	}
}

func (c *CLIClient) Probe(ctx context.Context) (*InitializeResult, *RateLimitsResponse, error) {
	sess, initRes, err := c.openAppServer(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer sess.Close()

	var rl RateLimitsResponse
	if err := sess.Call(ctx, "account/rateLimits/read", map[string]any{}, &rl); err != nil {
		return initRes, nil, fmt.Errorf("account/rateLimits/read: %w", err)
	}
	return initRes, &rl, nil
}

func (c *CLIClient) ReadRateLimits(ctx context.Context) (*RateLimitsResponse, error) {
	_, rl, err := c.Probe(ctx)
	return rl, err
}

func (c *CLIClient) GetThreadGoal(ctx context.Context, threadID string) (*ThreadGoal, error) {
	sess, _, err := c.openAppServer(ctx)
	if err != nil {
		return nil, err
	}
	defer sess.Close()

	var resp struct {
		Goal *ThreadGoal `json:"goal"`
	}
	if err := sess.Call(ctx, "thread/goal/get", map[string]any{"threadId": threadID}, &resp); err != nil {
		return nil, fmt.Errorf("thread/goal/get: %w", err)
	}
	return resp.Goal, nil
}

type appServerSession struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	reader *bufio.Reader
	nextID int64
}

func (c *CLIClient) openAppServer(ctx context.Context) (*appServerSession, *InitializeResult, error) {
	cmd := exec.CommandContext(ctx, c.CodexBin, "app-server", "--stdio")
	cmd.Env = c.buildEnv()
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, fmt.Errorf("app-server stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, nil, fmt.Errorf("app-server stdout pipe: %w", err)
	}
	cmd.Stderr = io.Discard

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		return nil, nil, fmt.Errorf("start %s app-server: %w", c.CodexBin, err)
	}

	s := &appServerSession{
		cmd:    cmd,
		stdin:  stdin,
		reader: bufio.NewReaderSize(stdout, 64*1024),
		nextID: 1,
	}

	var initRes InitializeResult
	initParams := map[string]any{
		"clientInfo": map[string]any{
			"name":    "codex-autoresume",
			"version": "0.1.0",
		},
		"capabilities": map[string]any{
			"experimentalApi": true,
		},
	}
	if err := s.Call(ctx, "initialize", initParams, &initRes); err != nil {
		s.Close()
		return nil, nil, fmt.Errorf("app-server initialize: %w", err)
	}
	if err := s.Notify("initialized", map[string]any{}); err != nil {
		s.Close()
		return nil, nil, fmt.Errorf("app-server initialized notify: %w", err)
	}
	// Short settle delay after handshake so backend auth/account state is initialized.
	select {
	case <-time.After(150 * time.Millisecond):
	case <-ctx.Done():
		s.Close()
		return nil, nil, ctx.Err()
	}

	return s, &initRes, nil
}

func (s *appServerSession) Notify(method string, params any) error {
	payload := map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = s.stdin.Write(append(b, '\n'))
	return err
}

func (s *appServerSession) Call(ctx context.Context, method string, params any, out any) error {
	id := s.nextID
	s.nextID++

	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := s.stdin.Write(append(b, '\n')); err != nil {
		return fmt.Errorf("write request %s: %w", method, err)
	}

	type readRes struct {
		line []byte
		err  error
	}

	for {
		ch := make(chan readRes, 1)
		go func() {
			line, err := s.reader.ReadBytes('\n')
			ch <- readRes{line: line, err: err}
		}()

		var res readRes
		select {
		case <-ctx.Done():
			return ctx.Err()
		case res = <-ch:
		}

		if res.err != nil && len(res.line) == 0 {
			return fmt.Errorf("read response for %s: %w", method, res.err)
		}

		var msg struct {
			ID     json.RawMessage `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(res.line, &msg); err != nil {
			continue
		}
		// Ignore server notifications (no id).
		if len(msg.ID) == 0 || string(msg.ID) == "null" {
			continue
		}
		var respID int64
		if err := json.Unmarshal(msg.ID, &respID); err != nil || respID != id {
			continue
		}
		if msg.Error != nil {
			return fmt.Errorf("rpc error %d: %s", msg.Error.Code, msg.Error.Message)
		}
		if out != nil && len(msg.Result) > 0 {
			if err := json.Unmarshal(msg.Result, out); err != nil {
				return fmt.Errorf("decode %s result: %w", method, err)
			}
		}
		return nil
	}
}

func (s *appServerSession) Close() {
	if s.stdin != nil {
		_ = s.stdin.Close()
	}
	if s.cmd != nil && s.cmd.Process != nil {
		_ = s.cmd.Process.Kill()
		_ = s.cmd.Wait()
	}
}

func (c *CLIClient) buildEnv() []string {
	env := os.Environ()
	if c.CodexHome != "" {
		env = append(env, "CODEX_HOME="+c.CodexHome)
	}
	return env
}

package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/cwade12c/codex-autoresume/internal/codex"
	"github.com/cwade12c/codex-autoresume/internal/config"
	"github.com/cwade12c/codex-autoresume/internal/rollout"
	"github.com/cwade12c/codex-autoresume/internal/state"
)

const ServerVersion = "0.1.0"

// Server implements a stdio JSON-RPC 2.0 MCP server for codex-autoresume.
type Server struct {
	ConfigPath string
	Store      *state.Store
	Client     codex.Client
	EnvLookup  func(string) string
	// Retry settings for Tier 3 rollout flush lag.
	CorrelateAttempts int
	CorrelateDelay    time.Duration
	CorrelateMaxAge   time.Duration
}

func NewServer(configPath string, store *state.Store, client codex.Client) *Server {
	return &Server{
		ConfigPath:        configPath,
		Store:             store,
		Client:            client,
		EnvLookup:         os.Getenv,
		CorrelateAttempts: 3,
		CorrelateDelay:    75 * time.Millisecond,
		CorrelateMaxAge:   20 * time.Second,
	}
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolCallParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
	Meta      map[string]any  `json:"_meta,omitempty"`
}

type toolResult struct {
	Content []contentBlock `json:"content"`
	IsError bool           `json:"isError,omitempty"`
}

type contentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// Serve runs the stdio JSON-RPC 2.0 loop until EOF or context cancellation.
func (s *Server) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	reader := bufio.NewReaderSize(in, 64*1024)
	enc := json.NewEncoder(out)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := strings.TrimSpace(string(line))
			if trimmed != "" {
				resp := s.HandleMessage(ctx, []byte(trimmed))
				if resp != nil {
					if werr := enc.Encode(resp); werr != nil {
						return werr
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// HandleMessage processes a single JSON-RPC 2.0 message and returns a response (nil for notifications).
func (s *Server) HandleMessage(ctx context.Context, raw []byte) *rpcResponse {
	var req rpcRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &rpcError{Code: -32700, Message: "parse error: " + err.Error()},
		}
	}

	isNotification := len(req.ID) == 0 || string(req.ID) == "null"

	switch req.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &params)
		proto := params.ProtocolVersion
		if proto == "" {
			proto = "2025-03-26"
		}
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": proto,
				"capabilities": map[string]any{
					"tools": map[string]any{},
				},
				"serverInfo": map[string]any{
					"name":    "codex-autoresume",
					"version": ServerVersion,
				},
			},
		}

	case "notifications/initialized", "initialized", "notifications/cancelled":
		return nil

	case "ping":
		if isNotification {
			return nil
		}
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{},
		}

	case "tools/list":
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"tools": toolDefinitions(),
			},
		}

	case "tools/call":
		var params toolCallParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return &rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid params: " + err.Error()},
			}
		}
		res := s.handleToolCall(ctx, params)
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  res,
		}

	default:
		if isNotification {
			return nil
		}
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)},
		}
	}
}

func toolDefinitions() []map[string]any {
	return []map[string]any{
		{
			"name":        "auto_resume_arm",
			"description": "Arm (or re-arm) a Codex thread to automatically continue when the 5-hour usage limit resets, resetting its resume counter to 0 and clearing any needs_attention state. If thread_id is omitted, resolves the current thread via metadata or in-flight rollout correlation (pass a unique correlation_hint when omitting thread_id for reliable correlation).",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"thread_id": map[string]any{
						"type":        "string",
						"description": "Optional Codex session/thread UUID. Validated against $CODEX_HOME/sessions.",
					},
					"message": map[string]any{
						"type":        "string",
						"description": "Optional custom continuation message for this thread (normal chats only; paused Goals always use /goal resume).",
					},
					"correlation_hint": map[string]any{
						"type":        "string",
						"description": "Optional unique short token (e.g. random 8-char tag) to uniquely correlate this in-flight tool call to the current thread rollout when thread_id is not explicitly provided.",
					},
				},
			},
		},
		{
			"name":        "auto_resume_disarm",
			"description": "Disarm auto-resume on a Codex thread (or all threads if all=true), cancelling any pending resume wait and preventing auto-all from triggering on this thread.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"thread_id": map[string]any{
						"type":        "string",
						"description": "Optional Codex session/thread UUID to disarm.",
					},
					"all": map[string]any{
						"type":        "boolean",
						"description": "If true, disarm all currently armed or waiting threads.",
					},
					"correlation_hint": map[string]any{
						"type":        "string",
						"description": "Optional unique short token for in-flight rollout correlation when thread_id is omitted.",
					},
				},
			},
		},
		{
			"name":        "auto_resume_status",
			"description": "Show current codex-autoresume mode, live 5-hour and weekly quota usage & reset times, sleep-inhibit state, armed/waiting/needs_attention threads, and recent events.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"thread_id": map[string]any{
						"type":        "string",
						"description": "Optional Codex session/thread UUID to highlight in status output.",
					},
				},
			},
		},
		{
			"name":        "auto_resume_set_mode",
			"description": "Switch codex-autoresume trigger mode between 'opt-in' (only explicitly armed threads) and 'auto-all' (all active desktop user threads unless disarmed).",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"mode"},
				"properties": map[string]any{
					"mode": map[string]any{
						"type":        "string",
						"enum":        []string{config.ModeOptIn, config.ModeAutoAll},
						"description": "Trigger mode: 'opt-in' or 'auto-all'.",
					},
				},
			},
		},
		{
			"name":        "auto_resume_check",
			"description": "Immediately check live Codex quota for an early/unscheduled reset and signal the daemon to resume any waiting threads whose included quota is now available.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
	}
}

func (s *Server) handleToolCall(ctx context.Context, params toolCallParams) toolResult {
	cfg, err := config.Load(s.ConfigPath)
	if err != nil {
		return errResult(fmt.Sprintf("failed to load config: %v", err))
	}

	switch params.Name {
	case "auto_resume_arm":
		var args struct {
			ThreadID        string `json:"thread_id"`
			Message         string `json:"message"`
			CorrelationHint string `json:"correlation_hint"`
		}
		if len(params.Arguments) > 0 {
			if err := json.Unmarshal(params.Arguments, &args); err != nil {
				return errResult("invalid arguments: " + err.Error())
			}
		}
		tid, rp, source, ambigErr := s.resolveThreadID(cfg.CodexHome, params.Name, args.ThreadID, args.CorrelationHint, args.Message, params.Meta)
		if ambigErr != nil {
			return errResult(ambigErr.Error())
		}
		_, cwd, _ := rollout.ReadSessionMetaQuick(rp)
		titles := rollout.LoadTitles(cfg.CodexHome)
		now := time.Now().UTC()

		_, err := s.Store.Modify(func(st *state.State) error {
			t := st.Threads[tid]
			if t == nil {
				t = &state.ThreadState{ThreadID: tid}
				st.Threads[tid] = t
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
			if strings.TrimSpace(args.Message) != "" {
				t.CustomMessage = strings.TrimSpace(args.Message)
			}
			t.RolloutPath = rp
			if cwd != "" {
				t.CWD = cwd
			}
			if titles[tid] != "" {
				t.Title = titles[tid]
			}
			t.ArmedAt = now
			t.UpdatedAt = now
			t.AttentionReason = ""
			t.LastError = ""
			st.AddEvent(tid, "armed", fmt.Sprintf("armed via MCP (%s); resume counter reset to 0/%d", source, cfg.MaxResumesPerThread))
			return nil
		})
		if err != nil {
			return errResult(fmt.Sprintf("failed to save state: %v", err))
		}
		titlePart := ""
		if titles[tid] != "" {
			titlePart = fmt.Sprintf(" (%s)", titles[tid])
		}
		return okResult(fmt.Sprintf("Armed auto-resume for thread %s%s [resolved via %s].\nMode: %s | Resumes: 0/%d\nIf this thread hits the 5-hour usage limit, codex-autoresume will wait for the reset + %ds buffer, verify included quota, and send a single continuation (or /goal resume for paused Goals).",
			tid, titlePart, source, cfg.Mode, cfg.MaxResumesPerThread, cfg.ResetBufferSeconds))

	case "auto_resume_disarm":
		var args struct {
			ThreadID        string `json:"thread_id"`
			All             bool   `json:"all"`
			CorrelationHint string `json:"correlation_hint"`
		}
		if len(params.Arguments) > 0 {
			if err := json.Unmarshal(params.Arguments, &args); err != nil {
				return errResult("invalid arguments: " + err.Error())
			}
		}
		if args.All {
			count := 0
			now := time.Now().UTC()
			_, err := s.Store.Modify(func(st *state.State) error {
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
				st.AddEvent("", "disarmed_all", fmt.Sprintf("disarmed %d thread(s) via MCP", count))
				return nil
			})
			if err != nil {
				return errResult(fmt.Sprintf("failed to save state: %v", err))
			}
			return okResult(fmt.Sprintf("Disarmed %d thread(s).", count))
		}

		tid, rp, source, ambigErr := s.resolveThreadID(cfg.CodexHome, params.Name, args.ThreadID, args.CorrelationHint, "", params.Meta)
		if ambigErr != nil {
			return errResult(ambigErr.Error())
		}
		now := time.Now().UTC()
		_, err := s.Store.Modify(func(st *state.State) error {
			t := st.Threads[tid]
			if t == nil {
				t = &state.ThreadState{ThreadID: tid, RolloutPath: rp}
				st.Threads[tid] = t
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
			st.AddEvent(tid, "disarmed", fmt.Sprintf("disarmed via MCP (%s)", source))
			return nil
		})
		if err != nil {
			return errResult(fmt.Sprintf("failed to save state: %v", err))
		}
		return okResult(fmt.Sprintf("Disarmed auto-resume for thread %s [resolved via %s]. Any pending resume wait is cancelled, and auto-all will skip this thread.", tid, source))

	case "auto_resume_set_mode":
		var args struct {
			Mode string `json:"mode"`
		}
		if len(params.Arguments) > 0 {
			if err := json.Unmarshal(params.Arguments, &args); err != nil {
				return errResult("invalid arguments: " + err.Error())
			}
		}
		if args.Mode != config.ModeOptIn && args.Mode != config.ModeAutoAll {
			return errResult(fmt.Sprintf("invalid mode %q: must be %q or %q", args.Mode, config.ModeOptIn, config.ModeAutoAll))
		}
		cfg.Mode = args.Mode
		if err := config.Save(s.ConfigPath, cfg); err != nil {
			return errResult(fmt.Sprintf("failed to save config: %v", err))
		}
		_, _ = s.Store.Modify(func(st *state.State) error {
			st.AddEvent("", "mode_changed", fmt.Sprintf("mode set to %s via MCP", args.Mode))
			return nil
		})
		return okResult(fmt.Sprintf("Updated codex-autoresume mode to %q (saved to %s).", cfg.Mode, s.ConfigPath))

	case "auto_resume_status":
		var args struct {
			ThreadID string `json:"thread_id"`
		}
		if len(params.Arguments) > 0 {
			_ = json.Unmarshal(params.Arguments, &args)
		}
		return okResult(s.formatStatus(ctx, cfg, strings.TrimSpace(args.ThreadID)))

	case "auto_resume_check":
		return s.handleCheck(ctx)

	default:
		return errResult(fmt.Sprintf("unknown tool: %s", params.Name))
	}
}

func (s *Server) handleCheck(ctx context.Context) toolResult {
	var waiting int
	now := time.Now().UTC()
	_, err := s.Store.Modify(func(st *state.State) error {
		waiting = st.AnyWaitingCount()
		if waiting > 0 {
			st.CheckRequestedAt = now.UnixNano()
			st.AddEvent("", "check_requested", "early-reset check requested via MCP")
		}
		return nil
	})
	if err != nil {
		return errResult(fmt.Sprintf("failed to signal daemon: %v", err))
	}

	var b strings.Builder
	if s.Client != nil {
		qCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
		rl, rlErr := s.Client.ReadRateLimits(qCtx)
		cancel()
		if rlErr != nil {
			fmt.Fprintf(&b, "Live quota check failed: %v\n", rlErr)
		} else {
			v := codex.EvaluateForResume(rl)
			bucket := rl.EffectiveBucket()
			pct := -1
			if bucket.Primary != nil {
				pct = bucket.Primary.UsedPercent
			}
			fmt.Fprintf(&b, "Live quota: 5h=%d%%, canResumeNow=%t (%s)\n", pct, v.CanResumeNow, v.Reason)
		}
	}
	if waiting == 0 {
		b.WriteString("No threads are currently in waiting_for_reset.")
	} else {
		fmt.Fprintf(&b, "Signaled codex-autoresume daemon to immediately check %d waiting thread(s) for early reset.", waiting)
	}
	return okResult(b.String())
}

// resolveThreadID implements the tiered fail-closed resolution strategy:
// 1. Explicit thread_id (validated in $CODEX_HOME/sessions)
// 2. Per-call MCP _meta or CODEX_THREAD_ID env var (validated in $CODEX_HOME/sessions)
// 3. Exact in-flight rollout correlation (strictly 1 match; 0 or >1 fails closed with candidates)
func (s *Server) resolveThreadID(codexHome, toolName, explicitID, correlationHint, messageArg string, meta map[string]any) (string, string, string, error) {
	// Tier 1: Explicit thread_id.
	if tid := strings.ToLower(strings.TrimSpace(explicitID)); tid != "" {
		rp, err := rollout.FindRolloutByThreadID(codexHome, tid)
		if err != nil {
			return "", "", "", s.ambiguousError(codexHome, fmt.Sprintf("thread_id %q was not found in %s/sessions", tid, codexHome))
		}
		return tid, rp, "explicit thread_id", nil
	}

	// Tier 2: MCP _meta or CODEX_THREAD_ID env var.
	if metaID := extractMetaThreadID(meta); metaID != "" {
		if rp, err := rollout.FindRolloutByThreadID(codexHome, metaID); err == nil {
			return metaID, rp, "MCP _meta", nil
		}
	}
	if s.EnvLookup != nil {
		if envID := strings.ToLower(strings.TrimSpace(s.EnvLookup("CODEX_THREAD_ID"))); envID != "" {
			if rp, err := rollout.FindRolloutByThreadID(codexHome, envID); err == nil {
				return envID, rp, "CODEX_THREAD_ID env", nil
			}
		}
	}

	// Tier 3: Correlate against recently modified rollouts for the exact in-flight MCP tool call.
	attempts := s.CorrelateAttempts
	if attempts < 1 {
		attempts = 1
	}
	var lastMatches []rollout.ThreadSummary
	for i := 0; i < attempts; i++ {
		matches, err := rollout.FindInFlightMCPCall(codexHome, toolName, correlationHint, messageArg, s.CorrelateMaxAge)
		if err == nil {
			lastMatches = matches
			if len(matches) == 1 {
				return matches[0].ThreadID, matches[0].RolloutPath, "in-flight rollout correlation", nil
			}
			if len(matches) > 1 {
				break
			}
		}
		if i+1 < attempts && s.CorrelateDelay > 0 {
			time.Sleep(s.CorrelateDelay)
		}
	}

	if len(lastMatches) > 1 {
		return "", "", "", s.ambiguousMatchesError(lastMatches, fmt.Sprintf("ambiguous thread correlation: %d active rollouts matched %s", len(lastMatches), toolName))
	}
	return "", "", "", s.ambiguousError(codexHome, fmt.Sprintf("could not uniquely identify the current thread (no in-flight %s call found in recent rollouts)", toolName))
}

func extractMetaThreadID(meta map[string]any) string {
	if len(meta) == 0 {
		return ""
	}
	for _, k := range []string{"threadId", "thread_id", "sessionId", "session_id", "codex/threadId", "openai/threadId"} {
		if v, ok := meta[k]; ok {
			if str, ok := v.(string); ok {
				str = strings.ToLower(strings.TrimSpace(str))
				if rollout.IsValidUUID(str) {
					return str
				}
			}
		}
	}
	return ""
}

func (s *Server) ambiguousError(codexHome, reason string) error {
	recent, _ := rollout.ListRecentThreads(codexHome, 5, 0)
	return s.ambiguousMatchesError(recent, reason)
}

func (s *Server) ambiguousMatchesError(cands []rollout.ThreadSummary, reason string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "FAIL-CLOSED: %s.\n", reason)
	b.WriteString("Please retry with an explicit thread_id (or confirm with the user which thread to target).\n")
	if len(cands) > 0 {
		b.WriteString("\nRecent candidate threads:\n")
		for _, c := range cands {
			title := c.Title
			if title == "" {
				title = "(untitled)"
			}
			cwd := c.CWD
			if cwd == "" {
				cwd = "(unknown cwd)"
			}
			fmt.Fprintf(&b, "- %s | title=%q | cwd=%s | updated=%s\n",
				c.ThreadID, title, cwd, c.ModTime.Local().Format("2006-01-02 15:04:05"))
		}
	}
	return errors.New(b.String())
}

func (s *Server) formatStatus(ctx context.Context, cfg config.Config, filterTID string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Mode: %s\n", cfg.Mode)

	st, err := s.Store.Load()
	if err != nil {
		fmt.Fprintf(&b, "State error: %v\n", err)
		return b.String()
	}

	if st.SleepInhibited {
		since := ""
		if st.InhibitSince != nil {
			since = " since " + st.InhibitSince.Local().Format("15:04:05")
		}
		fmt.Fprintf(&b, "Sleep inhibition: ACTIVE%s\n", since)
	} else {
		b.WriteString("Sleep inhibition: inactive\n")
	}

	if s.Client != nil {
		qCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
		rl, rlErr := s.Client.ReadRateLimits(qCtx)
		cancel()
		if rlErr != nil {
			fmt.Fprintf(&b, "Live quota: unavailable (%v)\n", rlErr)
		} else {
			bucket := rl.EffectiveBucket()
			allowedStr := "unknown"
			if rl.OrdinaryUsageAllowed != nil {
				allowedStr = fmt.Sprintf("%t", *rl.OrdinaryUsageAllowed)
			}
			fmt.Fprintf(&b, "Live quota: ordinaryUsageAllowed=%s", allowedStr)
			if bucket.Primary != nil {
				resetStr := ""
				if bucket.Primary.ResetsAt != nil {
					resetStr = " resets " + time.Unix(*bucket.Primary.ResetsAt, 0).Local().Format("3:04 PM")
				}
				fmt.Fprintf(&b, " | 5h=%d%%%s", bucket.Primary.UsedPercent, resetStr)
			}
			if bucket.Secondary != nil {
				resetStr := ""
				if bucket.Secondary.ResetsAt != nil {
					resetStr = " resets " + time.Unix(*bucket.Secondary.ResetsAt, 0).Local().Format("Mon Jan 2 3:04 PM")
				}
				fmt.Fprintf(&b, " | weekly=%d%%%s", bucket.Secondary.UsedPercent, resetStr)
			}
			b.WriteString("\n")
		}
	}

	threads := st.SortedThreads()
	active := make([]*state.ThreadState, 0)
	for _, t := range threads {
		if filterTID != "" && !strings.EqualFold(t.ThreadID, filterTID) {
			continue
		}
		if filterTID == "" && t.Status == state.StatusDisarmed {
			continue
		}
		active = append(active, t)
	}
	fmt.Fprintf(&b, "\nTracked threads (%d):\n", len(active))
	if len(active) == 0 {
		b.WriteString("  (none)\n")
	}
	for _, t := range active {
		title := t.Title
		if title == "" {
			title = t.CWD
		}
		line := fmt.Sprintf("- %s [%s] resumes=%d/%d", t.ThreadID, t.Status, t.ResumeCount, cfg.MaxResumesPerThread)
		if t.IsPausedGoal {
			line += " (Goal)"
		}
		if (t.Status == state.StatusWaitingForReset || t.Status == state.StatusWaitingForWeeklyReset) && t.ScheduledResumeAt > 0 {
			line += fmt.Sprintf(" scheduled=%s", time.Unix(t.ScheduledResumeAt, 0).Local().Format("Mon Jan 2 3:04:05 PM"))
		}
		if t.AttentionReason != "" {
			line += fmt.Sprintf(" reason=%q", t.AttentionReason)
		}
		if title != "" {
			line += fmt.Sprintf(" (%s)", title)
		}
		b.WriteString(line + "\n")
	}

	if len(st.RecentEvents) > 0 {
		start := 0
		if len(st.RecentEvents) > 8 {
			start = len(st.RecentEvents) - 8
		}
		b.WriteString("\nRecent events:\n")
		for _, ev := range st.RecentEvents[start:] {
			tid := ev.ThreadID
			if len(tid) > 8 {
				tid = tid[:8]
			}
			fmt.Fprintf(&b, "- %s [%s] %s %s\n", ev.Time.Local().Format("15:04:05"), ev.Kind, tid, ev.Detail)
		}
	}
	return b.String()
}

func okResult(text string) toolResult {
	return toolResult{
		Content: []contentBlock{{Type: "text", Text: text}},
	}
}

func errResult(text string) toolResult {
	return toolResult{
		Content: []contentBlock{{Type: "text", Text: text}},
		IsError: true,
	}
}

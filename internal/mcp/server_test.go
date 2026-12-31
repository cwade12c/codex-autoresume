package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cwade12c/codex-autoresume/internal/codex"
	"github.com/cwade12c/codex-autoresume/internal/config"
	"github.com/cwade12c/codex-autoresume/internal/state"
)

type stubClient struct {
	rl *codex.RateLimitsResponse
}

func (s *stubClient) Probe(ctx context.Context) (*codex.InitializeResult, *codex.RateLimitsResponse, error) {
	return &codex.InitializeResult{CodexHome: "/tmp"}, s.rl, nil
}
func (s *stubClient) ReadRateLimits(ctx context.Context) (*codex.RateLimitsResponse, error) {
	return s.rl, nil
}
func (s *stubClient) GetThreadGoal(ctx context.Context, threadID string) (*codex.ThreadGoal, error) {
	return nil, nil
}
func (s *stubClient) QueueResume(ctx context.Context, threadID, message string) (codex.QueueResult, error) {
	return codex.QueueResult{ExitCode: 0}, nil
}

func writeTestRollout(t *testing.T, codexHome, tid, cwd string, extraLines ...string) string {
	t.Helper()
	dir := filepath.Join(codexHome, "sessions", "2026", "12", "27")
	_ = os.MkdirAll(dir, 0o755)
	p := filepath.Join(dir, "rollout-2026-12-27T21-00-00-"+tid+".jsonl")
	lines := []string{
		`{"timestamp":"2026-12-27T21:00:00Z","type":"session_meta","payload":{"id":"` + tid + `","cwd":"` + cwd + `","thread_source":"user"}}`,
		`{"timestamp":"2026-12-27T21:00:01Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}`,
	}
	lines = append(lines, extraLines...)
	if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("write rollout: %v", err)
	}
	return p
}

func TestMCPProtocolAndThreadResolution(t *testing.T) {
	root := t.TempDir()
	codexHome := filepath.Join(root, ".codex")
	cfgPath := filepath.Join(root, "config.toml")
	statePath := filepath.Join(root, "state.json")

	cfg := config.Default()
	cfg.CodexHome = codexHome
	cfg.CodexBin = "/bin/true"
	if err := config.Save(cfgPath, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}

	tid1 := "01a2b8f5-01c4-7d00-b64b-ae46f59d3b01"
	tid2 := "01a2b8f5-01c4-7d00-b64b-ae46f59d3b02"

	writeTestRollout(t, codexHome, tid1, "/tmp/project-one",
		`{"timestamp":"2026-12-27T21:00:02Z","type":"response_item","payload":{"type":"function_call","name":"mcp__codex_auto_resume__auto_resume_arm","call_id":"c1","arguments":"{\"correlation_hint\":\"tok-111\"}"}}`,
	)
	writeTestRollout(t, codexHome, tid2, "/tmp/project-two",
		`{"timestamp":"2026-12-27T21:00:02Z","type":"response_item","payload":{"type":"function_call","name":"mcp__codex_auto_resume__auto_resume_arm","call_id":"c2","arguments":"{\"correlation_hint\":\"tok-222\"}"}}`,
	)
	// Add session_index titles
	_ = os.WriteFile(filepath.Join(codexHome, "session_index.jsonl"), []byte(
		`{"id":"`+tid1+`","thread_name":"Project One"}`+"\n"+
			`{"id":"`+tid2+`","thread_name":"Project Two"}`+"\n",
	), 0o644)

	allowed := true
	srv := NewServer(cfgPath, state.NewStore(statePath), &stubClient{
		rl: &codex.RateLimitsResponse{
			OrdinaryUsageAllowed: &allowed,
			RateLimits: codex.RateLimitSnapshot{
				Primary:   &codex.RateLimitWindow{UsedPercent: 35},
				Secondary: &codex.RateLimitWindow{UsedPercent: 12},
			},
		},
	})
	srv.EnvLookup = func(string) string { return "" }
	srv.CorrelateAttempts = 1
	srv.CorrelateDelay = 0
	srv.CorrelateMaxAge = time.Minute

	ctx := context.Background()

	// 1. initialize & tools/list over stdio Serve
	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"test","version":"1.0"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
	}, "\n") + "\n"
	var out bytes.Buffer
	if err := srv.Serve(ctx, strings.NewReader(input), &out); err != nil {
		t.Fatalf("Serve failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 responses (no response for notification), got %d:\n%s", len(lines), out.String())
	}
	if !strings.Contains(lines[1], "auto_resume_arm") || !strings.Contains(lines[1], "auto_resume_set_mode") {
		t.Fatalf("tools/list missing expected tools: %s", lines[1])
	}

	// 2. Ambiguous arm (both threads have in-flight call, no hint) -> MUST fail closed with candidates!
	ambigReq := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"auto_resume_arm","arguments":{}}}`
	resp := srv.HandleMessage(ctx, []byte(ambigReq))
	tr := resp.Result.(toolResult)
	if !tr.IsError {
		t.Fatalf("expected ambiguous correlation to fail closed with IsError=true, got: %+v", tr)
	}
	if !strings.Contains(tr.Content[0].Text, tid1) || !strings.Contains(tr.Content[0].Text, tid2) {
		t.Fatalf("expected both candidate thread IDs in fail-closed response: %s", tr.Content[0].Text)
	}

	// 3. Unique correlation via correlation_hint -> succeeds!
	hintReq := `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"auto_resume_arm","arguments":{"correlation_hint":"tok-222"}}}`
	resp = srv.HandleMessage(ctx, []byte(hintReq))
	tr = resp.Result.(toolResult)
	if tr.IsError || !strings.Contains(tr.Content[0].Text, tid2) {
		t.Fatalf("expected correlation_hint to arm %s, got: %+v", tid2, tr)
	}

	// 4. Tier 2 _meta resolution -> succeeds!
	metaReq := `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"auto_resume_arm","arguments":{},"_meta":{"threadId":"` + tid1 + `"}}}`
	resp = srv.HandleMessage(ctx, []byte(metaReq))
	tr = resp.Result.(toolResult)
	if tr.IsError || !strings.Contains(tr.Content[0].Text, tid1) {
		t.Fatalf("expected _meta to arm %s, got: %+v", tid1, tr)
	}

	// 5. auto_resume_set_mode -> updates config.toml!
	modeReq := `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"auto_resume_set_mode","arguments":{"mode":"auto-all"}}}`
	resp = srv.HandleMessage(ctx, []byte(modeReq))
	tr = resp.Result.(toolResult)
	if tr.IsError {
		t.Fatalf("set_mode failed: %+v", tr)
	}
	reloadedCfg, _ := config.Load(cfgPath)
	if reloadedCfg.Mode != config.ModeAutoAll {
		t.Fatalf("expected mode auto-all persisted, got %q", reloadedCfg.Mode)
	}

	// 6. auto_resume_status shows both armed threads and live quota.
	statusReq := `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"auto_resume_status","arguments":{}}}`
	resp = srv.HandleMessage(ctx, []byte(statusReq))
	tr = resp.Result.(toolResult)
	if tr.IsError || !strings.Contains(tr.Content[0].Text, "5h=35%") || !strings.Contains(tr.Content[0].Text, tid1) {
		t.Fatalf("unexpected status output: %+v", tr)
	}

	// 7. auto_resume_disarm explicit thread_id -> disarms tid1.
	disarmReq, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      8,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "auto_resume_disarm",
			"arguments": map[string]any{"thread_id": tid1},
		},
	})
	resp = srv.HandleMessage(ctx, disarmReq)
	tr = resp.Result.(toolResult)
	if tr.IsError {
		t.Fatalf("disarm failed: %+v", tr)
	}
	st, _ := state.NewStore(statePath).Load()
	if st.Threads[tid1].Status != state.StatusDisarmed || !st.Threads[tid1].ExplicitDisarm {
		t.Fatalf("expected %s disarmed, got %+v", tid1, st.Threads[tid1])
	}

	// 8. auto_resume_check signals CheckRequestedAt when a thread is waiting.
	_, _ = state.NewStore(statePath).Modify(func(st *state.State) error {
		st.Threads[tid2].Status = state.StatusWaitingForReset
		return nil
	})
	checkReq := `{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"auto_resume_check","arguments":{}}}`
	resp = srv.HandleMessage(ctx, []byte(checkReq))
	tr = resp.Result.(toolResult)
	if tr.IsError || !strings.Contains(tr.Content[0].Text, "Signaled") {
		t.Fatalf("unexpected auto_resume_check result: %+v", tr)
	}
	st2, _ := state.NewStore(statePath).Load()
	if st2.CheckRequestedAt == 0 {
		t.Fatalf("expected CheckRequestedAt to be set by auto_resume_check")
	}

	// 9. Re-arming via MCP resets resume_count to 0 and clears needs_attention.
	_, _ = state.NewStore(statePath).Modify(func(st *state.State) error {
		st.Threads[tid2].Status = state.StatusNeedsAttention
		st.Threads[tid2].ResumeCount = 6
		st.Threads[tid2].AttentionReason = "max_resumes_per_thread (6) reached"
		return nil
	})
	rearmReq, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      10,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "auto_resume_arm",
			"arguments": map[string]any{"thread_id": tid2},
		},
	})
	resp = srv.HandleMessage(ctx, rearmReq)
	tr = resp.Result.(toolResult)
	if tr.IsError {
		t.Fatalf("re-arm failed: %+v", tr)
	}
	st3, _ := state.NewStore(statePath).Load()
	if st3.Threads[tid2].Status != state.StatusArmed || st3.Threads[tid2].ResumeCount != 0 || st3.Threads[tid2].AttentionReason != "" {
		t.Fatalf("expected re-arm to reset count to 0 and clear attention, got %+v", st3.Threads[tid2])
	}
}

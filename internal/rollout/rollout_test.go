package rollout

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeRollout(t *testing.T, dir, name string, lines []string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	content := strings.Join(lines, "\n") + "\n"
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write rollout: %v", err)
	}
	return p
}

func TestClassifyRolloutOutcomes(t *testing.T) {
	dir := t.TempDir()
	metaLine := `{"timestamp":"2026-12-27T19:23:14.250Z","type":"session_meta","payload":{"id":"01a2b8f5-01c4-7d00-b64b-ae46f59d3a0b","session_id":"01a2b8f5-01c4-7d00-b64b-ae46f59d3a0b","cwd":"/tmp/proj","originator":"Codex Desktop","thread_source":"user","source":"vscode"}}`
	startLine := `{"timestamp":"2026-12-27T19:23:15.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}`

	t.Run("5h usage limit with trailing premium null token_count", func(t *testing.T) {
		p := writeRollout(t, dir, "5h.jsonl", []string{
			metaLine,
			startLine,
			`{"timestamp":"2026-12-27T19:45:46.537Z","type":"event_msg","payload":{"type":"token_count","rate_limits":{"limit_id":"codex","primary":{"used_percent":100.0,"window_minutes":300,"resets_at":1798401663},"secondary":{"used_percent":40.0,"window_minutes":10080,"resets_at":1798943245},"plan_type":"plus"}}}`,
			`{"timestamp":"2026-12-27T19:45:47.021Z","type":"event_msg","payload":{"type":"token_count","rate_limits":{"limit_id":"premium","primary":null,"secondary":null,"plan_type":"plus"}}}`,
			`{"timestamp":"2026-12-27T19:45:47.026Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","last_agent_message":null,"completed_at":1798400747,"error":{"message":"You’ve hit your usage limit. Try again at 12:01 PM.","codex_error_info":"usage_limit_exceeded"}}}`,
		})
		a, err := AnalyzeFile(p)
		if err != nil {
			t.Fatalf("AnalyzeFile: %v", err)
		}
		if a.Outcome != OutcomeUsageLimit5h {
			t.Fatalf("got outcome %q, want %q", a.Outcome, OutcomeUsageLimit5h)
		}
		if a.RolloutResetsAt != 1798401663 {
			t.Fatalf("got RolloutResetsAt=%d, want 1798401663 (premium event must not clobber codex)", a.RolloutResetsAt)
		}
		if a.LimitEventKey == "" {
			t.Fatalf("expected non-empty LimitEventKey")
		}
		if a.IsSubagent {
			t.Fatalf("expected IsSubagent=false")
		}
	})

	t.Run("weekly usage limit fails closed", func(t *testing.T) {
		p := writeRollout(t, dir, "weekly.jsonl", []string{
			metaLine,
			startLine,
			`{"timestamp":"2026-12-27T19:45:46.537Z","type":"event_msg","payload":{"type":"token_count","rate_limits":{"limit_id":"codex","primary":{"used_percent":100.0,"window_minutes":300,"resets_at":1798401663},"secondary":{"used_percent":100.0,"window_minutes":10080,"resets_at":1798943245},"plan_type":"plus"}}}`,
			`{"timestamp":"2026-12-27T19:45:47.026Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","completed_at":1798400747,"error":{"message":"You’ve hit your usage limit.","codex_error_info":"usage_limit_exceeded"}}}`,
		})
		a, err := AnalyzeFile(p)
		if err != nil {
			t.Fatalf("AnalyzeFile: %v", err)
		}
		if a.Outcome != OutcomeUsageLimitWeekly {
			t.Fatalf("got outcome %q, want %q", a.Outcome, OutcomeUsageLimitWeekly)
		}
	})

	t.Run("paused goal on usage limit", func(t *testing.T) {
		p := writeRollout(t, dir, "goal.jsonl", []string{
			metaLine,
			startLine,
			`{"timestamp":"2026-12-27T19:45:45.000Z","type":"event_msg","payload":{"type":"thread_goal_updated","goal":{"status":"usageLimited"}}}`,
			`{"timestamp":"2026-12-27T19:45:46.537Z","type":"event_msg","payload":{"type":"token_count","rate_limits":{"limit_id":"codex","primary":{"used_percent":100.0,"window_minutes":300,"resets_at":1798401663},"secondary":{"used_percent":20.0,"window_minutes":10080,"resets_at":1798943245}}}}`,
			`{"timestamp":"2026-12-27T19:45:47.026Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","completed_at":1798400747,"error":{"message":"You’ve hit your usage limit.","codex_error_info":"usage_limit_exceeded"}}}`,
		})
		a, err := AnalyzeFile(p)
		if err != nil {
			t.Fatalf("AnalyzeFile: %v", err)
		}
		if a.Outcome != OutcomeUsageLimit5h || !a.GoalPausedOnUsageLimit {
			t.Fatalf("got outcome=%q goal=%t, want 5h+goal", a.Outcome, a.GoalPausedOnUsageLimit)
		}
	})

	t.Run("normal finish", func(t *testing.T) {
		p := writeRollout(t, dir, "normal.jsonl", []string{
			metaLine,
			startLine,
			`{"timestamp":"2026-12-27T19:45:47.026Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","last_agent_message":"All done!","error":null}}`,
		})
		a, err := AnalyzeFile(p)
		if err != nil {
			t.Fatalf("AnalyzeFile: %v", err)
		}
		if a.Outcome != OutcomeCompletedNormal {
			t.Fatalf("got outcome %q, want %q", a.Outcome, OutcomeCompletedNormal)
		}
	})

	t.Run("manual interrupt", func(t *testing.T) {
		p := writeRollout(t, dir, "interrupt.jsonl", []string{
			metaLine,
			startLine,
			`{"timestamp":"2026-12-27T19:45:47.026Z","type":"event_msg","payload":{"type":"turn_aborted","turn_id":"turn-1","reason":"interrupted"}}`,
		})
		a, err := AnalyzeFile(p)
		if err != nil {
			t.Fatalf("AnalyzeFile: %v", err)
		}
		if a.Outcome != OutcomeUserInterrupted {
			t.Fatalf("got outcome %q, want %q", a.Outcome, OutcomeUserInterrupted)
		}
	})

	t.Run("approval / user-input prompt wait", func(t *testing.T) {
		p := writeRollout(t, dir, "approval.jsonl", []string{
			metaLine,
			startLine,
			`{"timestamp":"2026-12-27T19:45:00.000Z","type":"response_item","payload":{"type":"function_call","name":"request_user_input_async","call_id":"call_1","arguments":"{\"questions\":[]}"}}`,
		})
		a, err := AnalyzeFile(p)
		if err != nil {
			t.Fatalf("AnalyzeFile: %v", err)
		}
		if a.Outcome != OutcomeWaitingUserInput {
			t.Fatalf("got outcome %q, want %q", a.Outcome, OutcomeWaitingUserInput)
		}
	})

	t.Run("newer manual turn supersedes pending usage limit", func(t *testing.T) {
		p := writeRollout(t, dir, "superseded.jsonl", []string{
			metaLine,
			startLine,
			`{"timestamp":"2026-12-27T19:45:46.537Z","type":"event_msg","payload":{"type":"token_count","rate_limits":{"limit_id":"codex","primary":{"used_percent":100.0,"window_minutes":300,"resets_at":1798401663},"secondary":{"used_percent":20.0,"window_minutes":10080,"resets_at":1798943245}}}}`,
			`{"timestamp":"2026-12-27T19:45:47.026Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","completed_at":1798400747,"error":{"message":"You’ve hit your usage limit.","codex_error_info":"usage_limit_exceeded"}}}`,
			`{"timestamp":"2026-12-27T19:50:00.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-2"}}`,
			`{"timestamp":"2026-12-27T19:50:00.100Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"turn-2","item":{"type":"UserMessage","id":"u2"}}}`,
		})
		a, err := AnalyzeFile(p)
		if err != nil {
			t.Fatalf("AnalyzeFile: %v", err)
		}
		if a.Outcome != OutcomeInProgress {
			t.Fatalf("got outcome %q, want %q", a.Outcome, OutcomeInProgress)
		}
		if a.LimitEventKey != "" {
			t.Fatalf("expected LimitEventKey cleared by newer turn, got %q", a.LimitEventKey)
		}
	})

	t.Run("guardian subagent detected", func(t *testing.T) {
		p := writeRollout(t, dir, "subagent.jsonl", []string{
			`{"timestamp":"2026-12-27T19:23:14.250Z","type":"session_meta","payload":{"id":"01a2bb32-ec15-7d42-a8e9-22cae5080b08","parent_thread_id":"01a2b8f5-01c4-7d00-b64b-ae46f59d3a0b","thread_source":"guardian_review","source":{"subagent":{"other":"guardian"}}}}`,
		})
		a, err := AnalyzeFile(p)
		if err != nil {
			t.Fatalf("AnalyzeFile: %v", err)
		}
		if !a.IsSubagent {
			t.Fatalf("expected IsSubagent=true for guardian_review thread")
		}
	})
}

func TestFindInFlightMCPCall(t *testing.T) {
	codexHome := t.TempDir()
	sessDir := filepath.Join(codexHome, "sessions", "2026", "12", "27")

	tid1 := "01a2b8f5-01c4-7d00-b64b-ae46f59d3a01"
	tid2 := "01a2b8f5-01c4-7d00-b64b-ae46f59d3a02"

	writeRollout(t, sessDir, "rollout-2026-12-27T20-00-00-"+tid1+".jsonl", []string{
		`{"timestamp":"2026-12-27T20:00:00Z","type":"session_meta","payload":{"id":"` + tid1 + `","cwd":"/tmp/a","thread_source":"user"}}`,
		`{"timestamp":"2026-12-27T20:00:01Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}`,
		`{"timestamp":"2026-12-27T20:00:02Z","type":"response_item","payload":{"type":"function_call","name":"mcp__codex_auto_resume__auto_resume_arm","call_id":"call_a","arguments":"{\"correlation_hint\":\"hint-alpha\"}"}}`,
	})
	writeRollout(t, sessDir, "rollout-2026-12-27T20-00-00-"+tid2+".jsonl", []string{
		`{"timestamp":"2026-12-27T20:00:00Z","type":"session_meta","payload":{"id":"` + tid2 + `","cwd":"/tmp/b","thread_source":"user"}}`,
		`{"timestamp":"2026-12-27T20:00:01Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t2"}}`,
		`{"timestamp":"2026-12-27T20:00:02Z","type":"response_item","payload":{"type":"function_call","name":"mcp__codex_auto_resume__auto_resume_arm","call_id":"call_b","arguments":"{\"correlation_hint\":\"hint-beta\"}"}}`,
	})

	// Without hint -> ambiguous (2 matches).
	matches, err := FindInFlightMCPCall(codexHome, "auto_resume_arm", "", "", time.Minute)
	if err != nil {
		t.Fatalf("FindInFlightMCPCall: %v", err)
	}
	if len(matches) != 2 {
		t.Fatalf("expected 2 ambiguous matches without hint, got %d", len(matches))
	}

	// With correlation_hint -> strictly 1 match.
	matches, err = FindInFlightMCPCall(codexHome, "auto_resume_arm", "hint-beta", "", time.Minute)
	if err != nil {
		t.Fatalf("FindInFlightMCPCall with hint: %v", err)
	}
	if len(matches) != 1 || matches[0].ThreadID != tid2 {
		t.Fatalf("expected single match %s, got %+v", tid2, matches)
	}
}

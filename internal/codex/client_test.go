package codex

import "testing"

func boolPtr(b bool) *bool    { return &b }
func int64Ptr(v int64) *int64 { return &v }
func strPtr(s string) *string { return &s }

func TestEvaluateForWaitAndResume(t *testing.T) {
	reset := int64Ptr(1798441209)

	t.Run("5h wait allowed when weekly below 100", func(t *testing.T) {
		resp := &RateLimitsResponse{
			OrdinaryUsageAllowed: boolPtr(false),
			RateLimits: RateLimitSnapshot{
				Primary:   &RateLimitWindow{UsedPercent: 100, ResetsAt: reset},
				Secondary: &RateLimitWindow{UsedPercent: 45, ResetsAt: int64Ptr(1799028009)},
				PlanType:  strPtr("plus"),
			},
		}
		v := EvaluateForWait(resp, 0, 0)
		if !v.CanWaitFor5h || v.Blocked || v.ResetsAt != *reset {
			t.Fatalf("unexpected wait verdict: %+v", v)
		}
	})

	t.Run("weekly exhausted waits for weekly reset without blocking wait, blocks immediate resume", func(t *testing.T) {
		weeklyReset := int64(1799028009)
		resp := &RateLimitsResponse{
			OrdinaryUsageAllowed: boolPtr(false),
			RateLimits: RateLimitSnapshot{
				Primary:   &RateLimitWindow{UsedPercent: 100, ResetsAt: reset},
				Secondary: &RateLimitWindow{UsedPercent: 100, ResetsAt: int64Ptr(weeklyReset)},
				PlanType:  strPtr("plus"),
			},
		}
		if v := EvaluateForWait(resp, 0, 0); !v.CanWaitForWeekly || v.CanWaitFor5h || v.Blocked || v.ResetsAt != weeklyReset {
			t.Fatalf("expected CanWaitForWeekly with weeklyReset=%d, got %+v", weeklyReset, v)
		}
		if v := EvaluateForResume(resp); !v.Blocked || v.CanResumeNow {
			t.Fatalf("expected immediate resume blocked while weekly=100%%: %+v", v)
		}
		if v := EvaluateForEarlyReset(resp, weeklyReset, true); v.Blocked || v.CanResumeNow {
			t.Fatalf("expected weekly early-reset check to stay waiting (not Blocked) while weekly=100%%: %+v", v)
		}
	})

	t.Run("resume requires explicit ordinaryUsageAllowed true", func(t *testing.T) {
		// null ordinaryUsageAllowed fails closed
		respNull := &RateLimitsResponse{
			OrdinaryUsageAllowed: nil,
			RateLimits: RateLimitSnapshot{
				Primary:   &RateLimitWindow{UsedPercent: 0, ResetsAt: reset},
				Secondary: &RateLimitWindow{UsedPercent: 10},
				PlanType:  strPtr("plus"),
			},
		}
		if v := EvaluateForResume(respNull); v.CanResumeNow {
			t.Fatalf("expected fail-closed when ordinaryUsageAllowed is null: %+v", v)
		}

		// paid credits available while ordinaryUsageAllowed=false fails closed
		respCredits := &RateLimitsResponse{
			OrdinaryUsageAllowed: boolPtr(false),
			RateLimits: RateLimitSnapshot{
				Primary:   &RateLimitWindow{UsedPercent: 100, ResetsAt: reset},
				Secondary: &RateLimitWindow{UsedPercent: 10},
				Credits:   &CreditsSnapshot{HasCredits: true, Unlimited: false, Balance: strPtr("15.00")},
				PlanType:  strPtr("plus"),
			},
		}
		if v := EvaluateForResume(respCredits); v.CanResumeNow {
			t.Fatalf("must not resume into paid credits: %+v", v)
		}

		// ordinaryUsageAllowed=true and primary < 100 -> allowed
		respOK := &RateLimitsResponse{
			OrdinaryUsageAllowed: boolPtr(true),
			RateLimits: RateLimitSnapshot{
				Primary:   &RateLimitWindow{UsedPercent: 0, ResetsAt: reset},
				Secondary: &RateLimitWindow{UsedPercent: 10},
				PlanType:  strPtr("plus"),
			},
		}
		if v := EvaluateForResume(respOK); !v.CanResumeNow || v.Blocked {
			t.Fatalf("expected CanResumeNow=true: %+v", v)
		}
	})

	t.Run("detect queue warning on exit 0", func(t *testing.T) {
		if !DetectQueueWarning("", "Warning: failed to resume thread on local daemon") {
			t.Fatalf("expected DetectQueueWarning=true")
		}
		if !DetectQueueWarning("Queued message ...", "Warning: message was queued, but could not resume thread 01a2: start a local daemon or specify a server with --remote") {
			t.Fatalf("expected DetectQueueWarning=true for exact codex queue --resume warning")
		}
		if DetectQueueWarning("Queued message for thread 01a2...", "") {
			t.Fatalf("expected DetectQueueWarning=false on clean output")
		}
	})

	t.Run("early reset evaluation and window shortening", func(t *testing.T) {
		origReset := int64(1798441209)

		// Early reset to 0% with ordinaryUsageAllowed=true -> resume now
		respReset := &RateLimitsResponse{
			OrdinaryUsageAllowed: boolPtr(true),
			RateLimits: RateLimitSnapshot{
				Primary:   &RateLimitWindow{UsedPercent: 0, ResetsAt: int64Ptr(origReset + 18000)},
				Secondary: &RateLimitWindow{UsedPercent: 0},
				PlanType:  strPtr("plus"),
			},
		}
		if v := EvaluateForEarlyReset(respReset, origReset, false); !v.CanResumeNow || v.Blocked {
			t.Fatalf("expected early reset allowed: %+v", v)
		}
		if v := EvaluateForEarlyReset(respReset, origReset, true); !v.CanResumeNow || v.Blocked {
			t.Fatalf("expected early weekly reset allowed when weekly=0%%: %+v", v)
		}

		// High usage (98%) in same reset window -> fail closed (avoid stale read)
		respStale := &RateLimitsResponse{
			OrdinaryUsageAllowed: boolPtr(true),
			RateLimits: RateLimitSnapshot{
				Primary:   &RateLimitWindow{UsedPercent: 98, ResetsAt: int64Ptr(origReset)},
				Secondary: &RateLimitWindow{UsedPercent: 10},
				PlanType:  strPtr("plus"),
			},
		}
		if v := EvaluateForEarlyReset(respStale, origReset, false); v.CanResumeNow {
			t.Fatalf("expected fail-closed on 98%% same window: %+v", v)
		}

		// Shortened reset window detected
		shorter := origReset - 3600
		respShorter := &RateLimitsResponse{
			OrdinaryUsageAllowed: boolPtr(false),
			RateLimits: RateLimitSnapshot{
				Primary:   &RateLimitWindow{UsedPercent: 100, ResetsAt: int64Ptr(shorter)},
				Secondary: &RateLimitWindow{UsedPercent: 10},
				PlanType:  strPtr("plus"),
			},
		}
		if got := EarlierResetAt(respShorter, origReset, false); got != shorter {
			t.Fatalf("expected EarlierResetAt=%d, got %d", shorter, got)
		}
	})
}

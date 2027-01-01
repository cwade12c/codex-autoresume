package rollout

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

type Outcome string

const (
	OutcomeUnknown          Outcome = "unknown"
	OutcomeInProgress       Outcome = "in_progress"
	OutcomeCompletedNormal  Outcome = "completed_normal"
	OutcomeUserInterrupted  Outcome = "user_interrupted"
	OutcomeWaitingUserInput Outcome = "waiting_user_input"
	OutcomeUsageLimit5h     Outcome = "usage_limit_5h"
	OutcomeUsageLimitWeekly Outcome = "usage_limit_weekly"
	OutcomeFailedOther      Outcome = "failed_other"
)

// RateLimitWindow mirrors the snake_case window inside rollout `token_count` events.
type RateLimitWindow struct {
	UsedPercent   float64 `json:"used_percent"`
	WindowMinutes int64   `json:"window_minutes"`
	ResetsAt      int64   `json:"resets_at"`
}

// CreditsSnapshot mirrors the snake_case credits object in rollout `token_count` events.
type CreditsSnapshot struct {
	HasCredits bool   `json:"has_credits"`
	Unlimited  bool   `json:"unlimited"`
	Balance    string `json:"balance"`
}

// RolloutRateLimits mirrors payload.rate_limits inside rollout `token_count` events.
type RolloutRateLimits struct {
	LimitID              string           `json:"limit_id"`
	LimitName            string           `json:"limit_name"`
	Primary              *RateLimitWindow `json:"primary"`
	Secondary            *RateLimitWindow `json:"secondary"`
	Credits              *CreditsSnapshot `json:"credits"`
	SpendControlReached  *bool            `json:"spend_control_reached"`
	PlanType             string           `json:"plan_type"`
	RateLimitReachedType string           `json:"rate_limit_reached_type"`
}

// Analysis summarizes the fail-closed state of a rollout JSONL file.
type Analysis struct {
	ThreadID               string
	SessionID              string
	CWD                    string
	Originator             string
	ThreadSource           string
	ParentThreadID         string
	IsSubagent             bool
	RolloutPath            string
	FileSize               int64
	ModTime                time.Time

	Outcome                Outcome
	TurnSeq                int
	UserMessageCount       int
	LastTurnID             string
	LastTurnStartOffset    int64
	LastTerminalOffset     int64
	LastTerminalTime       time.Time
	LastUserMessageOffset  int64
	LastUserMessageTime    time.Time

	LimitEventKey            string
	LimitMessage             string
	LimitErrorCode           string
	RolloutResetsAt          int64
	RolloutSecondaryResetsAt int64
	LatestRateLimits         *RolloutRateLimits
	GoalPausedOnUsageLimit bool
	AbortReason            string
	SawAutoResumeToolCall  bool
}

// ThreadSummary describes a discovered thread for candidate disambiguation and CLI status.
type ThreadSummary struct {
	ThreadID    string    `json:"thread_id"`
	Title       string    `json:"title,omitempty"`
	CWD         string    `json:"cwd,omitempty"`
	RolloutPath string    `json:"rollout_path"`
	ModTime     time.Time `json:"mod_time"`
	IsSubagent  bool      `json:"is_subagent,omitempty"`
}

var uuidRegexp = regexp.MustCompile(`([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})`)

// ExtractUUIDFromPath extracts the last UUID appearing in a rollout filename.
func ExtractUUIDFromPath(path string) string {
	base := filepath.Base(path)
	matches := uuidRegexp.FindAllString(base, -1)
	if len(matches) == 0 {
		return ""
	}
	return strings.ToLower(matches[len(matches)-1])
}

// IsValidUUID checks if s is a standard 36-char UUID.
func IsValidUUID(s string) bool {
	s = strings.TrimSpace(s)
	return len(s) == 36 && uuidRegexp.MatchString(s)
}

type envelope struct {
	Timestamp string          `json:"timestamp"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
}

type sessionMetaPayload struct {
	ID             string          `json:"id"`
	SessionID      string          `json:"session_id"`
	CWD            string          `json:"cwd"`
	Originator     string          `json:"originator"`
	ThreadSource   string          `json:"thread_source"`
	ParentThreadID string          `json:"parent_thread_id"`
	Source         json.RawMessage `json:"source"`
}

type genericPayload struct {
	Type string `json:"type"`
}

type taskStartedPayload struct {
	Type            string `json:"type"`
	TurnID          string `json:"turn_id"`
	TurnAttribution *struct {
		TurnID      string `json:"turn_id"`
		RootTurnID  string `json:"root_turn_id"`
		TurnTrigger string `json:"turn_trigger"`
	} `json:"turn_attribution"`
}

type taskCompletePayload struct {
	Type             string `json:"type"`
	TurnID           string `json:"turn_id"`
	RootTurnID       string `json:"root_turn_id"`
	LastAgentMessage string `json:"last_agent_message"`
	CompletedAt      int64  `json:"completed_at"`
	Error            *struct {
		Message        string `json:"message"`
		CodexErrorInfo string `json:"codex_error_info"`
	} `json:"error"`
}

type turnAbortedPayload struct {
	Type   string `json:"type"`
	TurnID string `json:"turn_id"`
	Reason string `json:"reason"`
}

type tokenCountPayload struct {
	Type       string             `json:"type"`
	RateLimits *RolloutRateLimits `json:"rate_limits"`
}

type itemCompletedPayload struct {
	Type   string `json:"type"`
	TurnID string `json:"turn_id"`
	Item   struct {
		Type   string `json:"type"`
		ID     string `json:"id"`
		Server string `json:"server"`
		Tool   string `json:"tool"`
	} `json:"item"`
}

type responseMessagePayload struct {
	Type string `json:"type"`
	Role string `json:"role"`
}

type functionCallPayload struct {
	Type      string `json:"type"`
	Name      string `json:"name"`
	CallID    string `json:"call_id"`
	Arguments string `json:"arguments"`
	Input     string `json:"input"`
}

type functionCallOutputPayload struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
}

type goalEventPayload struct {
	Type   string `json:"type"`
	Status string `json:"status"`
	Goal   *struct {
		Status string `json:"status"`
	} `json:"goal"`
}

// AnalyzeFile streams a rollout JSONL file and classifies its latest turn state fail-closed.
func AnalyzeFile(path string) (*Analysis, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	a := &Analysis{
		ThreadID:    ExtractUUIDFromPath(path),
		RolloutPath: path,
		FileSize:    info.Size(),
		ModTime:     info.ModTime().UTC(),
		Outcome:     OutcomeUnknown,
	}

	reader := bufio.NewReaderSize(f, 64*1024)
	var offset int64
	pendingUserInputCalls := make(map[string]bool)

	for {
		line, readErr := reader.ReadBytes('\n')
		lineLen := int64(len(line))
		if lineLen == 0 && readErr != nil {
			if readErr == io.EOF {
				break
			}
			return nil, fmt.Errorf("read %s: %w", path, readErr)
		}
		lineStart := offset
		offset += lineLen

		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			if readErr == io.EOF {
				break
			}
			continue
		}

		// Skip massive base64 media payloads unless they contain control events.
		if len(trimmed) > 512*1024 &&
			!bytes.Contains(trimmed, []byte(`"session_meta"`)) &&
			!bytes.Contains(trimmed, []byte(`"task_complete"`)) &&
			!bytes.Contains(trimmed, []byte(`"task_started"`)) &&
			!bytes.Contains(trimmed, []byte(`"turn_aborted"`)) &&
			!bytes.Contains(trimmed, []byte(`"token_count"`)) &&
			!bytes.Contains(trimmed, []byte(`"auto_resume_"`)) {
			if readErr == io.EOF {
				break
			}
			continue
		}

		var env envelope
		if err := json.Unmarshal(trimmed, &env); err != nil {
			// Incomplete trailing line while Codex is mid-write: fail closed cleanly.
			if readErr == io.EOF {
				break
			}
			continue
		}
		ts, _ := time.Parse(time.RFC3339Nano, env.Timestamp)

		switch env.Type {
		case "session_meta":
			var meta sessionMetaPayload
			if json.Unmarshal(env.Payload, &meta) == nil {
				if meta.ID != "" {
					a.ThreadID = strings.ToLower(meta.ID)
				} else if meta.SessionID != "" && a.ThreadID == "" {
					a.ThreadID = strings.ToLower(meta.SessionID)
				}
				if meta.SessionID != "" {
					a.SessionID = strings.ToLower(meta.SessionID)
				}
				if meta.CWD != "" {
					a.CWD = meta.CWD
				}
				if meta.Originator != "" {
					a.Originator = meta.Originator
				}
				if meta.ThreadSource != "" {
					a.ThreadSource = meta.ThreadSource
				}
				if meta.ParentThreadID != "" {
					a.ParentThreadID = strings.ToLower(meta.ParentThreadID)
				}
				a.IsSubagent = detectSubagent(meta)
			}

		case "response_item":
			var gp genericPayload
			if json.Unmarshal(env.Payload, &gp) != nil {
				break
			}
			switch gp.Type {
			case "message":
				var msg responseMessagePayload
				if json.Unmarshal(env.Payload, &msg) == nil && msg.Role == "user" {
					a.UserMessageCount++
					a.LastUserMessageOffset = lineStart
					if !ts.IsZero() {
						a.LastUserMessageTime = ts
					}
					// If a user message arrives after a terminal state without task_started yet,
					// supersede the previous terminal state.
					if lineStart > a.LastTerminalOffset && a.Outcome != OutcomeInProgress {
						a.Outcome = OutcomeInProgress
					}
				}
			case "function_call", "custom_tool_call":
				var fc functionCallPayload
				if json.Unmarshal(env.Payload, &fc) == nil {
					lowName := strings.ToLower(fc.Name)
					if isUserInputOrApprovalTool(lowName) {
						id := fc.CallID
						if id == "" {
							id = fmt.Sprintf("offset:%d", lineStart)
						}
						pendingUserInputCalls[id] = true
						a.Outcome = OutcomeWaitingUserInput
					}
					if strings.Contains(lowName, "auto_resume_") {
						a.SawAutoResumeToolCall = true
					}
				}
			case "function_call_output", "custom_tool_call_output":
				var fco functionCallOutputPayload
				if json.Unmarshal(env.Payload, &fco) == nil && fco.CallID != "" {
					delete(pendingUserInputCalls, fco.CallID)
					if a.Outcome == OutcomeWaitingUserInput && len(pendingUserInputCalls) == 0 {
						a.Outcome = OutcomeInProgress
					}
				}
			}

		case "event_msg":
			var gp genericPayload
			if json.Unmarshal(env.Payload, &gp) != nil {
				break
			}
			lowType := strings.ToLower(gp.Type)

			switch gp.Type {
			case "task_started":
				var st taskStartedPayload
				_ = json.Unmarshal(env.Payload, &st)
				a.TurnSeq++
				a.LastTurnStartOffset = lineStart
				if st.TurnID != "" {
					a.LastTurnID = st.TurnID
				} else if st.TurnAttribution != nil && st.TurnAttribution.TurnID != "" {
					a.LastTurnID = st.TurnAttribution.TurnID
				}
				a.Outcome = OutcomeInProgress
				a.LimitEventKey = ""
				a.LimitMessage = ""
				a.LimitErrorCode = ""
				a.AbortReason = ""
				a.GoalPausedOnUsageLimit = false
				a.SawAutoResumeToolCall = false
				clear(pendingUserInputCalls)

			case "token_count":
				var tc tokenCountPayload
				if json.Unmarshal(env.Payload, &tc) == nil && tc.RateLimits != nil {
					rl := tc.RateLimits
					// Do not let a null-window "premium" record overwrite the "codex" quota window.
					if rl.LimitID == "codex" || (rl.LimitID != "premium" && (rl.Primary != nil || rl.Secondary != nil)) {
						a.LatestRateLimits = rl
						if rl.Primary != nil && rl.Primary.ResetsAt > 0 {
							a.RolloutResetsAt = rl.Primary.ResetsAt
						}
						if rl.Secondary != nil && rl.Secondary.ResetsAt > 0 {
							a.RolloutSecondaryResetsAt = rl.Secondary.ResetsAt
						}
					}
				}

			case "item_completed":
				var ic itemCompletedPayload
				if json.Unmarshal(env.Payload, &ic) == nil {
					switch ic.Item.Type {
					case "UserMessage":
						a.UserMessageCount++
						a.LastUserMessageOffset = lineStart
						if !ts.IsZero() {
							a.LastUserMessageTime = ts
						}
					case "McpToolCall":
						if strings.Contains(strings.ToLower(ic.Item.Tool), "auto_resume_") {
							a.SawAutoResumeToolCall = true
						}
					}
				}

			case "turn_aborted", "turn_cancelled":
				var ta turnAbortedPayload
				_ = json.Unmarshal(env.Payload, &ta)
				a.Outcome = OutcomeUserInterrupted
				a.AbortReason = ta.Reason
				if a.AbortReason == "" {
					a.AbortReason = "interrupted"
				}
				a.LastTerminalOffset = lineStart
				a.LastTerminalTime = ts
				a.LimitEventKey = ""
				clear(pendingUserInputCalls)

			case "task_complete", "turn_complete":
				var tc taskCompletePayload
				_ = json.Unmarshal(env.Payload, &tc)
				a.LastTerminalOffset = lineStart
				a.LastTerminalTime = ts
				if tc.TurnID != "" {
					a.LastTurnID = tc.TurnID
				}
				if tc.Error == nil {
					if len(pendingUserInputCalls) > 0 {
						a.Outcome = OutcomeWaitingUserInput
					} else {
						a.Outcome = OutcomeCompletedNormal
					}
					a.LimitEventKey = ""
					a.LimitMessage = ""
					a.LimitErrorCode = ""
					break
				}
				a.LimitMessage = tc.Error.Message
				a.LimitErrorCode = tc.Error.CodexErrorInfo
				if len(pendingUserInputCalls) > 0 {
					a.Outcome = OutcomeWaitingUserInput
					break
				}
				if isUsageLimitError(tc.Error.CodexErrorInfo, tc.Error.Message) {
					a.LimitEventKey = buildLimitEventKey(tc.TurnID, tc.CompletedAt, lineStart, tc.Error.Message)
					if isWeeklyLimit(a.LatestRateLimits, tc.Error.Message) {
						a.Outcome = OutcomeUsageLimitWeekly
					} else {
						a.Outcome = OutcomeUsageLimit5h
					}
				} else {
					a.Outcome = OutcomeFailedOther
					a.LimitEventKey = ""
				}

			default:
				if strings.Contains(lowType, "approval") || strings.Contains(lowType, "elicitation") || strings.Contains(lowType, "request_user_input") {
					a.Outcome = OutcomeWaitingUserInput
					pendingUserInputCalls[fmt.Sprintf("evt:%d", lineStart)] = true
				}
				if strings.Contains(lowType, "goal") {
					var ge goalEventPayload
					if json.Unmarshal(env.Payload, &ge) == nil {
						st := ge.Status
						if st == "" && ge.Goal != nil {
							st = ge.Goal.Status
						}
						stLow := strings.ToLower(st)
						if stLow == "usage_limited" || stLow == "usagelimited" {
							a.GoalPausedOnUsageLimit = true
						}
					}
				}
			}
		}

		if readErr == io.EOF {
			break
		}
	}

	return a, nil
}

func detectSubagent(meta sessionMetaPayload) bool {
	if meta.ParentThreadID != "" {
		return true
	}
	if meta.ThreadSource != "" && meta.ThreadSource != "user" {
		return true
	}
	if len(meta.Source) > 0 {
		trimmed := bytes.TrimSpace(meta.Source)
		if len(trimmed) > 0 && trimmed[0] == '{' && bytes.Contains(bytes.ToLower(trimmed), []byte("subagent")) {
			return true
		}
	}
	return false
}

func isUserInputOrApprovalTool(lowName string) bool {
	switch lowName {
	case "request_user_input", "request_user_input_async", "ask_user_question", "ask_user", "request_approval":
		return true
	}
	return strings.Contains(lowName, "request_user_input") || strings.Contains(lowName, "elicitation")
}

func isUsageLimitError(code, msg string) bool {
	lowCode := strings.ToLower(strings.TrimSpace(code))
	if lowCode == "usage_limit_exceeded" || lowCode == "usagelimitexceeded" {
		return true
	}
	// Fail closed on any explicit non-usage-limit error code (e.g. spend limit, budget, sandbox, etc.).
	if lowCode != "" {
		return false
	}
	lowMsg := strings.ToLower(msg)
	return strings.Contains(lowMsg, "hit your usage limit") ||
		strings.Contains(lowMsg, "usage limit reached") ||
		strings.Contains(lowMsg, "5-hour usage limit")
}

func isWeeklyLimit(rl *RolloutRateLimits, msg string) bool {
	lowMsg := strings.ToLower(msg)
	if strings.Contains(lowMsg, "weekly") || strings.Contains(lowMsg, "7-day") {
		return true
	}
	if rl != nil {
		if rl.Secondary != nil && rl.Secondary.UsedPercent >= 100 {
			return true
		}
		if rl.SpendControlReached != nil && *rl.SpendControlReached {
			return true
		}
		if strings.Contains(strings.ToLower(rl.RateLimitReachedType), "credits_depleted") {
			return true
		}
	}
	return false
}

func buildLimitEventKey(turnID string, completedAt int64, offset int64, msg string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%d|%s", turnID, completedAt, offset, msg)))
	if turnID == "" {
		turnID = "turn"
	}
	return fmt.Sprintf("%s:%d:%s", turnID, completedAt, hex.EncodeToString(sum[:6]))
}

// FindRolloutByThreadID locates the rollout JSONL file for threadID under $CODEX_HOME/sessions.
func FindRolloutByThreadID(codexHome, threadID string) (string, error) {
	threadID = strings.ToLower(strings.TrimSpace(threadID))
	if threadID == "" {
		return "", fmt.Errorf("empty thread_id")
	}
	sessionsDir := filepath.Join(codexHome, "sessions")
	var found string
	var foundMod time.Time
	err := filepath.WalkDir(sessionsDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if !strings.HasPrefix(name, "rollout-") || !strings.HasSuffix(name, ".jsonl") {
			return nil
		}
		if strings.Contains(strings.ToLower(name), threadID) {
			if info, statErr := d.Info(); statErr == nil {
				if found == "" || info.ModTime().After(foundMod) {
					found = path
					foundMod = info.ModTime()
				}
			}
		}
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		return "", err
	}
	if found == "" {
		return "", os.ErrNotExist
	}
	return found, nil
}

// LoadTitles reads ~/.codex/session_index.jsonl and returns thread_id -> latest thread_name.
func LoadTitles(codexHome string) map[string]string {
	titles := make(map[string]string)
	f, err := os.Open(filepath.Join(codexHome, "session_index.jsonl"))
	if err != nil {
		return titles
	}
	defer f.Close()

	type idxRow struct {
		ID         string `json:"id"`
		ThreadName string `json:"thread_name"`
	}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		var r idxRow
		if json.Unmarshal(sc.Bytes(), &r) == nil && r.ID != "" && r.ThreadName != "" {
			titles[strings.ToLower(r.ID)] = r.ThreadName
		}
	}
	return titles
}

// ReadSessionMetaQuick reads only the beginning of a rollout file to extract session_meta quickly.
func ReadSessionMetaQuick(path string) (threadID, cwd string, isSubagent bool) {
	threadID = ExtractUUIDFromPath(path)
	f, err := os.Open(path)
	if err != nil {
		return threadID, "", false
	}
	defer f.Close()

	r := bufio.NewReaderSize(f, 32*1024)
	for i := 0; i < 10; i++ {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			var env envelope
			if json.Unmarshal(bytes.TrimSpace(line), &env) == nil && env.Type == "session_meta" {
				var meta sessionMetaPayload
				if json.Unmarshal(env.Payload, &meta) == nil {
					if meta.ID != "" {
						threadID = strings.ToLower(meta.ID)
					}
					return threadID, meta.CWD, detectSubagent(meta)
				}
			}
		}
		if err != nil {
			break
		}
	}
	return threadID, "", false
}

// ListRecentThreads returns the most recently modified non-subagent threads under $CODEX_HOME/sessions.
func ListRecentThreads(codexHome string, limit int, maxAge time.Duration) ([]ThreadSummary, error) {
	sessionsDir := filepath.Join(codexHome, "sessions")
	cutoff := time.Time{}
	if maxAge > 0 {
		cutoff = time.Now().Add(-maxAge)
	}
	type rawFile struct {
		path    string
		modTime time.Time
	}
	var files []rawFile
	err := filepath.WalkDir(sessionsDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if !strings.HasPrefix(name, "rollout-") || !strings.HasSuffix(name, ".jsonl") {
			return nil
		}
		info, statErr := d.Info()
		if statErr != nil {
			return nil
		}
		if !cutoff.IsZero() && info.ModTime().Before(cutoff) {
			return nil
		}
		files = append(files, rawFile{path: path, modTime: info.ModTime().UTC()})
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	sort.Slice(files, func(i, j int) bool {
		return files[i].modTime.After(files[j].modTime)
	})

	titles := LoadTitles(codexHome)
	out := make([]ThreadSummary, 0, min(limit, len(files)))
	for _, rf := range files {
		tid, cwd, isSub := ReadSessionMetaQuick(rf.path)
		if isSub || tid == "" {
			continue
		}
		out = append(out, ThreadSummary{
			ThreadID:    tid,
			Title:       titles[tid],
			CWD:         cwd,
			RolloutPath: rf.path,
			ModTime:     rf.modTime,
			IsSubagent:  false,
		})
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

// FindInFlightMCPCall scans recently modified non-subagent rollouts for an exact in-flight
// MCP tool call matching toolName (and optional correlationHint / messageArg).
// Returns matched candidates; callers MUST fail closed unless len(matches) == 1.
func FindInFlightMCPCall(codexHome, toolName, correlationHint, messageArg string, maxAge time.Duration) ([]ThreadSummary, error) {
	if maxAge <= 0 {
		maxAge = 20 * time.Second
	}
	recent, err := ListRecentThreads(codexHome, 25, maxAge)
	if err != nil {
		return nil, err
	}
	var matches []ThreadSummary
	for _, cand := range recent {
		if rolloutHasInFlightToolCall(cand.RolloutPath, toolName, correlationHint, messageArg) {
			matches = append(matches, cand)
		}
	}
	return matches, nil
}

func rolloutHasInFlightToolCall(path, toolName, correlationHint, messageArg string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()

	// Read at most the last 512KB of the rollout for fast tail correlation.
	const tailWindow = 512 * 1024
	if info, err := f.Stat(); err == nil && info.Size() > tailWindow {
		if _, err := f.Seek(info.Size()-tailWindow, io.SeekStart); err == nil {
			// Discard partial first line after seek.
			r := bufio.NewReaderSize(f, 64*1024)
			_, _ = r.ReadBytes('\n')
			return scanTailForInFlightCall(r, toolName, correlationHint, messageArg)
		}
	}
	return scanTailForInFlightCall(bufio.NewReaderSize(f, 64*1024), toolName, correlationHint, messageArg)
}

func scanTailForInFlightCall(r *bufio.Reader, toolName, correlationHint, messageArg string) bool {
	lowTool := strings.ToLower(strings.TrimSpace(toolName))
	inFlight := make(map[string]string) // call_id -> args/input

	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 && len(line) < 512*1024 {
			trimmed := bytes.TrimSpace(line)
			if bytes.Contains(trimmed, []byte(`"function_call"`)) ||
				bytes.Contains(trimmed, []byte(`"custom_tool_call"`)) ||
				bytes.Contains(trimmed, []byte(`"function_call_output"`)) ||
				bytes.Contains(trimmed, []byte(`"custom_tool_call_output"`)) ||
				bytes.Contains(trimmed, []byte(`"task_complete"`)) ||
				bytes.Contains(trimmed, []byte(`"turn_aborted"`)) {
				var env envelope
				if json.Unmarshal(trimmed, &env) == nil {
					switch env.Type {
					case "response_item":
						var gp genericPayload
						if json.Unmarshal(env.Payload, &gp) == nil {
							switch gp.Type {
							case "function_call", "custom_tool_call":
								var fc functionCallPayload
								if json.Unmarshal(env.Payload, &fc) == nil {
									if matchesToolName(fc.Name, lowTool) {
										args := fc.Arguments
										if args == "" {
											args = fc.Input
										}
										cid := fc.CallID
										if cid == "" {
											cid = fc.Name
										}
										inFlight[cid] = args
									}
								}
							case "function_call_output", "custom_tool_call_output":
								var fco functionCallOutputPayload
								if json.Unmarshal(env.Payload, &fco) == nil && fco.CallID != "" {
									delete(inFlight, fco.CallID)
								}
							}
						}
					case "event_msg":
						var gp genericPayload
						if json.Unmarshal(env.Payload, &gp) == nil {
							if gp.Type == "task_complete" || gp.Type == "turn_complete" || gp.Type == "turn_aborted" {
								clear(inFlight)
							}
						}
					}
				}
			}
		}
		if err != nil {
			break
		}
	}

	if len(inFlight) == 0 {
		return false
	}
	for _, args := range inFlight {
		if correlationHint != "" && !strings.Contains(args, correlationHint) {
			continue
		}
		if messageArg != "" && !strings.Contains(args, messageArg) {
			continue
		}
		return true
	}
	return false
}

func matchesToolName(callName, lowTool string) bool {
	n := strings.ToLower(strings.TrimSpace(callName))
	if n == lowTool {
		return true
	}
	// Matches Codex MCP naming conventions: mcp__codex_auto_resume__auto_resume_arm, codex_auto_resume.auto_resume_arm, etc.
	return strings.HasSuffix(n, "__"+lowTool) || strings.HasSuffix(n, "."+lowTool) || strings.HasSuffix(n, "/"+lowTool)
}

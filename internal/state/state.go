package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

type ThreadStatus string

const (
	StatusArmed                 ThreadStatus = "armed"
	StatusWaitingForReset       ThreadStatus = "waiting_for_reset"
	StatusWaitingForWeeklyReset ThreadStatus = "waiting_for_weekly_reset"
	StatusResuming              ThreadStatus = "resuming"
	StatusNeedsAttention        ThreadStatus = "needs_attention"
	StatusDisarmed              ThreadStatus = "disarmed"
)

const MaxRecentEvents = 50

// ThreadState persists lifecycle, offset/hash deduplication, and resume metadata for one thread.
type ThreadState struct {
	ThreadID                 string       `json:"thread_id"`
	Status                   ThreadStatus `json:"status"`
	ExplicitArm              bool         `json:"explicit_arm"`
	ExplicitDisarm           bool         `json:"explicit_disarm"`
	CustomMessage            string       `json:"custom_message,omitempty"`
	IsPausedGoal             bool         `json:"is_paused_goal,omitempty"`
	RolloutPath              string       `json:"rollout_path,omitempty"`
	CWD                      string       `json:"cwd,omitempty"`
	Title                    string       `json:"title,omitempty"`
	ArmedAt                  time.Time    `json:"armed_at,omitempty"`
	UpdatedAt                time.Time    `json:"updated_at"`
	WaitingSince             time.Time    `json:"waiting_since,omitempty"`
	ResetAt                  int64        `json:"reset_at,omitempty"`
	ScheduledResumeAt        int64        `json:"scheduled_resume_at,omitempty"`
	ResumeCount              int          `json:"resume_count"`
	LastProcessedOffset      int64        `json:"last_processed_offset,omitempty"`
	LastLimitEventKey        string       `json:"last_limit_event_key,omitempty"`
	LastAttemptLimitEventKey string       `json:"last_attempt_limit_event_key,omitempty"`
	LastResumedLimitEventKey string       `json:"last_resumed_limit_event_key,omitempty"`
	LastResumedAt            time.Time    `json:"last_resumed_at,omitempty"`
	LastAttemptAt            time.Time    `json:"last_attempt_at,omitempty"`
	RetryCount               int          `json:"retry_count,omitempty"`
	NextCheckAt              int64        `json:"next_check_at,omitempty"`
	AttentionReason          string       `json:"attention_reason,omitempty"`
	LastError                string       `json:"last_error,omitempty"`
}

// Event records a recent audit/status entry shown by `codex-autoresume status`.
type Event struct {
	Time     time.Time `json:"time"`
	ThreadID string    `json:"thread_id,omitempty"`
	Kind     string    `json:"kind"`
	Detail   string    `json:"detail"`
}

// State is the persisted top-level daemon & MCP state.
type State struct {
	Version          int                     `json:"version"`
	UpdatedAt        time.Time               `json:"updated_at"`
	SleepInhibited   bool                    `json:"sleep_inhibited"`
	InhibitSince     *time.Time              `json:"inhibit_since,omitempty"`
	CheckRequestedAt int64                   `json:"check_requested_at,omitempty"`
	Threads          map[string]*ThreadState `json:"threads"`
	RecentEvents     []Event                 `json:"recent_events"`
}

func New() *State {
	return &State{
		Version:      1,
		UpdatedAt:    time.Now().UTC(),
		Threads:      make(map[string]*ThreadState),
		RecentEvents: make([]Event, 0, MaxRecentEvents),
	}
}

func (s *State) AddEvent(threadID, kind, detail string) {
	s.RecentEvents = append(s.RecentEvents, Event{
		Time:     time.Now().UTC(),
		ThreadID: threadID,
		Kind:     kind,
		Detail:   detail,
	})
	if len(s.RecentEvents) > MaxRecentEvents {
		s.RecentEvents = s.RecentEvents[len(s.RecentEvents)-MaxRecentEvents:]
	}
}

// WaitingCount returns the number of threads currently in waiting_for_reset (5-hour waits).
// Only 5-hour waits hold systemd sleep inhibition; multi-day weekly waits let the machine sleep normally.
func (s *State) WaitingCount() int {
	n := 0
	for _, t := range s.Threads {
		if t.Status == StatusWaitingForReset {
			n++
		}
	}
	return n
}

// AnyWaitingCount returns the number of threads waiting on either a 5-hour or weekly reset.
func (s *State) AnyWaitingCount() int {
	n := 0
	for _, t := range s.Threads {
		if t.Status == StatusWaitingForReset || t.Status == StatusWaitingForWeeklyReset {
			n++
		}
	}
	return n
}

// SortedThreads returns threads sorted by UpdatedAt descending.
func (s *State) SortedThreads() []*ThreadState {
	out := make([]*ThreadState, 0, len(s.Threads))
	for _, t := range s.Threads {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].UpdatedAt.After(out[j].UpdatedAt)
		}
		return out[i].ThreadID < out[j].ThreadID
	})
	return out
}

// DefaultPath returns ~/.local/state/codex-autoresume/state.json (respecting XDG_STATE_HOME).
func DefaultPath() string {
	if xdg := strings.TrimSpace(os.Getenv("XDG_STATE_HOME")); xdg != "" {
		return filepath.Join(xdg, "codex-autoresume", "state.json")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "state.json"
	}
	return filepath.Join(home, ".local", "state", "codex-autoresume", "state.json")
}

// Store manages flock-protected atomic reads and writes of state.json.
type Store struct {
	Path     string
	LockPath string
}

func NewStore(path string) *Store {
	return &Store{
		Path:     path,
		LockPath: filepath.Join(filepath.Dir(path), "state.lock"),
	}
}

// Load acquires a shared flock and reads the current state (returning empty State if missing).
func (st *Store) Load() (*State, error) {
	if err := os.MkdirAll(filepath.Dir(st.Path), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir state dir: %w", err)
	}
	lockFile, err := os.OpenFile(st.LockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open state lock: %w", err)
	}
	defer lockFile.Close()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_SH); err != nil {
		return nil, fmt.Errorf("flock shared: %w", err)
	}
	defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()

	return st.readUnlocked()
}

// Modify acquires an exclusive flock, loads latest state, invokes fn, and atomically persists it.
func (st *Store) Modify(fn func(*State) error) (*State, error) {
	if err := os.MkdirAll(filepath.Dir(st.Path), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir state dir: %w", err)
	}
	lockFile, err := os.OpenFile(st.LockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open state lock: %w", err)
	}
	defer lockFile.Close()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX); err != nil {
		return nil, fmt.Errorf("flock exclusive: %w", err)
	}
	defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()

	cur, err := st.readUnlocked()
	if err != nil {
		return nil, err
	}
	if err := fn(cur); err != nil {
		return nil, err
	}
	cur.UpdatedAt = time.Now().UTC()
	if err := st.writeAtomicUnlocked(cur); err != nil {
		return nil, err
	}
	return cur, nil
}

func (st *Store) readUnlocked() (*State, error) {
	data, err := os.ReadFile(st.Path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return New(), nil
		}
		return nil, fmt.Errorf("read state %s: %w", st.Path, err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return New(), nil
	}
	s := New()
	if err := json.Unmarshal(data, s); err != nil {
		return nil, fmt.Errorf("parse state %s: %w", st.Path, err)
	}
	if s.Threads == nil {
		s.Threads = make(map[string]*ThreadState)
	}
	if s.RecentEvents == nil {
		s.RecentEvents = make([]Event, 0)
	}
	return s, nil
}

func (st *Store) writeAtomicUnlocked(s *State) error {
	dir := filepath.Dir(st.Path)
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}
	data = append(data, '\n')

	tmp, err := os.CreateTemp(dir, ".state-*.json.tmp")
	if err != nil {
		return fmt.Errorf("create temp state: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp state: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("fsync temp state: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp state: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return fmt.Errorf("chmod temp state: %w", err)
	}
	if err := os.Rename(tmpPath, st.Path); err != nil {
		return fmt.Errorf("atomic rename state: %w", err)
	}
	// Best-effort fsync of parent directory for crash durability.
	if df, err := os.Open(dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	cleanup = false
	return nil
}

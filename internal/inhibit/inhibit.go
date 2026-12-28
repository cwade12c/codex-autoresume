package inhibit

import (
	"fmt"
	"io"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// Manager manages an on-demand systemd-inhibit sleep lock.
// Screen locking continues to work undisturbed because only --what=sleep is inhibited.
type Manager interface {
	Acquire(why string) error
	Release() error
	Active() bool
	Since() *time.Time
}

// SystemdInhibitor holds a `systemd-inhibit --what=sleep --mode=block ... cat` child process
// connected via stdin pipe. Closing stdin (or killing the process) releases the lock cleanly,
// and if our daemon ever crashes the kernel closes the pipe so the lock never leaks.
type SystemdInhibitor struct {
	mu      sync.Mutex
	binPath string
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	since   *time.Time
}

func NewSystemdInhibitor() *SystemdInhibitor {
	bin, err := exec.LookPath("systemd-inhibit")
	if err != nil {
		bin = "/usr/bin/systemd-inhibit"
	}
	return &SystemdInhibitor{binPath: bin}
}

func (m *SystemdInhibitor) Acquire(why string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cmd != nil {
		return nil
	}
	if why == "" {
		why = "Waiting for Codex usage limit reset"
	}
	// Running `cat` with an open stdin pipe means the inhibitor stays alive until
	// we close stdin (or our process exits), with zero CPU usage and no sleep loop.
	cmd := exec.Command(
		m.binPath,
		"--what=sleep",
		"--mode=block",
		"--who=codex-autoresume",
		"--why="+why,
		"cat",
	)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("systemd-inhibit stdin pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		return fmt.Errorf("start systemd-inhibit: %w", err)
	}
	now := time.Now().UTC()
	m.cmd = cmd
	m.stdin = stdin
	m.since = &now

	go func(c *exec.Cmd) {
		_ = c.Wait()
		m.mu.Lock()
		if m.cmd == c {
			m.cmd = nil
			m.stdin = nil
			m.since = nil
		}
		m.mu.Unlock()
	}(cmd)

	return nil
}

func (m *SystemdInhibitor) Release() error {
	m.mu.Lock()
	cmd := m.cmd
	stdin := m.stdin
	m.cmd = nil
	m.stdin = nil
	m.since = nil
	m.mu.Unlock()

	if stdin != nil {
		_ = stdin.Close()
	}
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Signal(syscall.SIGTERM)
	}
	return nil
}

func (m *SystemdInhibitor) Active() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cmd != nil
}

func (m *SystemdInhibitor) Since() *time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.since == nil {
		return nil
	}
	t := *m.since
	return &t
}

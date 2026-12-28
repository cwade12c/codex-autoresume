package codex

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// QueueResult captures the exact command result, warning inspection, and Desktop wake handoff
// from `codex queue`.
type QueueResult struct {
	ExitCode      int
	Stdout        string
	Stderr        string
	HasWarning    bool
	WakeAttempted bool
	WakeSucceeded bool
	WakeDetail    string
	Err           error
}

// QueueResume sends a single-shot continuation message to threadID via `codex queue --resume`.
// Because ChatGPT Desktop runs an internal `codex app-server --stdio` instead of the standalone
// `app-server-control.sock` daemon, `codex queue --resume` inserts into `queue_1.sqlite` and
// prints a warning ("start a local daemon or specify a server with --remote"). When that occurs
// and ChatGPT Desktop is running, we immediately dispatch its native silent background deep link
// `codex://threads/wake/<UUID>` so ChatGPT Desktop calls `resumeThread` and drains `queue_1.sqlite`
// immediately without stealing focus or waiting for the user to open the thread.
func (c *CLIClient) QueueResume(ctx context.Context, threadID, message string) (QueueResult, error) {
	args := []string{
		"queue",
		"--thread", threadID,
		"--resume",
		"--message", message,
	}
	cmd := exec.CommandContext(ctx, c.CodexBin, args...)
	cmd.Env = c.buildEnv()

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	exitCode := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			exitCode = ee.ExitCode()
		} else {
			exitCode = -1
		}
	}

	res := QueueResult{
		ExitCode:   exitCode,
		Stdout:     strings.TrimSpace(stdout.String()),
		Stderr:     strings.TrimSpace(stderr.String()),
		HasWarning: DetectQueueWarning(stdout.String(), stderr.String()),
		Err:        err,
	}
	if err != nil {
		return res, fmt.Errorf("codex queue failed (exit %d): %w (stderr: %s)", exitCode, err, res.Stderr)
	}

	// If `codex queue --resume` could not reach a standalone daemon, wake the running
	// ChatGPT Desktop app via its built-in silent `codex://threads/wake/<UUID>` deep link.
	if res.HasWarning && strings.TrimSpace(c.ChatGPTBin) != "" {
		res.WakeAttempted = true
		ok, detail := c.wakeDesktopQueuedThread(ctx, threadID)
		res.WakeSucceeded = ok
		res.WakeDetail = detail
	}

	return res, nil
}

// wakeDesktopQueuedThread invokes `chatgpt codex://threads/wake/<UUID>` when ChatGPT Desktop
// is running so its internal `codex app-server` immediately drains `queue_1.sqlite` for threadID.
func (c *CLIClient) wakeDesktopQueuedThread(ctx context.Context, threadID string) (bool, string) {
	if !ChatGPTDesktopRunning() {
		return false, "ChatGPT Desktop SingletonSocket not active (app does not appear to be running)"
	}

	wakeURL := "codex://threads/wake/" + threadID
	wCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	cmd := exec.CommandContext(wCtx, c.ChatGPTBin, wakeURL)
	cmd.Env = buildDesktopSessionEnv(c.buildEnv())

	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out

	if err := cmd.Run(); err != nil {
		return false, fmt.Sprintf("chatgpt wake %s failed: %v (%s)", wakeURL, err, strings.TrimSpace(out.String()))
	}
	return true, fmt.Sprintf("dispatched %s to running ChatGPT Desktop", wakeURL)
}

// ChatGPTDesktopRunning checks whether ChatGPT Desktop's Chromium SingletonSocket symlink
// points to an existing socket, avoiding accidentally launching a foreground Electron instance
// inside our short-lived wake timeout if the app is closed.
func ChatGPTDesktopRunning() bool {
	home, err := os.UserHomeDir()
	if err != nil {
		return false
	}
	sockLink := filepath.Join(home, ".config", "Codex", "SingletonSocket")
	target, err := os.Readlink(sockLink)
	if err != nil {
		return false
	}
	if !filepath.IsAbs(target) {
		target = filepath.Join(filepath.Dir(sockLink), target)
	}
	info, err := os.Stat(target)
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeSocket != 0
}

// buildDesktopSessionEnv merges live GUI session variables (DISPLAY, WAYLAND_DISPLAY,
// XAUTHORITY, XDG_RUNTIME_DIR, DBUS_SESSION_BUS_ADDRESS) from `systemctl --user show-environment`
// so wake handoffs succeed even if the daemon started at boot via systemd linger before login.
func buildDesktopSessionEnv(base []string) []string {
	envMap := make(map[string]string, len(base))
	for _, kv := range base {
		if k, v, ok := strings.Cut(kv, "="); ok {
			envMap[k] = v
		}
	}

	wantKeys := map[string]bool{
		"DISPLAY":                  true,
		"WAYLAND_DISPLAY":          true,
		"XAUTHORITY":               true,
		"XDG_RUNTIME_DIR":          true,
		"DBUS_SESSION_BUS_ADDRESS": true,
		"XDG_SESSION_TYPE":         true,
		"XDG_CURRENT_DESKTOP":      true,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "systemctl", "--user", "show-environment").Output(); err == nil {
		for _, line := range strings.Split(string(out), "\n") {
			if k, v, ok := strings.Cut(strings.TrimSpace(line), "="); ok && wantKeys[k] && v != "" {
				envMap[k] = v
			}
		}
	}

	uid := os.Getuid()
	if envMap["XDG_RUNTIME_DIR"] == "" {
		envMap["XDG_RUNTIME_DIR"] = fmt.Sprintf("/run/user/%d", uid)
	}
	if envMap["DBUS_SESSION_BUS_ADDRESS"] == "" {
		envMap["DBUS_SESSION_BUS_ADDRESS"] = fmt.Sprintf("unix:path=/run/user/%d/bus", uid)
	}
	if envMap["DISPLAY"] == "" {
		envMap["DISPLAY"] = ":0"
	}
	if envMap["WAYLAND_DISPLAY"] == "" {
		envMap["WAYLAND_DISPLAY"] = "wayland-0"
	}

	out := make([]string, 0, len(envMap))
	for k, v := range envMap {
		out = append(out, k+"="+v)
	}
	return out
}

// DetectQueueWarning inspects stdout/stderr for resume warnings emitted even on exit code 0.
func DetectQueueWarning(stdout, stderr string) bool {
	combined := strings.ToLower(stdout + "\n" + stderr)
	markers := []string{
		"warning:",
		"failed to resume",
		"could not resume",
		"unable to resume",
		"resume failed",
		"failed to connect",
		"no such file or directory",
		"not running",
	}
	for _, m := range markers {
		if strings.Contains(combined, m) {
			return true
		}
	}
	return false
}

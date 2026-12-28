package codex

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
)

// QueueResult captures the exact command result and warning inspection from `codex queue`.
type QueueResult struct {
	ExitCode   int
	Stdout     string
	Stderr     string
	HasWarning bool
	Err        error
}

// QueueResume sends a single-shot continuation message to threadID via `codex queue --resume`.
// Note: `codex queue --resume` can print a warning and still exit 0 when unable to resume on a
// daemon socket; callers MUST inspect HasWarning AND verify rollout turn progression.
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
	return res, nil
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

# codex-autoresume

![codex-autoresume — a dark stone arch over still water framed by golden orbital rings against a midnight-to-dawn sky.](assets/codex-autoresume-banner.webp)

Auto-continue **ChatGPT Desktop** Codex sessions when the 5-hour usage limit resets — while keeping the session live and synced with **phone Remote Control**.

Built in Go (`CGO_ENABLED=0`, zero SQLite/CGO) as a userspace companion for immutable Linux desktops (Bluefin / Fedora Atomic / Universal Blue) and standard Linux `systemd --user` setups.

## Why

When a long overnight Codex run hits the 5-hour usage limit, work stops until someone manually sends a follow-up after the window resets. `codex-autoresume` watches `$CODEX_HOME/sessions`, waits for the reset window, verifies included quota has actually propagated, queues a single continuation, and wakes the running ChatGPT Desktop app silently in the background via `codex://threads/wake/<UUID>` so the turn starts immediately without opening a window, stealing focus, or needing you to tap the thread on your phone.

## How it works

1. **Event-driven watcher**: Watches `$CODEX_HOME/sessions/` recursively with `fsnotify` (automatically tracking newly created `YYYY/MM/DD` directories) plus a 60-second reconciliation sweep.
2. **Fail-closed classification**: Transitions a thread to `waiting_for_reset` (5-hour limit) or `waiting_for_weekly_reset` (weekly limit) *only* when the rollout confirms the latest turn stopped specifically due to an included usage limit (`usage_limit_exceeded`). Never triggers on normal completion, manual interrupts (`turn_aborted`), approval/user-input waits, subagent/guardian threads, spend-control limits, or paid-credit/unknown billing states.
3. **On-demand sleep inhibition**: Holds `systemd-inhibit --what=sleep --mode=block` only while at least one thread is waiting on a **5-hour** reset (`waiting_for_reset`), then releases it immediately so normal idle sleep and screen locking work undisturbed. Multi-day weekly waits (`waiting_for_weekly_reset`) do **not** inhibit sleep, and still check for early/promotional resets whenever the machine is awake.
4. **Reset verification & early-reset detection**: Sleeps until `primary.resetsAt + reset_buffer_seconds`, while also polling `account/rateLimits/read` once every `early_check_interval_seconds` (default 15 minutes, zero polling when idle) so an unscheduled/early OpenAI quota reset resumes promptly without waiting out the full 5 hours. On wake, confirms `ordinaryUsageAllowed == true` and included quota is available (with bounded retry backoff up to ~10 minutes if propagation lags).
5. **Single-shot delivery & desktop wake**: Re-checks the rollout right before sending so any manual message from desktop or phone cancels the pending resume. Persists a single-shot attempt marker atomically (`flock` + `fsync` + rename) before invoking `codex queue --thread <UUID> --resume --message "<msg>"` (sending `/goal resume` for paused Goals via `thread/goal/get`), dispatches ChatGPT Desktop's native silent `codex://threads/wake/<UUID>` handoff, and monitors the rollout for 18 seconds to confirm a new turn actually starts. Ambiguous outcomes never double-send — they transition to `needs_attention`.

## Requirements

- Linux with `systemd --user` and `systemd-inhibit`
- [ChatGPT Desktop](https://chatgpt.com) and `codex` CLI sharing the same `CODEX_HOME` (default `~/.codex`)
- Go 1.24+ (only required to build from source)

## Install

### 1. Build and install the static binary

```bash
git clone https://github.com/cwade12c/codex-autoresume.git
cd codex-autoresume
make install
```

Or directly with Go:

```bash
CGO_ENABLED=0 go install github.com/cwade12c/codex-autoresume/cmd/codex-autoresume@latest
```

Verify environment, `CODEX_HOME`, live `codex app-server` quota reading, and ChatGPT Desktop status:

```bash
codex-autoresume probe
```

### 2. Enable the `systemd --user` daemon

```bash
make install-service
```

Check service health and logs:

```bash
systemctl --user status codex-autoresume.service
journalctl --user -u codex-autoresume.service -f
```

If you want the daemon to start at boot before graphical login:

```bash
loginctl enable-linger "$USER"
```

### 3. Register the MCP server & skill (for phone Remote Control)

Add the stdio MCP server to `~/.codex/config.toml` (replace `/path/to/home` with your `$HOME`):

```toml
[mcp_servers.codex_auto_resume]
command = "/home/you/.local/bin/codex-autoresume"
args = ["mcp"]
```

Install the lightweight skill so ChatGPT Desktop / phone Remote Control invokes the MCP tools directly without shell approval prompts:

```bash
make install-skill
```

Restart ChatGPT Desktop once so it loads the new MCP server and skill.

## Usage

### From ChatGPT Desktop or phone Remote Control

Once the MCP server and skill are loaded, manage auto-resume in plain English from any chat:

- *"Arm auto-resume on this chat"* / *"Re-arm / reset auto-resume counter"* → calls `auto_resume_arm` (also resets `resume_count` to `0` and clears `needs_attention`)
- *"Disarm auto-resume"* / *"Disarm all auto-resume threads"* → calls `auto_resume_disarm`
- *"When will this resume?"* / *"Check auto-resume status"* → calls `auto_resume_status`
- *"My quota reset early, check now"* → calls `auto_resume_check`
- *"Switch auto-resume to auto-all"* (or *"opt-in"*) → calls `auto_resume_set_mode`

Thread IDs are resolved in tiers: explicit `thread_id` → MCP `_meta` / `CODEX_THREAD_ID` → exact in-flight rollout correlation using `correlation_hint` (failing closed with recent candidate threads if ambiguous).

### From the CLI

```bash
codex-autoresume status                              # mode, live 5h/weekly quota, threads, events
codex-autoresume status --json                       # machine-readable JSON status
codex-autoresume check                               # immediately check live quota for an early reset
codex-autoresume probe                               # read-only check of app-server, queue, desktop
codex-autoresume arm --thread <UUID>                 # arm a specific thread
codex-autoresume arm --thread <UUID> --message "..." # arm with custom continue message
codex-autoresume disarm --thread <UUID>              # disarm a thread (also blocks auto-all)
codex-autoresume disarm --all                        # disarm all tracked threads
codex-autoresume config --mode opt-in                # default: only explicitly armed threads
codex-autoresume config --mode auto-all              # watch all active non-subagent desktop threads
codex-autoresume config --early-check-interval 900   # early-reset poll interval in seconds (0 disables)
```

## Configuration

Stored at `~/.config/codex-autoresume/config.toml` (state is stored at `~/.local/state/codex-autoresume/state.json`):

```toml
mode = "opt-in"
codex_bin = "/home/linuxbrew/.linuxbrew/bin/codex"
codex_home = "/home/you/.codex"
chatgpt_bin = "/home/linuxbrew/.linuxbrew/bin/chatgpt"
reset_buffer_seconds = 45
early_check_interval_seconds = 900
continue_message = "Usage limit has reset. Please continue from where you left off."
goal_resume_message = "/goal resume"
max_resumes_per_thread = 6
notify_url = ""
inhibit_sleep = true
disarm_on_clean_complete = true
```

### Optional phone notifications (`ntfy.sh`)

Receive push notifications when a thread pauses at a 5-hour limit, resumes, or enters `needs_attention`:

```bash
codex-autoresume config --notify-url "https://ntfy.sh/<your-private-topic>"
```

## Layout

```text
cmd/codex-autoresume/   CLI entrypoint (daemon, mcp, arm, disarm, status, config, probe)
internal/codex/         codex app-server JSON-RPC client, quota verdicts, queue + desktop wake
internal/config/        TOML config loader/writer and defaults
internal/daemon/        fsnotify watcher, 60s reconciler, fail-closed state machine
internal/inhibit/       on-demand systemd-inhibit sleep lock
internal/mcp/           stdio JSON-RPC 2.0 MCP server and tiered thread-ID resolution
internal/notify/        optional HTTP POST / ntfy.sh notifier
internal/rollout/       streaming JSONL rollout classifier and in-flight MCP correlator
internal/state/         flock-protected atomic JSON state store
skills/auto-resume/     Codex skill for phone-friendly MCP control
contrib/                systemd --user service unit template
```

## Development

```bash
make vet
make test
make build
```

## License

[MIT](LICENSE)

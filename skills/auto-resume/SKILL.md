---
name: auto-resume
description: Control codex-autoresume (arm, disarm, check status/reset time, or switch opt-in/auto-all mode) directly via MCP tools without shell prompts.
---

# Auto-Resume Skill

Use the `codex_auto_resume` MCP server tools whenever the user asks to arm, disarm, inspect, or configure automatic continuation after Codex 5-hour usage limit resets — especially when chatting from ChatGPT Desktop or phone Remote Control.

**NEVER** run shell commands to manage `codex-autoresume` when these MCP tools are available; calling MCP tools avoids shell approval prompts on the user's phone.

## Tool Mapping

- **"arm auto-resume on this chat"** / **"re-arm auto-resume"** / **"reset auto-resume counter"** / **"auto-continue if we hit the limit"**:
  - Call `auto_resume_arm` (this also resets the thread's resume counter to `0` and clears any `needs_attention` pause).
  - If you know the exact current thread UUID, pass `thread_id`.
  - Otherwise, omit `thread_id` and ALWAYS pass a short random `correlation_hint` (for example `"arm-7f3k9p2q"`) so the server can uniquely match this in-flight tool call to the current rollout file.
  - If the user asks for a custom continuation message, pass `message`.

- **"disarm auto-resume"** / **"stop auto-continuing this chat"** / **"disarm all"**:
  - Call `auto_resume_disarm`.
  - Pass `all: true` if the user wants to disarm all threads.
  - Otherwise pass `thread_id` if known, or omit `thread_id` and pass a unique `correlation_hint`.

- **"when will this resume?"** / **"auto-resume status"** / **"check quota / reset time"**:
  - Call `auto_resume_status` (optionally with `thread_id`).

- **"my usage reset early"** / **"check quota now"** / **"resume waiting threads now"**:
  - Call `auto_resume_check`.

- **"switch auto-resume to auto-all"** / **"switch to opt-in"**:
  - Call `auto_resume_set_mode` with `mode: "auto-all"` or `mode: "opt-in"`.

## Handling Ambiguous Thread Correlation

`auto_resume_arm` and `auto_resume_disarm` fail closed if they cannot uniquely match the current thread. If a tool returns a `FAIL-CLOSED` list of recent candidate threads:
1. If one candidate clearly matches the current conversation's working directory and topic, confirm briefly or retry with that explicit `thread_id`.
2. If multiple candidates could match, present the candidate titles/IDs concisely and ask the user which thread they want to target before retrying.

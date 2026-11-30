# Recorded Claude Code protocol fixtures

Stream-json transcripts recorded against **Claude Code 2.1.286** (the two `subagent-*`, the
`replay-compact`, the five `background-{stop,complete,taskstop,fail,stop-next-turn}`, the
`prompt-not-replayed` and the `mcp-status` scenarios against **2.1.287**, the two `forked-skill*`
against **2.1.289**, the three `delegation-background*`, the six sub-agent resume scenarios
`subagent-resume*` and `subagent-message-running` against **2.1.306**, the two `lifecycle-*`
and the twelve `steer-*` against **2.1.332**) by driving a real
`claude -p` child over a stdio pipe, for the mapper tests of
[`specs/claude-code-harness-plan.md`](../../../../specs/claude-code-harness-plan.md) (§11). They
live in `crates/giskard-harness-claude/tests/fixtures/`, where the mapper tests read them.

Each scenario has up to four files:

| File | Content |
| --- | --- |
| `<name>.out.jsonl` | every line the CLI wrote to stdout, in order, one JSON frame per line |
| `<name>.in.jsonl` | every line the recorder wrote to stdin, in order (user messages, control requests, control responses) |
| `<name>.meta.json` | the exact argv, the exit code, how many `result` frames arrived, how many `can_use_tool` asks were answered, and the wall time |
| `<name>.stderr.txt` | stderr, present only when the CLI wrote any |

Every scenario ran with `--model haiku`, `--permission-prompt-tool stdio`, `--setting-sources ""`
(the `forked-skill*` scenarios: `project`, since the CLI loads no project skill without it),
a fresh `--session-id`, a throwaway working directory holding one file `data.txt` whose content is
`the magic number is 4271`, and an environment reduced to `PATH`, `HOME` and the variables that
carry authentication. The `lifecycle-*` and `steer-*` scenarios also set
`ENABLE_CLAUDEAI_MCP_SERVERS=false`, so the recording account's claude.ai connectors appear neither
in a re-emitted `init` nor in what the model reads (a compaction summary would name them), and stamp
every stdin `user` line with a `uuid`, a v4 UUID as the server's input ids are, so the mapper tests
replay each prompt's and steer's uuid as its input id; the `steer-*` scenarios also pass
`--forward-subagent-text`, as the adapter does. The recorder answered every `can_use_tool` per the
scenario's policy below and closed stdin when the scenario's stop condition was met.

| Scenario | Mode | What it exercises | Policy / stop |
| --- | --- | --- | --- |
| `initialize` | manual | `initialize` and `list_models` control requests, no user message | stdin closed at once |
| `text-turn` | manual, `--include-partial-messages` | a one-word reply with the full `stream_event` sequence | 1 result |
| `tool-allowed` | manual | a `Bash` ask answered allow; `tool_use_result` with stdout/stderr | allow; 1 result |
| `tool-denied` | manual | the same ask answered deny; `tool_result_meta.non_execution_kind` and `permission_denials` | deny; 1 result |
| `accept-for-session` | manual | the ask's `addRules` suggestion echoed back with `destination: "session"`; three identical commands, one ask | session; 1 result |
| `cancel` | manual | deny with `interrupt: true`; the rejection tool result, the interruption text, and an `error_during_execution` result | cancel; 1 result |
| `delegation` | acceptEdits, `--forward-subagent-text` | a **foreground** delegation: `task_started` with `is_backgrounded: false`, the child's frames tagged with `parent_tool_use_id`, one `result` | allow; 1 result then 200 s |
| `delegation-background` | default, `--forward-subagent-text` | a **backgrounded** delegation with the parent kept busy: the `Agent` call, `task_started` `is_backgrounded: true` (line 4), the first `result` (8), a second prompt written the instant it arrived and served at once (`init` 9, "pong" 23, `result` 24) while the sub-agent's frames interleave (10–19); the sub-agent ends mid-prompt (`task_updated` completed 20, `task_notification` 21), and the CLI's continuation runs **after** that prompt's `result`: re-emitted `init` (25), text, `result` with `origin: {kind: "task-notification", …}` (27) | 3 results then 5 s |
| `delegation-background-idle` | default, `--forward-subagent-text` | the same with a twenty-read sub-agent: the second prompt completes (`result` 15) while the sub-agent still runs (16–82); it ends with the parent idle (83–84) and the continuation follows directly (`init` 86, `result` with `origin.kind: "task-notification"` 88) | 3 results then 5 s |
| `delegation-background-stop` | default, `--forward-subagent-text` | `stop_task` on the running background agent 1 s after the first `result`: `task_updated` killed (14), `task_notification` stopped (15), the `{}` reply (17), the sub-agent's trailing `[Request interrupted by user]` frame with `agent_id` (18), **then a continuation turn** (`init` 19, `result` with `origin.kind: "task-notification"` 24); a prompt 10 s later is an ordinary turn (25–27) with nothing queued into it | stop_task; 10 s quiet; 1 more result then 5 s |
| `delegation-interrupted` | manual, `--forward-subagent-text` | a **backgrounded** delegation interrupted while the child's tool ran: first `result`, then `task_updated` killed, and no second `result` | interrupt 2 s after the child's first tool call; 12 s quiet |
| `compact` | manual | a text turn, then `/compact`: `status compacting`, the re-emitted `init`, `compact_boundary`, and the degenerate `result` | 2 results |
| `plan-exit-denied` | plan | the plan file write, the `ExitPlanMode` ask answered deny, the plan in `permission_denials` | deny ExitPlanMode; 1 result |
| `background-bash` | manual | a `run_in_background` shell command: `task_started` of type `local_bash`, the turn's `result`, then the task's completion, a re-emitted `init` and a **second `result`** for the continuation | allow; 25 s quiet |
| `resume-missing` | manual, `--resume <unknown uuid>` | the failure shape: exit 1, `No conversation found` on stderr, an `error_during_execution` result with `num_turns: 0` | 1 result |
| `subagent-stop` | default, `--forward-subagent-text` | a **foreground** delegation whose sub-agent runs `touch marker.txt && sleep 120 && cat data.txt`: the sub-agent's `can_use_tool` (with `agent_id`, **before** the forwarded `tool_use` frame), answered allow; `stop_task` 4 s later → `task_updated` killed, the child's rejection `tool_result` and interruption marker, the parent's `Agent` `tool_result` with `is_error`, one `result` | allow; stop_task; 1 result then 6 s quiet |
| `subagent-ask-withdrawn` | default, `--forward-subagent-text` | the same delegation with `touch marker.txt && cat data.txt`, the sub-agent's ask **left pending**; `stop_task` 3 s later → `control_cancel_request` for the ask, then the same ending | no answer; stop_task; 1 result then 6 s quiet |
| `replay-compact` | manual, `--replay-user-messages` | a text turn, then `/compact`: the prompt replayed; the `/compact` line itself not, the compaction summary `isSynthetic: true, isReplay: false` and the `<local-command-stdout>` frame `isReplay: true`, as without the flag. Recorded with `--replay-user-messages`, which the adapter no longer passes: the mapper ignores its `isReplay` frames. | 2 results |
| `background-stop` | manual, `--replay-user-messages` | a background `Bash` command (`for i in 1 2 3 4 5 6; do echo line $i; sleep 5; done; echo finished`): the ask answered allow and **the answer echoed back on stdout** (line 9, an effect of the flag), `task_started` of type `local_bash` **before** the `tool_result` whose `tool_use_result.backgroundTaskId` names the same task, the turn's `result`; `stop_task` 7 s after `task_started` → `task_updated` killed, `task_notification` stopped with `output_file`, then the `{}` reply | allow; stop_task; 1 result |
| `background-complete` | manual, `--replay-user-messages` | the same command left to finish: `task_updated` completed, `task_notification` completed with `summary: "… completed (exit code 0)"` and `output_file`, then the CLI's own continuation turn (`init`, text, a second `result`) | allow; 2 results |
| `background-taskstop` | manual, `--replay-user-messages` | the same background command, then a foreground `sleep 7` and the model's own `TaskStop` tool on the background task: the foreground call's `task_started` with `is_backgrounded: false` and its `task_notification` with an empty `output_file` and **no** `task_updated` (lines 15–16); `TaskStop` → `task_updated` killed then `task_notification` stopped (lines 26–27), as for `stop_task` | allow; 1 result then 12 s quiet |
| `background-fail` | manual, `--replay-user-messages` | a background `sleep 4; echo oops >&2; exit 3`: `task_updated` failed then `task_notification` failed with `output_file` (lines 20–21), then the CLI's continuation turn | allow; 2 results |
| `background-stop-next-turn` | manual, `--replay-user-messages` | a background `sleep 60`, `stop_task` once the turn ended (`killed`, `stopped`, `{}`; no continuation turn), then a second message: after its `init`, the CLI first replays the queued `<task-notification>` as a user frame with `isReplay: true`, a string `content` and `origin: {"kind": "task-notification"}` (line 19), then the message itself (line 22). Recorded with `--replay-user-messages`, which the adapter no longer passes: the mapper ignores its `isReplay` frames. | 2 results |
| `prompt-not-replayed` | manual, `--replay-user-messages` | a prompt quoting `` `<task-notification>` `` inline: the CLI answers it but replays nothing (no `isReplay` frame); which prompts the CLI does not replay is in the adapter README, *Process control*, **Why not `--replay-user-messages`** ([`../../README.md`](../../README.md)). Recorded with `--replay-user-messages`, which the adapter no longer passes: the mapper ignores its `isReplay` frames. | 1 result |
| `mcp-status` | manual, `--mcp-config` naming a minimal stdio server (`mini`: one tool, one resource, one template, written for the recording) and a broken one, `--strict-mcp-config` | `initialize`, then `mcp_status` answering a **connected** entry (`serverInfo`, `tools: [{name, annotations}]`) beside a failed one (`error`, no `serverInfo`, no `tools`), then one text turn whose `init` lists `mcp_servers` and the `mcp__mini__echo` tool. The recorder's stdin was reconstructed after the fact; the paths are rewritten | 1 result |
| `forked-skill` | default, `--forward-subagent-text`, `--setting-sources project`; the working directory also holds `.claude/skills/magic/SKILL.md` (`context: fork`: "Read data.txt in the current directory with the Read tool and reply with the magic number only.") | a skill run as a **forked** sub-agent: the `Skill` call, `task_started` of type `local_agent` naming it (`description: "/magic"`, the skill's text as `prompt`), the sub-agent's prompt, `Read` and `Bash` calls and answer tagged with the `Skill` call's id, then `task_notification` completed and **no** `task_updated`, the call's `tool_result` (`tool_use_result.status: "forked"`) and one `result` | no asks; 1 result then 8 s quiet |
| `forked-skill-stop` | as `forked-skill`, the skill telling the sub-agent to run `sleep 60 && cat data.txt` | `stop_task` on the forked task while its sub-agent's command ran (the CLI blocked the `sleep` chain and the sub-agent ran it in the background): `task_updated` killed then `task_notification` stopped for the forked task (lines 17–18), the `{}` answer, the sub-agent's trailing `[Request interrupted by user]`, its background command killed too, the `Skill` `tool_result` with `is_error` and `non_execution_kind: interrupted` (line 24); then the model ran the skill again, a second forked task that completed on its notification alone, and one `result` | stop_task 3 s after the sub-agent's first `Bash` call; 1 result then 8 s quiet |
| `subagent-resume` | acceptEdits, `--forward-subagent-text` | a **backgrounded** delegation (`task_started` line 4), then a second message asking to continue the same sub-agent: the model calls `SendMessage` (line 20) and the CLI starts a **second run of the same task** (`task_started` line 22: same `task_id`, new `run_id`, `tool_use_id` the `SendMessage` call, `prompt` the message), whose frames still name the **original `Agent` call** in `parent_tool_use_id` and carry `agent_id` = the task id (lines 25–26). The first turn ended at its first `result` while the sub-agent ran, and the first run ended before the resume | 2 results |
| `subagent-resume-awaited` | acceptEdits, `--forward-subagent-text`, `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1` | the same with background tasks disabled: a **foreground** first run (lines 3–12) whose route is dropped with the first turn (line 18), then the `SendMessage` run with `awaited: true` (line 22), its frames naming the original call (lines 23–24), its report in the `SendMessage` result | 2 results |
| `subagent-resume-foreground` | acceptEdits, `--forward-subagent-text` | background tasks enabled, the first run in the foreground (lines 3–11, its route dropped with the first turn, line 17); the `SendMessage` run is **backgrounded** (line 26, not awaited) and its frames name the original call (lines 29–32) | 2 results |
| `subagent-message-running` | acceptEdits, `--forward-subagent-text` | `SendMessage` to a sub-agent **still running** (line 23) is answered "Message queued for delivery" (line 24): no `task_started`, no frame shows the message. The run completes (line 44); later the sub-agent's own background command finishes and **wakes it**: a second run of the task whose `task_started` names the route's own `Agent` call and whose `prompt` is the `<task-notification>` (line 57), after the route was dropped; its frames (lines 64–69) | 4 results, then 60 s quiet |
| `subagent-resume-respawn-first`, `subagent-resume-respawn` | acceptEdits, `--forward-subagent-text`; two processes on one session | a foreground delegation in a first process (`--session-id`, 1 result, then stdin closed: as a reap), then a second process with `--resume <session>` whose message makes the model call `SendMessage` (line 8): its `task_started` names a task this process never saw (line 10), and the run's frames name the **first process's** `Agent` call (lines 12–13). Each file holds one process's lines; the `-first` meta's argv is the first launch | 1 result; 2 results, then 30 s quiet |
| `lifecycle-prompt` | manual, `--include-partial-messages`, uuid-stamped `user` lines | a text turn, then `/compact`, each line carrying a top-level `uuid`: its `command_lifecycle` `queued` and `started` (lines 1–2) **before** the turn's `init` (3), `completed` (14) **after** the `result` (13), whose `user_message_uuids` names the prompt; for `/compact`, `queued` and `started` (15–16) seconds before its `init` (19), which comes only once compaction is done, then `compact_boundary`, the `result` (23) and `completed` (24). The `init` advertises `msg_lifecycle_v1` | 2 results |
| `lifecycle-interrupted` | manual, `--include-partial-messages`, a uuid-stamped `user` line | a looping `Bash` command, its ask answered allow, then `interrupt` 4 s later while it runs: the rejection `tool_result`, the interruption marker, an `aborted_tools` result (29), then the prompt's `command_lifecycle` **`cancelled`** (30), not `completed` | allow; interrupt; 1 result |
| `steer-folded` | manual, `--include-partial-messages` | a steer written 1 s into a `sleep 6` call: `queued` (19), **`started` right after the call's `tool_result`** (22–23), its `completed` (33) before the turn's single `result` (34), which lists `[P, S]`; the prompt's `completed` after it (35) | auto-allowed; 1 result |
| `steer-folded-two` | as `steer-folded` | two steers written back to back during the call: both `queued` (19–20), both `started` at the same boundary (24–25), one reply honouring both, one `result` (47) | 1 result |
| `steer-two-boundaries` | as `steer-folded` | a turn with two sequential calls (the second needs the first's output): one steer during each, each `started` at its own boundary (25, 46), one `result` (73) listing `[P, S1, S2]` | 1 result |
| `steer-during-ask` | manual, `--include-partial-messages` | a steer written while a `touch` ask (15) waits; the answer, then `started` right after the `tool_result` (20–21); one `result` (31) | allow after 2 s; 1 result |
| `steer-subagent` | manual, `--include-partial-messages`, `--forward-subagent-text`, `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1` (the model may otherwise background the delegation) | a steer written while a foreground `Agent` sub-agent runs its `Bash` call (`task_started` 20, steer `queued` 27): not delivered to the sub-agent; `started` after the parent's `Agent` `tool_result` (33–34); one `result` (51) | 1 result |
| `steer-next-turn` | manual, `--include-partial-messages` | a steer written while a no-tool answer streams (`queued` 9): the turn ends without it (`result` 100, prompt `completed` 101), then the steer `started` (102), a new `init` (103) and **the next turn** answering it (`result` 120, listing `[S]`) | 2 results |
| `steer-next-turn-merged` | as `steer-next-turn` | two steers during the answer (9–10): both `started` together after the `result` (96–97), **one** next turn (`result` 108, listing `[S1, S2]`) | 2 results |
| `steer-slash` | manual, `--include-partial-messages` | `/compact` written as a steer during a `Bash` call (19): **never taken in**; the turn ends (`result` 31), then it starts as the next turn (33) and runs as the command (`init` 36, `compact_boundary` 37, `result` 40) | 2 results |
| `steer-withdrawn-interrupt` | manual, `--include-partial-messages` | a steer queued during a call (19), then `cancel_async_message` and a plain `interrupt` written back to back: `cancelled` (20), `{"cancelled": true, …}` (21), `{"still_queued": []}` (22), an `aborted_tools` result (25); nothing runs after | withdraw + interrupt; 1 result |
| `steer-withdrawn-cancel` | manual, `--include-partial-messages` | a steer queued while a `touch` ask (16) waits, then `cancel_async_message` and the ask answered deny with `interrupt: true`: `cancelled` (21), `{"cancelled": true, …}` (22), an `aborted_tools` result (25); nothing runs after | withdraw + deny; 1 result |
| `steer-folded-interrupted` | manual, `--include-partial-messages` | a steer taken in after a first call (`started` 25), then `interrupt` during a second `sleep 20` call (answer 50): the steer `cancelled` (53) before the `aborted_tools` result (54), which lists `[P, S]` | interrupt; 1 result |
| `steer-stop-late` | manual, `--include-partial-messages` | a steer queued after a call's `tool_result` (23), then `cancel_async_message` and `interrupt` sent at the final `message_delta`: the turn ends `completed` (54), the steer `started` as the next turn (56), the withdrawal answers `{"cancelled": false}` (59), and the `interrupt` aborts the steer's turn at once (`aborted_streaming` result 62, steer `cancelled` 63) | withdraw + interrupt at `end_turn`; 2 results |
| `autocompact-state` | — | the two top-level frames `active_goal` and `autocompact_state` a session emits before its first turn in some environments; two frames only, recorded separately with an environment that sets autocompact overrides | — |

## Sanitization

The frames are the CLI's, with these rewrites so nothing environment-specific reaches the
repository:

- the working directory is `/work/project`, its encoded form is `-work-project`, and the config
  directory is `/home/user/.claude`;
- thinking `signature` values are `REDACTED` (the real value embeds an account identifier);
- API `request_id` values on assistant frames are `req_REDACTED`;
- the `system/init` inventories `tools`, `slash_commands`, `terminal_slash_commands`, `skills`,
  `plugins`, `agents`, `memory_paths` and `messaging_socket_path` are replaced with neutral values,
  and the `initialize` response's `commands` and `agents` lists are trimmed to built-ins. Nothing
  the mapper reads is among them;
- session ids, message ids, tool-use ids, task ids and frame uuids are the recorded ones. They are
  random and identify nothing;
- a background command's output file lives under the CLI's temporary directory,
  `/tmp/claude-<uid>/<encoded cwd>/…`. `background-taskstop` and `background-fail` keep that
  prefix (`/tmp/claude-1000`); `background-stop` and `background-complete` read
  `/home/user/.claude/…` there instead, an artefact of their sanitization.

`rate_limit_event` frames are kept as recorded: they carry utilization fractions and reset
timestamps, not identifiers.

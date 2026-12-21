#!/bin/sh
# A stand-in for `claude -p --input-format stream-json --output-format stream-json`, for the
# adapter's real-process tests. It replays the recorded fixtures next to it and needs only `sh`,
# `sed`, `grep`, `cut`, `head`, `wc` and `cat`. Behaviour by argv and environment:
#
# - `--resume <id>`: the missing-transcript failure (stderr sentence, the recorded result, exit 1);
#   with `FAKE_CLAUDE_RESUME_OK=1`, a successful resume that behaves as a fresh child, first
#   writing what the recorded scenario `FAKE_CLAUDE_RESUME_FIXTURE` names, if set, holds ahead of
#   its prompt (its handshake answers left out).
# - `--permission-mode bogus`: the commander usage error, exit 1.
# - `--permission-mode bypassPermissions` with `FAKE_CLAUDE_REFUSE_BYPASS=1`: the root refusal
#   sentence on stderr, exit 1.
# - `FAKE_CLAUDE_STDERR_FLOOD=1`: 50 stderr lines of 1000 characters, then exit 0.
# - otherwise one stdin line at a time: `initialize`, `get_settings` (echoing the model and effort
#   it was last told), `get_context_usage`, `interrupt`, `stop_task` (an empty success),
#   `mcp_status` (no servers) and `rename_session` control requests are answered;
#   `set_permission_mode` echoes the mode (`bypassPermissions` on a child not launched with it is
#   the `bypass_not_launched` error); `set_model` succeeds for a model of the `initialize` fixture's
#   catalog, else the `catalog_unknown` error; `apply_flag_settings` succeeds and remembers
#   `effortLevel`. A user message containing `touch` replays the `tool-allowed` frames up to its
#   `can_use_tool` ask, and the rest once a control response answers it; a user message containing
#   `background` replays the `background-complete` turn up to its `result` (its ask left out), and
#   a later `stop_task` emits the `killed` update and the notification of `background-stop` for
#   that task before its `{}` answer; any other user message
#   replays the `text-turn` frames (`FAKE_CLAUDE_EXIT_MID_TURN=<n>`: only the first n, then exit 3).
#   A user message carrying a `uuid` gets `command_lifecycle` `queued` and `started` before its
#   frames and `completed` after its turn's `result`, as Claude Code 2.1.330 reports them.
#   EOF exits 0 (`FAKE_CLAUDE_IGNORE_EOF=1`: sleeps 30 s instead).
# - `FAKE_CLAUDE_STEER_FIXTURE=<scenario>`: the first user message instead replays the recorded
#   `<scenario>.out.jsonl`, driven by the inputs of `<scenario>.in.jsonl`: user messages,
#   `cancel_async_message` and `interrupt` requests are taken as that recording's inputs, in its
#   order. Each recorded output line is held back until the input it first names has arrived (a
#   user message's `command_lifecycle`, a withdrawal's `cancelled` frame or answer, a request's
#   answer), so a steer lands where it did in the recording, and every recorded id is replaced by
#   the one the adapter sent. Once the last input has arrived the rest is replayed, and the child
#   behaves as without the variable. An input of another kind than the recording's next exits 4.
#   It suits a scenario whose inputs are only user messages, withdrawals and interrupts, each
#   written just before the first frame naming it (`steer-folded`, `steer-next-turn`,
#   `steer-withdrawn-interrupt`), not one with ask answers or a Stop written long before its frames
#   (`steer-stop-late`).
# - `initialize` reports `claude_code_version` 2.1.334, or `FAKE_CLAUDE_VERSION` (`none`: no field).

fixtures="$(dirname "$0")/fixtures"
model=""
resume=""
mode=""
previous=""
for argument in "$@"; do
    case "$previous" in
        --model) model="$argument" ;;
        --resume) resume="$argument" ;;
        --permission-mode) mode="$argument" ;;
    esac
    previous="$argument"
done

if [ -n "$FAKE_CLAUDE_STDERR_FLOOD" ]; then
    padding=""
    i=0
    while [ $i -lt 100 ]; do
        padding="${padding}xxxxxxxxxx"
        i=$((i + 1))
    done
    i=1
    while [ $i -le 50 ]; do
        echo "$i $padding" >&2
        i=$((i + 1))
    done
    exit 0
fi

if [ "$mode" = "bogus" ]; then
    echo "error: option '--permission-mode <mode>' argument 'bogus' is invalid." >&2
    exit 1
fi

if [ "$mode" = "bypassPermissions" ] && [ -n "$FAKE_CLAUDE_REFUSE_BYPASS" ]; then
    echo "--dangerously-skip-permissions cannot be used with root/sudo privileges for security reasons" >&2
    exit 1
fi
launch_mode="$mode"
# The `tool-allowed` fixture's line holding its `can_use_tool` ask.
ask_line=$(grep -n '"type": "control_request"' "$fixtures/tool-allowed.out.jsonl" | cut -d: -f1)
effort="null"
asked=""
# What `initialize` reports as `claude_code_version`; `none` leaves the field out.
version="${FAKE_CLAUDE_VERSION:-2.1.334}"
# The `background-complete` task still running, if one was started.
background=""

if [ -n "$resume" ] && [ -z "$FAKE_CLAUDE_RESUME_OK" ]; then
    echo "No conversation found with session ID: $resume" >&2
    cat "$fixtures/resume-missing.out.jsonl"
    exit 1
fi

if [ -n "$resume" ] && [ -n "$FAKE_CLAUDE_RESUME_FIXTURE" ]; then
    sed -e '/"type": "command_lifecycle"/,$d' -e '/"type": "control_response"/d' \
        "$fixtures/$FAKE_CLAUDE_RESUME_FIXTURE.out.jsonl"
fi

respond() {
    printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s","response":%s}}\n' "$1" "$2"
}

refuse() {
    printf '{"type":"control_response","response":{"subtype":"error","request_id":"%s","error":"%s","error_code":"%s"}}\n' "$1" "$2" "$3"
}

# The value of one string field of the request line.
field() {
    printf '%s\n' "$line" | sed -n 's/.*"'"$1"'":"\([^"]*\)".*/\1/p'
}

# One `command_lifecycle` frame for a stamped user message: lifecycle <uuid> <state>.
lifecycle() {
    if [ -n "$1" ]; then
        printf '{"type":"command_lifecycle","command_uuid":"%s","state":"%s","uuid":"fake-%s","session_id":"fake"}\n' "$1" "$2" "$2"
    fi
}
# The stamped user message whose turn waits for an ask's answer before it completes.
asked_uuid=""

# The recorded steering scenario being replayed: the next of its inputs to arrive (1-based), how
# many it has, the next output line to write, and the `sed` expressions mapping its ids.
steer_fixture="$FAKE_CLAUDE_STEER_FIXTURE"
if [ -n "$steer_fixture" ]; then
    fixture_in="$fixtures/$steer_fixture.in.jsonl"
    if [ ! -f "$fixture_in" ]; then
        echo "fake-claude: no recorded scenario $steer_fixture" >&2
        exit 4
    fi
    fixture_out="$fixtures/$steer_fixture.out.jsonl"
    fixture_next=1
    fixture_inputs=$(wc -l < "$fixture_in")
    fixture_lines=$(wc -l < "$fixture_out")
    fixture_cursor=1
    fixture_ids=""
fi

# The value of one string field of a recorded (pretty-spaced) line: recorded <line> <key>.
recorded() {
    printf '%s\n' "$1" | sed -n 's/.*"'"$2"'": "\([^"]*\)".*/\1/p'
}

# The first output line that names the recording's input <n>.
fixture_effect() {
    input=$(sed -n "${1}p" "$fixture_in")
    case "$input" in
        *'"type": "user"'*)
            grep -n '"command_uuid": "'"$(recorded "$input" uuid)"'"' "$fixture_out"
            ;;
        *'"subtype": "cancel_async_message"'*)
            grep -n -e '"command_uuid": "'"$(recorded "$input" message_uuid)"'", "state": "cancelled"' \
                -e '"request_id": "'"$(recorded "$input" request_id)"'"' "$fixture_out"
            ;;
        *)
            grep -n '"request_id": "'"$(recorded "$input" request_id)"'"' "$fixture_out"
            ;;
    esac | head -n 1 | cut -d: -f1
}

# One input of the recording arrived: map its id, then write the output up to the next input's.
fixture_input() {
    input=$(sed -n "${fixture_next}p" "$fixture_in")
    case "$input" in
        *'"type": "user"'*)
            from=$(recorded "$input" uuid)
            to=$(field uuid)
            ;;
        *)
            from=$(recorded "$input" request_id)
            to="$request_id"
            ;;
    esac
    case "$input" in
        *'"type": "user"'*) expected='"type":"user"' ;;
        *) expected='"subtype":"'"$(recorded "$input" subtype)"'"' ;;
    esac
    case "$line" in
        *"$expected"*) ;;
        *)
            echo "fake-claude: $steer_fixture input $fixture_next is not $expected: $line" >&2
            exit 4
            ;;
    esac
    if [ -n "$from" ] && [ -n "$to" ]; then
        fixture_ids="$fixture_ids -e s/$from/$to/g"
    fi
    fixture_next=$((fixture_next + 1))
    if [ "$fixture_next" -le "$fixture_inputs" ]; then
        stop=$(($(fixture_effect "$fixture_next") - 1))
    else
        stop=$fixture_lines
        steer_fixture=""
    fi
    if [ "$stop" -ge "$fixture_cursor" ]; then
        # shellcheck disable=SC2086 # one `-e` expression per mapped id
        sed -n "${fixture_cursor},${stop}p" "$fixture_out" | sed -e 's/^//' $fixture_ids
        fixture_cursor=$((stop + 1))
    fi
}

while IFS= read -r line; do
    request_id=$(printf '%s\n' "$line" | sed -n 's/.*"request_id":"\([^"]*\)".*/\1/p')
    if [ -n "$steer_fixture" ]; then
        case "$line" in
            *'"type":"user"'* | *'"subtype":"cancel_async_message"'* | *'"subtype":"interrupt"'*)
                fixture_input
                continue
                ;;
        esac
    fi
    case "$line" in
        *'"subtype":"initialize"'*)
            # The recording (2.1.286) predates `claude_code_version`; the adapter requires it.
            if [ "$version" = "none" ]; then
                version_field=""
            else
                version_field='"claude_code_version": "'"$version"'", '
            fi
            sed -n '1s/"request_id": "[^"]*"/"request_id": "'"$request_id"'"/p' \
                "$fixtures/initialize.out.jsonl" \
                | sed 's/"response": {"commands"/"response": {'"$version_field"'"commands"/'
            ;;
        *'"subtype":"get_settings"'*)
            respond "$request_id" '{"applied":{"model":"'"$model"'","effort":'"$effort"'},"effective":{},"sources":[]}'
            ;;
        *'"subtype":"set_permission_mode"'*)
            requested=$(field mode)
            if [ "$requested" = "bypassPermissions" ] && [ "$launch_mode" != "bypassPermissions" ]; then
                refuse "$request_id" "Cannot set permission mode to bypassPermissions because the session was not launched with --dangerously-skip-permissions" bypass_not_launched
            else
                respond "$request_id" '{"mode":"'"$requested"'"}'
            fi
            ;;
        *'"subtype":"set_model"'*)
            requested=$(field model)
            if grep -q '"value": "'"$requested"'"' "$fixtures/initialize.out.jsonl"; then
                model="$requested"
                printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s"}}\n' "$request_id"
            else
                refuse "$request_id" "Model '$requested' not found" catalog_unknown
            fi
            ;;
        *'"subtype":"apply_flag_settings"'*)
            effort='"'"$(field effortLevel)"'"'
            printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s"}}\n' "$request_id"
            ;;
        *'"subtype":"get_context_usage"'*)
            respond "$request_id" '{"totalTokens":0,"maxTokens":200000,"percentage":0,"categories":[]}'
            ;;
        *'"subtype":"interrupt"'*)
            respond "$request_id" '{"still_queued":[]}'
            ;;
        *'"subtype":"stop_task"'*)
            if [ -n "$background" ]; then
                background=""
                grep -E '"subtype": "(task_updated|task_notification)"' "$fixtures/background-stop.out.jsonl" \
                    | sed 's/b93m9v2sw/bx9de5w1u/g'
            fi
            respond "$request_id" '{}'
            ;;
        *'"subtype":"mcp_status"'*)
            respond "$request_id" '{"mcpServers":[]}'
            ;;
        *'"subtype":"rename_session"'*)
            printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s"}}\n' "$request_id"
            ;;
        *'"type":"control_response"'*)
            if [ -n "$asked" ]; then
                asked=""
                sed -n "$((ask_line + 1)),\$p" "$fixtures/tool-allowed.out.jsonl"
                lifecycle "$asked_uuid" completed
                asked_uuid=""
            fi
            ;;
        *'"type":"user"'*)
            command_uuid=$(field uuid)
            lifecycle "$command_uuid" queued
            lifecycle "$command_uuid" started
            case "$line" in
                *background*)
                    background=1
                    result_line=$(grep -n '"type": "result"' "$fixtures/background-complete.out.jsonl" | head -n 1 | cut -d: -f1)
                    # Without the ask, and without the recording's `--replay-user-messages`
                    # echoes, which the adapter's children never produce.
                    sed -n "1,${result_line}p" "$fixtures/background-complete.out.jsonl" \
                        | grep -v -e '"type": "control_request"' -e '"type": "control_response"' \
                            -e '"isReplay": true'
                    lifecycle "$command_uuid" completed
                    continue
                    ;;
                *touch*)
                    asked=1
                    asked_uuid="$command_uuid"
                    sed -n "1,${ask_line}p" "$fixtures/tool-allowed.out.jsonl"
                    continue
                    ;;
            esac
            if [ -n "$FAKE_CLAUDE_EXIT_MID_TURN" ]; then
                sed '/"type": "control_response"/d' "$fixtures/text-turn.out.jsonl" \
                    | sed -n "1,${FAKE_CLAUDE_EXIT_MID_TURN}p"
                echo "fake-claude: exiting mid-turn" >&2
                exit 3
            fi
            sed '/"type": "control_response"/d' "$fixtures/text-turn.out.jsonl"
            lifecycle "$command_uuid" completed
            ;;
    esac
done

if [ -n "$FAKE_CLAUDE_IGNORE_EOF" ]; then
    exec sleep 30
fi
exit 0

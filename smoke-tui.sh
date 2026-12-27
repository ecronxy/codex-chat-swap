#!/usr/bin/env bash
# Real TUI + official app-server, isolated mock HTTPS endpoint and fake accounts.
set -euo pipefail
cd "$(dirname "$(realpath "$0")")"
tmp=$(mktemp -d)
sock=$tmp/tmux
touch "$tmp/errors" "$tmp/screen"
trap 'tmux -S "$sock" kill-server 2>/dev/null || true; rm -- "$tmp/screen" "$tmp/errors"; rmdir "$tmp" 2>/dev/null || true' EXIT
tmux -f /dev/null -S "$sock" new-session -d -s test -x 128 -y 40 \
    "TERM=xterm-256color .venv/bin/python smoke_tui.py 2>'$tmp/errors'; sleep 5"
wait_for() {
    for _ in {1..300}; do
        tmux -S "$sock" capture-pane -pt test -S -200 > "$tmp/screen" || break
        if grep -Fq 'Traceback' "$tmp/errors"; then break; fi
        if grep -qiF "$1" "$tmp/screen"; then return 0; fi
        sleep .25
    done
    echo "Waited for $1" >&2; tail -100 "$tmp/screen"
    tail -20 "$tmp/errors"
    exit 1
}
enter() {
    tmux -S "$sock" send-keys -t test -l "$1"
    sleep .35
    tmux -S "$sock" send-keys -t test Enter
}
wait_for 'permissions: YOLO mode'
enter 'OLD_CHAT_CONTEXT'
wait_for 'MOCK_REPLY_1'
sleep 1
enter '/swap'
wait_for 'Switched ChatGPT account.'
enter 'NEW_MESSAGE'
wait_for 'MOCK_REPLY_2'
sleep 1
enter '/exit'
wait_for 'REOPENING_SAVED_THREAD'
for _ in {1..300}; do
    tmux -S "$sock" capture-pane -pt test -S -200 > "$tmp/screen"
    if sed -n '/REOPENING_SAVED_THREAD/,$p' "$tmp/screen" | grep -q 'MOCK_REPLY_2'; then break; fi
    if grep -q Traceback "$tmp/errors"; then tail -20 "$tmp/errors"; exit 1; fi
    sleep .25
done
sed -n '/REOPENING_SAVED_THREAD/,$p' "$tmp/screen" | grep -q 'MOCK_REPLY_2' || { tail -30 "$tmp/screen"; exit 1; }
enter 'AFTER_RESUME'
wait_for 'MOCK_REPLY_3'
sleep 1
enter '/exit'
wait_for 'PASS_SWAP_RESUME'
grep -q 'codex-swap-yolo resume ' "$tmp/errors"
if grep -q 'codex --remote unix:' "$tmp/screen"; then echo 'Dead socket in exit hint' >&2; exit 1; fi
echo 'PASS: Ultra, YOLO, /swap, resume, context, exit hints and server shutdown'

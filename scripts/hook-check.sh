#!/usr/bin/env bash
# Muse hook checker for the Telegram bridge — run every ~5 seconds.
# One job per piece:
#   listener.py  = fetch Telegram directly (awake) + typing/status + heartbeat
#   this hook    = listener watchdog (only if supervisor+child both gone)
#                  + conditional heartbeat + wake once per local batch
#   CF worker    = sleep path only (webhook queue + wake email); the mail
#                  agent drains it, this hook never checks the CF queue
#   send-telegram.py = exactly-once final reply (--for + flock)
#
# Layout (see FOR-MUSE.md "agent runbook"):
#   $BRIDGE_DIR/config.env          non-secret config, sourced below
#   $BRIDGE_DIR/secrets.local.json  {"QUEUE_SECRET":"...","WEBHOOK_SECRET":"..."} mode 600, outside git
#   $BRIDGE_DIR/scripts/            listener.py, send-telegram.py, typing_refresher.py, this file
#   $BRIDGE_DIR/state/              queue/state/typing/status/replied files
# Register this exact file as the hook script; the saved hook definition
# must match the file on disk. Dry-run it before enabling.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"
BRIDGE_DIR="${BRIDGE_DIR:-$HOME/workspace/telegram-bridge}"
# shellcheck disable=SC1091
source "$BRIDGE_DIR/config.env"
STATE_DIR="$HATCH_HOOK_STATE_DIR"
mkdir -p "$STATE_DIR" "$BRIDGE_DIR/state"
NOW="$(date +%s)"
QS="$(python3 -c "import json;print(json.load(open('$BRIDGE_DIR/secrets.local.json'))['QUEUE_SECRET'])" 2>/dev/null || true)"

# Watchdog: heartbeat only proves "awake" while the listener is alive.
# The listener supervises its own child; this hook only restarts it when
# supervisor and child are both gone (lock free). If restart fails, skip
# the heartbeat so the CF cron arms the webhook after 180s (sleep path).
LOCK="${STATE_PATH:-$BRIDGE_DIR/state/listener-state.json}.supervisor.lock"
touch "$LOCK"
LISTENER_ALIVE=1
if flock -n "$LOCK" true 2>/dev/null; then
  LISTENER_ALIVE=0
  LAST_RS="$(cat "$STATE_DIR/last_listener_restart" 2>/dev/null || echo 0)"
  if (( NOW - LAST_RS >= 15 )); then
    printf '%s' "$NOW" > "$STATE_DIR/last_listener_restart"
    # Double-fork daemonize: a plain setsid background spawn can keep
    # this hook invocation blocked until its timeout (executor waiting
    # on the descendant), stalling queue claim/wake for ~27s and
    # getting the listener killed with the hook every minute.
    BRIDGE_DIR="$BRIDGE_DIR" python3 -c '
import os, sys
bridge = os.environ["BRIDGE_DIR"]
if os.fork():
    sys.exit(0)
os.setsid()
if os.fork():
    sys.exit(0)
os.chdir(bridge)
fd = os.open(bridge + "/state/listener.log", os.O_WRONLY | os.O_CREAT | os.O_APPEND)
os.dup2(fd, 1); os.dup2(fd, 2)
nul = os.open(os.devnull, os.O_RDONLY); os.dup2(nul, 0)
for i in range(3, 1024):
    try: os.close(i)
    except OSError: pass
os.execvpe("python3", ["python3", bridge + "/scripts/listener.py"], dict(os.environ))
' || true
    sleep 3
    if ! flock -n "$LOCK" true 2>/dev/null; then LISTENER_ALIVE=1; fi
  fi
fi
if [[ -n "$QS" && "$LISTENER_ALIVE" == "1" && -n "${BRIDGE_URL:-}" ]]; then
  LAST_HB="$(cat "$STATE_DIR/last_hb" 2>/dev/null || echo 0)"
  if (( NOW - LAST_HB >= 20 )); then
    printf '%s' "$NOW" > "$STATE_DIR/last_hb"
    curl -s -m 8 -X POST -H "Authorization: Bearer $QS" "$BRIDGE_URL/heartbeat" >/dev/null 2>&1 || true
  fi
fi

# Local batch: wake once, claim the queue so it can never wake twice.
# Wait for 4s of quiet first so a burst becomes one batch/one reply.
# The wake payload carries the message text (fast path): a simple chat
# reply needs no queue re-read, memory search or progress edit.
LOCAL_Q="${QUEUE_PATH:-$BRIDGE_DIR/state/queue.jsonl}"
if [[ -s "$LOCAL_Q" ]]; then
  MTIME="$(stat -c %Y "$LOCAL_Q" 2>/dev/null || echo 0)"
  if (( NOW - MTIME >= 4 )); then
    SIG="$(sha256sum "$LOCAL_Q" 2>/dev/null | cut -c1-16 || true)"
    LAST="$(cat "$STATE_DIR/last_local_sig" 2>/dev/null || true)"
    LAST_TS="$(cat "$STATE_DIR/last_local_wake_ts" 2>/dev/null || echo 0)"
    if [[ -n "$SIG" && ( "$SIG" != "$LAST" || $((MTIME - LAST_TS)) -ge 120 ) ]]; then
      PAYLOAD="$(LOCAL_Q="$LOCAL_Q" SIG="$SIG" python3 -c "
import json, os
items = []
try:
    for line in open(os.environ['LOCAL_Q']):
        line = line.strip()
        if line:
            d = json.loads(line)
            items.append({k: d.get(k) for k in ('message_id','chat_id','text','transcript','attachment','file_path','file_error','ts')})
except Exception:
    pass
print(json.dumps({'source': 'local', 'sig': os.environ['SIG'], 'items': items,
 'instruction': 'Voice items with a transcript are already transcribed: do not transcribe again, do not read files, memory or queue, do not edit status; reply once via send-telegram.py --for <max message_id>.'}, ensure_ascii=False))
" 2>/dev/null || echo "{\"source\": \"local\", \"sig\": \"$SIG\"}")"
      if [[ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]]; then
        printf '%s' "$SIG" > "$STATE_DIR/last_local_sig"
        printf '%s' "$NOW" > "$STATE_DIR/last_local_wake_ts"
        mv "$LOCAL_Q" "$(dirname "$LOCAL_Q")/claimed-$NOW-$SIG.jsonl" 2>/dev/null || true
      fi
      wake "telegram local queue" "$PAYLOAD"
      exit 0
    fi
  fi
fi
silent "telegram local queue empty or unchanged" '{}'

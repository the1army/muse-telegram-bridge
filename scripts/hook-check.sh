#!/usr/bin/env bash
# Muse hook checker for the Telegram bridge — run every ~5 seconds.
# One job per piece:
#   listener.py  = fetch Telegram directly (awake) + typing/status + heartbeat
#   this hook    = listener watchdog (only if supervisor+child both gone)
#                  + conditional heartbeat + wake once per local batch
#   CF worker    = sleep path (webhook queue + wake email); the mail
#                  agent drains it, and this hook rescues a stuck CF
#                  item (health check every 20s, pending >25s wakes once)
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
# the heartbeat so the CF cron arms the webhook after 60s (sleep path).
# Backup heartbeat is also gated on poll health: last successful
# getUpdates (.poll-ok) must be <45s old, matching the listener's own
# heartbeat gate; a stuck listener must not keep the bridge "awake".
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
POLL_OK_AGE=9999
POLL_OK_FILE="${STATE_PATH:-$BRIDGE_DIR/state/listener-state.json}.poll-ok"
if [[ -f "$POLL_OK_FILE" ]]; then POLL_OK_AGE=$(( NOW - $(cat "$POLL_OK_FILE" 2>/dev/null || echo 0) )); fi
if [[ -n "$QS" && "$LISTENER_ALIVE" == "1" && "$POLL_OK_AGE" -lt 45 && -n "${BRIDGE_URL:-}" ]]; then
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
# Quiet clock: 4s from last message ARRIVAL, overlapping voice
# download/transcription (pending-*.json markers beside the queue),
# and this hook waits out the remaining quiet itself instead of losing
# up to a whole 5s poll tick. Batching unchanged: burst = one reply.
for _try in $(seq 1 155); do
  [[ -s "$LOCAL_Q" ]] || break
  WAIT="$(LOCAL_Q="$LOCAL_Q" python3 -c "
import glob, json, os, time
now = time.time()
q = os.environ['LOCAL_Q']
items = []
try:
    for line in open(q):
        if line.strip():
            items.append(json.loads(line))
except Exception:
    pass
if not items:
    print(0); raise SystemExit
ids = {i.get('message_id') for i in items}
last = max(float(i.get('arrived_at') or i.get('ts') or 0) for i in items)
pending = False
for path in glob.glob(os.path.join(os.path.dirname(q), 'pending-*.json')):
    try:
        d = json.load(open(path))
        at = float(d.get('arrived_at') or 0)
        if now - at < 150 and d.get('message_id') not in ids:
            pending = True
            last = max(last, at)
    except Exception:
        pass
deadline = last + 4
if pending:
    print(max(0.2, min(1.0, deadline - now)))
elif now >= deadline:
    print(0)
else:
    print(min(4.0, deadline - now))
" 2>/dev/null || echo 0)"
  if [[ "$WAIT" == "0" || "$WAIT" == "0.0" ]]; then break; fi
  sleep "$WAIT"
done
NOW="$(date +%s)"
# Never claim an incomplete batch while a fresh pending marker
# (download/transcription in flight, up to the 60s budget) exists.
if python3 -c "
import glob, json, os, sys, time
q = os.environ.get('QUEUE_PATH') or os.path.join(os.environ['BRIDGE_DIR'], 'state', 'queue.jsonl')
now = time.time()
for path in glob.glob(os.path.join(os.path.dirname(q), 'pending-*.json')):
    try:
        if now - float(json.load(open(path)).get('arrived_at') or 0) < 150:
            sys.exit(0)
    except Exception:
        pass
sys.exit(1)
" 2>/dev/null; then
  silent "telegram voice pending" '{}'
  exit 0
fi
if [[ -s "$LOCAL_Q" ]]; then
  MTIME="$(LOCAL_Q="$LOCAL_Q" python3 -c "
import json, os
try:
    items=[json.loads(l) for l in open(os.environ['LOCAL_Q']) if l.strip()]
    print(max(float(i.get('arrived_at') or i.get('ts') or 0) for i in items))
except Exception:
    print(0)
" 2>/dev/null || echo 0)"
  if python3 -c "import sys; sys.exit(0 if $NOW - float('$MTIME') >= 4 else 1)"; then
    exec 9>"$LOCAL_Q.lock"; flock 9
    SIG="$(sha256sum "$LOCAL_Q" 2>/dev/null | cut -c1-16 || true)"
    LAST="$(cat "$STATE_DIR/last_local_sig" 2>/dev/null || true)"
    LAST_TS="$(cat "$STATE_DIR/last_local_wake_ts" 2>/dev/null || echo 0)"
    if [[ -n "$SIG" && ( "$SIG" != "$LAST" || $((NOW - LAST_TS)) -ge 900 ) ]]; then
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
# CF queue rescue: a transition message can land in the CF queue while
# awake (heartbeat gap -> webhook armed) and the wake email may not
# start a turn; the local queue stays empty and nobody wakes.
# Throttled check: health every 20s, pending older than 25s wakes
# once per id-set (re-wake of the same set only after 180s).
LAST_CF_CHECK="$(cat "$STATE_DIR/last_cf_check" 2>/dev/null || echo 0)"
if [[ -n "$QS" && -n "${BRIDGE_URL:-}" ]] && (( NOW - LAST_CF_CHECK >= 20 )); then
  printf '%s' "$NOW" > "$STATE_DIR/last_cf_check"
  CF_PAYLOAD="$(QS="$QS" B="$BRIDGE_URL" NOW="$NOW" python3 -c "
import json, os, urllib.request
qs, b, now = os.environ['QS'], os.environ['B'], int(os.environ['NOW'])
def get(p):
    r = urllib.request.Request(b + p, headers={'Authorization': 'Bearer ' + qs, 'User-Agent': 'Mozilla/5.0'})
    return json.loads(urllib.request.urlopen(r, timeout=8).read())
try:
    if get('/health').get('pending', 0) > 0:
        items = get('/queue').get('items') or []
        old = [i for i in items if now - int(i.get('ts') or now) >= 25]
        if old:
            print(json.dumps({'source': 'cf', 'items': old}, ensure_ascii=False))
except Exception:
    pass
" 2>/dev/null || true)"
  if [[ -n "$CF_PAYLOAD" ]]; then
    CF_SIG="$(printf '%s' "$CF_PAYLOAD" | sha256sum | cut -c1-16)"
    LAST_CF_SIG="$(cat "$STATE_DIR/last_cf_sig" 2>/dev/null || true)"
    LAST_CF_TS="$(cat "$STATE_DIR/last_cf_wake_ts" 2>/dev/null || echo 0)"
    if [[ "$CF_SIG" != "$LAST_CF_SIG" || $((NOW - LAST_CF_TS)) -ge 180 ]]; then
      if [[ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]]; then
        printf '%s' "$CF_SIG" > "$STATE_DIR/last_cf_sig"
        printf '%s' "$NOW" > "$STATE_DIR/last_cf_wake_ts"
      fi
      wake "telegram cf queue rescue" "$CF_PAYLOAD"
      exit 0
    fi
  fi
fi
silent "telegram local queue empty or unchanged" '{}'

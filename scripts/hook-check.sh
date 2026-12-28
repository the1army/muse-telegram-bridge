#!/usr/bin/env bash
# Muse hook checker for the Telegram bridge — run every ~5 seconds.
# One job per piece:
#   listener.py  = fetch Telegram directly (awake) + typing/status + heartbeat
#   this hook    = listener watchdog (only if supervisor+child both gone)
#                  + conditional heartbeat + wake once per local batch
#   CF worker    = sleep path (webhook queue + wake email); the mail
#   CF worker = sleep buffer only; the awake listener drains it
#               into the local queue itself (no hook rescue path)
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

# Heartbeat WITH unanswered_claimed count (freeze-before-heartbeat fix):
# the old body-less heartbeat never told the Worker a batch was claimed,
# so a freeze right after claim (before the listener's next 20s
# heartbeat) left unanswered_claimed=0 on the Worker and its watchdog
# never re-woke for the claimed batch. Post immediately after claim.
post_heartbeat() {
  [[ -n "$QS" && -n "${BRIDGE_URL:-}" ]] || return 0
  local count
  count="$(HB_Q="${QUEUE_PATH:-$BRIDGE_DIR/state/queue.jsonl}" HB_REPLIED="${REPLIED_PATH:-$BRIDGE_DIR/state/replied.jsonl}" python3 -c "
import glob, json, os
def _loads(s):
    try:
        r=json.loads(s)
    except Exception:
        return {}
    return r if isinstance(r,dict) else {}
q=os.environ['HB_Q']; replied_path=os.environ['HB_REPLIED']
replied=set(); through=0
try:
    for line in open(replied_path):
        if line.strip():
            r=_loads(line); k=str(r.get('for'))
            if k=='__compacted_through__': through=max(through,int(r.get('through') or 0))
            else: replied.add(k)
except Exception: pass
terminal=set(); last={}
try:
    for line in open(os.path.join(os.path.dirname(q),'send-attempts.jsonl')):
        if line.strip():
            r=_loads(line); last[str(r.get('for'))]=r.get('state')
except Exception: pass
terminal={k for k,v in last.items() if v in ('sending','ambiguous','failed-terminal')}
count=0
for path in glob.glob(os.path.join(os.path.dirname(q),'claimed-*.jsonl')):
    ids=[]
    try:
        for line in open(path):
            if line.strip() and _loads(line).get('message_id') is not None:
                ids.append(int(_loads(line)['message_id']))
    except Exception: continue
    if not ids: continue
    newest=str(max(ids))
    if newest not in replied and newest+'-file' not in replied and int(newest)>through and newest not in terminal:
        count+=1
print(count)
" 2>/dev/null || echo 0)"
  curl -s -m 3 -X POST -H "Authorization: Bearer $QS" -H "Content-Type: application/json" \
    --data "{\"unanswered_claimed\": ${count:-0}}" "$BRIDGE_URL/heartbeat" >/dev/null 2>&1 || true
}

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
    post_heartbeat
  fi
fi

# Single-claim gate (2026-12-28 burst delay): while a claimed batch is
# still unanswered and inside its 900s lease, do NOT claim/wake the next
# queue batch. Spaced follow-ups used to each become their own claim+wake
# turn, serialized behind the first answer with typing/status held the
# whole time (single message fine, burst long). Follow-ups stay queued
# and merge into ONE next batch once the reply is recorded. Escapes:
# exact reply / compaction sentinel / superseded -file / terminal send
# attempt open the gate; an expired lease (>=900s) opens it too, so a
# dead/frozen worker can never deadlock the queue (listener requeue
# merges claimed+queue, or the recovery wake re-reads claimed-*.jsonl).
# A lone "<id>-file" partial does NOT open it: final text still owed.
single_claim_gate_closed() {
  GATE_Q="${QUEUE_PATH:-$BRIDGE_DIR/state/queue.jsonl}" GATE_REPLIED="${REPLIED_PATH:-$BRIDGE_DIR/state/replied.jsonl}" python3 -c "
import glob, json, os, re, sys, time
def _loads(s):
    try:
        r=json.loads(s)
    except Exception:
        return {}
    return r if isinstance(r,dict) else {}
q = os.environ['GATE_Q']; state = os.path.dirname(q)
replied = {}; through = 0
try:
    for line in open(os.environ['GATE_REPLIED']):
        if line.strip():
            r = _loads(line); k = str(r.get('for'))
            if k == '__compacted_through__':
                through = max(through, int(r.get('through') or 0))
            else:
                replied[k] = float(r.get('ts') or 0)
except Exception:
    pass
last = {}
try:
    for line in open(os.path.join(state, 'send-attempts.jsonl')):
        if line.strip():
            r = _loads(line); last[str(r.get('for'))] = r.get('state')
except Exception:
    pass
terminal = {k for k, v in last.items() if v in ('sending', 'ambiguous', 'failed-terminal')}
now = time.time()
for path in glob.glob(os.path.join(state, 'claimed-*.jsonl')):
    ids = []
    try:
        for line in open(path):
            if line.strip():
                mid = _loads(line).get('message_id')
                if mid is not None:
                    ids.append(int(mid))
    except Exception:
        continue
    if not ids:
        continue
    newest = max(ids); key = str(newest)
    if key in replied or newest <= through or key in terminal:
        continue
    if key + '-file' in replied and (through > newest or
            any(k.isdigit() and int(k) > newest for k in replied)):
        continue  # superseded partial answer
    start = None
    try:
        start = float(json.load(open(path + '.lease')).get('claimed_at') or 0) or None
    except Exception:
        pass
    if start is None:
        m = re.match(r'claimed-(\d+)-', os.path.basename(path))
        start = float(m.group(1)) if m else None
    if start is None or now - start < 900:
        sys.exit(0)  # fresh unanswered claimed batch: gate closed
sys.exit(1)
" 2>/dev/null
}

# Local batch: wake once, claim the queue so it can never wake twice.
# Wait for 4s of quiet first so a burst becomes one batch/one reply.
# The wake payload carries the message text (fast path): a simple chat
# reply needs no queue re-read, memory search or progress edit.
LOCAL_Q="${QUEUE_PATH:-$BRIDGE_DIR/state/queue.jsonl}"
# Quiet clock: 4s from last message ARRIVAL, overlapping voice
# download/transcription (pending-*.json markers beside the queue),
# and this hook waits out the remaining quiet itself instead of losing
# up to a whole 5s poll tick. Batching unchanged: burst = one reply.
if [[ -s "$LOCAL_Q" ]] && single_claim_gate_closed; then
  silent "telegram single-claim gate: unanswered claimed batch in flight" '{}'
  exit 0
fi
for _try in $(seq 1 155); do
  [[ -s "$LOCAL_Q" ]] || break
  WAIT="$(LOCAL_Q="$LOCAL_Q" python3 -c "
import glob, json, os, time
def _loads(s):
    try:
        r=json.loads(s)
    except Exception:
        return {}
    return r if isinstance(r,dict) else {}
now = time.time()
q = os.environ['LOCAL_Q']
items = []
try:
    for line in open(q):
        if line.strip():
            items.append(_loads(line))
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
def _loads(s):
    try:
        r=json.loads(s)
    except Exception:
        return {}
    return r if isinstance(r,dict) else {}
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
def _loads(s):
    try:
        r=json.loads(s)
    except Exception:
        return {}
    return r if isinstance(r,dict) else {}
try:
    items=[d for d in (_loads(l) for l in open(os.environ['LOCAL_Q']) if l.strip()) if d]
    print(max(float(i.get('arrived_at') or i.get('ts') or 0) for i in items))
except Exception:
    print(0)
" 2>/dev/null || echo 0)"
  if python3 -c "import sys; sys.exit(0 if $NOW - float('$MTIME') >= 4 else 1)"; then
    exec 9>"$LOCAL_Q.lock"; flock 9
    # Recheck quiet under lock: a message/pending marker may have landed
    # between the unlocked check and flock; never claim a split batch.
    NOW="$(date +%s)"
    MTIME2="$(LOCAL_Q="$LOCAL_Q" python3 -c "
import json, os
def _loads(s):
    try:
        r=json.loads(s)
    except Exception:
        return {}
    return r if isinstance(r,dict) else {}
try:
    items=[d for d in (_loads(l) for l in open(os.environ['LOCAL_Q']) if l.strip()) if d]
    print(max(float(i.get('arrived_at') or i.get('ts') or 0) for i in items))
except Exception:
    print(0)
" 2>/dev/null || echo 0)"
    if python3 -c "import sys; sys.exit(0 if $NOW - float('$MTIME2') < 4 else 1)"; then
      silent "telegram quiet recheck under lock" '{}'; exit 0
    if single_claim_gate_closed; then
      silent "telegram single-claim gate recheck under lock" '{}'; exit 0
    fi
    fi
    SIG="$(sha256sum "$LOCAL_Q" 2>/dev/null | cut -c1-16 || true)"
    LAST="$(cat "$STATE_DIR/last_local_sig" 2>/dev/null || true)"
    LAST_TS="$(cat "$STATE_DIR/last_local_wake_ts" 2>/dev/null || echo 0)"
    if [[ -n "$SIG" && ( "$SIG" != "$LAST" || $((NOW - LAST_TS)) -ge 900 ) ]]; then
      PAYLOAD="$(LOCAL_Q="$LOCAL_Q" SIG="$SIG" python3 -c "
import glob, json, os
def _loads(s):
    try:
        r=json.loads(s)
    except Exception:
        return {}
    return r if isinstance(r,dict) else {}
items = []
try:
    for line in open(os.environ['LOCAL_Q']):
        line = line.strip()
        if line:
            d = _loads(line)
            items.append({k: d.get(k) for k in ('message_id','chat_id','text','transcript','attachment','file_path','file_error','ts')})
except Exception:
    pass
current = {i.get('message_id') for i in items}
context = []
for path in glob.glob(os.path.join(os.path.dirname(os.environ['LOCAL_Q']), 'processing-*.jsonl')):
    try:
        for line in open(path):
            if line.strip():
                d = _loads(line)
                if d.get('message_id') not in current and (d.get('text') or d.get('transcript')):
                    context.append({k: d.get(k) for k in ('message_id','text','transcript','ts')})
    except Exception:
        pass
context = sorted({c['message_id']: c for c in context}.values(), key=lambda c: c.get('message_id') or 0)[-10:]
print(json.dumps({'source': 'local', 'sig': os.environ['SIG'], 'items': items, 'context_previous_10': context,
 'instruction': 'Voice items with a transcript are already transcribed: do not transcribe again, do not read files, memory or queue, do not edit status; reply once via send-telegram.py --for <max message_id>; if any item attachment is voice/audio or user explicitly asks voice, use voice command (send auto-converts text to Mana voice as backstop, text only on TTS failure). Local commands /ping /status /tokens /cancel are handled by the bridge itself and never queued; do not answer them. The claimed batch is in claimed-*.jsonl beside the queue: answer it now, never wait for the 900s lease; on a recovery wake re-read unanswered claimed-*.jsonl and answer promptly (the send --for guard prevents duplicates).'}, ensure_ascii=False))
" 2>/dev/null || echo "{\"source\": \"local\", \"sig\": \"$SIG\"}")"
      CLAIMED_OK=0
      if [[ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]]; then
        printf '%s' "$SIG" > "$STATE_DIR/last_local_sig"
        printf '%s' "$NOW" > "$STATE_DIR/last_local_wake_ts"
        CLAIMED="$(dirname "$LOCAL_Q")/claimed-$NOW-$SIG.jsonl"
        if mv "$LOCAL_Q" "$CLAIMED" 2>/dev/null; then
          # Lease starts at claim time, never arrival/mtime: mv preserves
          # the queue mtime, so touch + explicit sidecar (2026-12-28).
          touch "$CLAIMED"
          printf '{"claimed_at":%s,"lease_secs":900}' "$NOW" > "$CLAIMED.lease"
          CLAIMED_OK=1
        fi
      fi
      exec 9>&-  # release intake lock before wake
      # Freeze-before-heartbeat: tell the Worker NOW that a claimed
      # batch is unanswered, before wake; if the environment freezes
      # next, the watchdog still re-wakes for it.
      if [[ "$CLAIMED_OK" == "1" ]]; then post_heartbeat; fi
      wake "telegram local queue" "$PAYLOAD"
      exit 0
    fi
  fi
fi
silent "telegram local queue empty or unchanged" '{}'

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
# Layout (see TECHNICAL-REFERENCE.md):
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
import glob, json, os, time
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
            elif k=='__compacted_ranges__':
                for lo,hi in r.get('ranges') or []:
                    for i in range(int(lo),int(hi)+1): replied.add(str(i))
            else: replied.add(k)
except Exception: pass
last={}; failed_counts={}
try:
    for line in open(os.path.join(os.path.dirname(q),'send-attempts.jsonl')):
        if line.strip():
            r=_loads(line); k=str(r.get('for')); last[k]=r
            if r.get('state')=='failed': failed_counts[k]=failed_counts.get(k,0)+1
except Exception: pass
def _eff(rec):
    if not rec: return None
    st=rec.get('state')
    if st=='ambiguous': return 'ambiguous_held'
    if st!='sending': return st
    try: deadline=float(rec.get('deadline')) if rec.get('deadline') is not None else float(rec.get('ts') or 0)+180
    except Exception: deadline=0
    if time.time()<deadline: return 'sending'
    return 'reserved_expired' if rec.get('phase')=='reserved' else 'ambiguous_held'
def _not_unanswered(k):
    # 1.9.24 one definition with listener._terminal_attempt_ids:
    # ambiguous_held/sent/failed-terminal/cancelled/failed-at-cap/
    # definitive resolution do not count and never wake the model.
    # Fresh sending DOES count: sleeping mid-send must re-wake.
    rec=last.get(k); eff=_eff(rec)
    if eff in ('ambiguous_held','failed-terminal','sent','cancelled'): return True
    if eff=='failed' and failed_counts.get(k,0)>=3: return True
    if rec and rec.get('resolution') in ('confirmed-sent','abandon'): return True
    return False
terminal={k for k in last if _not_unanswered(k)}
count=0; best=0
for path in glob.glob(os.path.join(os.path.dirname(q),'claimed-*.jsonl')):
    items=[]
    try:
        for line in open(path):
            if line.strip(): items.append(_loads(line))
    except Exception: continue
    keys=[str(i.get('reply_for') or i.get('message_id')) for i in items if i.get('reply_for') is not None or i.get('message_id') is not None]
    if not keys: continue
    newest=keys[-1]
    superseded=(newest.isdigit() and newest+'-file' in replied and (through>int(newest) or any(k.isdigit() and int(k)>int(newest) for k in replied)))
    if newest not in replied and (not newest.isdigit() or int(newest)>through) and newest not in terminal and not superseded:
        count+=1
        if newest.isdigit(): best=max(best,int(newest))
# 1.9.28: the queued-but-unclaimed local queue is one more batch with
# the same predicate; without it a freeze between enqueue and claim
# left the Worker blind (unanswered_claimed=0, no wake email).
tomb=0
try:
    tomb=int(json.load(open(os.path.join(os.path.dirname(q),'cancel-tombstone.json'))).get('cancel_before_message_id') or 0)
except Exception: pass
qitems=[]
try:
    for line in open(q):
        if line.strip(): qitems.append(_loads(line))
except Exception: pass
qkeys=[str(i.get('reply_for') or i.get('message_id')) for i in qitems if i.get('reply_for') is not None or i.get('message_id') is not None]
if qkeys:
    qnew=qkeys[-1]
    qsup=(qnew.isdigit() and qnew+'-file' in replied and (through>int(qnew) or any(k.isdigit() and int(k)>int(qnew) for k in replied)))
    if (qnew not in replied and (not qnew.isdigit() or int(qnew)>through)
            and (not qnew.isdigit() or int(qnew)>=tomb)
            and qnew not in terminal and not qsup):
        count+=1
        if qnew.isdigit(): best=max(best,int(qnew))
print(str(count)+' '+str(best))
" 2>/dev/null || echo 0)"
  local hb_count="${count%% *}" hb_max="${count##* }"
  [[ "$hb_count" =~ ^[0-9]+$ ]] || hb_count=0
  [[ "$hb_max" =~ ^[0-9]+$ ]] || hb_max=0
  local tomb=0
  tomb="$(python3 -c "import json,os;q=os.environ.get('QUEUE_PATH') or os.path.join(os.environ['BRIDGE_DIR'],'state','queue.jsonl');print(int(json.load(open(os.path.join(os.path.dirname(q),'cancel-tombstone.json'))).get('cancel_before_message_id') or 0))" 2>/dev/null || echo 0)"
  # Secret via curl config on stdin, never in argv (process list).
  printf 'header = "Authorization: Bearer %s"\n' "$QS" | \
    curl -s -m 3 -K - -X POST -H "Content-Type: application/json" \
    --data "{\"unanswered_claimed\": $hb_count, \"unanswered_claimed_max_id\": $hb_max, \"cancel_before_message_id\": ${tomb:-0}}" "$BRIDGE_URL/heartbeat" >/dev/null 2>&1 || true
}

STATE_DIR="$HATCH_HOOK_STATE_DIR"
mkdir -p "$STATE_DIR" "$BRIDGE_DIR/state"
NOW="$(date +%s)"
QS="$(BRIDGE_DIR="$BRIDGE_DIR" python3 -c "import json,os;print(json.load(open(os.path.join(os.environ['BRIDGE_DIR'],'secrets.local.json')))['QUEUE_SECRET'])" 2>/dev/null || true)"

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
# still unanswered and inside its recovery window (failure marker /
# 600s worker timeout / 900s lease backstop, 1.9.11), do NOT claim/wake the next
# queue batch. Spaced follow-ups used to each become their own claim+wake
# turn, serialized behind the first answer with typing/status held the
# whole time (single message fine, burst long). Follow-ups stay queued
# and merge into ONE next batch once the reply is recorded. Escapes:
# exact reply / compaction sentinel / superseded -file / gate-open send
# attempt (fresh sending, ambiguous_held, failed-terminal, definitive
# resolution; held_access/rate_limited/failed_retryable/failed<3 are
# NOT terminal and keep it closed) open the gate; an expired lease
# (>=900s) opens it too, so a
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
            elif k == '__compacted_ranges__':
                for lo, hi in r.get('ranges') or []:
                    for i in range(int(lo), int(hi) + 1):
                        replied[str(i)] = 0
            else:
                replied[k] = float(r.get('ts') or 0)
except Exception:
    pass
last = {}; failed_counts = {}
try:
    for line in open(os.path.join(state, 'send-attempts.jsonl')):
        if line.strip():
            r = _loads(line); k = str(r.get('for')); last[k] = r
            if r.get('state') == 'failed':
                failed_counts[k] = failed_counts.get(k, 0) + 1
except Exception:
    pass
now = time.time()
def _eff(rec):
    if not rec:
        return None
    st = rec.get('state')
    if st == 'ambiguous':
        return 'ambiguous_held'
    if st != 'sending':
        return st
    try:
        deadline = float(rec.get('deadline')) if rec.get('deadline') is not None else float(rec.get('ts') or 0) + 180
    except Exception:
        deadline = 0
    if now < deadline:
        return 'sending'
    return 'reserved_expired' if rec.get('phase') == 'reserved' else 'ambiguous_held'
def _gate_open(k):
    # Gate-open: fresh sending / ambiguous_held (incl. legacy
    # ambiguous, expired dispatching) / failed-terminal / sent /
    # cancelled / definitive resolution (confirmed-sent, abandon)
    # / failed at cap 3. NOT terminal, gate stays closed (retry
    # still owed, listener requeues at next_retry and merges):
    # held_access, rate_limited, failed_retryable, failed<3,
    # resolved_not_sent, expired reserved.
    rec = last.get(k); eff = _eff(rec)
    if eff in ('sending', 'ambiguous_held', 'failed-terminal', 'sent', 'cancelled'):
        return True
    if eff == 'failed' and failed_counts.get(k, 0) >= 3:
        return True
    if rec and rec.get('resolution') in ('confirmed-sent', 'abandon'):
        return True
    return False
terminal = {k for k in last if _gate_open(k)}
for path in glob.glob(os.path.join(state, 'claimed-*.jsonl')):
    items = []
    try:
        for line in open(path):
            if line.strip():
                items.append(_loads(line))
    except Exception:
        continue
    keys = [str(i.get('reply_for') or i.get('message_id')) for i in items
            if i.get('reply_for') is not None or i.get('message_id') is not None]
    if not keys:
        continue
    key = keys[-1]
    if key in replied or (key.isdigit() and int(key) <= through) or key in terminal:
        continue
    if key.isdigit() and key + '-file' in replied and (through > int(key) or
            any(k.isdigit() and int(k) > int(key) for k in replied)):
        continue  # superseded partial answer
    start = None
    try:
        start = float(json.load(open(path + '.lease')).get('claimed_at') or 0) or None
    except Exception:
        pass
    if start is None:
        m = re.match(r'claimed-(\d+)-', os.path.basename(path))
        start = float(m.group(1)) if m else None
    if start is None:
        # No .lease and no filename epoch: lease time is unprovable.
        # NEVER fall back to file mtime (an old queue mtime would expire
        # a fresh claim instantly); gate stays closed and the listener
        # stamps a real .lease for legacy files (1.5.4).
        sys.exit(0)
    if now - start < 900:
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
_quiet_start=$(date +%s)
for _try in $(seq 1 155); do
  if [[ $(( $(date +%s) - _quiet_start )) -ge 30 ]]; then break; fi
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
  if python3 -c "import sys,time; sys.exit(0 if time.time()-float('$MTIME')>=4 else 1)"; then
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
    if python3 -c "import sys,time; sys.exit(0 if time.time()-float('$MTIME2')<4 else 1)"; then
      silent "telegram quiet recheck under lock" '{}'; exit 0
    fi
    if single_claim_gate_closed; then
      silent "telegram single-claim gate recheck under lock" '{}'; exit 0
    fi
    if python3 -c "
import glob,json,os,sys,time
q=os.environ.get('QUEUE_PATH') or os.path.join(os.environ['BRIDGE_DIR'],'state','queue.jsonl')
now=time.time()
for path in glob.glob(os.path.join(os.path.dirname(q),'pending-*.json')):
    try:
        if now-float(json.load(open(path)).get('arrived_at') or 0)<150: sys.exit(0)
    except Exception: pass
sys.exit(1)
"; then silent "telegram voice pending recheck under lock" '{}'; exit 0; fi
    # Poison/id-less rows: dead-letter, never wake empty. Paired kept.
    LOCAL_Q="$LOCAL_Q" python3 -c "
import json,os,time
q=os.environ['LOCAL_Q']; keep=[]; dead=[]
for line in open(q):
    if not line.strip(): continue
    try: d=json.loads(line)
    except Exception: d=None
    if isinstance(d,dict) and (d.get('message_id') is not None or d.get('reply_for') is not None or d.get('kind')=='paired'):
        keep.append(line if line.endswith(chr(10)) else line+chr(10))
    else: dead.append(line)
if dead:
    with open(os.path.join(os.path.dirname(q),'dead-letter.jsonl'),'a') as f:
        for line in dead: f.write(json.dumps({'record':line.strip(),'error':'poison/id-less queue row','ts':int(time.time())})+chr(10))
    tmp=q+'.tmp'
    with open(tmp,'w') as f: f.writelines(keep)
    os.replace(tmp,q)
" 2>/dev/null || true
    if [[ ! -s "$LOCAL_Q" ]]; then silent "telegram poison queue dead-lettered" '{}'; exit 0; fi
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
            items.append({k: d.get(k) for k in ('message_id','reply_for','kind','chat_id','text','transcript','attachment','file_path','file_error','ts','arrived_at','context','callback_data','callback_label','callback_message_id','reaction_old','reaction_new','reaction_message_id')})
except Exception:
    pass
current = {str(i.get('reply_for') or i.get('message_id')) for i in items if i.get('reply_for') is not None or i.get('message_id') is not None}
cur_min = min([int(i['message_id']) for i in items if i.get('kind') not in ('callback','reaction') and isinstance(i.get('message_id'), int)], default=None)
cancelled_ids=set(); tomb_ctx=0
try:
    for _line in open(os.path.join(os.path.dirname(os.environ.get('LOCAL_Q') or '$LOCAL_Q'),'replied.jsonl')):
        _r=_loads(_line)
        if _r.get('cancelled') and str(_r.get('for')).isdigit(): cancelled_ids.add(int(_r['for']))
except Exception: pass
try:
    tomb_ctx=int(json.load(open(os.path.join(os.path.dirname(os.environ.get('LOCAL_Q') or '$LOCAL_Q'),'cancel-tombstone.json'))).get('cancel_before_message_id') or 0)
except Exception: pass
context = []
_state_ctx = os.path.dirname(os.environ.get('LOCAL_Q') or '$LOCAL_Q')
for path in glob.glob(os.path.join(_state_ctx, 'processing-*.jsonl')) + glob.glob(os.path.join(_state_ctx, 'claimed-*.jsonl')):
    try:
        for line in open(path):
            if line.strip():
                d = _loads(line); mid=d.get('message_id')
                if mid is None: continue
                try: mid=int(mid)
                except Exception: continue
                if cur_min is not None and mid>=cur_min: continue
                if mid in cancelled_ids or (tomb_ctx and mid<tomb_ctx): continue
                txt=d.get('text') or d.get('caption') or d.get('transcript') or (('[پیوست '+str(d.get('attachment'))+']') if d.get('attachment') else '')
                if txt:
                    context.append({'message_id':mid,'reply_for':str(d.get('reply_for') or mid),'kind':d.get('kind'),'text':txt,'transcript':d.get('transcript'),'attachment':d.get('attachment'),'ts':d.get('ts'),'context':d.get('context')})
    except Exception:
        pass
context = sorted({c['reply_for']: c for c in context if c['reply_for'] not in current}.values(), key=lambda c: (c.get('ts') or 0, c.get('message_id') or 0))[-10:]
reply_for = ([str(i.get('reply_for') or i.get('message_id')) for i in items if i.get('reply_for') is not None or i.get('message_id') is not None] or [None])[-1]
print(json.dumps({'source': 'local', 'sig': os.environ['SIG'], 'items': items, 'reply_for': reply_for, 'context_previous_10': context,
 'bridge_protocol': {
  'timing': {
    'order': ['first_action','context_ready','tools_done','answer_ready'],
    'attempts_per_stage': 1,
    'on_any_result': 'continue_without_retry_or_debug',
    'stored_fields': ['stage','tool','call','duration','outcome'],
    'per_tool': {'argv': ['send-telegram.py','timing-tool','<chat_id from items>','--for','<payload reply_for>','--tool','<tool name>','--call','<unique call id>','--phase','start|end','--outcome','ok|error|unknown'], 'start_position': 'immediately_before_each_non_send_tool_or_check', 'end_position': 'immediately_after_it_with_same_call_id', 'parallel_calls': 'distinct_call_ids', 'stored': 'tool_name_call_id_outcome_times_only_never_arguments_or_results'},
    'first_action': {'argv': ['send-telegram.py','timing-first-action','<chat_id from items>','--for','<payload reply_for>'], 'position': 'before_other_calls'},
    'context_ready': {'argv': ['send-telegram.py','timing-mark','<chat_id from items>','--for','<payload reply_for>','--stage','context_ready'], 'trigger': 'context_decided_or_no_extra_context_needed'},
    'tools_done': {'argv': ['send-telegram.py','timing-mark','<chat_id from items>','--for','<payload reply_for>','--stage','tools_done'], 'trigger': 'last_non_send_work_finished_or_none'},
    'answer_ready': {'argv': ['send-telegram.py','timing-mark','<chat_id from items>','--for','<payload reply_for>','--stage','answer_ready'], 'trigger': 'final_ready_immediately_before_send'}},
  'reply': {
    'channel': 'telegram', 'final_count': 1,
    'final_argv': ['send-telegram.py','<kind>','<chat_id from items>','--for','<payload reply_for>'],
    'callback_for': 'cb-<update_id>', 'file_only_for': 'numeric_id',
    'companion_partial_for': '<id>-file',
    'voice_transcript_in_payload': True,
    'reaction_options': ['react','unreact','reply','no_reply_if_reaction_only'],
    'reaction_status_armed': False,
    'buttons': '--buttons JSON on text/file/voice; edit/remove-buttons kinds edit a bot message',
    'file_source_dir': 'outbox/',
    'voice_condition': 'voice/audio attachment or explicit owner request; text fallback after one TTS retry',
    'local_commands': {'handled_by': 'bridge', 'queued': False, 'commands': ['/ping','/status','/tokens','/cancel']},
    'claimed_batch_file': 'claimed-*.jsonl beside the queue'},
  'recovery': {
    'execute_timeout_s': 600, 'lease_s': 900,
    'requeue': {'claimer_interval_s': 2, 'hook_rewake_within_s': 5, 'max_retries': 2, 'then': 'held_with_reason_on_status_bubble'},
    'worker_failed': {'argv': ['send-telegram.py','worker-failed','<chat_id from items>','--for','<payload reply_for>'], 'condition': 'final_reply_impossible'}}}
}, ensure_ascii=False))
" 2>/dev/null || echo "{\"source\": \"local\", \"sig\": \"$SIG\"}")"
      CLAIMED_OK=0
      if [[ "${HATCH_HOOK_DRY_RUN:-0}" == "1" ]]; then
        CLAIMED_OK=1
      else
        CLAIMED="$(dirname "$LOCAL_Q")/claimed-$NOW-$SIG.jsonl"
        if mv "$LOCAL_Q" "$CLAIMED" 2>/dev/null; then
          touch "$CLAIMED"
          printf '{"claimed_at":%s,"lease_secs":900}' "$NOW" > "$CLAIMED.lease"
          printf '%s' "$SIG" > "$STATE_DIR/last_local_sig"
          printf '%s' "$NOW" > "$STATE_DIR/last_local_wake_ts"
          CLAIMED_OK=1
          python3 "$BRIDGE_DIR/scripts/bridge_timing.py" record-file claim "$CLAIMED" >/dev/null 2>&1 || true
        else
          exec 9>&-
          silent "telegram claim mv failed; no wake" '{}'; exit 0
        fi
      fi
      exec 9>&-
      if [[ "$CLAIMED_OK" == "1" && "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]]; then post_heartbeat; fi
      if [[ "$CLAIMED_OK" == "1" && "${HATCH_HOOK_DRY_RUN:-0}" != "1" && -n "${CLAIMED:-}" ]]; then python3 "$BRIDGE_DIR/scripts/bridge_timing.py" record-file wake_sent "$CLAIMED" >/dev/null 2>&1 || true; fi
      wake "telegram local queue" "$PAYLOAD"
      exit 0
    fi
  fi
fi
silent "telegram local queue empty or unchanged" '{}'
